"""Tariff publication verification, split-report release gate, validity adjudication, and trial ledger.

The service is deliberately deterministic and order-invariant: every conclusion is derived
from canonicalized meter slots (see :mod:`chiller_meter_feed`) and the same high-precision
reduction used by the calibration pipeline.  It owns no SQLite connection itself; when a
:class:`~icestorage_chiller_inv.bms_snapshot_wal.BmsSnapshotWalService` is supplied the
verification and trial records are additionally persisted as audit-grade rows.
"""

from __future__ import annotations

from dataclasses import asdict, replace
import hashlib
import time
import tracemalloc
import uuid
from typing import Any, Dict, Iterable, List, Sequence, Tuple

from icestorage_chiller_inv.chiller_meter_feed import (
    ChillerMeterFeedService,
    FeedPolicy,
    MeterReading,
)
from icestorage_chiller_inv.ice_ton_reducer import (
    IceTonReducerService,
    PlantShardContribution,
    ReducedZoneLoad,
)
from icestorage_chiller_inv.load_decay_accum import LoadModelParams
from icestorage_chiller_inv.offpeak_slot_mask import (
    OffpeakSlotMaskService,
    ZoneScalingPolicy,
)
from icestorage_chiller_inv.tariff_drift_guard import (
    TariffDriftGuardService,
    TariffSchedule,
)

from .contracts import (
    CONCLUSION_PASS,
    CONCLUSION_REJECT,
    DEFAULT_VERIFICATION_TTL_SECONDS,
    TRIAL_RECORDED,
    TRIAL_RELEASED,
    VALID_ACTIVE_VERSION_CHANGED,
    VALID_BATCH_SUPERSEDED,
    VALID_CONSUMED,
    VALID_EXPIRED,
    VALID_LOCK_STALE,
    VALID_REJECTED,
    VALID_ROLLED_BACK,
    VALID_TARIFF_DIGEST_MISMATCH,
    VALID_UNKNOWN,
    VALID_USABLE,
    VERIFICATION_MEMORY_LIMIT_BYTES,
    VERIFICATION_TIME_LIMIT_MS,
    BatchFingerprint,
    ReportPart,
    ReportSubmission,
    SplitVerificationReport,
    StaleVerificationError,
    TrialCalibrationNotFoundError,
    TrialCalibrationRecord,
    VerificationCheck,
    VerificationNotFoundError,
    VerificationPerformanceReport,
    VerificationRecord,
    VerificationValidity,
)

#: Numeric tolerance for split-vs-union aggregate equality (far above Decimal rounding).
SPLIT_RT_TOLERANCE = 1e-9


def coerce_meter_readings(raw: Iterable[Any]) -> List[MeterReading]:
    """Coerce raw JSON-ish reading dicts (or MeterReading instances) into MeterReading."""
    readings: List[MeterReading] = []
    for item in raw or ():
        if isinstance(item, MeterReading):
            readings.append(item)
        elif isinstance(item, dict):
            readings.append(MeterReading(**item))
        else:
            raise TypeError(f"unsupported meter reading payload: {type(item).__name__}")
    return readings


def coerce_report_part(raw: Any, default_sequence: int = 0) -> ReportPart:
    """Coerce a split report payload into a :class:`ReportPart`."""
    if isinstance(raw, ReportPart):
        return raw
    if isinstance(raw, MeterReading):
        return ReportPart(report_id=f"part-{default_sequence}", readings=(raw,), sequence=default_sequence)
    if isinstance(raw, dict):
        readings = tuple(coerce_meter_readings(raw.get("readings", [])))
        return ReportPart(
            report_id=str(raw.get("report_id") or f"report-{default_sequence}"),
            readings=readings,
            sequence=int(raw.get("sequence", default_sequence)),
        )
    if isinstance(raw, (list, tuple)):
        return ReportPart(
            report_id=f"report-{default_sequence}",
            readings=tuple(coerce_meter_readings(raw)),
            sequence=default_sequence,
        )
    raise TypeError(f"unsupported split report payload: {type(raw).__name__}")


class TariffReleaseService:
    """Verifies tariff publication batches and adjudicates which verifications stay usable."""

    def __init__(
        self,
        wal: Any | None = None,
        clock: Any = time.time,
        ttl_seconds: float = DEFAULT_VERIFICATION_TTL_SECONDS,
        missing_sentinel: float = -9999.0,
        scaling_policy: ZoneScalingPolicy | None = None,
    ) -> None:
        self._wal = wal
        self._clock = clock
        self._default_ttl = float(ttl_seconds)
        self._missing_sentinel = float(missing_sentinel)
        self._scaling_policy = scaling_policy or ZoneScalingPolicy()

        self._feed = ChillerMeterFeedService()
        self._mask = OffpeakSlotMaskService()
        self._reducer = IceTonReducerService()

        self._records: Dict[str, VerificationRecord] = {}
        self._idem_index: Dict[str, str] = {}
        self._trials: Dict[str, TrialCalibrationRecord] = {}
        self._trial_idem_index: Dict[str, str] = {}
        self._parts: Dict[str, Dict[str, ReportPart]] = {}
        self._fingerprints: Dict[str, BatchFingerprint] = {}

    # ------------------------------------------------------------------ intake
    def _policy(self, cutoff_ts: int) -> FeedPolicy:
        return FeedPolicy(cutoff_ts=int(cutoff_ts), missing_sentinel=self._missing_sentinel)

    def _reduce_readings(
        self, readings: Sequence[MeterReading], *, batch_id: str, cutoff_ts: int, target_version: int
    ) -> Tuple[Any, Any, PlantShardContribution, ReducedZoneLoad]:
        """Canonicalize, mask, and reduce one set of readings into a contribution + zone load."""
        feed_batch = self._feed.intake_readings(readings, self._policy(cutoff_ts), batch_id=batch_id)
        masked = self._mask.normalize_batch(feed_batch, policy=self._scaling_policy)
        contribution = self._reducer.summarize_masked_batch(
            masked, shard_id=f"{batch_id}:shard", zone_key="zone-all", tariff_version=int(target_version)
        )
        reduced = self._reducer.reduce_shards(
            (contribution,), zone_key="zone-all", tariff_version=int(target_version)
        )
        return feed_batch, masked, contribution, reduced

    def _batch_digest(self, readings: Sequence[MeterReading], *, batch_id: str, cutoff_ts: int) -> str:
        batch = self._feed.intake_readings(readings, self._policy(cutoff_ts), batch_id=batch_id)
        return self._feed.compute_feed_digest(batch)

    def submit_report(
        self,
        batch_id: str,
        report_id: str,
        readings: Iterable[MeterReading | Dict[str, Any]],
        *,
        cutoff_ts: int,
        sequence: int = 0,
    ) -> ReportSubmission:
        """Store one out-of-order split report and refresh the batch fingerprint.

        A repeated ``report_id`` is idempotent.  After every accepted arrival the canonical
        batch fingerprint is recomputed, so verifications bound to an older fingerprint become
        ``BATCH_SUPERSEDED`` when newly arrived meters change the conclusion basis.
        """
        batch_id = str(batch_id)
        part = coerce_report_part(
            {"report_id": report_id, "sequence": sequence, "readings": list(readings)}, default_sequence=sequence
        )
        bucket = self._parts.setdefault(batch_id, {})
        accepted = part.report_id not in bucket
        bucket[part.report_id] = part

        all_readings: List[MeterReading] = []
        for stored in bucket.values():
            all_readings.extend(stored.readings)
        digest = self._batch_digest(all_readings, batch_id=batch_id, cutoff_ts=cutoff_ts)
        now = float(self._clock())
        fingerprint = BatchFingerprint(
            batch_id=batch_id,
            digest=digest,
            record_count=len(all_readings),
            report_count=len(bucket),
            updated_at=now,
        )
        self._fingerprints[batch_id] = fingerprint
        return ReportSubmission(
            batch_id=batch_id,
            report_id=part.report_id,
            sequence=part.sequence,
            accepted=accepted,
            report_count=len(bucket),
            accumulated_records=len(all_readings),
            batch_digest=digest,
            updated_at=now,
        )

    def accumulated_readings(self, batch_id: str) -> List[MeterReading]:
        """Return all readings accumulated for a batch across submitted split reports."""
        bucket = self._parts.get(str(batch_id)) or {}
        readings: List[MeterReading] = []
        for part in sorted(bucket.values(), key=lambda p: (p.sequence, p.report_id)):
            readings.extend(part.readings)
        return readings

    def current_fingerprint(self, batch_id: str) -> BatchFingerprint | None:
        """Return the latest known canonical fingerprint for a batch, if any."""
        return self._fingerprints.get(str(batch_id))

    # --------------------------------------------------------------- verification
    def _binding_token(
        self,
        *,
        batch_digest: str,
        target_version: int,
        rule_digest: str,
        base_active_version: int,
        base_lock_rev: int,
        created_at: float,
        expires_at: float,
        conclusion: str,
    ) -> str:
        material = "|".join(
            (
                "tariff-release-v1",
                batch_digest,
                str(target_version),
                rule_digest,
                str(base_active_version),
                str(base_lock_rev),
                f"{created_at:.6f}",
                f"{expires_at:.6f}",
                conclusion,
            )
        )
        return hashlib.sha256(material.encode("utf-8")).hexdigest()

    def _build_record(
        self,
        *,
        verification_id: str,
        idempotency_key: str,
        batch_id: str,
        schedule: TariffSchedule,
        cutoff_ts: int,
        readings: Sequence[MeterReading],
        base_active_version: int,
        base_lock_rev: int,
        created_at: float,
        ttl_seconds: float,
        strict_tariff_version: bool,
        min_active_slots: int,
        part_views: Sequence[Tuple[str, int, Sequence[MeterReading]]] = (),
        deduplicated: bool = False,
    ) -> VerificationRecord:
        expires_at = created_at + float(ttl_seconds)
        feed_batch, masked, _contrib, reduced = self._reduce_readings(
            readings, batch_id=f"verify:{batch_id}", cutoff_ts=cutoff_ts, target_version=schedule.version
        )
        intake = self._feed.summarize_intake(feed_batch)
        batch_digest = self._feed.compute_feed_digest(feed_batch)

        checks: List[VerificationCheck] = []

        # 1) Evidence: the batch must contain enough valid active slots to support a conclusion.
        evidence_ok = intake.total_received > 0 and reduced.active_count >= int(min_active_slots)
        checks.append(
            VerificationCheck(
                name="evidence_present",
                passed=evidence_ok,
                detail=(
                    f"received={intake.total_received} active={reduced.active_count} "
                    f"min_active={int(min_active_slots)}"
                ),
                measured={"active_count": float(reduced.active_count), "received": float(intake.total_received)},
            )
        )

        # 2) Future-window isolation: intervals beyond cutoff are quarantined before reduction.
        horizon_ok = all(r.interval_ts <= int(cutoff_ts) for r in feed_batch.slots)
        checks.append(
            VerificationCheck(
                name="future_horizon_isolated",
                passed=horizon_ok,
                detail=f"quarantined_future={len(feed_batch.future_quarantined)} cutoff={cutoff_ts}",
                measured={"quarantined": float(len(feed_batch.future_quarantined))},
            )
        )

        # 3) Tariff version fence: active slots must speak the proposed tariff version.
        bad_versions = sorted(
            {s.tariff_version for s in feed_batch.slots if not s.is_masked and s.tariff_version != schedule.version}
        )
        fence_ok = (not bad_versions) or (not strict_tariff_version)
        checks.append(
            VerificationCheck(
                name="tariff_version_fence",
                passed=fence_ok,
                detail=f"target={schedule.version} bad_versions={bad_versions} strict={strict_tariff_version}",
                measured={"bad_version_count": float(len(bad_versions))},
            )
        )

        # 4) Schedule integrity (constructor already validated bounds; digest fingerprints content).
        rule_digest = schedule.rule_digest()
        schedule_ok = bool(rule_digest) and schedule.version >= 1
        checks.append(
            VerificationCheck(
                name="tariff_schedule_valid",
                passed=schedule_ok,
                detail=f"version={schedule.version} digest={rule_digest}",
                measured={"peak": float(schedule.peak_rate_cny), "valley": float(schedule.valley_rate_cny)},
            )
        )

        # 5) Thermal drift / anomaly gate evaluated under the PROPOSED schedule.
        proposed_guard = TariffDriftGuardService(initial_schedule=schedule)
        verdict = proposed_guard.evaluate_zone_drift(
            reduced,
            LoadModelParams(tariff_version=schedule.version, step_index=0),
            masked.period_counts,
            strict_fence=False,
        )
        checks.append(
            VerificationCheck(
                name="thermal_drift_gate",
                passed=bool(verdict.allowed),
                detail=verdict.reason,
                measured={
                    "anomaly_score": float(verdict.anomaly_score),
                    "estimated_cost_cny": float(verdict.estimated_tariff_cost_cny),
                    "spike_damped": 1.0 if verdict.spike_damped else 0.0,
                },
            )
        )

        # 6) Split-report parity: fold every part independently and merge canonical summaries;
        #    the merged result must equal the one-shot whole-batch reduction.
        split_consistent = True
        split_delta = 0.0
        split_detail = "single_union_batch"
        if part_views:
            part_contributions: List[PlantShardContribution] = []
            part_active = 0
            for _pid, _seq, part_readings in part_views:
                _fb, _m, contrib, part_reduced = self._reduce_readings(
                    part_readings,
                    batch_id=f"verify:{batch_id}:part:{_pid}",
                    cutoff_ts=cutoff_ts,
                    target_version=schedule.version,
                )
                part_contributions.append(contrib)
                part_active += part_reduced.active_count
            merged = self._reducer.reduce_shards(
                part_contributions, zone_key="zone-all", tariff_version=schedule.version
            )
            split_delta = abs(merged.total_cooling_rt - reduced.total_cooling_rt)
            digest_match = merged.digest == reduced.digest
            counts_match = (
                merged.active_count == reduced.active_count
                and merged.offline_count == reduced.offline_count
                and part_active == reduced.active_count
            )
            split_consistent = digest_match and counts_match and split_delta <= SPLIT_RT_TOLERANCE
            split_detail = (
                f"parts={len(part_views)} digest_match={digest_match} counts_match={counts_match} "
                f"rt_delta={split_delta:.3e}"
            )
        checks.append(
            VerificationCheck(
                name="split_report_parity",
                passed=split_consistent,
                detail=split_detail,
                measured={"rt_delta": float(split_delta), "part_count": float(len(part_views))},
            )
        )

        failed = [c for c in checks if not c.passed]
        conclusion = CONCLUSION_PASS if not failed else CONCLUSION_REJECT
        reasons = tuple(f"{c.name}:{c.detail}" for c in failed)
        token = self._binding_token(
            batch_digest=batch_digest,
            target_version=schedule.version,
            rule_digest=rule_digest,
            base_active_version=base_active_version,
            base_lock_rev=base_lock_rev,
            created_at=created_at,
            expires_at=expires_at,
            conclusion=conclusion,
        )

        record = VerificationRecord(
            verification_id=verification_id,
            idempotency_key=idempotency_key or f"ver-{verification_id}",
            batch_id=str(batch_id),
            target_version=schedule.version,
            rule_digest=rule_digest,
            base_active_version=int(base_active_version),
            base_lock_rev=int(base_lock_rev),
            created_at=created_at,
            expires_at=expires_at,
            ttl_seconds=float(ttl_seconds),
            conclusion=conclusion,
            release_allowed=conclusion == CONCLUSION_PASS,
            record_count=int(intake.total_received),
            active_count=int(reduced.active_count),
            offline_count=int(reduced.offline_count),
            quarantined_count=int(len(feed_batch.future_quarantined)),
            duplicate_dropped=int(feed_batch.duplicate_dropped),
            batch_digest=batch_digest,
            zone_digest=reduced.digest,
            total_cooling_rt=float(reduced.total_cooling_rt),
            total_chiller_kw=float(reduced.total_chiller_kw),
            mean_cooling_rt=float(reduced.mean_cooling_rt),
            variance_rt=float(reduced.variance_rt),
            estimated_cost_cny=float(verdict.estimated_tariff_cost_cny),
            split_consistent=bool(split_consistent),
            split_max_rt_delta=float(split_delta),
            checks=tuple(checks),
            reasons=reasons,
            token=token,
            deduplicated=deduplicated,
        )

        # Refresh the batch fingerprint to the canonical union actually verified.
        self._fingerprints[str(batch_id)] = BatchFingerprint(
            batch_id=str(batch_id),
            digest=batch_digest,
            record_count=record.record_count,
            report_count=len(part_views) or 1,
            updated_at=created_at,
        )
        return record

    def _persist_verification(self, record: VerificationRecord) -> None:
        if self._wal is None or not hasattr(self._wal, "insert_verification_record"):
            return
        self._wal.insert_verification_record(
            verification_id=record.verification_id,
            idempotency_key=record.idempotency_key,
            batch_id=record.batch_id,
            target_version=record.target_version,
            base_lock_rev=record.base_lock_rev,
            conclusion=record.conclusion,
            release_allowed=record.release_allowed,
            batch_digest=record.batch_digest,
            record_json=asdict(record),
            created_at=record.created_at,
        )

    def verify_batch(
        self,
        readings: Iterable[MeterReading | Dict[str, Any]],
        *,
        schedule: TariffSchedule,
        cutoff_ts: int,
        batch_id: str | None = None,
        base_lock_rev: int = 1,
        base_active_version: int = 1,
        ttl_seconds: float | None = None,
        now: float | None = None,
        idempotency_key: str | None = None,
        strict_tariff_version: bool = True,
        min_active_slots: int = 1,
        verification_id: str | None = None,
    ) -> VerificationRecord:
        """Verify one complete (arbitrarily ordered) meter batch against a proposed tariff."""
        readings_list = coerce_meter_readings(readings)
        key = str(idempotency_key or "")
        if key and key in self._idem_index:
            stored = self._records[self._idem_index[key]]
            return replace(stored, deduplicated=True)

        created_at = float(now if now is not None else self._clock())
        ttl = self._default_ttl if ttl_seconds is None else float(ttl_seconds)
        vid = str(verification_id or f"ver-{uuid.uuid4().hex[:12]}")
        record = self._build_record(
            verification_id=vid,
            idempotency_key=key or f"ver-{vid}",
            batch_id=str(batch_id or f"batch-{vid}"),
            schedule=schedule,
            cutoff_ts=cutoff_ts,
            readings=readings_list,
            base_active_version=base_active_version,
            base_lock_rev=base_lock_rev,
            created_at=created_at,
            ttl_seconds=ttl,
            strict_tariff_version=strict_tariff_version,
            min_active_slots=min_active_slots,
        )
        self._records[vid] = record
        if key:
            self._idem_index[key] = vid
        self._persist_verification(record)
        return record

    def verify_reports(
        self,
        reports: Iterable[ReportPart | Dict[str, Any] | Sequence[MeterReading]],
        *,
        schedule: TariffSchedule,
        cutoff_ts: int,
        batch_id: str | None = None,
        base_lock_rev: int = 1,
        base_active_version: int = 1,
        ttl_seconds: float | None = None,
        now: float | None = None,
        idempotency_key: str | None = None,
        strict_tariff_version: bool = True,
        min_active_slots: int = 1,
        verification_id: str | None = None,
    ) -> VerificationRecord:
        """Verify a batch delivered as shuffled, split reports.

        The union of all parts is canonicalized exactly like a one-shot full batch; the
        embedded split-parity check proves the folded split view yields the same digest and
        aggregates, so the release conclusion is identical to the whole-batch conclusion.
        """
        parts: List[ReportPart] = [
            coerce_report_part(raw, default_sequence=i) for i, raw in enumerate(reports)
        ]
        if not parts:
            raise ValueError("at least one report part is required")
        bid = str(batch_id or f"batch-{uuid.uuid4().hex[:12]}")
        union: List[MeterReading] = []
        part_views: List[Tuple[str, int, Sequence[MeterReading]]] = []
        for part in sorted(parts, key=lambda p: (p.sequence, p.report_id)):
            union.extend(part.readings)
            part_views.append((part.report_id, part.sequence, part.readings))

        key = str(idempotency_key or "")
        if key and key in self._idem_index:
            stored = self._records[self._idem_index[key]]
            return replace(stored, deduplicated=True)

        created_at = float(now if now is not None else self._clock())
        ttl = self._default_ttl if ttl_seconds is None else float(ttl_seconds)
        vid = str(verification_id or f"ver-{uuid.uuid4().hex[:12]}")
        record = self._build_record(
            verification_id=vid,
            idempotency_key=key or f"ver-{vid}",
            batch_id=bid,
            schedule=schedule,
            cutoff_ts=cutoff_ts,
            readings=union,
            base_active_version=base_active_version,
            base_lock_rev=base_lock_rev,
            created_at=created_at,
            ttl_seconds=ttl,
            strict_tariff_version=strict_tariff_version,
            min_active_slots=min_active_slots,
            part_views=part_views,
        )
        self._records[vid] = record
        if key:
            self._idem_index[key] = vid
        self._persist_verification(record)
        return record

    def verify_accumulated_batch(
        self,
        batch_id: str,
        *,
        schedule: TariffSchedule,
        cutoff_ts: int,
        **kwargs: Any,
    ) -> VerificationRecord:
        """Verify the union of reports previously submitted via :meth:`submit_report`."""
        readings = self.accumulated_readings(batch_id)
        if not readings:
            raise ValueError(f"no reports accumulated for batch {batch_id!r}")
        return self.verify_batch(
            readings, batch_id=batch_id, schedule=schedule, cutoff_ts=cutoff_ts, **kwargs
        )

    def verify_split_reports(
        self,
        reports: Iterable[ReportPart | Dict[str, Any]],
        *,
        schedule: TariffSchedule,
        cutoff_ts: int,
        batch_id: str | None = None,
        base_lock_rev: int = 1,
        base_active_version: int = 1,
        ttl_seconds: float | None = None,
        now: float | None = None,
        idempotency_key: str | None = None,
    ) -> SplitVerificationReport:
        """Verify the union and every part independently and compare release conclusions."""
        parts = [coerce_report_part(raw, default_sequence=i) for i, raw in enumerate(reports)]
        bid = str(batch_id or f"batch-{uuid.uuid4().hex[:12]}")
        full = self.verify_reports(
            parts,
            schedule=schedule,
            cutoff_ts=cutoff_ts,
            batch_id=bid,
            base_lock_rev=base_lock_rev,
            base_active_version=base_active_version,
            ttl_seconds=ttl_seconds,
            now=now,
            idempotency_key=idempotency_key,
        )
        part_records: List[VerificationRecord] = []
        mismatches: List[str] = []
        max_delta = full.split_max_rt_delta
        for part in sorted(parts, key=lambda p: (p.sequence, p.report_id)):
            part_record = self.verify_batch(
                part.readings,
                schedule=schedule,
                cutoff_ts=cutoff_ts,
                batch_id=f"{bid}:part:{part.report_id}",
                base_lock_rev=base_lock_rev,
                base_active_version=base_active_version,
                ttl_seconds=ttl_seconds,
                now=now,
                idempotency_key=f"{idempotency_key}:part:{part.report_id}" if idempotency_key else None,
            )
            part_records.append(part_record)
            if part_record.release_allowed != full.release_allowed:
                mismatches.append(f"{part.report_id}:conclusion_{part_record.conclusion}_vs_{full.conclusion}")
            if abs(part_record.total_cooling_rt - full.total_cooling_rt) > SPLIT_RT_TOLERANCE:
                # Part totals are expected to be partial; only flag digest/binding anomalies below.
                pass
        consistent = full.split_consistent and not mismatches
        if not full.split_consistent:
            mismatches.append("union_split_fold_parity_failed")
        return SplitVerificationReport(
            batch_id=bid,
            full=full,
            parts=tuple(part_records),
            combined_release_allowed=full.release_allowed,
            full_release_allowed=full.release_allowed,
            consistent=consistent,
            aggregate_rt_matches=full.split_consistent,
            digest_matches=any(c.name == "split_report_parity" and c.passed for c in full.checks),
            max_rt_delta=max_delta,
            mismatches=tuple(mismatches),
        )

    # -------------------------------------------------------------- validity
    def get_verification(self, verification_id: str) -> VerificationRecord:
        record = self._records.get(str(verification_id))
        if record is None:
            raise VerificationNotFoundError(verification_id)
        return record

    def list_verifications(self, batch_id: str | None = None) -> Tuple[VerificationRecord, ...]:
        records = tuple(self._records.values())
        if batch_id is not None:
            records = tuple(r for r in records if r.batch_id == str(batch_id))
        return records

    def mark_consumed(self, verification_id: str, release_idempotency_key: str = "") -> VerificationRecord:
        record = self.get_verification(verification_id)
        updated = replace(record, consumed=True)
        self._records[verification_id] = updated
        if self._wal is not None and hasattr(self._wal, "mark_verification_consumed"):
            self._wal.mark_verification_consumed(verification_id, release_idempotency_key)
        return updated

    def assess(
        self,
        record: VerificationRecord | str,
        *,
        current_lock_rev: int | None = None,
        current_active_version: int | None = None,
        current_batch_digest: str | None = None,
        current_rule_digest: str | None = None,
        now: float | None = None,
        rolled_back: bool = False,
    ) -> VerificationValidity:
        """Adjudicate whether a verification is still usable for a publication right now."""
        if isinstance(record, str):
            record = self.get_verification(record)
        checked_at = float(now if now is not None else self._clock())
        reasons: List[str] = []

        if record.consumed:
            return VerificationValidity(
                record.verification_id, False, VALID_CONSUMED, checked_at, ("verification already released",)
            )

        if rolled_back:
            reasons.append(
                f"rollback observed after verification base rev={record.base_lock_rev} "
                f"(active {record.base_active_version} -> {current_active_version})"
            )
            return VerificationValidity(record.verification_id, False, VALID_ROLLED_BACK, checked_at, tuple(reasons))

        if current_lock_rev is not None and int(current_lock_rev) != record.base_lock_rev:
            if (
                current_active_version is not None
                and int(current_active_version) != record.base_active_version
            ):
                state = VALID_ACTIVE_VERSION_CHANGED
                reasons.append(
                    f"active version changed {record.base_active_version} -> {current_active_version} "
                    f"and lock_rev {record.base_lock_rev} -> {current_lock_rev}"
                )
            else:
                state = VALID_LOCK_STALE
                reasons.append(
                    f"WAL lock_rev advanced {record.base_lock_rev} -> {current_lock_rev} "
                    "by a concurrent calibration/retraction"
                )
            return VerificationValidity(record.verification_id, False, state, checked_at, tuple(reasons))

        if current_rule_digest is not None and current_rule_digest != record.rule_digest:
            reasons.append(
                f"proposed rule digest changed {record.rule_digest} -> {current_rule_digest}"
            )
            return VerificationValidity(
                record.verification_id, False, VALID_TARIFF_DIGEST_MISMATCH, checked_at, tuple(reasons)
            )

        if current_batch_digest is None:
            fingerprint = self._fingerprints.get(record.batch_id)
            current_batch_digest = fingerprint.digest if fingerprint is not None else None
        if current_batch_digest is not None and current_batch_digest != record.batch_digest:
            reasons.append(
                "newly arrived meters changed the canonical batch fingerprint "
                f"{record.batch_digest[:12]} -> {str(current_batch_digest)[:12]}"
            )
            return VerificationValidity(
                record.verification_id, False, VALID_BATCH_SUPERSEDED, checked_at, tuple(reasons)
            )

        if checked_at > record.expires_at:
            reasons.append(
                f"publication time limit exceeded: now={checked_at:.3f} > expires_at={record.expires_at:.3f} "
                f"(ttl={record.ttl_seconds:.0f}s)"
            )
            return VerificationValidity(record.verification_id, False, VALID_EXPIRED, checked_at, tuple(reasons))

        if not record.release_allowed:
            reasons.append("verification conclusion was REJECT: " + "; ".join(record.reasons))
            return VerificationValidity(
                record.verification_id, False, VALID_REJECTED, checked_at, tuple(reasons)
            )

        return VerificationValidity(record.verification_id, True, VALID_USABLE, checked_at, ())

    def assess_all(
        self,
        *,
        current_lock_rev: int | None = None,
        current_active_version: int | None = None,
        now: float | None = None,
        batch_id: str | None = None,
        rolled_back: bool = False,
    ) -> Tuple[VerificationValidity, ...]:
        """Assess every stored verification (optionally scoped to one batch)."""
        return tuple(
            self.assess(
                record,
                current_lock_rev=current_lock_rev,
                current_active_version=current_active_version,
                now=now,
                rolled_back=rolled_back,
            )
            for record in self.list_verifications(batch_id=batch_id)
        )

    def require_usable(
        self,
        verification_id: str,
        *,
        current_lock_rev: int,
        current_active_version: int,
        now: float | None = None,
        rolled_back: bool = False,
    ) -> Tuple[VerificationRecord, VerificationValidity]:
        """Load a verification and raise :class:`StaleVerificationError` unless it is usable."""
        record = self.get_verification(verification_id)
        validity = self.assess(
            record,
            current_lock_rev=current_lock_rev,
            current_active_version=current_active_version,
            now=now,
            rolled_back=rolled_back,
        )
        if not validity.usable:
            raise StaleVerificationError(
                f"verification {verification_id} is not usable: {validity.state} "
                f"({' | '.join(validity.reasons)})"
            )
        return record, validity

    # ------------------------------------------------------------- trial ledger
    def record_trial(
        self,
        *,
        idempotency_key: str,
        shard_id: str,
        zone_key: str,
        tariff_version: int,
        base_lock_rev: int,
        record_count: int,
        active_count: int,
        total_cooling_rt: float,
        reduced_digest: str,
        updated_params: LoadModelParams,
        verdict: Any,
        reduced: ReducedZoneLoad | None = None,
        contribution: PlantShardContribution | None = None,
        trial_id: str | None = None,
        now: float | None = None,
    ) -> TrialCalibrationRecord:
        """Book a trial calibration result in the isolated trial ledger (idempotent)."""
        key = str(idempotency_key)
        if key and key in self._trial_idem_index:
            stored = self._trials[self._trial_idem_index[key]]
            return replace(stored, deduplicated=True)

        tid = str(trial_id or f"trial-{uuid.uuid4().hex[:12]}")
        created_at = float(now if now is not None else self._clock())
        verdict_allowed = bool(getattr(verdict, "allowed", False))
        verdict_reason = str(getattr(verdict, "reason", ""))
        record = TrialCalibrationRecord(
            trial_id=tid,
            idempotency_key=key or f"trial-{tid}",
            shard_id=str(shard_id),
            zone_key=str(zone_key),
            tariff_version=int(tariff_version),
            base_lock_rev=int(base_lock_rev),
            created_at=created_at,
            status=TRIAL_RECORDED,
            deduplicated=False,
            record_count=int(record_count),
            active_count=int(active_count),
            total_cooling_rt=float(total_cooling_rt),
            reduced_digest=str(reduced_digest),
            updated_params=updated_params,
            verdict_allowed=verdict_allowed,
            verdict_reason=verdict_reason,
            reduced=reduced,
            contribution=contribution,
            verdict=verdict,
        )
        self._trials[tid] = record
        if key:
            self._trial_idem_index[key] = tid
        if self._wal is not None and hasattr(self._wal, "insert_trial_record"):
            self._wal.insert_trial_record(
                trial_id=tid,
                idempotency_key=record.idempotency_key,
                shard_id=record.shard_id,
                tariff_version=record.tariff_version,
                base_lock_rev=record.base_lock_rev,
                status=record.status,
                record_json=self._trial_json(record),
                created_at=created_at,
            )
        return record

    @staticmethod
    def _trial_json(record: TrialCalibrationRecord) -> Dict[str, Any]:
        """JSON-safe snapshot of a trial record (domain objects replaced by summaries)."""
        return {
            "trial_id": record.trial_id,
            "idempotency_key": record.idempotency_key,
            "shard_id": record.shard_id,
            "zone_key": record.zone_key,
            "tariff_version": record.tariff_version,
            "base_lock_rev": record.base_lock_rev,
            "created_at": record.created_at,
            "status": record.status,
            "record_count": record.record_count,
            "active_count": record.active_count,
            "total_cooling_rt": record.total_cooling_rt,
            "reduced_digest": record.reduced_digest,
            "updated_params": asdict(record.updated_params),
            "verdict_allowed": record.verdict_allowed,
            "verdict_reason": record.verdict_reason,
            "released_receipt": record.released_receipt,
        }

    def get_trial(self, trial_id: str) -> TrialCalibrationRecord:
        record = self._trials.get(str(trial_id))
        if record is None:
            raise TrialCalibrationNotFoundError(trial_id)
        return record

    def get_trial_by_idempotency_key(self, key: str) -> TrialCalibrationRecord | None:
        tid = self._trial_idem_index.get(str(key))
        return self._trials.get(tid) if tid else None

    def list_trials(self) -> Tuple[TrialCalibrationRecord, ...]:
        return tuple(self._trials.values())

    def mark_trial_released(self, trial_id: str, receipt: Dict[str, Any]) -> TrialCalibrationRecord:
        record = self.get_trial(trial_id)
        updated = replace(record, status=TRIAL_RELEASED, released_receipt=dict(receipt))
        self._trials[trial_id] = updated
        if self._wal is not None and hasattr(self._wal, "update_trial_status"):
            self._wal.update_trial_status(trial_id, TRIAL_RELEASED, receipt)
        return updated

    # ------------------------------------------------------------ performance SLA
    def run_sla_probe(
        self,
        readings: Sequence[MeterReading],
        schedule: TariffSchedule | None = None,
        *,
        cutoff_ts: int = 1_700_000_900,
        time_limit_ms: float = VERIFICATION_TIME_LIMIT_MS,
        memory_limit_bytes: int = VERIFICATION_MEMORY_LIMIT_BYTES,
        ttl_seconds: float | None = None,
        seed_label: str = "sla",
    ) -> VerificationPerformanceReport:
        """Verify a fixed batch while sampling wall latency and tracemalloc peak footprint."""
        sched = schedule or TariffSchedule(version=1)
        items = list(readings)
        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        try:
            tracemalloc.reset_peak()
            t0 = time.perf_counter()
            # Build the verification record directly (no registry/persistence side effects) so
            # the SLA probe measures the pure verification path.
            record = self._build_record(
                verification_id=f"sla-{len(items)}-{uuid.uuid4().hex[:8]}",
                idempotency_key=f"sla-probe-{len(items)}",
                batch_id=f"{seed_label}-{len(items)}",
                schedule=sched,
                cutoff_ts=cutoff_ts,
                readings=items,
                base_active_version=sched.version,
                base_lock_rev=1,
                created_at=float(self._clock()),
                ttl_seconds=float(ttl_seconds or self._default_ttl),
                strict_tariff_version=True,
                min_active_slots=1,
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            peak_bytes = int(tracemalloc.get_traced_memory()[1])
        finally:
            if not was_tracing:
                tracemalloc.stop()

        within_time = elapsed_ms <= float(time_limit_ms)
        within_memory = peak_bytes <= int(memory_limit_bytes)
        return VerificationPerformanceReport(
            item_count=len(items),
            elapsed_ms=round(elapsed_ms, 3),
            peak_bytes=peak_bytes,
            peak_kib=round(peak_bytes / 1024.0, 2),
            time_limit_ms=float(time_limit_ms),
            memory_limit_bytes=int(memory_limit_bytes),
            within_time_limit=within_time,
            within_memory_limit=within_memory,
            conclusion=record.conclusion,
            release_allowed=record.release_allowed,
            passed=within_time and within_memory and record.release_allowed,
            batch_digest=record.batch_digest,
        )

    # ------------------------------------------------- compatibility aliases
    def verify(self, readings: Iterable[MeterReading | Dict[str, Any]], **kwargs: Any) -> VerificationRecord:
        """Alias for :meth:`verify_batch`."""
        return self.verify_batch(readings, **kwargs)

    def issue_verification(self, readings: Iterable[MeterReading | Dict[str, Any]], **kwargs: Any) -> VerificationRecord:
        """Alias for :meth:`verify_batch`."""
        return self.verify_batch(readings, **kwargs)

    def verify_publication(self, readings: Iterable[MeterReading | Dict[str, Any]], **kwargs: Any) -> VerificationRecord:
        """Alias for :meth:`verify_batch`."""
        return self.verify_batch(readings, **kwargs)

    def adjudicate(self, record: VerificationRecord | str, **kwargs: Any) -> VerificationValidity:
        """Alias for :meth:`assess`."""
        return self.assess(record, **kwargs)

    def validate_verification(self, record: VerificationRecord | str, **kwargs: Any) -> VerificationValidity:
        """Alias for :meth:`assess`."""
        return self.assess(record, **kwargs)

    def list_usable_verifications(self, **kwargs: Any) -> Tuple[VerificationValidity, ...]:
        """Alias for :meth:`assess_all`."""
        return self.assess_all(**kwargs)

    def record_trial_calibration(self, **kwargs: Any) -> TrialCalibrationRecord:
        """Alias for :meth:`record_trial`."""
        return self.record_trial(**kwargs)
