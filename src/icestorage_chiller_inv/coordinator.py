"""End-to-end calibration coordinator and cross-module rollback propagator."""

from __future__ import annotations

from dataclasses import asdict
import json
from pathlib import Path
from typing import Any, Dict, Iterable, List

from icestorage_chiller_inv.bms_snapshot_wal import (
    BmsSnapshotWalService,
    CommitReceipt,
    RetractionReceipt,
    RollbackReceipt,
    SnapshotState,
)
from icestorage_chiller_inv.chill_order_probe import ChillOrderProbeService
from icestorage_chiller_inv.chiller_meter_feed import (
    ChillerMeterFeedService,
    FeedPolicy,
    MeterReading,
)
from icestorage_chiller_inv.ice_ton_reducer import IceTonReducerService
from icestorage_chiller_inv.load_decay_accum import (
    DecayPolicy,
    LoadDecayAccumService,
    LoadModelParams,
)
from icestorage_chiller_inv.offpeak_slot_mask import (
    OffpeakSlotMaskService,
    ZoneScalingPolicy,
)
from icestorage_chiller_inv.tariff_drift_guard import (
    TariffDriftGuardService,
    TariffSchedule,
)
from icestorage_chiller_inv.tariff_release import (
    TRIAL_RELEASED,
    StaleVerificationError,
    TariffReleaseService,
    TrialCalibrationRecord,
    VerificationPerformanceReport,
    VerificationRecord,
    VerificationRejectedError,
    VerificationValidity,
)


class ChillerCalibrationCoordinator:
    """Orchestrates M1-M7 subsystems with WAL locking and cross-module rollback."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        initial_schedule: TariffSchedule | None = None,
        decay_policy: DecayPolicy | None = None,
        scaling_policy: ZoneScalingPolicy | None = None,
        missing_sentinel: float = -9999.0,
    ) -> None:
        self.feed_service = ChillerMeterFeedService()
        self.mask_service = OffpeakSlotMaskService()
        self.reducer_service = IceTonReducerService()
        self.accum_service = LoadDecayAccumService()
        self.wal_service = BmsSnapshotWalService(db_path=db_path)

        seed_sched = initial_schedule or TariffSchedule(version=1)
        state = self.wal_service.ensure_initialized(
            seed_sched, LoadModelParams(tariff_version=seed_sched.version, step_index=0)
        )
        self.guard_service = TariffDriftGuardService(initial_schedule=state.schedule)
        self.accum_service.set_active_params(state.params)
        self.probe_service = ChillOrderProbeService()
        self.decay_policy = decay_policy or DecayPolicy()
        self.scaling_policy = scaling_policy or ZoneScalingPolicy()
        self.missing_sentinel = missing_sentinel
        self.release_service = TariffReleaseService(
            wal=self.wal_service, missing_sentinel=self.missing_sentinel, scaling_policy=self.scaling_policy
        )

    @classmethod
    def from_config(
        cls, config_path: str | Path | None = None, db_path: str | Path = ":memory:"
    ) -> "ChillerCalibrationCoordinator":
        """Construct coordinator from JSON config file or defaults."""
        if config_path is None:
            return cls(db_path=db_path)
        raw = json.loads(Path(config_path).read_text(encoding="utf-8"))
        default_ver = str(raw.get("default_tariff_version", 1))
        sched_dict = (raw.get("tariff_schedules") or {}).get(default_ver)
        schedule = TariffSchedule(**sched_dict) if sched_dict else TariffSchedule(version=int(default_ver))
        cal = raw.get("calibration") or {}
        decay_pol = DecayPolicy(
            learning_rate=float(cal.get("learning_rate", 0.025)),
            decay_rate=float(cal.get("decay_rate", 0.004)),
            max_grad_norm=float(cal.get("max_grad_norm", 12.0)),
        )
        scale_pol = ZoneScalingPolicy(variance_eps=float(cal.get("variance_eps", 1e-12)))
        return cls(db_path, schedule, decay_pol, scale_pol, float(cal.get("missing_sentinel", -9999.0)))

    def close(self) -> None:
        """Release SQLite WAL resources."""
        self.wal_service.close()

    def current_state(self) -> SnapshotState:
        """Return persistent BMS snapshot state."""
        return self.wal_service.get_state()

    def publish_tariff(self, schedule: TariffSchedule, expected_lock_rev: int, idempotency_key: str) -> SnapshotState:
        """Publish a new tariff schedule in WAL and propagate to guard and accumulator."""
        state = self.wal_service.publish_tariff_version(schedule, expected_lock_rev, idempotency_key)
        self.guard_service.update_schedule(state.schedule)
        self.accum_service.set_active_params(state.params)
        return state

    def calibrate_batch(
        self,
        readings: Iterable[MeterReading],
        cutoff_ts: int,
        shard_id: str,
        zone_key: str,
        expected_lock_rev: int,
        idempotency_key: str,
    ) -> Dict[str, Any]:
        """Run full intake->fence->mask->reduce->accum->guard->WAL commit pipeline."""
        state = self.wal_service.get_state()
        self.guard_service.update_schedule(state.schedule)
        active_params = self.accum_service.get_active_params()
        if active_params is None or active_params.tariff_version != state.active_version:
            active_params = state.params
            self.accum_service.set_active_params(active_params)

        feed_batch = self.feed_service.intake_readings(
            readings, FeedPolicy(cutoff_ts=cutoff_ts, missing_sentinel=self.missing_sentinel), batch_id=shard_id
        )
        intake_report = self.feed_service.summarize_intake(feed_batch)
        self.guard_service.verify_batch_tariff_fence(feed_batch, strict=True)

        masked = self.mask_service.normalize_batch(feed_batch, policy=self.scaling_policy)
        shard = self.reducer_service.summarize_masked_batch(masked, shard_id=shard_id, zone_key=zone_key, tariff_version=state.active_version)
        reduced = self.reducer_service.register_shard(shard)
        grad_shard = self.accum_service.compute_batch_gradient(masked, params=active_params, shard_id=shard_id)
        step_result = self.accum_service.fold_and_apply((grad_shard,), params=active_params, policy=self.decay_policy)
        verdict = self.guard_service.evaluate_zone_drift(reduced, step_result.updated_params, masked.period_counts, strict_fence=True)

        try:
            receipt: CommitReceipt = self.wal_service.commit_calibration_step(
                shard_id, reduced, step_result.updated_params, verdict, expected_lock_rev, idempotency_key
            )
        except Exception:
            self.reducer_service.retract_shard(state.active_version, shard_id, zone_key=zone_key)
            self.accum_service.set_active_params(active_params)
            raise

        if receipt.deduplicated:
            self.accum_service.set_active_params(self.wal_service.get_state().params)

        return {
            "receipt": asdict(receipt),
            "intake": asdict(intake_report),
            "reduced": {
                "zone_key": reduced.zone_key, "tariff_version": reduced.tariff_version, "shard_count": reduced.shard_count,
                "active_count": reduced.active_count, "offline_count": reduced.offline_count,
                "total_cooling_rt": reduced.total_cooling_rt, "mean_cooling_rt": reduced.mean_cooling_rt,
                "variance_rt": reduced.variance_rt, "digest": reduced.digest,
            },
            "verdict": asdict(verdict),
            "updated_params": asdict(self.wal_service.get_state().params),
        }

    def retract_shard(
        self, shard_id: str, tariff_version: int, expected_lock_rev: int, idempotency_key: str, zone_key: str = "zone-all"
    ) -> Dict[str, Any]:
        """Retract a late or erroneous shard in WAL and live reducer registry."""
        wal_receipt: RetractionReceipt = self.wal_service.retract_committed_shard(
            shard_id, tariff_version, expected_lock_rev, idempotency_key
        )
        reducer_ret = self.reducer_service.retract_shard(tariff_version, shard_id, zone_key=zone_key)
        return {
            "wal_retraction": asdict(wal_receipt),
            "remaining_shards": reducer_ret.remaining_shards,
            "updated_total_cooling_rt": reducer_ret.updated_zone.total_cooling_rt,
            "updated_digest": reducer_ret.updated_zone.digest,
        }

    def rollback_tariff(self, target_version: int, expected_lock_rev: int, idempotency_key: str) -> Dict[str, Any]:
        """Roll back tariff version in WAL and propagate isolation across M5/M4/M3."""
        receipt: RollbackReceipt = self.wal_service.rollback_tariff_version(target_version, expected_lock_rev, idempotency_key)
        pruned_guard = self.guard_service.reset_to_schedule(receipt.restored_schedule)
        purged_accum = self.accum_service.rollback_to_checkpoint(receipt.restored_params)
        purged_reducer = self.reducer_service.isolate_tariff_version(target_version)
        return {
            "rollback_receipt": asdict(receipt),
            "propagated_isolation": {
                "guard_events_pruned": pruned_guard,
                "accum_versions_purged": purged_accum,
                "reducer_versions_purged": purged_reducer,
            },
        }

    def run_parity_probe(self, item_count: int = 48, seed: int = 9610) -> Dict[str, Any]:
        """Execute deterministic order/split parity and extreme-scale sweep checks."""
        state = self.wal_service.get_state()
        cutoff = 1_700_000_900
        readings = self.probe_service.generate_synthetic_readings(
            item_count, seed=seed, tariff_version=state.active_version, cutoff_ts=cutoff, include_offline=True, include_future=True
        )
        parity = self.probe_service.verify_order_and_split_parity(
            readings, FeedPolicy(cutoff_ts=cutoff, missing_sentinel=self.missing_sentinel), state.params, micro_batch_size=5, seed=seed
        )
        sweep = self.probe_service.verify_scale_and_offset_sweep(state.active_version, cutoff_ts=cutoff)
        return {"parity": asdict(parity), "scale_sweep": asdict(sweep)}

    # ----------------------------------------------------------- cross-version ledger
    def ledger_view(
        self, tariff_version: int | None = None, status: str | None = None
    ) -> Dict[str, Any]:
        """Return the accounting ledger across all tariff versions (historical RT stays visible)."""
        summary = self.wal_service.ledger_summary()
        entries = self.wal_service.list_ledger_entries(tariff_version=tariff_version, status=status)
        return {"summary": asdict(summary), "entries": [asdict(entry) for entry in entries]}

    def ledger_summary(self) -> Dict[str, Any]:
        """Return only the cross-version ledger aggregation."""
        return asdict(self.wal_service.ledger_summary())

    # ----------------------------------------------------- tariff publication verification
    def verify_tariff_publication(
        self,
        schedule: TariffSchedule,
        cutoff_ts: int,
        readings: Iterable[MeterReading] | None = None,
        reports: Iterable[Any] | None = None,
        batch_id: str | None = None,
        base_lock_rev: int | None = None,
        base_active_version: int | None = None,
        ttl_seconds: float | None = None,
        now: float | None = None,
        idempotency_key: str | None = None,
        strict_tariff_version: bool = True,
        min_active_slots: int = 1,
    ) -> Dict[str, Any]:
        """Run the order/split-invariant publication verification and return its JSON record."""
        state = self.wal_service.get_state()
        base_rev = state.lock_rev if base_lock_rev is None else int(base_lock_rev)
        base_ver = state.active_version if base_active_version is None else int(base_active_version)
        common = dict(
            schedule=schedule,
            cutoff_ts=cutoff_ts,
            batch_id=batch_id,
            base_lock_rev=base_rev,
            base_active_version=base_ver,
            ttl_seconds=ttl_seconds,
            now=now,
            idempotency_key=idempotency_key,
            strict_tariff_version=strict_tariff_version,
            min_active_slots=min_active_slots,
        )
        if reports is not None:
            record = self.release_service.verify_reports(reports, **common)
        else:
            record = self.release_service.verify_batch(readings or (), **common)
        return asdict(record)

    def verify_split_publication(
        self,
        reports: Iterable[Any],
        schedule: TariffSchedule,
        cutoff_ts: int,
        batch_id: str | None = None,
        base_lock_rev: int | None = None,
        base_active_version: int | None = None,
        ttl_seconds: float | None = None,
        now: float | None = None,
        idempotency_key: str | None = None,
    ) -> Dict[str, Any]:
        """Verify split reports part-by-part and compare their conclusion with the whole batch."""
        state = self.wal_service.get_state()
        report = self.release_service.verify_split_reports(
            reports,
            schedule=schedule,
            cutoff_ts=cutoff_ts,
            batch_id=batch_id,
            base_lock_rev=state.lock_rev if base_lock_rev is None else int(base_lock_rev),
            base_active_version=state.active_version if base_active_version is None else int(base_active_version),
            ttl_seconds=ttl_seconds,
            now=now,
            idempotency_key=idempotency_key,
        )
        return asdict(report)

    def submit_tariff_report(
        self,
        batch_id: str,
        report_id: str,
        readings: Iterable[MeterReading],
        cutoff_ts: int,
        sequence: int = 0,
    ) -> Dict[str, Any]:
        """Ingest one out-of-order split report part for later accumulated verification."""
        submission = self.release_service.submit_report(
            batch_id, report_id, readings, cutoff_ts=cutoff_ts, sequence=sequence
        )
        return asdict(submission)

    def verify_accumulated_publication(
        self,
        batch_id: str,
        schedule: TariffSchedule,
        cutoff_ts: int,
        *,
        base_lock_rev: int | None = None,
        base_active_version: int | None = None,
        ttl_seconds: float | None = None,
        now: float | None = None,
        idempotency_key: str | None = None,
        strict_tariff_version: bool = True,
        min_active_slots: int = 1,
    ) -> Dict[str, Any]:
        """Verify the canonical union of all reports previously submitted for a batch."""
        state = self.wal_service.get_state()
        record = self.release_service.verify_accumulated_batch(
            batch_id,
            schedule=schedule,
            cutoff_ts=cutoff_ts,
            base_lock_rev=state.lock_rev if base_lock_rev is None else int(base_lock_rev),
            base_active_version=state.active_version if base_active_version is None else int(base_active_version),
            ttl_seconds=ttl_seconds,
            now=now,
            idempotency_key=idempotency_key,
            strict_tariff_version=strict_tariff_version,
            min_active_slots=min_active_slots,
        )
        return asdict(record)

    def _rollback_seen_after(self, base_lock_rev: int) -> bool:
        return any(
            event.event_type == "tariff_rolled_back" and event.lock_rev > int(base_lock_rev)
            for event in self.wal_service.list_audit_trail()
        )

    def assess_verification(self, verification_id: str, now: float | None = None) -> Dict[str, Any]:
        """Adjudicate one verification against the live WAL revision/version and batch fingerprint."""
        record = self.release_service.get_verification(verification_id)
        state = self.wal_service.get_state()
        rolled_back = self._rollback_seen_after(record.base_lock_rev)
        validity = self.release_service.assess(
            record,
            current_lock_rev=state.lock_rev,
            current_active_version=state.active_version,
            now=now,
            rolled_back=rolled_back,
        )
        return {
            "verification": asdict(record),
            "validity": asdict(validity),
            "current_state": {
                "active_version": state.active_version,
                "lock_rev": state.lock_rev,
                "wal_mode": state.wal_mode,
            },
        }

    def list_verifications(self, batch_id: str | None = None, now: float | None = None) -> Dict[str, Any]:
        """List verification records with their current usability adjudication."""
        state = self.wal_service.get_state()
        items: List[Dict[str, Any]] = []
        for record in self.release_service.list_verifications(batch_id=batch_id):
            rolled_back = self._rollback_seen_after(record.base_lock_rev)
            validity = self.release_service.assess(
                record,
                current_lock_rev=state.lock_rev,
                current_active_version=state.active_version,
                now=now,
                rolled_back=rolled_back,
            )
            items.append({"verification": asdict(record), "validity": asdict(validity)})
        return {"current_state": {"active_version": state.active_version, "lock_rev": state.lock_rev}, "verifications": items}

    def release_tariff(
        self,
        schedule: TariffSchedule,
        verification_id: str,
        expected_lock_rev: int,
        idempotency_key: str,
        now: float | None = None,
    ) -> Dict[str, Any]:
        """Gated tariff publication: only a currently-usable PASS verification may activate v-new."""
        state = self.wal_service.get_state()
        record = self.release_service.get_verification(verification_id)
        if not record.release_allowed:
            raise VerificationRejectedError(
                f"verification {verification_id} conclusion={record.conclusion}; "
                f"cannot publish tariff v{schedule.version}: {'; '.join(record.reasons)}"
            )
        rolled_back = self._rollback_seen_after(record.base_lock_rev)
        validity = self.release_service.assess(
            record,
            current_lock_rev=state.lock_rev,
            current_active_version=state.active_version,
            now=now,
            rolled_back=rolled_back,
        )
        if not validity.usable:
            raise StaleVerificationError(
                f"verification {verification_id} cannot release tariff v{schedule.version}: "
                f"{validity.state} ({'; '.join(validity.reasons)})"
            )
        # The WAL BEGIN IMMEDIATE CAS is the final race fence; the verification is bound to the
        # same base revision that the optimistic lock checks.
        new_state = self.wal_service.publish_tariff_version(schedule, expected_lock_rev, idempotency_key)
        self.guard_service.update_schedule(new_state.schedule)
        self.accum_service.set_active_params(new_state.params)
        self.release_service.mark_consumed(verification_id, idempotency_key)
        return {
            "active_version": new_state.active_version,
            "lock_rev": new_state.lock_rev,
            "rule_digest": new_state.schedule.rule_digest(),
            "verification_id": verification_id,
            "verification_token": record.token,
            "validity": asdict(validity),
            "published_with_verification": True,
        }

    # ------------------------------------------------------------- trial calibration
    def trial_calibrate_batch(
        self,
        readings: Iterable[MeterReading],
        cutoff_ts: int,
        shard_id: str,
        zone_key: str,
        idempotency_key: str,
    ) -> Dict[str, Any]:
        """Run the calibration pipeline as a trial and book it in the trial ledger only.

        The live WAL control state, official shard ledger, reducer registry, guard schedule and
        active model parameters are never mutated; the trial record carries the computed result
        and the base lock revision for a later explicit release.
        """
        state = self.wal_service.get_state()
        feed_batch = self.feed_service.intake_readings(
            readings, FeedPolicy(cutoff_ts=cutoff_ts, missing_sentinel=self.missing_sentinel), batch_id=shard_id
        )
        intake_report = self.feed_service.summarize_intake(feed_batch)

        # Dedicated guard/reducer so trial evaluation cannot touch live audit/registry state.
        trial_guard = TariffDriftGuardService(initial_schedule=state.schedule)
        trial_guard.verify_batch_tariff_fence(feed_batch, strict=True)
        masked = self.mask_service.normalize_batch(feed_batch, policy=self.scaling_policy)
        trial_reducer = IceTonReducerService()
        contribution = trial_reducer.summarize_masked_batch(
            masked, shard_id=shard_id, zone_key=zone_key, tariff_version=state.active_version
        )
        reduced = trial_reducer.register_shard(contribution)

        active_params = self.accum_service.get_active_params()
        if active_params is None or active_params.tariff_version != state.active_version:
            active_params = state.params
            self.accum_service.set_active_params(active_params)
        grad_shard = self.accum_service.compute_batch_gradient(masked, params=active_params, shard_id=shard_id)
        step_result = self.accum_service.fold_and_apply(
            (grad_shard,), params=active_params, policy=self.decay_policy
        )
        verdict = trial_guard.evaluate_zone_drift(
            reduced, step_result.updated_params, masked.period_counts, strict_fence=True
        )
        # Restore the in-use parameter vector exactly; the trial update stays inside the record.
        self.accum_service.set_active_params(active_params)

        record = self.release_service.record_trial(
            idempotency_key=idempotency_key,
            shard_id=shard_id,
            zone_key=zone_key,
            tariff_version=state.active_version,
            base_lock_rev=state.lock_rev,
            record_count=intake_report.total_received,
            active_count=reduced.active_count,
            total_cooling_rt=reduced.total_cooling_rt,
            reduced_digest=reduced.digest,
            updated_params=step_result.updated_params,
            verdict=verdict,
            reduced=reduced,
            contribution=contribution,
        )
        after = self.wal_service.get_state()
        return {
            "mode": "trial",
            "trial_id": record.trial_id,
            "trial_status": record.status,
            "deduplicated": record.deduplicated,
            "receipt": {
                "idempotency_key": record.idempotency_key,
                "deduplicated": record.deduplicated,
                "shard_id": shard_id,
                "tariff_version": record.tariff_version,
                "new_lock_rev": after.lock_rev,
                "step_index": step_result.updated_params.step_index,
                "zone_digest": reduced.digest,
                "booked_in_trial_ledger": True,
            },
            "intake": asdict(intake_report),
            "reduced": {
                "zone_key": reduced.zone_key, "tariff_version": reduced.tariff_version, "shard_count": reduced.shard_count,
                "active_count": reduced.active_count, "offline_count": reduced.offline_count,
                "total_cooling_rt": reduced.total_cooling_rt, "mean_cooling_rt": reduced.mean_cooling_rt,
                "variance_rt": reduced.variance_rt, "digest": reduced.digest,
            },
            "verdict": asdict(verdict),
            "updated_params": asdict(step_result.updated_params),
            "active_state_unchanged": {
                "active_version": after.active_version,
                "lock_rev": after.lock_rev,
                "params_step_index": after.params.step_index,
                "committed_shard_count": after.committed_shard_count,
            },
        }

    def release_trial_calibration(
        self, trial_id: str, expected_lock_rev: int, idempotency_key: str
    ) -> Dict[str, Any]:
        """Promote a recorded trial calibration into the official WAL ledger and live parameters."""
        record = self.release_service.get_trial(trial_id)
        if record.status == TRIAL_RELEASED and record.released_receipt is not None:
            return {
                "mode": "trial-release",
                "trial_id": trial_id,
                "deduplicated": True,
                "receipt": record.released_receipt,
                "updated_params": asdict(self.wal_service.get_state().params),
            }

        receipt: CommitReceipt = self.wal_service.commit_calibration_step(
            record.shard_id,
            record.reduced,
            record.updated_params,
            record.verdict,
            expected_lock_rev,
            idempotency_key,
        )
        # Promote the trial's canonical shard into the live reducer registry and bind live params.
        self.reducer_service.register_shard(record.contribution)
        state = self.wal_service.get_state()
        self.guard_service.update_schedule(state.schedule)
        self.accum_service.set_active_params(state.params)
        self.release_service.mark_trial_released(trial_id, asdict(receipt))
        return {
            "mode": "trial-release",
            "trial_id": trial_id,
            "deduplicated": bool(receipt.deduplicated),
            "receipt": asdict(receipt),
            "updated_params": asdict(state.params),
            "ledger_summary": self.ledger_summary(),
        }

    def run_verification_sla_probe(
        self, item_count: int = 400, seed: int = 9610, cutoff_ts: int = 1_700_000_900
    ) -> Dict[str, Any]:
        """Generate N deterministic records and run the bounded verification SLA probe."""
        state = self.wal_service.get_state()
        readings = self.probe_service.generate_synthetic_readings(
            item_count, seed=seed, tariff_version=state.active_version, cutoff_ts=cutoff_ts,
            include_offline=True,
        )
        report = self.release_service.run_sla_probe(
            readings, schedule=state.schedule, cutoff_ts=cutoff_ts
        )
        return asdict(report)

    # ------------------------------------------------- compatibility aliases
    def get_ledger(self, tariff_version: int | None = None, status: str | None = None) -> Dict[str, Any]:
        """Alias for :meth:`ledger_view`."""
        return self.ledger_view(tariff_version=tariff_version, status=status)

    def verify_tariff(
        self, schedule: TariffSchedule, cutoff_ts: int, readings: Iterable[MeterReading] | None = None, **kwargs: Any
    ) -> Dict[str, Any]:
        """Alias for :meth:`verify_tariff_publication`."""
        return self.verify_tariff_publication(schedule, cutoff_ts, readings=readings, **kwargs)

    def create_verification(
        self, schedule: TariffSchedule, cutoff_ts: int, readings: Iterable[MeterReading] | None = None, **kwargs: Any
    ) -> Dict[str, Any]:
        """Alias for :meth:`verify_tariff_publication`."""
        return self.verify_tariff_publication(schedule, cutoff_ts, readings=readings, **kwargs)

    def approve_tariff(
        self,
        schedule: TariffSchedule,
        verification_id: str,
        expected_lock_rev: int,
        idempotency_key: str,
        now: float | None = None,
    ) -> Dict[str, Any]:
        """Alias for :meth:`release_tariff`."""
        return self.release_tariff(schedule, verification_id, expected_lock_rev, idempotency_key, now=now)

    def publish_verified_tariff(
        self,
        schedule: TariffSchedule,
        verification_id: str,
        expected_lock_rev: int,
        idempotency_key: str,
        now: float | None = None,
    ) -> Dict[str, Any]:
        """Alias for :meth:`release_tariff`."""
        return self.release_tariff(schedule, verification_id, expected_lock_rev, idempotency_key, now=now)

    def dry_run_calibrate_batch(
        self,
        readings: Iterable[MeterReading],
        cutoff_ts: int,
        shard_id: str,
        zone_key: str,
        idempotency_key: str,
    ) -> Dict[str, Any]:
        """Alias for :meth:`trial_calibrate_batch`."""
        return self.trial_calibrate_batch(readings, cutoff_ts, shard_id, zone_key, idempotency_key)

    def release_trial(
        self, trial_id: str, expected_lock_rev: int, idempotency_key: str
    ) -> Dict[str, Any]:
        """Alias for :meth:`release_trial_calibration`."""
        return self.release_trial_calibration(trial_id, expected_lock_rev, idempotency_key)
