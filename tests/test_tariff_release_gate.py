"""Acceptance tests for M8 tariff publication verification / release gate / trial ledger.

These tests encode the task's acceptance criteria:
* posted cold tons remain visible in the cross-version ledger after a tariff switch;
* shuffled, split reports yield the same release conclusion as the whole batch;
* trial calibrations are booked but never mutate live parameters/ledger until released;
* verifications are fenced by WAL revision, rollback, TTL, and batch fingerprint;
* a 400-record verification stays within 120 ms and 3 MiB.
"""

from __future__ import annotations

import json
import random
import unittest

from icestorage_chiller_inv.chill_order_probe import ChillOrderProbeService
from icestorage_chiller_inv.chiller_meter_feed import MeterReading
from icestorage_chiller_inv.cli import run_release_replay, run_verify_bench
from icestorage_chiller_inv.coordinator import ChillerCalibrationCoordinator
from icestorage_chiller_inv.http_api import ChillerHttpRouter
from icestorage_chiller_inv.tariff_drift_guard import TariffSchedule
from icestorage_chiller_inv.tariff_release import (
    VALID_BATCH_SUPERSEDED,
    VALID_CONSUMED,
    VALID_EXPIRED,
    VALID_LOCK_STALE,
    VALID_ROLLED_BACK,
    VERIFICATION_MEMORY_LIMIT_BYTES,
    VERIFICATION_TIME_LIMIT_MS,
    StaleVerificationError,
    TariffReleaseService,
    VerificationRejectedError,
)
import icestorage_chiller_inv.tariff_verification as alias_verification
import icestorage_chiller_inv.tariff_publication as alias_publication
import icestorage_chiller_inv.tariff_publish_gate as alias_gate
import icestorage_chiller_inv.tariff_release_verifier as alias_verifier


CUTOFF = 1_700_000_900
V2_SCHEDULE = TariffSchedule(
    version=2, peak_rate_cny=1.48, flat_rate_cny=0.81, valley_rate_cny=0.28, ice_melt_priority=0.74
)


def _readings(seed: int, count: int, version: int = 1) -> list[MeterReading]:
    return ChillOrderProbeService().generate_synthetic_readings(
        count, seed=seed, tariff_version=version, cutoff_ts=CUTOFF, include_offline=True
    )


class TestCrossVersionLedgerVisibility(unittest.TestCase):
    def setUp(self) -> None:
        self.coord = ChillerCalibrationCoordinator(db_path=":memory:")

    def tearDown(self) -> None:
        self.coord.close()

    def test_posted_cold_tons_remain_visible_after_tariff_switch(self) -> None:
        readings = _readings(11, 24, version=1)
        cal = self.coord.calibrate_batch(readings, CUTOFF, "shard-v1", "zone-main", 1, "ledger-k1")
        posted_rt = cal["reduced"]["total_cooling_rt"]
        self.assertGreater(posted_rt, 0.0)

        # The active-version-only counter sees nothing once v2 is active...
        pub = self.coord.publish_tariff(V2_SCHEDULE, cal["receipt"]["new_lock_rev"], "ledger-pub-v2")
        self.assertEqual(pub.active_version, 2)
        self.assertEqual(self.coord.current_state().committed_shard_count, 0)

        # ...but the cross-version ledger still shows the v1 posted cold tons.
        view = self.coord.ledger_view()
        versions = {v["tariff_version"]: v for v in view["summary"]["versions"]}
        self.assertIn(1, versions)
        self.assertEqual(versions[1]["committed_shards"], 1)
        self.assertAlmostEqual(versions[1]["committed_cooling_rt"], posted_rt, places=6)
        self.assertEqual(view["summary"]["total_committed_shards"], 1)
        self.assertAlmostEqual(view["summary"]["total_committed_cooling_rt"], posted_rt, places=6)
        v1_entries = [e for e in view["entries"] if e["tariff_version"] == 1]
        self.assertEqual(len(v1_entries), 1)
        self.assertEqual(v1_entries[0]["shard_id"], "shard-v1")
        self.assertEqual(v1_entries[0]["status"], "COMMITTED")

        filtered = self.coord.ledger_view(tariff_version=1, status="COMMITTED")
        self.assertEqual(len(filtered["entries"]), 1)
        self.assertEqual(self.coord.ledger_view(status="RETRACTED")["entries"], [])

    def test_retraction_and_rollback_totals_in_ledger_summary(self) -> None:
        r1 = _readings(12, 12, version=1)
        c1 = self.coord.calibrate_batch(r1, CUTOFF, "s1", "zone-a", 1, "k1")
        rev = c1["receipt"]["new_lock_rev"]
        self.coord.retract_shard("s1", 1, rev, "ret-k1", zone_key="zone-a")
        summary = self.coord.ledger_summary()
        self.assertEqual(summary["total_committed_shards"], 0)
        self.assertEqual(summary["total_retracted_shards"], 1)
        self.assertGreater(summary["total_retracted_cooling_rt"], 0.0)


class TestVerificationOrderAndSplitParity(unittest.TestCase):
    def setUp(self) -> None:
        self.service = TariffReleaseService()
        self.readings = _readings(21, 40, version=1)

    def test_shuffled_inputs_produce_identical_digest_and_conclusion(self) -> None:
        base = self.service.verify_batch(
            self.readings, schedule=TariffSchedule(version=1), cutoff_ts=CUTOFF,
            batch_id="perm", now=1000.0, ttl_seconds=600, idempotency_key="v-base",
        )
        shuffled = list(self.readings)
        random.Random(99).shuffle(shuffled)
        other = self.service.verify_batch(
            shuffled, schedule=TariffSchedule(version=1), cutoff_ts=CUTOFF,
            batch_id="perm2", now=1000.0, ttl_seconds=600, idempotency_key="v-shuf",
        )
        self.assertEqual(base.batch_digest, other.batch_digest)
        self.assertEqual(base.zone_digest, other.zone_digest)
        self.assertEqual(base.conclusion, other.conclusion)
        self.assertTrue(base.release_allowed)

    def test_split_reports_conclusion_equals_whole_batch(self) -> None:
        order = list(range(len(self.readings)))
        random.Random(7).shuffle(order)
        chunks = [order[i::4] for i in range(4)]
        reports = [
            {"report_id": f"r{i}", "sequence": i, "readings": [self.readings[j] for j in chunk]}
            for i, chunk in enumerate(chunks)
        ]
        report = self.service.verify_split_reports(
            reports, schedule=TariffSchedule(version=1), cutoff_ts=CUTOFF,
            batch_id="split", now=2000.0, ttl_seconds=600,
        )
        self.assertTrue(report.consistent, msg=report.mismatches)
        self.assertTrue(report.full.release_allowed)
        self.assertEqual(report.combined_release_allowed, report.full_release_allowed)
        self.assertTrue(report.digest_matches)
        self.assertLessEqual(report.max_rt_delta, 1e-9)
        self.assertEqual(len(report.parts), 4)
        for part in report.parts:
            self.assertEqual(part.conclusion, report.full.conclusion)
            self.assertTrue(part.release_allowed)

        # The union verification embedded in verify_reports carries the parity check result.
        union = self.service.verify_reports(
            reports, schedule=TariffSchedule(version=1), cutoff_ts=CUTOFF, batch_id="split-union"
        )
        self.assertTrue(union.split_consistent)
        self.assertEqual(union.split_max_rt_delta, 0.0)

    def test_report_accumulation_and_fingerprint_matches_full_verify(self) -> None:
        svc = self.service
        svc.submit_report("acc-batch", "a", self.readings[:20], cutoff_ts=CUTOFF, sequence=0)
        sub2 = svc.submit_report("acc-batch", "b", self.readings[20:], cutoff_ts=CUTOFF, sequence=1)
        self.assertTrue(sub2.accepted)
        # Re-sending the same report is idempotent.
        dup = svc.submit_report("acc-batch", "a", self.readings[:20], cutoff_ts=CUTOFF, sequence=0)
        self.assertFalse(dup.accepted)
        self.assertEqual(dup.report_count, 2)
        self.assertEqual(dup.accumulated_records, len(self.readings))

        accumulated = svc.verify_accumulated_batch(
            "acc-batch", schedule=TariffSchedule(version=1), cutoff_ts=CUTOFF, now=3000.0
        )
        full = svc.verify_batch(
            self.readings, schedule=TariffSchedule(version=1), cutoff_ts=CUTOFF, batch_id="full-ref", now=3000.0
        )
        self.assertEqual(accumulated.batch_digest, full.batch_digest)
        self.assertEqual(accumulated.conclusion, full.conclusion)

    def test_wrong_tariff_version_is_rejected(self) -> None:
        stale = [MeterReading("P1", "F01", "CH-1", CUTOFF, 0, 1, "PEAK", 400.0, 80.0)]
        record = self.service.verify_batch(
            stale, schedule=V2_SCHEDULE, cutoff_ts=CUTOFF, batch_id="bad-ver", now=1.0
        )
        self.assertEqual(record.conclusion, "REJECT")
        self.assertFalse(record.release_allowed)
        self.assertTrue(any("tariff_version_fence" in reason for reason in record.reasons))

    def test_verification_idempotency_key_returns_same_record(self) -> None:
        kwargs = dict(schedule=TariffSchedule(version=1), cutoff_ts=CUTOFF, batch_id="idem")
        r1 = self.service.verify_batch(self.readings[:10], idempotency_key="same-key", now=1.0, **kwargs)
        r2 = self.service.verify_batch(self.readings[:10], idempotency_key="same-key", now=999.0, **kwargs)
        self.assertFalse(r1.deduplicated)
        self.assertTrue(r2.deduplicated)
        self.assertEqual(r1.verification_id, r2.verification_id)
        self.assertEqual(r1.created_at, r2.created_at)


class TestVerificationValidityAndReleaseGate(unittest.TestCase):
    def setUp(self) -> None:
        self.coord = ChillerCalibrationCoordinator(db_path=":memory:")
        self.cut = CUTOFF

    def tearDown(self) -> None:
        self.coord.close()

    def _verify_v2(self, seed: int = 31, now: float = 1000.0, ttl: float = 600.0, key: str = "v2") -> dict:
        readings = _readings(seed, 24, version=2)
        return self.coord.verify_tariff_publication(
            V2_SCHEDULE, self.cut, readings=readings, batch_id=f"batch-{key}",
            now=now, ttl_seconds=ttl, idempotency_key=key,
        )

    def test_ttl_expiry_adjudication(self) -> None:
        rec = self._verify_v2(now=1000.0, ttl=120.0, key="ttl")
        usable = self.coord.assess_verification(rec["verification_id"], now=1119.0)
        self.assertTrue(usable["validity"]["usable"])
        expired = self.coord.assess_verification(rec["verification_id"], now=1121.0)
        self.assertEqual(expired["validity"]["state"], VALID_EXPIRED)
        self.assertFalse(expired["validity"]["usable"])

    def test_concurrent_calibration_makes_verification_stale_and_blocks_release(self) -> None:
        rec = self._verify_v2(key="conc")
        self.assertEqual(rec["base_lock_rev"], 1)
        # A daily calibration commits against revision 1 and advances the lock.
        cal = self.coord.calibrate_batch(_readings(32, 12, version=1), self.cut, "daily-conc", "zone-main", 1, "conc-cal")
        self.assertEqual(cal["receipt"]["new_lock_rev"], 2)

        assessment = self.coord.assess_verification(rec["verification_id"], now=2000.0)
        self.assertEqual(assessment["validity"]["state"], VALID_LOCK_STALE)
        with self.assertRaises(StaleVerificationError):
            self.coord.release_tariff(V2_SCHEDULE, rec["verification_id"], 2, "blocked-release", now=2001.0)

    def test_rollback_invalidates_verification(self) -> None:
        rec = self._verify_v2(key="rb")
        cal = self.coord.calibrate_batch(_readings(33, 10, version=1), self.cut, "rb-cal", "zone-main", 1, "rb-cal-key")
        rev = cal["receipt"]["new_lock_rev"]
        self.coord.rollback_tariff(1, rev, "rb-key")
        assessment = self.coord.assess_verification(rec["verification_id"], now=3000.0)
        self.assertEqual(assessment["validity"]["state"], VALID_ROLLED_BACK)
        with self.assertRaises(StaleVerificationError):
            self.coord.release_tariff(V2_SCHEDULE, rec["verification_id"], rev + 1, "rb-release", now=3001.0)

    def test_new_meters_supersede_old_conclusion(self) -> None:
        svc = self.coord.release_service
        # Disjoint slices of one logical batch (distinct canonical keys / seq ranges).
        arrival_all = _readings(34, 24, version=1)
        part_a = arrival_all[:12]
        part_b = arrival_all[12:]
        svc.submit_report("arrival", "a", part_a, cutoff_ts=self.cut, sequence=0)
        old = self.coord.verify_tariff_publication(
            TariffSchedule(version=1), self.cut,
            reports=[{"report_id": "a", "sequence": 0, "readings": part_a}],
            batch_id="arrival", now=4000.0, ttl_seconds=9999.0,
        )
        svc.submit_report("arrival", "b", part_b, cutoff_ts=self.cut, sequence=1)
        state = self.coord.assess_verification(old["verification_id"], now=4001.0)
        self.assertEqual(state["validity"]["state"], VALID_BATCH_SUPERSEDED)

        fresh = self.coord.verify_tariff_publication(
            TariffSchedule(version=1), self.cut,
            reports=[
                {"report_id": "a", "sequence": 0, "readings": part_a},
                {"report_id": "b", "sequence": 1, "readings": part_b},
            ],
            batch_id="arrival", now=4002.0, ttl_seconds=9999.0,
        )
        recheck = self.coord.assess_verification(fresh["verification_id"], now=4003.0)
        self.assertTrue(recheck["validity"]["usable"])
        self.assertEqual(recheck["validity"]["state"], "USABLE")

    def test_gated_release_activates_version_and_consumes_verification(self) -> None:
        # Post a v1 calibration first so the ledger history exists across the switch.
        cal = self.coord.calibrate_batch(_readings(36, 16, version=1), self.cut, "hist-v1", "zone-main", 1, "hist-k")
        rev = cal["receipt"]["new_lock_rev"]
        rec = self._verify_v2(seed=37, now=5000.0, ttl=600.0, key="gated")
        self.assertEqual(rec["base_lock_rev"], rev)
        released = self.coord.release_tariff(V2_SCHEDULE, rec["verification_id"], rev, "gated-pub", now=5001.0)
        self.assertEqual(released["active_version"], 2)
        self.assertEqual(released["lock_rev"], rev + 1)
        self.assertTrue(released["published_with_verification"])
        state = self.coord.current_state()
        self.assertEqual(state.active_version, 2)
        self.assertEqual(self.coord.guard_service.active_schedule.version, 2)
        self.assertEqual(self.coord.accum_service.get_active_params().tariff_version, 2)

        # The same verification cannot authorize a second publication.
        consumed = self.coord.assess_verification(rec["verification_id"], now=5002.0)
        self.assertEqual(consumed["validity"]["state"], VALID_CONSUMED)
        with self.assertRaises(StaleVerificationError):
            self.coord.release_tariff(V2_SCHEDULE, rec["verification_id"], released["lock_rev"], "reuse", now=5002.0)

        # The v1 cold tons are still visible in the ledger after the gated switch.
        ledger = self.coord.ledger_summary()
        self.assertIn(1, {v["tariff_version"] for v in ledger["versions"]})
        self.assertGreater(ledger["total_committed_cooling_rt"], 0.0)

    def test_rejected_verification_cannot_release(self) -> None:
        bad = [MeterReading("P1", "F01", "CH-1", self.cut, 0, 1, "PEAK", 100.0, 20.0)]
        rec = self.coord.verify_tariff_publication(
            TariffSchedule(version=9), self.cut, readings=bad, batch_id="reject", now=6000.0
        )
        self.assertEqual(rec["conclusion"], "REJECT")
        with self.assertRaises(VerificationRejectedError):
            self.coord.release_tariff(
                TariffSchedule(version=9), rec["verification_id"], 1, "reject-release", now=6001.0
            )

    def test_unknown_verification_raises_not_found(self) -> None:
        from icestorage_chiller_inv.tariff_release import VerificationNotFoundError

        with self.assertRaises(VerificationNotFoundError):
            self.coord.release_tariff(V2_SCHEDULE, "does-not-exist", 1, "k")


class TestTrialLedger(unittest.TestCase):
    def setUp(self) -> None:
        self.coord = ChillerCalibrationCoordinator(db_path=":memory:")
        self.readings = _readings(41, 18, version=1)

    def tearDown(self) -> None:
        self.coord.close()

    def test_trial_books_but_does_not_mutate_live_state(self) -> None:
        before = self.coord.current_state()
        trial = self.coord.trial_calibrate_batch(
            self.readings, CUTOFF, "trial-shard", "zone-main", "trial-key-1"
        )
        after = self.coord.current_state()
        self.assertEqual(trial["mode"], "trial")
        self.assertEqual(trial["trial_status"], "TRIAL_RECORDED")
        self.assertFalse(trial["deduplicated"])
        self.assertEqual(after.lock_rev, before.lock_rev)
        self.assertEqual(after.active_version, before.active_version)
        self.assertEqual(after.params.step_index, 0)
        self.assertEqual(after.committed_shard_count, 0)
        self.assertEqual(self.coord.accum_service.get_active_params().step_index, 0)
        # The trial result itself carries the would-be advanced step and positive tonnage.
        self.assertEqual(trial["updated_params"]["step_index"], 1)
        self.assertGreater(trial["reduced"]["total_cooling_rt"], 0.0)

        # Duplicate trial idempotency key returns the same booking without re-booking.
        dup = self.coord.trial_calibrate_batch(
            self.readings, CUTOFF, "trial-shard", "zone-main", "trial-key-1"
        )
        self.assertTrue(dup["deduplicated"])
        self.assertEqual(dup["trial_id"], trial["trial_id"])

    def test_release_trial_promotes_to_official_ledger_and_params(self) -> None:
        trial = self.coord.trial_calibrate_batch(
            self.readings, CUTOFF, "trial-shard-2", "zone-main", "trial-key-2"
        )
        receipt = self.coord.release_trial_calibration(trial["trial_id"], 1, "trial-release-key")
        self.assertEqual(receipt["receipt"]["new_lock_rev"], 2)
        state = self.coord.current_state()
        self.assertEqual(state.lock_rev, 2)
        self.assertEqual(state.params.step_index, 1)
        self.assertEqual(state.committed_shard_count, 1)
        ledger = self.coord.ledger_view()
        self.assertEqual(ledger["summary"]["total_committed_shards"], 1)
        self.assertEqual(ledger["entries"][0]["shard_id"], "trial-shard-2")
        # Live reducer registry can still serve the shard for retraction parity.
        ret = self.coord.retract_shard("trial-shard-2", 1, 2, "trial-retract-key", zone_key="zone-main")
        self.assertEqual(ret["updated_total_cooling_rt"], 0.0)

        # Replaying the release idempotency key is deduplicated.
        again = self.coord.release_trial_calibration(trial["trial_id"], 2, "trial-release-key")
        self.assertTrue(again["deduplicated"])

    def test_trial_records_persisted_to_wal_tables(self) -> None:
        trial = self.coord.trial_calibrate_batch(
            self.readings, CUTOFF, "trial-shard-3", "zone-main", "trial-key-3"
        )
        self.coord.verify_tariff_publication(
            TariffSchedule(version=1), CUTOFF, readings=self.readings[:8],
            batch_id="persist-v", idempotency_key="persist-v-key",
        )
        trials = self.coord.wal_service.list_trial_records()
        verifications = self.coord.wal_service.list_verification_records()
        self.assertTrue(any(t["trial_id"] == trial["trial_id"] for t in trials))
        self.assertGreaterEqual(len(verifications), 1)


class TestVerificationSLA(unittest.TestCase):
    def test_400_records_within_120ms_and_3mib(self) -> None:
        readings = _readings(51, 400, version=1)
        service = TariffReleaseService()
        report = service.run_sla_probe(readings, schedule=TariffSchedule(version=1), cutoff_ts=CUTOFF)
        self.assertEqual(report.item_count, 400)
        self.assertLessEqual(report.time_limit_ms, VERIFICATION_TIME_LIMIT_MS)
        self.assertEqual(report.memory_limit_bytes, VERIFICATION_MEMORY_LIMIT_BYTES)
        self.assertLessEqual(report.elapsed_ms, VERIFICATION_TIME_LIMIT_MS)
        self.assertLessEqual(report.peak_bytes, VERIFICATION_MEMORY_LIMIT_BYTES)
        self.assertTrue(report.within_time_limit)
        self.assertTrue(report.within_memory_limit)
        self.assertEqual(report.conclusion, "PASS")
        self.assertTrue(report.passed)

    def test_cli_verify_bench_reports_passing_sla(self) -> None:
        out = run_verify_bench(400)
        self.assertEqual(out["items"], 400)
        self.assertTrue(out["sla"]["passed"], msg=out["sla"])
        self.assertLessEqual(out["sla"]["elapsed_ms"], 120.0)
        self.assertLessEqual(out["sla"]["peak_bytes"], 3 * 1024 * 1024)


class TestHttpRouterAndCliReplay(unittest.TestCase):
    def test_http_new_endpoints_full_flow(self) -> None:
        coord = ChillerCalibrationCoordinator(db_path=":memory:")
        router = ChillerHttpRouter(coord)
        try:
            def call(method: str, path: str, obj=None):
                body = json.dumps(obj).encode("utf-8") if obj is not None else b""
                return router.dispatch(method, path, body)

            code, routes = call("GET", "/routes")
            self.assertEqual(code, 200)
            paths = {item["path"] for item in routes["routes"]}
            for expected in (
                "/api/v1/ledger", "/api/v1/batches/trial-calibrate", "/api/v1/trials/release",
                "/api/v1/tariff/verify", "/api/v1/tariff/verify/split", "/api/v1/tariff/release",
                "/api/v1/tariff/reports", "/api/v1/tariff/verify-accumulated",
                "/api/v1/tariff/verifications", "/api/v1/probe/verify-bench",
            ):
                self.assertIn(expected, paths)

            code, ledger = call("GET", "/api/v1/ledger")
            self.assertEqual(code, 200)
            self.assertEqual(ledger["summary"]["total_committed_shards"], 0)

            readings = _readings(61, 16, version=1)
            payload_readings = [
                {
                    "plant_id": m.plant_id, "floor_code": m.floor_code, "unit_id": m.unit_id,
                    "interval_ts": m.interval_ts, "seq_no": m.seq_no, "tariff_version": m.tariff_version,
                    "tou_period": m.tou_period, "cooling_rt": m.cooling_rt, "chiller_kw": m.chiller_kw,
                    "ice_melt_ratio": m.ice_melt_ratio, "is_offline": m.is_offline,
                }
                for m in readings
            ]
            code, trial = call("POST", "/api/v1/batches/trial-calibrate", {
                "readings": payload_readings, "cutoff_ts": CUTOFF, "shard_id": "http-trial",
                "idempotency_key": "http-trial-k",
            })
            self.assertEqual(code, 200, msg=trial)
            self.assertEqual(trial["mode"], "trial")
            code, state = call("GET", "/api/v1/state")
            self.assertEqual(state["lock_rev"], 1)
            self.assertEqual(state["params"]["step_index"], 0)

            code, released = call("POST", "/api/v1/trials/release", {
                "trial_id": trial["trial_id"], "expected_lock_rev": 1, "idempotency_key": "http-trial-rel",
            })
            self.assertEqual(code, 200, msg=released)
            self.assertEqual(released["receipt"]["new_lock_rev"], 2)

            code, ledger = call("GET", "/api/v1/ledger?tariff_version=1")
            self.assertEqual(code, 200)
            self.assertEqual(ledger["summary"]["total_committed_shards"], 1)

            v2_readings = _readings(62, 12, version=2)
            v2_dicts = [
                {
                    "plant_id": m.plant_id, "floor_code": m.floor_code, "unit_id": m.unit_id,
                    "interval_ts": m.interval_ts, "seq_no": m.seq_no, "tariff_version": 2,
                    "tou_period": m.tou_period, "cooling_rt": m.cooling_rt, "chiller_kw": m.chiller_kw,
                    "ice_melt_ratio": m.ice_melt_ratio, "is_offline": m.is_offline,
                }
                for m in v2_readings
            ]
            code, verified = call("POST", "/api/v1/tariff/verify", {
                "schedule": {"version": 2, "peak_rate_cny": 1.48}, "cutoff_ts": CUTOFF,
                "readings": v2_dicts, "batch_id": "http-v2", "now": 9000.0, "ttl_seconds": 600,
            })
            self.assertEqual(code, 200, msg=verified)
            self.assertTrue(verified["release_allowed"])
            cur_rev = call("GET", "/api/v1/state")[1]["lock_rev"]
            code, release = call("POST", "/api/v1/tariff/release", {
                "schedule": {"version": 2, "peak_rate_cny": 1.48},
                "verification_id": verified["verification_id"],
                "expected_lock_rev": cur_rev, "idempotency_key": "http-gated-v2", "now": 9001.0,
            })
            self.assertEqual(code, 200, msg=release)
            self.assertEqual(release["active_version"], 2)

            # Stale reuse maps to 409.
            code, conflict = call("POST", "/api/v1/tariff/release", {
                "schedule": {"version": 2, "peak_rate_cny": 1.48},
                "verification_id": verified["verification_id"],
                "expected_lock_rev": release["lock_rev"], "idempotency_key": "http-reuse",
            })
            self.assertEqual(code, 409)
            self.assertEqual(conflict["error"], "StaleVerificationError")

            # Unknown verification maps to 404.
            code, missing = call("POST", "/api/v1/tariff/release", {
                "schedule": {"version": 2}, "verification_id": "nope",
                "expected_lock_rev": release["lock_rev"], "idempotency_key": "http-missing",
            })
            self.assertEqual(code, 404)
            self.assertEqual(missing["error"], "VerificationNotFoundError")

            code, bench = call("GET", "/api/v1/probe/verify-bench?items=40")
            self.assertEqual(code, 200)
            self.assertTrue(bench["passed"])
        finally:
            coord.close()

    def test_http_separate_split_reports_accumulate_to_whole_batch_conclusion(self) -> None:
        coord = ChillerCalibrationCoordinator(db_path=":memory:")
        router = ChillerHttpRouter(coord)
        try:
            def call(method: str, path: str, obj=None):
                body = json.dumps(obj).encode("utf-8") if obj is not None else b""
                return router.dispatch(method, path, body)

            batch = _readings(63, 24, version=1)
            parts = [batch[:8], batch[8:16], batch[16:]]
            digests = []
            for i, part in enumerate(parts):
                payload = {
                    "batch_id": "http-split-batch", "report_id": f"part-{i}", "sequence": i,
                    "cutoff_ts": CUTOFF,
                    "readings": [
                        {
                            "plant_id": m.plant_id, "floor_code": m.floor_code, "unit_id": m.unit_id,
                            "interval_ts": m.interval_ts, "seq_no": m.seq_no, "tariff_version": 1,
                            "tou_period": m.tou_period, "cooling_rt": m.cooling_rt, "chiller_kw": m.chiller_kw,
                            "ice_melt_ratio": m.ice_melt_ratio, "is_offline": m.is_offline,
                        }
                        for m in part
                    ],
                }
                code, sub = call("POST", "/api/v1/tariff/reports", payload)
                self.assertEqual(code, 200, msg=sub)
                self.assertEqual(sub["report_count"], i + 1)
                digests.append(sub["batch_digest"])

            code, accumulated = call("POST", "/api/v1/tariff/verify-accumulated", {
                "schedule": {"version": 1}, "cutoff_ts": CUTOFF, "batch_id": "http-split-batch",
                "now": 10000.0, "ttl_seconds": 600,
            })
            self.assertEqual(code, 200, msg=accumulated)
            self.assertTrue(accumulated["release_allowed"])
            self.assertEqual(accumulated["record_count"], len(batch))

            # One-shot full-batch verification of the same records reaches the same digest/conclusion.
            code, full = call("POST", "/api/v1/tariff/verify", {
                "schedule": {"version": 1}, "cutoff_ts": CUTOFF, "batch_id": "http-full-ref",
                "readings": [
                    {
                        "plant_id": m.plant_id, "floor_code": m.floor_code, "unit_id": m.unit_id,
                        "interval_ts": m.interval_ts, "seq_no": m.seq_no, "tariff_version": 1,
                        "tou_period": m.tou_period, "cooling_rt": m.cooling_rt, "chiller_kw": m.chiller_kw,
                        "ice_melt_ratio": m.ice_melt_ratio, "is_offline": m.is_offline,
                    }
                    for m in batch
                ],
            })
            self.assertEqual(code, 200)
            self.assertEqual(accumulated["batch_digest"], full["batch_digest"])
            self.assertEqual(accumulated["conclusion"], full["conclusion"])
        finally:
            coord.close()

    def test_cli_release_replay_all_guards_pass(self) -> None:
        out = run_release_replay()
        self.assertTrue(out["all_release_guards_verified"], msg=json.dumps(out["guards"], indent=2))
        self.assertEqual(out["stale_validity_state"], VALID_LOCK_STALE)
        self.assertEqual(out["expired_validity_state"], VALID_EXPIRED)
        self.assertEqual(out["superseded_validity_state"], VALID_BATCH_SUPERSEDED)
        self.assertEqual(out["rolled_back_validity_state"], VALID_ROLLED_BACK)
        self.assertTrue(out["verify_bench_400"]["passed"])


class TestCompatibilityAliases(unittest.TestCase):
    def test_alias_packages_resolve_to_same_objects(self) -> None:
        from icestorage_chiller_inv.tariff_release.contracts import VerificationRecord as CanonicalRecord
        from icestorage_chiller_inv.tariff_release.service import TariffReleaseService as CanonicalService

        self.assertIs(alias_verification.TariffReleaseService, CanonicalService)
        self.assertIs(alias_publication.TariffReleaseService, CanonicalService)
        self.assertIs(alias_gate.VerificationRecord, CanonicalRecord)
        self.assertIs(alias_verifier.StaleVerificationError, StaleVerificationError)

        import icestorage_chiller_inv.tariff_verification.contracts as av_contracts
        import icestorage_chiller_inv.tariff_publication.service as ap_service
        from icestorage_chiller_inv.tariff_release import contracts as canonical_contracts
        from icestorage_chiller_inv.tariff_release import service as canonical_service

        self.assertIs(av_contracts.VerificationRecord, canonical_contracts.VerificationRecord)
        self.assertIs(ap_service.TariffReleaseService, canonical_service.TariffReleaseService)


if __name__ == "__main__":
    unittest.main()
