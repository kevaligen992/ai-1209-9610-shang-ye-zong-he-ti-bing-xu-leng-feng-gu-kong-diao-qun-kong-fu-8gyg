"""Command-line entry point for demo, O(N) bench, fault replay, and HTTP server."""

from __future__ import annotations

import argparse
from dataclasses import asdict
import json
import os
from pathlib import Path
import tempfile
from typing import Any, Dict, Sequence

from icestorage_chiller_inv.bms_snapshot_wal import OptimisticLockError
from icestorage_chiller_inv.chill_order_probe import ChillOrderProbeService
from icestorage_chiller_inv.chiller_meter_feed import FeedPolicy, MeterReading
from icestorage_chiller_inv.coordinator import ChillerCalibrationCoordinator
from icestorage_chiller_inv.http_api import create_http_server
from icestorage_chiller_inv.tariff_drift_guard import StaleTariffFenceError, TariffSchedule
from icestorage_chiller_inv.tariff_release import StaleVerificationError, TariffReleaseService


def run_demo() -> Dict[str, Any]:
    """Execute end-to-end calibration, parity check, shard retraction, and rollback."""
    with tempfile.TemporaryDirectory() as tmpdir:
        coord = ChillerCalibrationCoordinator(db_path=Path(tmpdir) / "demo_wal.sqlite3")
        try:
            cutoff = 1_700_000_900
            probe = coord.run_parity_probe(item_count=36)
            v1_r = coord.probe_service.generate_synthetic_readings(12, seed=101, tariff_version=1, cutoff_ts=cutoff)
            cal_v1 = coord.calibrate_batch(v1_r, cutoff, "shard-v1-east", "zone-east", 1, "demo-v1-east")

            v2_sched = TariffSchedule(version=2, peak_rate_cny=1.48, flat_rate_cny=0.81, valley_rate_cny=0.28, ice_melt_priority=0.74)
            st_v2 = coord.publish_tariff(v2_sched, cal_v1["receipt"]["new_lock_rev"], "demo-pub-v2")
            v2_r = coord.probe_service.generate_synthetic_readings(8, seed=202, tariff_version=2, cutoff_ts=cutoff)
            cal_v2 = coord.calibrate_batch(v2_r, cutoff, "shard-v2-west", "zone-west", st_v2.lock_rev, "demo-v2-west")

            rb = coord.rollback_tariff(1, cal_v2["receipt"]["new_lock_rev"], "demo-rollback-v1")
            st = coord.current_state()
            return {
                "command": "demo",
                "parity_all_equal": probe["parity"]["all_equal"],
                "scale_sweep_passed": probe["scale_sweep"]["all_passed"],
                "v1_commit_step": cal_v1["receipt"]["step_index"],
                "v2_commit_step": cal_v2["receipt"]["step_index"],
                "rollback_to_version": rb["rollback_receipt"]["to_version"],
                "propagated_isolation": rb["propagated_isolation"],
                "final_active_version": st.active_version,
                "final_lock_rev": st.lock_rev,
            }
        finally:
            coord.close()


def run_bench(items: int) -> Dict[str, Any]:
    """Run O(N) streaming memory/latency probe up to `items` meter readings."""
    n = max(12, items)
    sizes = tuple(sorted({max(10, n // 4), max(20, n // 2), n}))
    result = ChillOrderProbeService().run_memory_latency_probe(item_counts=sizes, seed=9610)
    cutoff = 1_700_000_900
    verification_readings = ChillOrderProbeService().generate_synthetic_readings(
        n, seed=9610, tariff_version=1, cutoff_ts=cutoff, include_offline=True
    )
    verification_sla = TariffReleaseService().run_sla_probe(
        verification_readings, schedule=TariffSchedule(version=1), cutoff_ts=cutoff
    )
    return {"command": "bench", "items": n, "probe": asdict(result), "verification_sla": asdict(verification_sla)}


def run_fault_replay() -> Dict[str, Any]:
    """Replay concurrency lock conflicts, idempotency, stale fences, and retractions."""
    with tempfile.TemporaryDirectory() as tmpdir:
        coord = ChillerCalibrationCoordinator(db_path=Path(tmpdir) / "fault_wal.sqlite3")
        try:
            cutoff = 1_700_000_900
            r1 = coord.probe_service.generate_synthetic_readings(20, seed=77, tariff_version=1, cutoff_ts=cutoff, include_future=True)
            first = coord.calibrate_batch(r1, cutoff, "shard-a", "zone-main", 1, "fault-idem-1")
            dup = coord.calibrate_batch(r1, cutoff, "shard-a", "zone-main", 1, "fault-idem-1")

            lock_caught = False
            try:
                coord.calibrate_batch(r1, cutoff, "shard-b", "zone-main", 1, "fault-idem-stale-lock")
            except OptimisticLockError:
                lock_caught = True

            fence_caught = False
            bad_ver = [MeterReading("PLAZA-EAST", "F01", "CH-01", cutoff, 99, 99, "PEAK", 300.0, 65.0)]
            try:
                coord.calibrate_batch(bad_ver, cutoff, "shard-bad-ver", "zone-main", first["receipt"]["new_lock_rev"], "fault-idem-bad-ver")
            except StaleTariffFenceError:
                fence_caught = True

            future_q = len(coord.feed_service.intake_readings(r1, FeedPolicy(cutoff_ts=cutoff)).future_quarantined)
            ret = coord.retract_shard("shard-a", 1, first["receipt"]["new_lock_rev"], "fault-retract-a", "zone-main")
            ok = bool(dup["receipt"]["deduplicated"]) and lock_caught and fence_caught and ret["updated_total_cooling_rt"] == 0.0
            return {
                "command": "fault-replay",
                "idempotent_dedup_ok": bool(dup["receipt"]["deduplicated"]),
                "optimistic_lock_conflict_caught": lock_caught,
                "stale_tariff_fence_caught": fence_caught,
                "future_quarantined_count": future_q,
                "retracted_total_cooling_rt": ret["updated_total_cooling_rt"],
                "all_fault_guards_verified": ok,
            }
        finally:
            coord.close()


def run_verify_bench(items: int = 400, seed: int = 9610) -> Dict[str, Any]:
    """Measure the tariff verification SLA (400 records -> 120 ms / 3 MiB)."""
    n = max(1, int(items))
    cutoff = 1_700_000_900
    readings = ChillOrderProbeService().generate_synthetic_readings(
        n, seed=seed, tariff_version=1, cutoff_ts=cutoff, include_offline=True
    )
    report = TariffReleaseService().run_sla_probe(
        readings, schedule=TariffSchedule(version=1), cutoff_ts=cutoff
    )
    return {"command": "verify-bench", "items": n, "sla": asdict(report)}


def run_release_replay() -> Dict[str, Any]:
    """Replay the tariff publication verification/release workflow and all invalidation guards."""
    import random

    with tempfile.TemporaryDirectory() as tmpdir:
        coord = ChillerCalibrationCoordinator(db_path=Path(tmpdir) / "release_wal.sqlite3")
        try:
            cutoff = 1_700_000_900

            # Daily calibration posts v1 cold tons into the official ledger.
            r_v1 = coord.probe_service.generate_synthetic_readings(24, seed=301, tariff_version=1, cutoff_ts=cutoff)
            cal1 = coord.calibrate_batch(r_v1, cutoff, "daily-v1", "zone-main", 1, "release-daily-v1")
            rev_after_cal1 = int(cal1["receipt"]["new_lock_rev"])
            v1_rt = float(cal1["reduced"]["total_cooling_rt"])

            # A price switch must not hide the already-posted v1 cold tons from the ledger.
            v2_sched = TariffSchedule(
                version=2, peak_rate_cny=1.48, flat_rate_cny=0.81, valley_rate_cny=0.28, ice_melt_priority=0.74
            )
            pub2 = coord.publish_tariff(v2_sched, rev_after_cal1, "release-pub-v2")
            ledger = coord.ledger_view()
            v1_visible = any(
                v["tariff_version"] == 1 and v["committed_cooling_rt"] > 0.0
                for v in ledger["summary"]["versions"]
            )

            # New v3 tariff: same batch arrives shuffled and split into four reports.
            v3_sched = TariffSchedule(
                version=3, peak_rate_cny=1.62, flat_rate_cny=0.86, valley_rate_cny=0.25, ice_melt_priority=0.78
            )
            r_v3 = coord.probe_service.generate_synthetic_readings(36, seed=303, tariff_version=3, cutoff_ts=cutoff)
            order = list(range(len(r_v3)))
            random.Random(303).shuffle(order)
            chunk_size = (len(order) + 3) // 4
            reports = [
                {
                    "report_id": f"tariff3-report-{i}",
                    "sequence": i,
                    "readings": [r_v3[j] for j in order[i * chunk_size : (i + 1) * chunk_size]],
                }
                for i in range(4)
            ]
            split_rep = coord.verify_split_publication(
                reports, v3_sched, cutoff, batch_id="tariff3-batch", now=5000.0,
                ttl_seconds=600.0, idempotency_key="release-verify-split",
            )
            split_ok = (
                split_rep["consistent"]
                and split_rep["full"]["release_allowed"]
                and all(p["release_allowed"] for p in split_rep["parts"])
                and split_rep["max_rt_delta"] <= 1e-9
            )
            ver3_id = split_rep["full"]["verification_id"]

            # Gated publication activates v3 only with the usable PASS verification.
            rel3 = coord.release_tariff(
                v3_sched, ver3_id, pub2.lock_rev, "release-gated-v3", now=5001.0
            )
            gated_ok = rel3["active_version"] == 3 and rel3["lock_rev"] == pub2.lock_rev + 1

            # Trial calibration is booked but leaves live parameters/ledger/revision untouched.
            r_trial = coord.probe_service.generate_synthetic_readings(12, seed=304, tariff_version=3, cutoff_ts=cutoff)
            before_trial = coord.current_state()
            trial = coord.trial_calibrate_batch(
                r_trial, cutoff, "trial-daily-3", "zone-main", "release-trial-key"
            )
            after_trial = coord.current_state()
            trial_isolated = (
                after_trial.lock_rev == before_trial.lock_rev
                and after_trial.params.step_index == before_trial.params.step_index
                and after_trial.committed_shard_count == before_trial.committed_shard_count
            )
            trial_rel = coord.release_trial_calibration(trial["trial_id"], after_trial.lock_rev, "release-trial-rel-key")
            trial_released_ok = trial_rel["receipt"]["new_lock_rev"] == after_trial.lock_rev + 1

            # Concurrent daily calibration advances the revision; the old v4 verification is stale.
            v4_sched = TariffSchedule(version=4, peak_rate_cny=1.70, flat_rate_cny=0.88, valley_rate_cny=0.24)
            r_v4 = coord.probe_service.generate_synthetic_readings(16, seed=305, tariff_version=4, cutoff_ts=cutoff)
            v4_ver = coord.verify_tariff_publication(
                v4_sched, cutoff, readings=r_v4, batch_id="tariff4-stale", now=6000.0, ttl_seconds=9999.0
            )
            conc_readings = coord.probe_service.generate_synthetic_readings(12, seed=306, tariff_version=3, cutoff_ts=cutoff)
            conc = coord.calibrate_batch(
                conc_readings, cutoff, "conc-daily-3", "zone-main",
                trial_rel["receipt"]["new_lock_rev"], "release-conc-cal",
            )
            conc_rev = int(conc["receipt"]["new_lock_rev"])
            stale_blocked = False
            try:
                coord.release_tariff(v4_sched, v4_ver["verification_id"], conc_rev, "release-v4-stale", now=6001.0)
            except StaleVerificationError:
                stale_blocked = True
            stale_state = coord.assess_verification(v4_ver["verification_id"], now=6001.0)["validity"]["state"]

            # The publication time limit expires a second verification bound at the current rev.
            v4_ttl = coord.verify_tariff_publication(
                v4_sched, cutoff, readings=r_v4, batch_id="tariff4-ttl", now=7000.0, ttl_seconds=120.0
            )
            expired_state = coord.assess_verification(v4_ttl["verification_id"], now=7121.0)["validity"]["state"]

            # Newly arrived meters change the batch fingerprint and overturn the old conclusion basis.
            svc = coord.release_service
            svc.submit_report("arrival-batch", "arrival-1", r_v1[:12], cutoff_ts=cutoff, sequence=0)
            arrival_ver = coord.verify_tariff_publication(
                TariffSchedule(version=1), cutoff,
                reports=[{"report_id": "arrival-1", "sequence": 0, "readings": r_v1[:12]}],
                batch_id="arrival-batch", now=8000.0, ttl_seconds=9999.0,
            )
            svc.submit_report("arrival-batch", "arrival-2", r_v1[12:], cutoff_ts=cutoff, sequence=1)
            superseded_state = coord.assess_verification(arrival_ver["verification_id"], now=8001.0)["validity"]["state"]
            fresh_ver = coord.verify_tariff_publication(
                TariffSchedule(version=1), cutoff,
                reports=[
                    {"report_id": "arrival-1", "sequence": 0, "readings": r_v1[:12]},
                    {"report_id": "arrival-2", "sequence": 1, "readings": r_v1[12:]},
                ],
                batch_id="arrival-batch", now=8002.0, ttl_seconds=9999.0,
            )
            fresh_usable = coord.assess_verification(fresh_ver["verification_id"], now=8003.0)["validity"]["usable"]

            # Rollback propagates and invalidates the remaining v4 verifications.
            rb = coord.rollback_tariff(3, conc_rev, "release-rb-v3")
            rollback_ok = rb["rollback_receipt"]["to_version"] == 3
            rolled_state = coord.assess_verification(v4_ttl["verification_id"], now=8004.0)["validity"]["state"]

            sla = coord.run_verification_sla_probe(400)
            sla_ok = bool(sla["passed"])

            guards = {
                "ledger_keeps_posted_rt_after_price_change": bool(v1_visible and v1_rt > 0.0),
                "split_report_conclusion_matches_batch": bool(split_ok),
                "gated_release_requires_usable_verification": bool(gated_ok),
                "trial_booked_without_touching_live_state": bool(trial_isolated),
                "trial_release_promotes_to_ledger": bool(trial_released_ok),
                "concurrent_calibration_invalidates_verification": bool(stale_blocked and stale_state == "LOCK_STALE"),
                "verification_time_limit_enforced": bool(expired_state == "EXPIRED"),
                "new_meters_supersede_old_verification": bool(superseded_state == "BATCH_SUPERSEDED"),
                "reverified_batch_is_usable": bool(fresh_usable),
                "rollback_invalidates_stale_verification": bool(rollback_ok and rolled_state == "ROLLED_BACK"),
                "verify_400_within_120ms_3mib": bool(sla_ok),
            }
            return {
                "command": "release-replay",
                "posted_v1_rt": round(v1_rt, 3),
                "split_consistent": split_rep["consistent"],
                "split_max_rt_delta": split_rep["max_rt_delta"],
                "gated_active_version": rel3["active_version"],
                "final_active_version": coord.current_state().active_version,
                "stale_validity_state": stale_state,
                "expired_validity_state": expired_state,
                "superseded_validity_state": superseded_state,
                "rolled_back_validity_state": rolled_state,
                "verify_bench_400": {"elapsed_ms": sla["elapsed_ms"], "peak_kib": sla["peak_kib"], "passed": sla["passed"]},
                "guards": guards,
                "all_release_guards_verified": all(guards.values()),
            }
        finally:
            coord.close()


def build_parser() -> argparse.ArgumentParser:
    """Build CLI argument parser."""
    parser = argparse.ArgumentParser(prog="icestorage-cli", description="Ice-storage chiller load calibration CLI")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("demo", help="Run end-to-end deterministic calibration demo")
    sub.add_parser("run", help="Alias for demo")
    bench_p = sub.add_parser("bench", help="Run O(N) streaming memory and latency probe")
    bench_p.add_argument("--items", type=int, default=400, help="Maximum reading count")
    verify_bench_p = sub.add_parser("verify-bench", help="Verify 400 records under 120ms / 3MiB SLA")
    verify_bench_p.add_argument("--items", type=int, default=400, help="Verification record count")
    verify_bench_p.add_argument("--seed", type=int, default=9610, help="Deterministic generator seed")
    for alias_name in ("verify", "verify-sla"):
        alias_p = sub.add_parser(alias_name, help="Alias for verify-bench")
        alias_p.add_argument("--items", type=int, default=400, help="Verification record count")
        alias_p.add_argument("--seed", type=int, default=9610, help="Deterministic generator seed")
    sub.add_parser("release-replay", help="Replay tariff verification, trial, release, and invalidation guards")
    sub.add_parser("release-demo", help="Alias for release-replay")
    sub.add_parser("fault-replay", help="Replay lock, idempotency, fence, and retraction faults")
    sub.add_parser("fuzz", help="Alias for fault-replay")
    serve_p = sub.add_parser("serve", help="Start ThreadingHTTPServer JSON API")
    serve_p.add_argument("--host", default="0.0.0.0")
    serve_p.add_argument("--port", type=int, default=8000)
    serve_p.add_argument("--db-path", default=os.environ.get("ICESTORAGE_DB_PATH", ":memory:"))
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI main entry point."""
    args = build_parser().parse_args(argv)
    if args.command in ("demo", "run"):
        print(json.dumps(run_demo(), indent=2))
        return 0
    if args.command == "bench":
        print(json.dumps(run_bench(args.items), indent=2))
        return 0
    if args.command in ("verify-bench", "verify", "verify-sla"):
        print(json.dumps(run_verify_bench(args.items, getattr(args, "seed", 9610)), indent=2))
        return 0
    if args.command in ("release-replay", "release-demo"):
        print(json.dumps(run_release_replay(), indent=2))
        return 0
    if args.command in ("fault-replay", "fuzz"):
        print(json.dumps(run_fault_replay(), indent=2))
        return 0
    if args.command == "serve":
        cfg = Path("config/defaults.json")
        coord = ChillerCalibrationCoordinator.from_config(cfg if cfg.is_file() else None, db_path=args.db_path)
        server = create_http_server(args.host, args.port, coord)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            coord.close()
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
