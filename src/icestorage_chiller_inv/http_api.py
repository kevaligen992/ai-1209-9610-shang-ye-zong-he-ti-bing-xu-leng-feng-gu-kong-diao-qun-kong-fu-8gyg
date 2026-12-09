"""Standard-library ThreadingHTTPServer JSON API for chiller load calibration."""

from __future__ import annotations

from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any, Callable, Dict, List, Tuple
from urllib.parse import parse_qs, urlparse

from icestorage_chiller_inv.bms_snapshot_wal import (
    OptimisticLockError,
    VersionConflictError,
)
from icestorage_chiller_inv.chiller_meter_feed import MeterReading
from icestorage_chiller_inv.coordinator import ChillerCalibrationCoordinator
from icestorage_chiller_inv.load_decay_accum import TariffMismatchError
from icestorage_chiller_inv.tariff_drift_guard import StaleTariffFenceError, TariffSchedule
from icestorage_chiller_inv.tariff_release import (
    StaleVerificationError,
    TrialCalibrationNotFoundError,
    VerificationNotFoundError,
    VerificationRejectedError,
)

REGISTERED_ROUTES: Tuple[Dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and SQLite WAL status"},
    {"method": "GET", "path": "/routes", "summary": "Registered HTTP API routes"},
    {"method": "GET", "path": "/api/v1/state", "summary": "Current tariff version, lock_rev, and params"},
    {"method": "GET", "path": "/api/v1/ledger", "summary": "Cross-version posted cooling-tonnage ledger view"},
    {"method": "POST", "path": "/api/v1/batches/calibrate", "summary": "Calibrate and WAL-commit meter batch"},
    {"method": "POST", "path": "/api/v1/batches/trial-calibrate", "summary": "Trial calibration booked only in the trial ledger"},
    {"method": "POST", "path": "/api/v1/trials/release", "summary": "Release a recorded trial calibration into the official ledger"},
    {"method": "POST", "path": "/api/v1/shards/retract", "summary": "Retract a committed shard"},
    {"method": "POST", "path": "/api/v1/tariff/verify", "summary": "Verify a tariff publication batch (full or shuffled split reports)"},
    {"method": "POST", "path": "/api/v1/tariff/reports", "summary": "Submit one out-of-order split report part for a batch"},
    {"method": "POST", "path": "/api/v1/tariff/verify-accumulated", "summary": "Verify the union of all reports accumulated for a batch"},
    {"method": "POST", "path": "/api/v1/tariff/verify/split", "summary": "Verify split reports part-by-part against the whole batch"},
    {"method": "GET", "path": "/api/v1/tariff/verifications", "summary": "List verification records with usability adjudication"},
    {"method": "POST", "path": "/api/v1/tariff/verify/assess", "summary": "Adjudicate one verification against current WAL/batch context"},
    {"method": "POST", "path": "/api/v1/tariff/publish", "summary": "Publish a new tariff version (optionally gated by verification_id)"},
    {"method": "POST", "path": "/api/v1/tariff/release", "summary": "Gated tariff publication backed by a usable PASS verification"},
    {"method": "POST", "path": "/api/v1/tariff/rollback", "summary": "Rollback tariff version across modules"},
    {"method": "GET", "path": "/api/v1/probe/parity", "summary": "Run order/split/scale parity probe"},
    {"method": "GET", "path": "/api/v1/probe/verify-bench", "summary": "400-record verification latency/memory SLA probe"},
)


class ChillerHttpRouter:
    """Testable HTTP JSON router delegating to ChillerCalibrationCoordinator."""

    def __init__(self, coordinator: ChillerCalibrationCoordinator) -> None:
        self.coordinator = coordinator
        self._routes: Dict[Tuple[str, str], Callable[[Dict[str, Any]], Tuple[int, Dict[str, Any]]]] = {
            ("GET", "/healthz"): self._handle_healthz,
            ("GET", "/routes"): self._handle_routes,
            ("GET", "/api/v1/state"): self._handle_state,
            ("GET", "/api/v1/ledger"): self._handle_ledger,
            ("GET", "/api/v1/ledger/summary"): self._handle_ledger,
            ("POST", "/api/v1/batches/calibrate"): self._handle_calibrate,
            ("POST", "/api/v1/batches/trial-calibrate"): self._handle_trial_calibrate,
            ("POST", "/api/v1/calibrations/trial"): self._handle_trial_calibrate,
            ("POST", "/api/v1/trial-calibrate"): self._handle_trial_calibrate,
            ("POST", "/api/v1/trials/release"): self._handle_release_trial,
            ("POST", "/api/v1/batches/trial-release"): self._handle_release_trial,
            ("POST", "/api/v1/shards/retract"): self._handle_retract,
            ("POST", "/api/v1/tariff/verify"): self._handle_verify_tariff,
            ("POST", "/api/v1/tariffs/verify"): self._handle_verify_tariff,
            ("POST", "/api/v1/tariff/verifications"): self._handle_verify_tariff,
            ("POST", "/api/v1/tariff/reports"): self._handle_submit_report,
            ("POST", "/api/v1/tariff/batch-reports"): self._handle_submit_report,
            ("POST", "/api/v1/batches/reports"): self._handle_submit_report,
            ("POST", "/api/v1/tariff/verify-accumulated"): self._handle_verify_accumulated,
            ("POST", "/api/v1/tariff/verify/split"): self._handle_verify_split,
            ("POST", "/api/v1/tariff/publication/verify"): self._handle_verify_tariff,
            ("POST", "/api/v1/verifications"): self._handle_verify_tariff,
            ("GET", "/api/v1/tariff/verifications"): self._handle_list_verifications,
            ("GET", "/api/v1/tariff/verification"): self._handle_list_verifications,
            ("GET", "/api/v1/verifications"): self._handle_list_verifications,
            ("POST", "/api/v1/tariff/verify/assess"): self._handle_assess_verification,
            ("POST", "/api/v1/tariff/publish"): self._handle_publish_tariff,
            ("POST", "/api/v1/tariff/release"): self._handle_release_tariff,
            ("POST", "/api/v1/tariffs/release"): self._handle_release_tariff,
            ("POST", "/api/v1/tariff/publication/release"): self._handle_release_tariff,
            ("POST", "/api/v1/tariff/rollback"): self._handle_rollback,
            ("GET", "/api/v1/probe/parity"): self._handle_parity_probe,
            ("GET", "/api/v1/probe/verify-bench"): self._handle_verify_bench,
        }

    def dispatch(self, method: str, raw_path: str, body: bytes = b"") -> Tuple[int, Dict[str, Any]]:
        """Dispatch an HTTP request tuple and return (status_code, json_payload)."""
        parsed = urlparse(raw_path)
        path = parsed.path
        query = {key: values[0] for key, values in parse_qs(parsed.query).items() if values}
        handler = self._routes.get((method.upper(), path))
        if handler is None:
            return HTTPStatus.NOT_FOUND.value, {"error": "not_found", "path": path, "method": method.upper()}

        payload: Dict[str, Any] = {}
        if method.upper() == "POST":
            if body.strip():
                try:
                    parsed_body = json.loads(body.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    return HTTPStatus.BAD_REQUEST.value, {"error": "invalid_json", "detail": str(exc)}
                if not isinstance(parsed_body, dict):
                    return HTTPStatus.BAD_REQUEST.value, {"error": "invalid_payload", "detail": "JSON object required"}
                payload = parsed_body
        payload["_query"] = query

        try:
            return handler(payload)
        except (VerificationNotFoundError, TrialCalibrationNotFoundError) as exc:
            return HTTPStatus.NOT_FOUND.value, {"error": type(exc).__name__, "detail": str(exc)}
        except (
            OptimisticLockError,
            VersionConflictError,
            StaleTariffFenceError,
            TariffMismatchError,
            StaleVerificationError,
            VerificationRejectedError,
        ) as exc:
            return HTTPStatus.CONFLICT.value, {"error": type(exc).__name__, "detail": str(exc)}
        except (KeyError, TypeError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST.value, {"error": type(exc).__name__, "detail": str(exc)}

    def _handle_healthz(self, _: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        state = self.coordinator.current_state()
        return HTTPStatus.OK.value, {
            "status": "ok",
            "wal_mode": state.wal_mode,
            "active_version": state.active_version,
            "lock_rev": state.lock_rev,
        }

    def _handle_routes(self, _: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        return HTTPStatus.OK.value, {"routes": list(REGISTERED_ROUTES)}

    def _handle_state(self, _: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        state = self.coordinator.current_state()
        return HTTPStatus.OK.value, {
            "active_version": state.active_version,
            "lock_rev": state.lock_rev,
            "wal_mode": state.wal_mode,
            "committed_shard_count": state.committed_shard_count,
            "schedule": asdict(state.schedule),
            "rule_digest": state.schedule.rule_digest(),
            "params": asdict(state.params),
            "ledger": self.coordinator.ledger_summary(),
        }

    def _handle_calibrate(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        raw_readings = payload.get("readings")
        if not isinstance(raw_readings, list):
            raise ValueError("readings list is required")
        readings: List[MeterReading] = [MeterReading(**item) for item in raw_readings]
        cutoff_ts = int(payload["cutoff_ts"])
        shard_id = str(payload["shard_id"])
        zone_key = str(payload.get("zone_key", "zone-all"))
        idempotency_key = str(payload["idempotency_key"])

        # Trial/dry-run: book into the isolated trial ledger; never touch live params/ledger.
        if payload.get("mode") == "trial" or payload.get("dry_run") is True or payload.get("trial") is True:
            result = self.coordinator.trial_calibrate_batch(
                readings=readings,
                cutoff_ts=cutoff_ts,
                shard_id=shard_id,
                zone_key=zone_key,
                idempotency_key=idempotency_key,
            )
            return HTTPStatus.OK.value, result

        expected_lock_rev = int(payload["expected_lock_rev"])
        result = self.coordinator.calibrate_batch(
            readings=readings,
            cutoff_ts=cutoff_ts,
            shard_id=shard_id,
            zone_key=zone_key,
            expected_lock_rev=expected_lock_rev,
            idempotency_key=idempotency_key,
        )
        return HTTPStatus.OK.value, result

    def _handle_trial_calibrate(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        raw_readings = payload.get("readings")
        if not isinstance(raw_readings, list):
            raise ValueError("readings list is required")
        readings: List[MeterReading] = [MeterReading(**item) for item in raw_readings]
        result = self.coordinator.trial_calibrate_batch(
            readings=readings,
            cutoff_ts=int(payload["cutoff_ts"]),
            shard_id=str(payload["shard_id"]),
            zone_key=str(payload.get("zone_key", "zone-all")),
            idempotency_key=str(payload["idempotency_key"]),
        )
        return HTTPStatus.OK.value, result

    def _handle_release_trial(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        result = self.coordinator.release_trial_calibration(
            trial_id=str(payload["trial_id"]),
            expected_lock_rev=int(payload["expected_lock_rev"]),
            idempotency_key=str(payload["idempotency_key"]),
        )
        return HTTPStatus.OK.value, result

    def _handle_ledger(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        query = payload.get("_query") or {}
        tariff_version = query.get("tariff_version") or payload.get("tariff_version")
        status = query.get("status") or payload.get("status")
        view = self.coordinator.ledger_view(
            tariff_version=int(tariff_version) if tariff_version not in (None, "", "all") else None,
            status=str(status) if status not in (None, "", "all") else None,
        )
        return HTTPStatus.OK.value, view

    def _coerce_schedule(self, payload: Dict[str, Any]) -> TariffSchedule:
        schedule_payload = payload.get("schedule")
        if not isinstance(schedule_payload, dict):
            raise ValueError("schedule object is required")
        return TariffSchedule(**schedule_payload)

    def _handle_verify_tariff(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        schedule = self._coerce_schedule(payload)
        cutoff_ts = int(payload["cutoff_ts"])
        raw_reports = payload.get("reports")
        raw_readings = payload.get("readings")
        common: Dict[str, Any] = {
            "schedule": schedule,
            "cutoff_ts": cutoff_ts,
            "batch_id": payload.get("batch_id"),
            "ttl_seconds": payload.get("ttl_seconds"),
            "now": payload.get("now"),
            "idempotency_key": payload.get("idempotency_key"),
            "strict_tariff_version": bool(payload.get("strict_tariff_version", True)),
        }
        if payload.get("base_lock_rev") is not None:
            common["base_lock_rev"] = int(payload["base_lock_rev"])
        if payload.get("base_active_version") is not None:
            common["base_active_version"] = int(payload["base_active_version"])
        if isinstance(raw_reports, list) and raw_reports:
            result = self.coordinator.verify_tariff_publication(reports=raw_reports, **common)
        elif isinstance(raw_readings, list):
            readings = [MeterReading(**item) for item in raw_readings]
            result = self.coordinator.verify_tariff_publication(readings=readings, **common)
        else:
            raise ValueError("either readings list or reports list is required")
        return HTTPStatus.OK.value, result

    def _handle_verify_split(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        schedule = self._coerce_schedule(payload)
        raw_reports = payload.get("reports")
        if not isinstance(raw_reports, list) or not raw_reports:
            raise ValueError("reports list is required")
        result = self.coordinator.verify_split_publication(
            reports=raw_reports,
            schedule=schedule,
            cutoff_ts=int(payload["cutoff_ts"]),
            batch_id=payload.get("batch_id"),
            base_lock_rev=int(payload["base_lock_rev"]) if payload.get("base_lock_rev") is not None else None,
            base_active_version=int(payload["base_active_version"]) if payload.get("base_active_version") is not None else None,
            ttl_seconds=payload.get("ttl_seconds"),
            now=payload.get("now"),
            idempotency_key=payload.get("idempotency_key"),
        )
        return HTTPStatus.OK.value, result

    def _handle_submit_report(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        raw_readings = payload.get("readings")
        if not isinstance(raw_readings, list):
            raise ValueError("readings list is required")
        readings: List[MeterReading] = [MeterReading(**item) for item in raw_readings]
        result = self.coordinator.submit_tariff_report(
            batch_id=str(payload["batch_id"]),
            report_id=str(payload["report_id"]),
            readings=readings,
            cutoff_ts=int(payload["cutoff_ts"]),
            sequence=int(payload.get("sequence", 0)),
        )
        return HTTPStatus.OK.value, result

    def _handle_verify_accumulated(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        schedule = self._coerce_schedule(payload)
        result = self.coordinator.verify_accumulated_publication(
            batch_id=str(payload["batch_id"]),
            schedule=schedule,
            cutoff_ts=int(payload["cutoff_ts"]),
            base_lock_rev=int(payload["base_lock_rev"]) if payload.get("base_lock_rev") is not None else None,
            base_active_version=int(payload["base_active_version"]) if payload.get("base_active_version") is not None else None,
            ttl_seconds=payload.get("ttl_seconds"),
            now=float(payload["now"]) if payload.get("now") is not None else None,
            idempotency_key=payload.get("idempotency_key"),
            strict_tariff_version=bool(payload.get("strict_tariff_version", True)),
        )
        return HTTPStatus.OK.value, result

    def _handle_list_verifications(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        query = payload.get("_query") or {}
        batch_id = query.get("batch_id") or payload.get("batch_id")
        now = payload.get("now")
        return HTTPStatus.OK.value, self.coordinator.list_verifications(
            batch_id=str(batch_id) if batch_id else None,
            now=float(now) if now is not None else None,
        )

    def _handle_assess_verification(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        result = self.coordinator.assess_verification(
            verification_id=str(payload["verification_id"]),
            now=float(payload["now"]) if payload.get("now") is not None else None,
        )
        return HTTPStatus.OK.value, result

    def _handle_release_tariff(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        schedule = self._coerce_schedule(payload)
        result = self.coordinator.release_tariff(
            schedule=schedule,
            verification_id=str(payload["verification_id"]),
            expected_lock_rev=int(payload["expected_lock_rev"]),
            idempotency_key=str(payload["idempotency_key"]),
            now=float(payload["now"]) if payload.get("now") is not None else None,
        )
        return HTTPStatus.OK.value, result

    def _handle_verify_bench(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        query = payload.get("_query") or {}
        items = int(query.get("items") or payload.get("items") or 400)
        seed = int(query.get("seed") or payload.get("seed") or 9610)
        cutoff = int(query.get("cutoff_ts") or payload.get("cutoff_ts") or 1_700_000_900)
        return HTTPStatus.OK.value, self.coordinator.run_verification_sla_probe(
            item_count=items, seed=seed, cutoff_ts=cutoff
        )

    def _handle_retract(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        result = self.coordinator.retract_shard(
            shard_id=str(payload["shard_id"]),
            tariff_version=int(payload["tariff_version"]),
            expected_lock_rev=int(payload["expected_lock_rev"]),
            idempotency_key=str(payload["idempotency_key"]),
            zone_key=str(payload.get("zone_key", "zone-all")),
        )
        return HTTPStatus.OK.value, result

    def _handle_publish_tariff(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        sched = TariffSchedule(**dict(payload["schedule"]))
        if payload.get("verification_id"):
            # Gated publication through the verification/release workflow.
            state = self.coordinator.release_tariff(
                schedule=sched,
                verification_id=str(payload["verification_id"]),
                expected_lock_rev=int(payload["expected_lock_rev"]),
                idempotency_key=str(payload["idempotency_key"]),
                now=float(payload["now"]) if payload.get("now") is not None else None,
            )
            return HTTPStatus.OK.value, state
        state = self.coordinator.publish_tariff(
            schedule=sched,
            expected_lock_rev=int(payload["expected_lock_rev"]),
            idempotency_key=str(payload["idempotency_key"]),
        )
        return HTTPStatus.OK.value, {
            "active_version": state.active_version,
            "lock_rev": state.lock_rev,
            "rule_digest": state.schedule.rule_digest(),
        }

    def _handle_rollback(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        result = self.coordinator.rollback_tariff(
            target_version=int(payload["target_version"]),
            expected_lock_rev=int(payload["expected_lock_rev"]),
            idempotency_key=str(payload["idempotency_key"]),
        )
        return HTTPStatus.OK.value, result

    def _handle_parity_probe(self, _: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        return HTTPStatus.OK.value, self.coordinator.run_parity_probe()


def create_http_server(
    host: str,
    port: int,
    coordinator: ChillerCalibrationCoordinator,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the given host/port and coordinator."""
    router = ChillerHttpRouter(coordinator)

    class _Handler(BaseHTTPRequestHandler):
        def _write_json(self, status_code: int, body_obj: Dict[str, Any]) -> None:
            raw = json.dumps(body_obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            status_code, payload = router.dispatch("GET", self.path)
            self._write_json(status_code, payload)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length) if length > 0 else b""
            status_code, payload = router.dispatch("POST", self.path, raw_body)
            self._write_json(status_code, payload)

        def log_message(self, format: str, *args: Any) -> None:
            return

    return ThreadingHTTPServer((host, port), _Handler)
