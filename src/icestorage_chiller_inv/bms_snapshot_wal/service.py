"""SQLite WAL state store with BEGIN IMMEDIATE locking, idempotency, and rollback."""

from __future__ import annotations

from dataclasses import asdict
import json
from pathlib import Path
import sqlite3
import time
from typing import Any, Dict, List, Tuple

from icestorage_chiller_inv.ice_ton_reducer.contracts import ReducedZoneLoad
from icestorage_chiller_inv.load_decay_accum.contracts import LoadModelParams
from icestorage_chiller_inv.tariff_drift_guard.contracts import DriftVerdict, TariffSchedule

from .contracts import (
    CommitReceipt,
    LedgerEntry,
    LedgerSummary,
    LedgerVersionTotal,
    OptimisticLockError,
    RetractionReceipt,
    RollbackReceipt,
    SnapshotState,
    VersionConflictError,
    WalAuditEntry,
)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS bms_control_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    active_tariff_version INTEGER NOT NULL,
    lock_rev INTEGER NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS tariff_versions (
    version INTEGER PRIMARY KEY,
    schedule_json TEXT NOT NULL,
    rule_digest TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS calibration_checkpoints (
    checkpoint_id TEXT PRIMARY KEY,
    tariff_version INTEGER NOT NULL,
    step_index INTEGER NOT NULL,
    params_json TEXT NOT NULL,
    zone_digest TEXT NOT NULL,
    status TEXT NOT NULL,
    lock_rev INTEGER NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS shard_ledger (
    tariff_version INTEGER NOT NULL,
    shard_id TEXT NOT NULL,
    zone_key TEXT NOT NULL,
    status TEXT NOT NULL,
    reduced_json TEXT NOT NULL,
    commit_rev INTEGER NOT NULL,
    PRIMARY KEY (tariff_version, shard_id)
);
CREATE TABLE IF NOT EXISTS idempotency_ledger (
    idempotency_key TEXT PRIMARY KEY,
    operation TEXT NOT NULL,
    tariff_version INTEGER NOT NULL,
    result_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS wal_audit_trail (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL,
    tariff_version INTEGER NOT NULL,
    lock_rev INTEGER NOT NULL,
    detail_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS tariff_verification_records (
    verification_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    target_version INTEGER NOT NULL,
    base_lock_rev INTEGER NOT NULL,
    conclusion TEXT NOT NULL,
    release_allowed INTEGER NOT NULL,
    batch_digest TEXT NOT NULL,
    consumed INTEGER NOT NULL DEFAULT 0,
    record_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS trial_calibration_records (
    trial_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    shard_id TEXT NOT NULL,
    tariff_version INTEGER NOT NULL,
    base_lock_rev INTEGER NOT NULL,
    status TEXT NOT NULL,
    record_json TEXT NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL DEFAULT 0
);
"""


class BmsSnapshotWalService:
    """Persistent WAL state manager for BMS tariff versions and chiller calibrations."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._db_path = str(db_path)
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self._db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._wal_mode = self._configure_pragmas()
        self._conn.executescript(_SCHEMA_SQL)

    def close(self) -> None:
        """Close the underlying SQLite connection cleanly."""
        self._conn.close()

    def _configure_pragmas(self) -> str:
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.execute("PRAGMA busy_timeout = 3000")
        row = self._conn.execute("PRAGMA journal_mode = WAL").fetchone()
        self._conn.execute("PRAGMA synchronous = NORMAL")
        return str(row[0]) if row else "memory"

    def _dump(self, obj: Any) -> str:
        return json.dumps(asdict(obj), sort_keys=True)

    def _run_immediate(self, fn: Any) -> Any:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            res = fn()
            self._conn.execute("COMMIT")
            return res
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def _insert_checkpoint(
        self, ver: int, params: LoadModelParams, digest: str, rev: int, now: float
    ) -> None:
        self._conn.execute(
            "INSERT INTO calibration_checkpoints VALUES (?, ?, ?, ?, ?, 'ACTIVE', ?, ?)",
            (f"ckpt-v{ver}-s{params.step_index}-r{rev}", ver, params.step_index, self._dump(params), digest, rev, now),
        )

    def _record_idem_and_audit(
        self, key: str, op: str, event: str, ver: int, rev: int, payload: Dict[str, Any], detail: Dict[str, Any], now: float
    ) -> None:
        self._conn.execute(
            "INSERT INTO idempotency_ledger VALUES (?, ?, ?, ?, ?)",
            (key, op, ver, json.dumps(payload, sort_keys=True), now),
        )
        self._conn.execute(
            "INSERT INTO wal_audit_trail(event_type, tariff_version, lock_rev, detail_json, created_at) VALUES (?, ?, ?, ?, ?)",
            (event, ver, rev, json.dumps(detail, sort_keys=True), now),
        )

    def ensure_initialized(
        self,
        initial_schedule: TariffSchedule | None = None,
        initial_params: LoadModelParams | None = None,
    ) -> SnapshotState:
        """Seed initial tariff version and baseline checkpoint if the store is empty."""
        sched = initial_schedule or TariffSchedule(version=1)
        params = initial_params or LoadModelParams(tariff_version=sched.version, step_index=0)

        def _init_tx() -> None:
            if self._conn.execute("SELECT 1 FROM bms_control_state WHERE id = 1").fetchone() is not None:
                return
            now = time.time()
            self._conn.execute(
                "INSERT INTO tariff_versions VALUES (?, ?, ?, ?)",
                (sched.version, self._dump(sched), sched.rule_digest(), now),
            )
            self._conn.execute("INSERT INTO bms_control_state VALUES (1, ?, 1, ?)", (sched.version, now))
            self._insert_checkpoint(sched.version, params, "genesis", 1, now)
            self._conn.execute(
                "INSERT INTO wal_audit_trail(event_type, tariff_version, lock_rev, detail_json, created_at) VALUES (?, ?, 1, ?, ?)",
                ("store_initialized", sched.version, json.dumps({"digest": sched.rule_digest()}), now),
            )

        self._run_immediate(_init_tx)
        return self.get_state()

    def get_state(self) -> SnapshotState:
        """Read current control state, active schedule, latest active params, and shard count."""
        ctrl = self._conn.execute("SELECT active_tariff_version, lock_rev FROM bms_control_state WHERE id = 1").fetchone()
        if ctrl is None:
            raise RuntimeError("WAL store is not initialized")
        ver, lock_rev = int(ctrl["active_tariff_version"]), int(ctrl["lock_rev"])
        t_row = self._conn.execute("SELECT schedule_json FROM tariff_versions WHERE version = ?", (ver,)).fetchone()
        if t_row is None:
            raise VersionConflictError(f"missing tariff version {ver}")
        sched = TariffSchedule(**json.loads(str(t_row["schedule_json"])))
        c_row = self._conn.execute(
            "SELECT params_json FROM calibration_checkpoints WHERE tariff_version = ? AND status = 'ACTIVE' ORDER BY lock_rev DESC, step_index DESC LIMIT 1",
            (ver,),
        ).fetchone()
        params = LoadModelParams(**json.loads(str(c_row["params_json"]))) if c_row else LoadModelParams(tariff_version=ver, step_index=0)
        cnt = self._conn.execute(
            "SELECT COUNT(*) AS cnt FROM shard_ledger WHERE tariff_version = ? AND status = 'COMMITTED'", (ver,)
        ).fetchone()
        return SnapshotState(ver, lock_rev, sched, params, int(cnt["cnt"]) if cnt else 0, self._wal_mode)

    def _check_idempotency(self, key: str, operation: str) -> Dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT operation, result_json FROM idempotency_ledger WHERE idempotency_key = ?", (key,)
        ).fetchone()
        if row is None:
            return None
        if str(row["operation"]) != operation:
            raise VersionConflictError(f"idempotency key {key} reused across operations {row['operation']} vs {operation}")
        return dict(json.loads(str(row["result_json"])))

    def _require_lock_rev(self, expected_lock_rev: int) -> Tuple[int, int]:
        ctrl = self._conn.execute("SELECT active_tariff_version, lock_rev FROM bms_control_state WHERE id = 1").fetchone()
        if ctrl is None:
            raise RuntimeError("WAL store is not initialized")
        ver, cur_rev = int(ctrl["active_tariff_version"]), int(ctrl["lock_rev"])
        if cur_rev != expected_lock_rev:
            raise OptimisticLockError(f"optimistic lock conflict: expected={expected_lock_rev}, current={cur_rev}")
        return ver, cur_rev

    def publish_tariff_version(
        self,
        schedule: TariffSchedule,
        expected_lock_rev: int,
        idempotency_key: str,
        seed_params: LoadModelParams | None = None,
    ) -> SnapshotState:
        """Activate a new tariff version under BEGIN IMMEDIATE optimistic locking."""

        def _tx() -> None:
            if self._check_idempotency(idempotency_key, "publish_tariff") is not None:
                return
            _, cur_rev = self._require_lock_rev(expected_lock_rev)
            new_rev, now = cur_rev + 1, time.time()
            self._conn.execute(
                "INSERT INTO tariff_versions VALUES (?, ?, ?, ?) ON CONFLICT(version) DO UPDATE SET schedule_json=excluded.schedule_json, rule_digest=excluded.rule_digest",
                (schedule.version, self._dump(schedule), schedule.rule_digest(), now),
            )
            self._conn.execute(
                "UPDATE bms_control_state SET active_tariff_version = ?, lock_rev = ?, updated_at = ? WHERE id = 1",
                (schedule.version, new_rev, now),
            )
            params = seed_params or LoadModelParams(tariff_version=schedule.version, step_index=0)
            self._insert_checkpoint(schedule.version, params, schedule.rule_digest(), new_rev, now)
            self._record_idem_and_audit(
                idempotency_key, "publish_tariff", "tariff_published", schedule.version, new_rev,
                {"new_lock_rev": new_rev}, {"digest": schedule.rule_digest()}, now,
            )

        self._run_immediate(_tx)
        return self.get_state()

    def commit_calibration_step(
        self,
        shard_id: str,
        reduced: ReducedZoneLoad,
        new_params: LoadModelParams,
        verdict: DriftVerdict,
        expected_lock_rev: int,
        idempotency_key: str,
    ) -> CommitReceipt:
        """Persist a calibrated shard and model checkpoint inside BEGIN IMMEDIATE."""

        def _tx() -> CommitReceipt:
            cached = self._check_idempotency(idempotency_key, "commit_step")
            if cached is not None:
                return CommitReceipt(idempotency_key, True, **cached)
            active_ver, cur_rev = self._require_lock_rev(expected_lock_rev)
            if reduced.tariff_version != active_ver or new_params.tariff_version != active_ver:
                raise VersionConflictError(f"version conflict: reduced={reduced.tariff_version}, active={active_ver}")
            if not verdict.allowed:
                raise ValueError(f"drift verdict blocked commit: {verdict.reason}")

            new_rev, now = cur_rev + 1, time.time()
            red_json = json.dumps({"zone": reduced.zone_key, "rt": reduced.total_cooling_rt, "digest": reduced.digest}, sort_keys=True)
            self._conn.execute(
                "INSERT INTO shard_ledger VALUES (?, ?, ?, 'COMMITTED', ?, ?) ON CONFLICT(tariff_version, shard_id) DO UPDATE SET status='COMMITTED', reduced_json=excluded.reduced_json, commit_rev=excluded.commit_rev",
                (active_ver, shard_id, reduced.zone_key, red_json, new_rev),
            )
            self._insert_checkpoint(active_ver, new_params, reduced.digest, new_rev, now)
            self._conn.execute("UPDATE bms_control_state SET lock_rev = ?, updated_at = ? WHERE id = 1", (new_rev, now))
            data = {"shard_id": shard_id, "tariff_version": active_ver, "new_lock_rev": new_rev, "step_index": new_params.step_index, "zone_digest": reduced.digest}
            self._record_idem_and_audit(
                idempotency_key, "commit_step", "step_committed", active_ver, new_rev, data,
                {"shard_id": shard_id, "step": new_params.step_index}, now,
            )
            return CommitReceipt(idempotency_key, False, **data)

        return self._run_immediate(_tx)

    def retract_committed_shard(
        self, shard_id: str, tariff_version: int, expected_lock_rev: int, idempotency_key: str
    ) -> RetractionReceipt:
        """Mark a committed shard as RETRACTED under optimistic locking."""

        def _tx() -> RetractionReceipt:
            cached = self._check_idempotency(idempotency_key, "retract_shard")
            if cached is not None:
                return RetractionReceipt(idempotency_key, True, **cached)
            _, cur_rev = self._require_lock_rev(expected_lock_rev)
            cur = self._conn.execute(
                "UPDATE shard_ledger SET status = 'RETRACTED' WHERE tariff_version = ? AND shard_id = ? AND status = 'COMMITTED'",
                (tariff_version, shard_id),
            )
            existed, new_rev, now = cur.rowcount > 0, cur_rev + 1, time.time()
            self._conn.execute("UPDATE bms_control_state SET lock_rev = ?, updated_at = ? WHERE id = 1", (new_rev, now))
            data = {"shard_id": shard_id, "tariff_version": tariff_version, "existed": existed, "new_lock_rev": new_rev}
            self._record_idem_and_audit(
                idempotency_key, "retract_shard", "shard_retracted", tariff_version, new_rev, data,
                {"shard_id": shard_id, "existed": existed}, now,
            )
            return RetractionReceipt(idempotency_key, False, **data)

        return self._run_immediate(_tx)

    def rollback_tariff_version(
        self, target_version: int, expected_lock_rev: int, idempotency_key: str
    ) -> RollbackReceipt:
        """Atomically roll back active tariff version and mark superseded artifacts ROLLED_BACK."""

        def _tx() -> RollbackReceipt:
            cached = self._check_idempotency(idempotency_key, "rollback_tariff")
            if cached is not None:
                return RollbackReceipt(
                    idempotency_key=idempotency_key, deduplicated=True,
                    from_version=int(cached["from_version"]), to_version=int(cached["to_version"]),
                    new_lock_rev=int(cached["new_lock_rev"]),
                    restored_schedule=TariffSchedule(**json.loads(cached["restored_schedule_json"])),
                    restored_params=LoadModelParams(**json.loads(cached["restored_params_json"])),
                    rolled_back_shards=int(cached["rolled_back_shards"]),
                    rolled_back_checkpoints=int(cached["rolled_back_checkpoints"]),
                )
            from_ver, cur_rev = self._require_lock_rev(expected_lock_rev)
            t_row = self._conn.execute("SELECT schedule_json FROM tariff_versions WHERE version = ?", (target_version,)).fetchone()
            if t_row is None or target_version > from_ver:
                raise VersionConflictError(f"invalid rollback target_version={target_version} from={from_ver}")
            restored_sched = TariffSchedule(**json.loads(str(t_row["schedule_json"])))
            s_cur = self._conn.execute(
                "UPDATE shard_ledger SET status = 'ROLLED_BACK' WHERE tariff_version > ? AND status != 'ROLLED_BACK'", (target_version,)
            )
            c_cur = self._conn.execute(
                "UPDATE calibration_checkpoints SET status = 'ROLLED_BACK' WHERE tariff_version > ? AND status = 'ACTIVE'", (target_version,)
            )
            c_row = self._conn.execute(
                "SELECT params_json FROM calibration_checkpoints WHERE tariff_version = ? AND status = 'ACTIVE' ORDER BY lock_rev DESC, step_index DESC LIMIT 1",
                (target_version,),
            ).fetchone()
            restored_params = LoadModelParams(**json.loads(str(c_row["params_json"]))) if c_row else LoadModelParams(tariff_version=target_version, step_index=0)
            new_rev, now = cur_rev + 1, time.time()
            self._conn.execute(
                "UPDATE bms_control_state SET active_tariff_version = ?, lock_rev = ?, updated_at = ? WHERE id = 1",
                (target_version, new_rev, now),
            )
            data = {
                "from_version": from_ver, "to_version": target_version, "new_lock_rev": new_rev,
                "restored_schedule_json": self._dump(restored_sched), "restored_params_json": self._dump(restored_params),
                "rolled_back_shards": s_cur.rowcount, "rolled_back_checkpoints": c_cur.rowcount,
            }
            self._record_idem_and_audit(
                idempotency_key, "rollback_tariff", "tariff_rolled_back", target_version, new_rev, data,
                {"from_version": from_ver, "rolled_back_shards": s_cur.rowcount}, now,
            )
            return RollbackReceipt(
                idempotency_key, False, from_ver, target_version, new_rev,
                restored_sched, restored_params, s_cur.rowcount, c_cur.rowcount,
            )

        return self._run_immediate(_tx)

    def list_audit_trail(self) -> Tuple[WalAuditEntry, ...]:
        """Return persistent WAL audit entries in sequence order."""
        rows = self._conn.execute(
            "SELECT seq, event_type, tariff_version, lock_rev, detail_json, created_at FROM wal_audit_trail ORDER BY seq ASC"
        ).fetchall()
        return tuple(WalAuditEntry(int(r["seq"]), str(r["event_type"]), int(r["tariff_version"]), int(r["lock_rev"]), str(r["detail_json"]), float(r["created_at"])) for r in rows)

    # ------------------------------------------------------------- ledger views
    @staticmethod
    def _parse_ledger_amount(reduced_json: str) -> Tuple[float, str]:
        try:
            payload = json.loads(str(reduced_json))
            return float(payload.get("rt", 0.0)), str(payload.get("digest", ""))
        except (json.JSONDecodeError, TypeError, ValueError):
            return 0.0, ""

    def list_ledger_entries(
        self,
        tariff_version: int | None = None,
        status: str | None = None,
    ) -> Tuple[LedgerEntry, ...]:
        """Return posted shard ledger entries across tariff versions (the accounting ledger).

        Unlike :attr:`SnapshotState.committed_shard_count`, this view is not scoped to the
        active tariff version, so cold tons booked under a previous peak/valley version stay
        visible immediately after a price change.
        """
        clauses: List[str] = []
        params: List[Any] = []
        if tariff_version is not None:
            clauses.append("tariff_version = ?")
            params.append(int(tariff_version))
        if status is not None:
            clauses.append("status = ?")
            params.append(str(status))
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        rows = self._conn.execute(
            f"SELECT tariff_version, shard_id, zone_key, status, reduced_json, commit_rev "
            f"FROM shard_ledger{where} ORDER BY tariff_version ASC, commit_rev ASC, shard_id ASC",
            params,
        ).fetchall()
        entries: List[LedgerEntry] = []
        for row in rows:
            rt, digest = self._parse_ledger_amount(str(row["reduced_json"]))
            entries.append(
                LedgerEntry(
                    tariff_version=int(row["tariff_version"]),
                    shard_id=str(row["shard_id"]),
                    zone_key=str(row["zone_key"]),
                    status=str(row["status"]),
                    cooling_rt=rt,
                    zone_digest=digest,
                    commit_rev=int(row["commit_rev"]),
                )
            )
        return tuple(entries)

    def ledger_summary(self) -> LedgerSummary:
        """Aggregate posted cooling tonnage per tariff version and ledger status."""
        rows = self._conn.execute(
            "SELECT tariff_version, status, reduced_json FROM shard_ledger ORDER BY tariff_version ASC"
        ).fetchall()
        per_version: Dict[int, Dict[str, Any]] = {}
        totals = {"COMMITTED": [0, 0.0], "RETRACTED": [0, 0.0], "ROLLED_BACK": [0, 0.0]}
        for row in rows:
            ver = int(row["tariff_version"])
            status = str(row["status"])
            rt, _ = self._parse_ledger_amount(str(row["reduced_json"]))
            bucket = per_version.setdefault(
                ver,
                {"COMMITTED": [0, 0.0], "RETRACTED": [0, 0.0], "ROLLED_BACK": [0, 0.0]},
            )
            if status in bucket:
                bucket[status][0] += 1
                bucket[status][1] += rt
            if status in totals:
                totals[status][0] += 1
                totals[status][1] += rt
        versions = tuple(
            LedgerVersionTotal(
                tariff_version=ver,
                committed_shards=summary["COMMITTED"][0],
                committed_cooling_rt=summary["COMMITTED"][1],
                retracted_shards=summary["RETRACTED"][0],
                retracted_cooling_rt=summary["RETRACTED"][1],
                rolled_back_shards=summary["ROLLED_BACK"][0],
                rolled_back_cooling_rt=summary["ROLLED_BACK"][1],
            )
            for ver, summary in sorted(per_version.items())
        )
        return LedgerSummary(
            total_committed_shards=totals["COMMITTED"][0],
            total_committed_cooling_rt=totals["COMMITTED"][1],
            total_retracted_shards=totals["RETRACTED"][0],
            total_retracted_cooling_rt=totals["RETRACTED"][1],
            total_rolled_back_shards=totals["ROLLED_BACK"][0],
            total_rolled_back_cooling_rt=totals["ROLLED_BACK"][1],
            versions=versions,
        )

    # ------------------------------------------------------- verification records
    def insert_verification_record(
        self,
        *,
        verification_id: str,
        idempotency_key: str,
        batch_id: str,
        target_version: int,
        base_lock_rev: int,
        conclusion: str,
        release_allowed: bool,
        batch_digest: str,
        record_json: Dict[str, Any],
        created_at: float,
    ) -> None:
        """Persist a tariff publication verification record (append-only workflow audit)."""
        self._conn.execute(
            "INSERT INTO tariff_verification_records VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?) "
            "ON CONFLICT(verification_id) DO UPDATE SET record_json=excluded.record_json, "
            "conclusion=excluded.conclusion, release_allowed=excluded.release_allowed",
            (
                verification_id, idempotency_key, batch_id, int(target_version), int(base_lock_rev),
                conclusion, 1 if release_allowed else 0, batch_digest,
                json.dumps(record_json, sort_keys=True, ensure_ascii=False, default=str), created_at,
            ),
        )

    def mark_verification_consumed(self, verification_id: str, release_idempotency_key: str = "") -> None:
        """Mark a verification as consumed by a successful gated publication."""
        self._conn.execute(
            "UPDATE tariff_verification_records SET consumed = 1 WHERE verification_id = ?",
            (verification_id,),
        )
        self._conn.execute(
            "INSERT INTO wal_audit_trail(event_type, tariff_version, lock_rev, detail_json, created_at) "
            "VALUES ('verification_consumed', ?, 0, ?, ?)",
            (0, json.dumps({"verification_id": verification_id, "release_key": release_idempotency_key}, sort_keys=True), time.time()),
        )

    def list_verification_records(self) -> Tuple[Dict[str, Any], ...]:
        rows = self._conn.execute(
            "SELECT verification_id, idempotency_key, batch_id, target_version, base_lock_rev, "
            "conclusion, release_allowed, batch_digest, consumed, record_json, created_at "
            "FROM tariff_verification_records ORDER BY created_at ASC"
        ).fetchall()
        result: List[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["release_allowed"] = bool(int(item["release_allowed"]))
            item["consumed"] = bool(int(item["consumed"]))
            try:
                item["record"] = json.loads(str(item.pop("record_json")))
            except json.JSONDecodeError:
                item["record"] = None
            result.append(item)
        return tuple(result)

    # --------------------------------------------------------- trial ledger rows
    def insert_trial_record(
        self,
        *,
        trial_id: str,
        idempotency_key: str,
        shard_id: str,
        tariff_version: int,
        base_lock_rev: int,
        status: str,
        record_json: Dict[str, Any],
        created_at: float,
    ) -> None:
        """Persist a trial calibration booking in the isolated trial ledger table."""
        self._conn.execute(
            "INSERT INTO trial_calibration_records VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0) "
            "ON CONFLICT(trial_id) DO UPDATE SET status=excluded.status, record_json=excluded.record_json",
            (
                trial_id, idempotency_key, shard_id, int(tariff_version), int(base_lock_rev),
                status, json.dumps(record_json, sort_keys=True, ensure_ascii=False, default=str), created_at,
            ),
        )

    def update_trial_status(self, trial_id: str, status: str, receipt: Dict[str, Any] | None = None) -> None:
        """Transition a trial record (e.g. TRIAL_RECORDED -> RELEASED) and stash the receipt."""
        payload: Dict[str, Any] = {"status": status}
        if receipt is not None:
            payload["release_receipt"] = receipt
        self._conn.execute(
            "UPDATE trial_calibration_records SET status = ?, record_json = ?, updated_at = ? "
            "WHERE trial_id = ?",
            (
                status,
                json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str),
                time.time(),
                trial_id,
            ),
        )

    def list_trial_records(self) -> Tuple[Dict[str, Any], ...]:
        rows = self._conn.execute(
            "SELECT trial_id, idempotency_key, shard_id, tariff_version, base_lock_rev, status, "
            "record_json, created_at, updated_at FROM trial_calibration_records ORDER BY created_at ASC"
        ).fetchall()
        return tuple(dict(row) for row in rows)
