"""Contracts for SQLite WAL BMS snapshot persistence, optimistic locking, and rollback."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Tuple

from icestorage_chiller_inv.load_decay_accum.contracts import LoadModelParams
from icestorage_chiller_inv.tariff_drift_guard.contracts import TariffSchedule


class OptimisticLockError(RuntimeError):
    """Raised when expected_lock_rev does not match the current SQLite WAL control state."""


class VersionConflictError(RuntimeError):
    """Raised when a commit or rollback targets an incompatible or unknown tariff version."""


@dataclass(frozen=True)
class SnapshotState:
    """Current persistent BMS tariff schedule, model checkpoint, and lock revision."""

    active_version: int
    lock_rev: int
    schedule: TariffSchedule
    params: LoadModelParams
    committed_shard_count: int
    wal_mode: str


@dataclass(frozen=True)
class CommitReceipt:
    """Result of committing a calibrated cooling-load shard under optimistic locking."""

    idempotency_key: str
    deduplicated: bool
    shard_id: str
    tariff_version: int
    new_lock_rev: int
    step_index: int
    zone_digest: str


@dataclass(frozen=True)
class RetractionReceipt:
    """Result of marking a committed shard as retracted in the WAL ledger."""

    idempotency_key: str
    deduplicated: bool
    shard_id: str
    tariff_version: int
    existed: bool
    new_lock_rev: int


@dataclass(frozen=True)
class RollbackReceipt:
    """Result of rolling back tariff version and marking superseded artifacts ROLLED_BACK."""

    idempotency_key: str
    deduplicated: bool
    from_version: int
    to_version: int
    new_lock_rev: int
    restored_schedule: TariffSchedule
    restored_params: LoadModelParams
    rolled_back_shards: int
    rolled_back_checkpoints: int


@dataclass(frozen=True)
class WalAuditEntry:
    """Persistent WAL audit journal entry."""

    seq: int
    event_type: str
    tariff_version: int
    lock_rev: int
    detail_json: str
    created_at: float


@dataclass(frozen=True)
class LedgerEntry:
    """One posted shard ledger row with its parsed cooling-tonnage amount."""

    tariff_version: int
    shard_id: str
    zone_key: str
    status: str
    cooling_rt: float
    zone_digest: str
    commit_rev: int


@dataclass(frozen=True)
class LedgerVersionTotal:
    """Per-tariff-version ledger totals so historical posted cold tons stay visible."""

    tariff_version: int
    committed_shards: int
    committed_cooling_rt: float
    retracted_shards: int
    retracted_cooling_rt: float
    rolled_back_shards: int
    rolled_back_cooling_rt: float


@dataclass(frozen=True)
class LedgerSummary:
    """Cross-version accounting summary of every posted cooling-tonnage shard."""

    total_committed_shards: int
    total_committed_cooling_rt: float
    total_retracted_shards: int
    total_retracted_cooling_rt: float
    total_rolled_back_shards: int
    total_rolled_back_cooling_rt: float
    versions: Tuple[LedgerVersionTotal, ...]
