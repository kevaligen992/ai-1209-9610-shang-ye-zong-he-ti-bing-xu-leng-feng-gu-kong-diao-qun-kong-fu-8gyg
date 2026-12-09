"""Contracts for tariff publication verification, split-report release gate, and trial ledger.

This M8 subsystem sits on top of M1-M7 and codifies the publication workflow:

* a peak/valley tariff change must be backed by a deterministic *verification* of the
  meter batch (order/split invariant, tariff fence, thermal drift gate);
* reports of one batch may arrive shuffled and split across requests, and the release
  conclusion of the split views must equal the conclusion of the whole batch;
* verifications are bound to the WAL lock revision / active version, the canonical batch
  fingerprint, the proposed rule digest, and a finite publication time limit;
* trial calibrations are booked into an isolated trial ledger and never mutate the live
  parameters or the official ledger until an explicit release.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Tuple

from icestorage_chiller_inv.chiller_meter_feed.contracts import MeterReading
from icestorage_chiller_inv.load_decay_accum.contracts import LoadModelParams

#: Verification conclusion constants.
CONCLUSION_PASS = "PASS"
CONCLUSION_REJECT = "REJECT"

#: Verification usability states returned by the validity adjudicator.
VALID_USABLE = "USABLE"
VALID_EXPIRED = "EXPIRED"
VALID_LOCK_STALE = "LOCK_STALE"
VALID_ACTIVE_VERSION_CHANGED = "ACTIVE_VERSION_CHANGED"
VALID_ROLLED_BACK = "ROLLED_BACK"
VALID_BATCH_SUPERSEDED = "BATCH_SUPERSEDED"
VALID_TARIFF_DIGEST_MISMATCH = "TARIFF_DIGEST_MISMATCH"
VALID_CONSUMED = "CONSUMED"
VALID_REJECTED = "REJECTED"
VALID_UNKNOWN = "UNKNOWN"

#: Trial ledger lifecycle states.
TRIAL_RECORDED = "TRIAL_RECORDED"
TRIAL_RELEASED = "RELEASED"
TRIAL_DISCARDED = "DISCARDED"

#: Hard non-functional SLA for verifying a full 400-record batch.
VERIFICATION_ITEM_LIMIT = 400
VERIFICATION_TIME_LIMIT_MS = 120.0
VERIFICATION_MEMORY_LIMIT_BYTES = 3 * 1024 * 1024  # 3 MiB
DEFAULT_VERIFICATION_TTL_SECONDS = 300.0


class TariffReleaseError(RuntimeError):
    """Base class for tariff publication verification/release failures."""


class VerificationRequiredError(TariffReleaseError):
    """Raised when a gated tariff publication is attempted without a usable verification."""


class VerificationRejectedError(TariffReleaseError):
    """Raised when the referenced verification conclusion is REJECT and cannot authorize release."""


class StaleVerificationError(TariffReleaseError):
    """Raised when a verification is expired, superseded, or bound to a stale WAL revision."""


class VerificationNotFoundError(TariffReleaseError, KeyError):
    """Raised when no verification record exists for the supplied id."""


class TrialCalibrationNotFoundError(TariffReleaseError, KeyError):
    """Raised when no trial calibration record exists for the supplied trial id."""


@dataclass(frozen=True)
class ReportPart:
    """One split report belonging to a single logical meter batch."""

    report_id: str
    readings: Tuple[MeterReading, ...]
    sequence: int = 0

    def __post_init__(self) -> None:
        if not self.report_id:
            raise ValueError("report_id is required")
        if self.sequence < 0:
            raise ValueError("sequence must be non-negative")


@dataclass(frozen=True)
class VerificationCheck:
    """Single deterministic verification check with machine-readable detail."""

    name: str
    passed: bool
    detail: str = ""
    measured: Dict[str, float] = field(default_factory=dict)


@dataclass(frozen=True)
class VerificationRecord:
    """Immutable result of verifying one canonical meter batch against a proposed tariff."""

    verification_id: str
    idempotency_key: str
    batch_id: str
    target_version: int
    rule_digest: str
    base_active_version: int
    base_lock_rev: int
    created_at: float
    expires_at: float
    ttl_seconds: float
    conclusion: str
    release_allowed: bool
    record_count: int
    active_count: int
    offline_count: int
    quarantined_count: int
    duplicate_dropped: int
    batch_digest: str
    zone_digest: str
    total_cooling_rt: float
    total_chiller_kw: float
    mean_cooling_rt: float
    variance_rt: float
    estimated_cost_cny: float
    split_consistent: bool
    split_max_rt_delta: float
    checks: Tuple[VerificationCheck, ...]
    reasons: Tuple[str, ...]
    token: str
    deduplicated: bool = False
    consumed: bool = False


@dataclass(frozen=True)
class VerificationValidity:
    """Adjudicated usability of a verification against the current system context."""

    verification_id: str
    usable: bool
    state: str
    checked_at: float
    reasons: Tuple[str, ...]


@dataclass(frozen=True)
class BatchFingerprint:
    """Latest canonical fingerprint of a logical batch after report arrivals."""

    batch_id: str
    digest: str
    record_count: int
    report_count: int
    updated_at: float


@dataclass(frozen=True)
class ReportSubmission:
    """Outcome of ingesting one out-of-order split report part."""

    batch_id: str
    report_id: str
    sequence: int
    accepted: bool
    report_count: int
    accumulated_records: int
    batch_digest: str
    updated_at: float


@dataclass(frozen=True)
class SplitVerificationReport:
    """Whole-batch versus per-part verification comparison for a split report set."""

    batch_id: str
    full: VerificationRecord
    parts: Tuple[VerificationRecord, ...]
    combined_release_allowed: bool
    full_release_allowed: bool
    consistent: bool
    aggregate_rt_matches: bool
    digest_matches: bool
    max_rt_delta: float
    mismatches: Tuple[str, ...]


@dataclass(frozen=True)
class TrialCalibrationRecord:
    """A calibration result booked into the trial ledger without touching live state."""

    trial_id: str
    idempotency_key: str
    shard_id: str
    zone_key: str
    tariff_version: int
    base_lock_rev: int
    created_at: float
    status: str
    deduplicated: bool
    record_count: int
    active_count: int
    total_cooling_rt: float
    reduced_digest: str
    updated_params: LoadModelParams
    verdict_allowed: bool
    verdict_reason: str
    reduced: Any = None
    contribution: Any = None
    verdict: Any = None
    released_receipt: Dict[str, Any] | None = None


@dataclass(frozen=True)
class VerificationPerformanceReport:
    """Resource/latency profile for verifying a fixed-size batch under the SLA."""

    item_count: int
    elapsed_ms: float
    peak_bytes: int
    peak_kib: float
    time_limit_ms: float
    memory_limit_bytes: int
    within_time_limit: bool
    within_memory_limit: bool
    conclusion: str
    release_allowed: bool
    passed: bool
    batch_digest: str

    @property
    def peak_memory_bytes(self) -> int:
        """Alias for :attr:`peak_bytes` (traced peak allocation in bytes)."""
        return self.peak_bytes

    @property
    def peak_memory_kib(self) -> float:
        """Alias for :attr:`peak_kib`."""
        return self.peak_kib

    @property
    def time_limit_seconds(self) -> float:
        """Return the latency bound expressed in seconds."""
        return self.time_limit_ms / 1000.0

    @property
    def memory_limit_mib(self) -> float:
        """Return the memory bound expressed in MiB."""
        return self.memory_limit_bytes / (1024.0 * 1024.0)
