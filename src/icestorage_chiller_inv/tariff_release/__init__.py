"""M8 tariff publication verification and release gate.

Public facade for the order/split-invariant tariff verification service, verification
validity adjudication (TTL, WAL revision fence, batch fingerprint supersession), the
isolated trial calibration ledger, and the 400-record / 120ms / 3MiB SLA probe.
"""

from __future__ import annotations

from .contracts import (
    CONCLUSION_PASS,
    CONCLUSION_REJECT,
    DEFAULT_VERIFICATION_TTL_SECONDS,
    TRIAL_DISCARDED,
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
    VERIFICATION_ITEM_LIMIT,
    VERIFICATION_MEMORY_LIMIT_BYTES,
    VERIFICATION_TIME_LIMIT_MS,
    BatchFingerprint,
    ReportPart,
    ReportSubmission,
    SplitVerificationReport,
    StaleVerificationError,
    TariffReleaseError,
    TrialCalibrationNotFoundError,
    TrialCalibrationRecord,
    VerificationCheck,
    VerificationNotFoundError,
    VerificationPerformanceReport,
    VerificationRejectedError,
    VerificationRecord,
    VerificationRequiredError,
    VerificationValidity,
)
from .service import (
    SPLIT_RT_TOLERANCE,
    TariffReleaseService,
    coerce_meter_readings,
    coerce_report_part,
)

__all__ = [
    # constants
    "CONCLUSION_PASS",
    "CONCLUSION_REJECT",
    "DEFAULT_VERIFICATION_TTL_SECONDS",
    "TRIAL_RECORDED",
    "TRIAL_RELEASED",
    "TRIAL_DISCARDED",
    "VALID_USABLE",
    "VALID_EXPIRED",
    "VALID_LOCK_STALE",
    "VALID_ACTIVE_VERSION_CHANGED",
    "VALID_ROLLED_BACK",
    "VALID_BATCH_SUPERSEDED",
    "VALID_TARIFF_DIGEST_MISMATCH",
    "VALID_CONSUMED",
    "VALID_REJECTED",
    "VALID_UNKNOWN",
    "VERIFICATION_ITEM_LIMIT",
    "VERIFICATION_TIME_LIMIT_MS",
    "VERIFICATION_MEMORY_LIMIT_BYTES",
    "SPLIT_RT_TOLERANCE",
    # errors
    "TariffReleaseError",
    "VerificationRequiredError",
    "VerificationRejectedError",
    "StaleVerificationError",
    "VerificationNotFoundError",
    "TrialCalibrationNotFoundError",
    # contracts
    "ReportPart",
    "ReportSubmission",
    "BatchFingerprint",
    "VerificationCheck",
    "VerificationRecord",
    "VerificationValidity",
    "SplitVerificationReport",
    "TrialCalibrationRecord",
    "VerificationPerformanceReport",
    # service / helpers
    "TariffReleaseService",
    "coerce_meter_readings",
    "coerce_report_part",
]
