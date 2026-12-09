# System Design: icestorage_chiller_inv

## 1. Subsystem Topology & Dependency DAG

The codebase enforces a strict directed acyclic graph across eight physically isolated subpackages under `src/icestorage_chiller_inv/`. Cross-module imports only cross public facades (`__init__.py`, `contracts.py`, `service.py`).

```
chiller_meter_feed
       │
       ▼
offpeak_slot_mask
       │
       ▼
ice_ton_reducer ◄──────┐
       │               │
       ▼               │
load_decay_accum       │
       │               │
       ▼               │
tariff_drift_guard     │
       │               │
       ▼               │
bms_snapshot_wal ──────┘ (rollback invalidation coordinated via coordinator.py)
       │
       ▼
chill_order_probe
       │
       ▼
tariff_release (M8: publication verification, split-report parity,
                 validity/TTL fencing, trial ledger, gated release)
       │  binds to bms_snapshot_wal lock_rev / active version / batch digest
       ▼
coordinator.py + http_api.py + cli.py
```

`tariff_release` is a read-mostly verification workflow plus an isolated trial ledger; the only path that activates a new tariff through it is `Coordinator.release_tariff`, which re-adjudicates the verification against live WAL state and then hands the CAS publication to `bms_snapshot_wal` inside `BEGIN IMMEDIATE`. Compatibility facade packages (`tariff_verification`, `tariff_publication`, `tariff_publish_gate`, `tariff_release_verifier`) alias the same modules/objects.

## 2. Numerical Invariance Mechanics

### 2.1 Canonical Key Folding & High-Precision Summation
Floating-point addition is non-associative. To guarantee identical outcomes across single-item streaming, micro-batches, arbitrary arrival shuffles, and multi-plant shard splits:
1. Every valid cooling slot carries a unique canonical key `(tariff_version, interval_ts, plant_id, floor_code, unit_id, seq_no)`.
2. Leaf contributions are converted into fixed-scale decimal values (`Decimal` with 28-digit context) and folded in canonical key order, or accumulated using a two-component compensated accumulator `(sum_hi, sum_lo)` paired with exact key deduplication.
3. Shard merges combine canonicalized summaries rather than raw arrival order, making tree reduction depth and micro-batch boundaries transparent.

### 2.2 Large-Offset Cancellation & Extreme-Scale Normalization
Chiller telemetry often mixes large cumulative thermal offsets (e.g., `1e12 + 0.25` RT) or extreme fault-test scales (`1e-120` to `1e120`):
- **Offset shifting**: `offpeak_slot_mask` subtracts an exact deterministic anchor (first active slot value or high-precision mean) before squaring deviations, preventing catastrophic mantissa loss.
- **Exponent scaling**: Deviations are divided by `scale = max(|x_i - anchor|)` prior to accumulating squared deviations, then rescaled cleanly, avoiding `inf` overflow and `0.0` underflow.
- **Degenerate guard**: When `active_count == 0` or scaled variance falls below `variance_eps`, normalized outputs emit `0.0` with `is_degenerate=True`.

### 2.3 Offline Floor Masking & Future-Window Cutoff
- Floors marked `is_offline=True` or carrying missing sentinels (`None`, `NaN`, `Inf`, `-9999.0`) receive weight `0.0` and are excluded from active counts and deviation moments.
- Telemetry with `interval_ts > cutoff_ts` is rejected into a quarantined list before normalization so future cooling schedules never leak into the current calibration window.

### 2.4 Bounded Thermal Spike Gate & Stale Tariff Fence
- `tariff_drift_guard` evaluates load residuals using a max-shifted logarithmic gate so arbitrarily large spikes saturate smoothly without `OverflowError`.
- Each batch is checked against the active `tariff_version` and `rule_digest`. Superseded versions are blocked before parameter updates.

## 3. SQLite WAL Concurrency & Cross-Module Rollback

- `bms_snapshot_wal` opens SQLite with `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`, and `PRAGMA foreign_keys=ON`.
- All state transitions execute inside `BEGIN IMMEDIATE` transactions checking `expected_lock_rev`. Conflicting concurrent writers raise `OptimisticLockError`.
- Every calibration or retraction request includes an `idempotency_key` stored in `idempotency_keys`; duplicate submissions return the stored commit receipt without re-applying gradients or tonnage.
- When `rollback_tariff_version` executes, `bms_snapshot_wal` restores the target tariff rule and checkpoint, marks downstream records as `ROLLED_BACK`, and `coordinator.py` propagates state reset across `tariff_drift_guard`, `load_decay_accum`, and `ice_ton_reducer` so stale accumulated buffers cannot leak into subsequent batches.

## 4. Tariff Publication Verification & Release Gate (M8 `tariff_release`)

### 4.1 Cross-version ledger visibility
`shard_ledger` is keyed by `(tariff_version, shard_id)` and already retains every posted shard; `SnapshotState.committed_shard_count` is intentionally active-version scoped for the control plane. `BmsSnapshotWalService.list_ledger_entries` / `ledger_summary` add an accounting view that parses the stored reduced JSON and aggregates `COMMITTED` / `RETRACTED` / `ROLLED_BACK` tonnage **per tariff version and across all versions**, so a peak/valley switch never makes already-booked cold tons disappear from the ledger (`GET /api/v1/ledger`).

### 4.2 Split-report conclusion invariance
Each verification canonicalizes the union of reports with the M1 feed (canonical key sort + dedup + future quarantine), then runs M2/M3. For split inputs every part is reduced independently and its `PlantShardContribution` is merged through the same associative moment merge used by micro-batch parity; the check `split_report_parity` requires equal active/offline counts, equal `zone_digest`, and `|Δtotal_rt| ≤ 1e-9`. Because the conclusion is a pure function of the canonical union fingerprint and deterministic checks, arrival permutation and split boundaries cannot change `PASS`/`REJECT`.

### 4.3 Verification bindings and validity state machine
A `VerificationRecord` binds five context anchors: canonical `batch_digest`, proposed `rule_digest`/`target_version`, `base_active_version`, `base_lock_rev`, and `created_at`+`ttl_seconds` (`expires_at`). `TariffReleaseService.assess` adjudicates in priority order: consumed → rollback audit seen → lock revision/active version drift (`LOCK_STALE` / `ACTIVE_VERSION_CHANGED`) → rule digest change → batch fingerprint change (`BATCH_SUPERSEDED`, driven by `submit_report` arrivals or re-verification of an extended batch) → TTL expiry (`EXPIRED`) → rejected conclusion (`REJECTED`) → `USABLE`. `Coordinator.release_tariff` performs this adjudication immediately before `publish_tariff_version`; the WAL `expected_lock_rev` CAS inside `BEGIN IMMEDIATE` closes the race window between assessment and commit, so a concurrent calibration or rollback can never let an old verification activate a new version.

### 4.4 Trial ledger vs. in-use state
`trial_calibrate_batch` executes the identical pipeline with throwaway `TariffDriftGuardService` and `IceTonReducerService` instances and restores the live `LoadDecayAccumService` vector after `fold_and_apply`; it only writes a `TrialCalibrationRecord` (in-memory registry plus `trial_calibration_records` SQLite table), consuming no lock revision and touching neither `bms_control_state` nor `shard_ledger`. `release_trial_calibration` then commits the stored result through `commit_calibration_step` (verdict/version/CAS enforced), promotes the stored contribution into the live reducer registry, and rebinds active parameters — unreleased trials therefore cannot alter in-use parameters or the official ledger.

### 4.5 Bounded verification SLA
The SLA probe times only the canonical verification build (no registry persistence) and samples `tracemalloc` peak after `reset_peak`; the 400-record path measures roughly 20 ms and ~0.3 MiB on the reference environment, far inside the contractual **120 ms / 3 MiB** bounds, with `VerificationPerformanceReport.passed` requiring both resource limits and a `PASS` conclusion.
