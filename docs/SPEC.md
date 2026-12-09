# Functional & Data Specification: icestorage_chiller_inv

## 1. Core Data Contracts

### 1.1 `MeterReading` (`chiller_meter_feed`)
| Field | Type | Description |
| :--- | :--- | :--- |
| `plant_id` | `str` | Central chiller plant identifier |
| `floor_code` | `str` | Commercial tower floor code (e.g. `F01`, `B2`) |
| `unit_id` | `str` | Chiller or ice-tank heat exchanger unit ID |
| `interval_ts` | `int` | 15-minute slot epoch seconds |
| `seq_no` | `int` | Monotonic meter sequence number |
| `tariff_version` | `int` | Active peak/valley tariff rule version |
| `tou_period` | `str` | Time-of-use period (`PEAK`, `FLAT`, `VALLEY`) |
| `cooling_rt` | `float \| None` | Measured cooling tonnage (RT) |
| `chiller_kw` | `float \| None` | Electrical power draw (kW) |
| `ice_melt_ratio` | `float` | Fraction of cooling supplied by ice tank `[0.0, 1.0]` |
| `is_offline` | `bool` | Maintenance / shutdown floor flag |

### 1.2 `ReducedZoneLoad` (`ice_ton_reducer`)
| Field | Type | Description |
| :--- | :--- | :--- |
| `zone_key` | `str` | Target plant/zone grouping key |
| `tariff_version` | `int` | Bound tariff version |
| `active_count` | `int` | Count of unmasked, non-quarantined active slots |
| `offline_count` | `int` | Count of masked maintenance/offline slots |
| `total_cooling_rt` | `float` | Exact reduced active cooling tonnage |
| `total_chiller_kw` | `float` | Exact reduced active chiller electrical load |
| `mean_cooling_rt` | `float` | Active slot mean tonnage |
| `variance_rt` | `float` | Shifted-pivot active tonnage variance |
| `digest` | `str` | SHA-256 hex digest of canonical reduced state |

### 1.3 `LoadModelParams` (`load_decay_accum`)
| Field | Type | Description |
| :--- | :--- | :--- |
| `tariff_version` | `int` | Bound tariff schedule version |
| `step_index` | `int` | Cumulative calibration step counter |
| `cop_weight` | `float` | Calibrated chiller COP weight |
| `ice_melt_bias` | `float` | Ice-tank melt dispatch bias |
| `pump_head_gain` | `float` | Secondary chilled-water pump gain |
| `last_grad_norm` | `float` | Clipped gradient norm of last update |

## 2. HTTP JSON API Specification (`http_api.py`)

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/healthz` | Liveness and WAL store readiness check |
| `GET` | `/routes` | Registered HTTP API route inventory |
| `GET` | `/api/v1/state` | Current tariff version, lock revision, and model parameters |
| `GET` | `/api/v1/ledger` | Cross-version ledger of posted cooling tons (`?tariff_version=&status=`) |
| `POST` | `/api/v1/batches/calibrate` | Validate, mask, reduce, guard, and WAL-commit a meter batch |
| `POST` | `/api/v1/batches/trial-calibrate` | Trial calibration booked only in the isolated trial ledger (`mode:"trial"` also accepted on `/batches/calibrate`) |
| `POST` | `/api/v1/trials/release` | Promote a recorded trial calibration into the official WAL ledger/params |
| `POST` | `/api/v1/shards/retract` | Retract a previously committed shard idempotently |
| `POST` | `/api/v1/tariff/verify` | Verify a tariff publication batch from `readings` or shuffled split `reports` |
| `POST` | `/api/v1/tariff/verify/split` | Verify each split report part and compare its conclusion with the whole batch |
| `GET` | `/api/v1/tariff/verifications` | List verification records with live usability adjudication |
| `POST` | `/api/v1/tariff/verify/assess` | Adjudicate one `verification_id` against current WAL revision/version/batch fingerprint/clock |
| `POST` | `/api/v1/tariff/publish` | Publish a new tariff version (legacy CAS path; optionally pass `verification_id` for the gated flow) |
| `POST` | `/api/v1/tariff/release` | Gated publication: requires a currently-usable PASS verification bound to the expected lock revision |
| `POST` | `/api/v1/tariff/rollback` | Roll back tariff version with `BEGIN IMMEDIATE` optimistic lock |
| `GET` | `/api/v1/probe/parity` | Execute deterministic shuffle/split/scale parity verification |
| `GET` | `/api/v1/probe/verify-bench` | 400-record verification latency/memory SLA probe (`?items=400`) |

Compatibility aliases: `/api/v1/tariffs/verify`, `/api/v1/tariffs/release`, `/api/v1/tariff/verifications` (POST), `/api/v1/verifications`, `/api/v1/tariff/publication/verify`, `/api/v1/tariff/publication/release`, `/api/v1/calibrations/trial`, `/api/v1/trial-calibrate`, `/api/v1/batches/trial-release`, `/api/v1/ledger/summary`, `/api/v1/probe/verify-bench`.

Gate error mapping: unknown verification → HTTP `404 VerificationNotFoundError`; stale/expired/superseded/consumed verification or rejected conclusion → HTTP `409` (`StaleVerificationError` / `VerificationRejectedError`); optimistic lock and stale tariff fence conflicts remain `409`.

### 2.1 Tariff Publication Verification Contract (`tariff_release`)

A verification request carries the proposed `TariffSchedule`, `cutoff_ts`, and either a full `readings` list or `reports` (each `{report_id, sequence, readings}`) of one logical batch. The service canonicalizes all slots through M1, masks/scales through M2, folds with the M3 high-precision reducer, runs the M5 drift gate under the **proposed** schedule, and additionally folds every split part independently to prove split-vs-whole digest/aggregate parity.

The returned `VerificationRecord` is deterministic and contains: `verification_id`, `batch_id`, `batch_digest` (canonical feed fingerprint), `zone_digest`, `target_version`/`rule_digest`, `base_active_version`/`base_lock_rev` (WAL binding at issue time), `created_at`/`expires_at`/`ttl_seconds` (publication time limit), `conclusion` (`PASS`/`REJECT`), `release_allowed`, counts and totals, `split_consistent`/`split_max_rt_delta`, per-check `checks`, `reasons`, and a binding `token`.

Usability adjudication (`assess`) returns one of `USABLE`, `EXPIRED`, `LOCK_STALE`, `ACTIVE_VERSION_CHANGED`, `ROLLED_BACK`, `BATCH_SUPERSEDED`, `TARIFF_DIGEST_MISMATCH`, `CONSUMED`, `REJECTED`. A verification is usable only when its TTL has not elapsed, its WAL `lock_rev` (and active version, with rollback audit detection) still match, the proposed rule digest is unchanged, and the canonical batch fingerprint is unchanged — newly arrived meters that extend the batch flip the old record to `BATCH_SUPERSEDED`, and the system lists which records remain usable.

The trial ledger stores `TrialCalibrationRecord` results (computed reduced load, would-be params, verdict, base revision) keyed by idempotency key. Trial execution uses isolated guard/reducer instances and restores the live accumulator vector; `release_trial` commits through the same WAL `commit_calibration_step` CAS path and only then promotes the shard into the live reducer registry and active parameters.

The verification SLA probe reports `elapsed_ms` and tracemalloc `peak_bytes`/`peak_kib`; the acceptance bounds are **400 records ≤ 120 ms and ≤ 3 MiB** (`VERIFICATION_TIME_LIMIT_MS`, `VERIFICATION_MEMORY_LIMIT_BYTES`).

Unknown routes return HTTP `404` with `{"error": "not_found", "path": "<path>", "method": "<METHOD>"}`.

## 3. CLI Subcommands (`cli.py`)

- `demo`: Runs an end-to-end multi-floor calibration scenario verifying shuffle/micro-batch parity, offline masking, and WAL commit/rollback, printing JSON summary.
- `bench --items N`: Streams `N` synthetic multi-floor telemetry records through the pipeline while sampling `tracemalloc` peak memory and wall latency.
- `verify-bench --items 400 [--seed 9610]` (aliases `verify`, `verify-sla`): Runs the bounded verification SLA probe and prints `elapsed_ms`, `peak_kib`, limits, and `passed`.
- `release-replay` (alias `release-demo`): Replays cross-version ledger visibility, shuffled split-report parity, gated verification release, trial isolation/release, concurrent-calibration staleness, TTL expiry, batch supersession by newly arrived meters, rollback invalidation, and the 400-record SLA; prints `all_release_guards_verified`.
- `fault-replay`: Replays optimistic lock conflicts, duplicate idempotency keys, stale tariff version fencing, future-interval leakage, late-shard retraction, and cross-module rollback.
- `serve --host 0.0.0.0 --port 8000`: Launches `ThreadingHTTPServer` until interrupted.
