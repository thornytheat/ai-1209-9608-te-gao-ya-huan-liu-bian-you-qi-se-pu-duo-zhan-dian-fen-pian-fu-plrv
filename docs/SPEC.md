# Technical Specification: `hvdc_dga_fusion`

## 1. Domain Data Contracts

### 1.1 Telemetry Frame (`GasTelemetrySample`)
- `station_id`: substation identifier (e.g., `"CS-01"`, `"CS-02"`).
- `transformer_id`: converter transformer unit identifier.
- `sample_ts_ms`: UTC millisecond timestamp of oil-gas sampling.
- `seq_id`: monotonic sequence number within station chromatograph.
- `shard_id`: transport shard identifier for idempotency and retraction.
- `concentrations_ppm`: mapping across `h2`, `ch4`, `c2h2`, `co`, `c2h4`, `c2h6` (floats or `None`).
- `is_calibration_slot`: boolean marking offline carrier-gas / standard-gas check frames.
- `slot_mask`: `1` for active online telemetry, `0` for padded/empty carrier frames.

### 1.2 Calibration Version Snapshot (`CalibrationSnapshot`)
- `calib_version`: version identifier string (e.g., `"calib-v1"`, `"calib-v2"`).
- `baselines_ppm`: per-gas baseline offsets in ppm.
- `scales_ppm`: per-gas scaling denominators in ppm.
- `decay_factor`: exponential decay factor applied per commit step (`(0, 1]`).
- `clip_norm`: L2 norm threshold for accumulated classifier weight updates.
- `lock_rev`: monotonic integer revision for optimistic concurrency control.

## 2. Numerical & Causal Invariants

1. **Zero-Contribution Masking**: Any sample with `is_calibration_slot=True`, `slot_mask == 0`, or channels equal to configured sentinel values (`-9999.0`, `-999.0`, `None`, `NaN`, `Inf`) must contribute `0` weight to active channel counts, centered moment sums, gas ratio accumulators, and classifier weight updates.
2. **Causal Cutoff**: When `cutoff_ts_ms` is specified, frames with `sample_ts_ms > cutoff_ts_ms` are excluded prior to normalization and reduction.
3. **Batch & Order Invariance**: Given a fixed active set of valid frames and active `calib_version`, the reduced feature vector and classifier weight update must match across:
   - Single-item streaming (`batch_size=1`)
   - Arbitrary micro-batch slicing (`batch_size=k`)
   - Full-batch execution (`batch_size=N`)
   - Arbitrary input permutation / multi-station shard interleaving
   - Arbitrary insertion of masked calibration/padding slots
4. **Scale & Offset Stability**: Constant background offsets up to `1e9` ppm, degenerate zero-variance channels, and extreme concentrations (`1e-160` to `1e150` ppm) must never yield `NaN`, `Inf`, or `ZeroDivisionError`.
5. **Version & Retraction Isolation**: Rolling back `calib_version` or retracting a committed `shard_id` invalidates accumulated deltas created under the superseded version or retracted shard and fences stale updates from further commit.

## 3. Persistence & Concurrency Semantics

- SQLite database uses `PRAGMA journal_mode=WAL` and `PRAGMA synchronous=NORMAL`.
- All state-mutating commits execute under `BEGIN IMMEDIATE` and verify `expected_lock_rev == current_lock_rev`; mismatches raise `OptimisticLockConflict`.
- Repeated submissions with an identical `commit_id` return the previously recorded commit receipt without re-applying classifier weight deltas.

## 4. Idempotent Replay, Intake Resume & Shift Arbitration

1. **Original-Decision Replay**: Every fusion commit persists its full decision payload (feed report, reduced summary, arbitration, fault score) under `commit_id`. Any retry of the same `commit_id` — with identical, altered, or restarted input — returns the originally committed decision with `deduplicated=true`; the ledger weights, lock revision, and accumulator step count remain untouched.
2. **Commit-Before-Apply**: The in-memory fault accumulator is mutated only after the ledger commit is durable. A failed commit (optimistic-lock conflict, fence rejection) leaves the accumulator byte-identical to the ledger state.
3. **Received-Shard Journaling**: Each intake order is journaled in `ingest_batches` (status `received`) before fusion and atomically marked `committed` inside the commit transaction. After an interruption, `resume_pending_shards` (or `POST /api/v1/ingest/resume`) re-runs exactly the received-but-uncommitted batches from their original payloads — no shard is output twice and none is lost.
4. **Shift Output Arbitration**: `plan_shift_output` (or `POST /api/v1/shifts/arbitrate`) fixes the current shift's output scope causally at `shift_cutoff_ts_ms`: only locally received shards at or before the cutoff are in scope, late shards are deferred to the next shift, and absent (sparse) stations are reported — never imputed from neighbor-station data, so local gas ratios stay unbiased.
5. **Micro-Batch Resource Budget**: For a 400-record run, shuffled micro-batch fusion must match the full batch feature-for-feature while keeping elapsed time and peak `tracemalloc` memory within 2× of the full-batch execution (`run_microbatch_budget_probe`, enforced inside `run_linear_benchmark`).
