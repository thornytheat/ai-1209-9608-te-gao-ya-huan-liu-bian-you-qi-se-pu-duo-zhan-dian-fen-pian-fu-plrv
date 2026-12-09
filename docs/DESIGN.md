# Architecture & Design: `hvdc_dga_fusion`

## 1. Subsystem Decomposition

The codebase is organized as seven decoupled domain subpackages under `src/hvdc_dga_fusion/` plus a top-level coordinator, HTTP API, and CLI runner. Cross-subpackage imports are strictly acyclic and pass exclusively through public `__init__.py`, `contracts.py`, or `service.py` interfaces.

1. `substation_gas_feed`: Parses raw substation DGA telemetry payloads, slices micro-batches, applies causal timestamp cutoffs, enforces canonical `(station_id, sample_ts_ms, seq_id)` ordering, and annotates offline calibration slots and dead-channel masks.
2. `dead_sensor_zero`: Binds active `CalibrationSnapshot` baselines and scales, isolates missing sentinels and masked slots so they contribute strictly zero weight, computes centered statistics without large-offset cancellation loss, and guards zero-variance or extreme-magnitude inputs.
3. `dga_ratio_reducer`: Derives stabilized HVDC gas ratios (`CH4/H2`, `C2H2/C2H4`, `C2H4/C2H6`, `CO/H2`) and high-precision multi-station partial reductions that combine associatively across stations and batch boundaries.
4. `oil_fault_accum`: Maps reduced DGA feature summaries to 4-class fault logits (`normal`, `partial_discharge`, `thermal_overheat`, `arc_discharge`), performs stable probability normalization, applies L2 norm clipping and exponential decay, and isolates version-tagged accumulators.
5. `gas_outlier_arbiter`: Evaluates converter switching-transient gas spikes against sustained incipient fault profiles, attenuates isolated transient glitches without dropping true multi-gas fault signatures, and enforces the active calibration version fence.
6. `grid_ckpt_ledger`: Persists calibration versions, committed shard receipts (with their original decision payloads), received-but-uncommitted ingest batches, fault weight snapshots, and shard retraction records in SQLite WAL with `BEGIN IMMEDIATE` optimistic locking, idempotency keys, and version rollback propagation.
7. `chroma_replay_bench`: Executes 5-mode numerical parity checks (single, micro-batch, full-batch, shuffled, calibration-padded), measures linear throughput, P95 latency, `tracemalloc` peak memory footprint, and the micro-vs-full 2× time/memory budget.

## 2. Cross-Subsystem State & Version Propagation

```
grid_ckpt_ledger (active calib_version, lock_rev, ingest journal, decision store)
   ├──> dead_sensor_zero (version-bound baselines & scales)
   │       └──> dga_ratio_reducer (canonical multi-station sufficient stats)
   │               └──> oil_fault_accum (version-tagged clipped weight delta)
   │                       └──> gas_outlier_arbiter (transient gate, version fence, shift scope)
   └──<─────────────────────────── coordinator commit / rollback / retract / resume
```

### Commit Ordering (exactly-once fusion)

`HvdcDgaCoordinator.fuse_station_records` executes in strict order:

1. **Replay check**: a `commit_id` that already has a stored decision returns it verbatim (`deduplicated=true`) — no recomputation, no re-application.
2. **Intake journal**: otherwise the order's original payload is journaled in `ingest_batches` (`received`); a pending journal entry for the same `commit_id` takes precedence over freshly supplied records so the resumed output equals the original order （原单）.
3. **Compute & preview**: reduction, arbitration, and the weight delta are computed, and the post-commit score is previewed purely (`OilFaultAccumulator.preview_apply`) without mutating any in-memory state.
4. **Durable commit**: `commit_fusion_snapshot` stores weights + decision payload and closes the intake journal entry in one `BEGIN IMMEDIATE` transaction; only then is the delta applied to the in-memory accumulator. A failed commit therefore never diverges from the ledger.
5. **Resume**: `resume_pending_shards` replays every journal entry still in `received` status through the same idempotent path — recovered shards are output exactly once.

### Shift-Scope Arbitration

`GasOutlierArbiter.arbitrate_shift_scope` fixes the current shift's output scope for sparse-station sites: causal at the shift cutoff, strictly local (absent stations are reported, never back-filled from neighbor stations), deterministic (canonically sorted), and non-blocking (coverage < 1 does not delay shift handover).

When `grid_ckpt_ledger` executes a calibration rollback (for example, reverting `calib-v3` back to `calib-v2`) or retracts a late faulty station shard:
1. The ledger updates the active version pointer and marks superseded version commits or retracted shard records inactive inside a single `BEGIN IMMEDIATE` transaction.
2. `gas_outlier_arbiter` updates its version fence so any in-flight batch carrying a superseded `calib_version` or retracted `shard_id` is rejected before weight commit.
3. `oil_fault_accum` restores its accumulator matrix from the target snapshot checkpoint and discards all unmerged deltas bound to invalidated versions, preventing stale state leakage.

## 3. Idempotent Commit & Intake Resume Pipeline

```
fuse_station_records(records, commit_id)
   ├── get_committed_replay(commit_id) ── hit ──> return stored original decision (deduplicated)
   ├── get_pending_ingest(commit_id) ─── hit ──> adopt originally received payload (原单)
   ├── begin_ingest(commit_id, payload)         # journal received shards (status='received')
   ├── normalize -> reduce -> arbitrate -> compute_delta -> preview_apply (pure, no mutation)
   ├── commit_fusion_snapshot(..., decision_payload)   # BEGIN IMMEDIATE; dedup-guarded;
   │                                                  # marks ingest batch 'committed' atomically
   │       ├── deduplicated ──> return stored original decision
   │       └── committed ─────> apply_delta to in-memory accumulator (post-durable only)
   └── resume_pending_shards(): replays every 'received' batch exactly once
```

- The accumulator is mutated **only after** the ledger commit is durable, so a failed commit (optimistic-lock conflict, fence rejection) can never diverge from the ledger.
- `snapshot_commits.decision_json` persists the original discrimination (summary, arbitration, fault score); retries replay it byte-identically, even across restarts.
- `ingest_batches` journals received-but-uncommitted shard batches with their original payload, so crash resume finds and finishes them exactly once.

## 4. Linear Complexity Guarantees

- Telemetry slicing, masking, and canonical sorting run in `O(N log N)` for multi-station ordering and `O(N)` for reduction and accumulation, avoiding quadratic re-scans of historical buffers.
- High-precision sufficient statistics use fixed-size per-channel state (`O(C)` memory where `C=6` gas channels), keeping memory bounded across large stream counts.
- Shuffled micro-batch execution of a 400-frame shift stays within 2× of the full-batch run for both elapsed time and peak `tracemalloc` memory (`run_microbatch_budget_probe`, wired into `run_linear_benchmark` and `bench --items 400`).
