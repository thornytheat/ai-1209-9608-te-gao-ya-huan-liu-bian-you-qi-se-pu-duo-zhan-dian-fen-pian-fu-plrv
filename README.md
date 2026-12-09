> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# HVDC Converter Transformer DGA Multi-Station Shard Fusion

`hvdc_dga_fusion` is a pure Python 3.11 standard-library engine for multi-station dissolved gas analysis (DGA: `H2`, `CH4`, `C2H2`, `CO`, `C2H4`, `C2H6`) across ultra-high-voltage direct current (HVDC) converter transformers. It aggregates online oil-chromatograph telemetry shards across substations, masks offline calibration slots and faulty sensor sentinels, reduces cross-station gas ratios deterministically, accumulates fault-classifier weights, and synchronizes calibration snapshots via an optimistic-locked SQLite WAL ledger.

## Quick Start (Local Pure Python 3.11)

Zero third-party dependencies — run directly with Python 3.11 standard library:

```bash
# 1. Run full sub-second unit test suite
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src pytest -q

# 2. Probe CLI pipelines and benchmarks directly
PYTHONPATH=src python3 -m hvdc_dga_fusion.cli demo
PYTHONPATH=src python3 -m hvdc_dga_fusion.cli bench --items 400
PYTHONPATH=src python3 -m hvdc_dga_fusion.cli fault-replay

# 3. Start local stdlib HTTP API server
PYTHONPATH=src python3 -m hvdc_dga_fusion.cli serve --host 0.0.0.0 --port 8000
```

## Capabilities

- **Zero external dependencies**: built strictly on the Python 3.11 standard library (`sqlite3`, `decimal`, `math`, `http.server`, `argparse`, `unittest`, `tracemalloc`).
- **Deterministic batch & shard parity**: single-sample streaming, micro-batching, full-batch aggregation, arbitrary record shuffles, and padded calibration batches converge to identical reduced feature summaries and updated fault weights — through the coordinator, the ledger, and the HTTP API alike.
- **Idempotent order replay**: every fusion order is committed under a unique `commit_id`; a lost receipt or client retry returns the originally committed discrimination (gas ratios, fault weights, predicted class) without re-applying weight deltas, even across process restarts.
- **Crash-safe intake resume**: received station shard batches are journaled in the ledger before fusion; after an interruption, `resume_pending_shards` (or `POST /api/v1/ingest/resume`) finds received-but-uncommitted shards and completes them exactly once from the original payload.
- **Shift-scope arbitration for sparse stations**: `plan_shift_output` (or `POST /api/v1/shifts/arbitrate`) fixes the current shift's output scope at the handover cutoff — absent stations are reported, never imputed from neighbor stations, and late shards are deferred to the next shift, keeping local gas ratios unbiased.
- **Strict slot & causal isolation**: offline chromatograph calibration slots, sentinel-masked dead channels, and future-timestamped frames contribute zero weight to moments, gas ratios, and classifier steps.
- **Numerical stability**: handles large constant CO/H2 background offsets without cancellation drift, zero-variance channel runs without division errors, and extreme concentration or logit magnitudes without overflow/underflow.
- **Transactional calibration ledger**: SQLite WAL storage with `BEGIN IMMEDIATE` optimistic lock verification (`expected_lock_rev`), idempotent commit deduplication, late-shard retraction, and version rollback isolation across downstream accumulators.
- **Bounded micro-batch cost**: shuffled micro-batch fusion of 400 frames stays within 2× of the full-batch run for both elapsed time and peak `tracemalloc` memory (verified by `run_microbatch_budget_probe` and `bench --items 400`).

## HTTP Endpoints

- `GET /healthz`: service readiness and active calibration version.
- `GET /routes`: available HTTP routes.
- `POST /api/v1/dga/fuse`: ingest station DGA shards, perform reduction, weight accumulation, and ledger commit (idempotent per `commit_id`; retries return the original decision).
- `GET /api/v1/snapshots`: inspect active calibration rules, lock revision, committed shard summaries, and pending (received-but-uncommitted) ingest batches.
- `POST /api/v1/snapshots/publish`: publish a new calibration version.
- `POST /api/v1/snapshots/rollback`: roll back active calibration version and quarantine invalidated accumulator state.
- `POST /api/v1/shards/retract`: retract a late/faulty station shard and recompute active fault state.
- `POST /api/v1/ingest/resume`: resume received-but-uncommitted shard batches after an interruption (exactly-once).
- `POST /api/v1/shifts/arbitrate`: arbitrate the current shift's output scope for sparse stations (cutoff-causal, no neighbor borrowing).
- `GET /api/v1/replay/parity`: execute on-demand single/micro/full/shuffled/padded parity verification.

## Optional Docker Compose Deployment

Single `app` service container (no external databases or message brokers; maps host `18367` -> `8000`):

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18367/healthz
docker compose down --remove-orphans -v
```
