"""Regression tests for chromatograph fusion repair:

- Idempotent replay: same-order retry returns the original decision, never double-commits.
- Crash resume: received-but-uncommitted shards are recovered exactly once.
- Split/full parity: out-of-order micro-batches match the full batch incl. ledger.
- Shift arbitration: sparse stations are scoped without neighbor borrowing.
- Stress budget: 400-item micro-batch run within 2x time/peak-memory of full batch.
"""

from __future__ import annotations

import random
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from hvdc_dga_fusion.chroma_replay_bench.service import (
    ChromaReplayVerifier,
    generate_synthetic_station_stream,
)
from hvdc_dga_fusion.coordinator import HvdcDgaCoordinator
from hvdc_dga_fusion.grid_ckpt_ledger.contracts import OptimisticLockConflict
from hvdc_dga_fusion.http_api import DgaRouter


def _records(count: int = 12, seed: int = 5, version: str = "calib-v1") -> list[dict[str, object]]:
    rng = random.Random(seed)
    stations = ("CS-NORTH", "CS-SOUTH", "CS-EAST")
    out: list[dict[str, object]] = []
    for i in range(count):
        out.append(
            {
                "station_id": stations[i % len(stations)],
                "transformer_id": f"T{(i % 2) + 1:02d}",
                "sample_ts_ms": 1_700_000_001_000 + i * 1000,
                "seq_id": i,
                "shard_id": f"sh-{stations[i % len(stations)]}-{i // 4}",
                "calib_version": version,
                "concentrations_ppm": {
                    "h2": 40.0 + rng.uniform(0.0, 8.0),
                    "ch4": 15.0 + rng.uniform(0.0, 4.0),
                    "c2h2": 0.6 + rng.uniform(0.0, 0.8),
                    "co": 220.0 + rng.uniform(0.0, 30.0),
                    "c2h4": 14.0 + rng.uniform(0.0, 5.0),
                    "c2h6": 10.0 + rng.uniform(0.0, 3.0),
                },
            }
        )
    return out


def _to_records(samples) -> list[dict[str, object]]:
    return [
        {
            "station_id": s.station_id,
            "transformer_id": s.transformer_id,
            "sample_ts_ms": s.sample_ts_ms,
            "seq_id": s.seq_id,
            "shard_id": s.shard_id,
            "calib_version": s.calib_version,
            "is_calibration_slot": s.is_calibration_slot,
            "slot_mask": s.slot_mask,
            "concentrations_ppm": dict(s.concentrations_ppm),
        }
        for s in samples
    ]


class TestIdempotentReplay(unittest.TestCase):
    def test_retry_returns_original_decision_without_double_commit(self) -> None:
        coord = HvdcDgaCoordinator(":memory:")
        try:
            records = _records()
            first = coord.fuse_station_records(records, commit_id="order-7701")
            ledger_w1 = coord.get_active_snapshot().weights_flat

            retry = coord.fuse_station_records(records, commit_id="order-7701")
            ledger_w2 = coord.get_active_snapshot().weights_flat

            self.assertTrue(retry["commit"]["deduplicated"])
            self.assertEqual(retry["fault_score"], first["fault_score"])
            self.assertEqual(retry["summary"], first["summary"])
            self.assertEqual(retry["arbitration"], first["arbitration"])
            self.assertEqual(
                retry["commit"]["weights_flat"], retry["fault_score"]["weights_flat"]
            )
            self.assertEqual(list(ledger_w1), list(ledger_w2))
            # A third retry must still be the original decision (no drift accumulation)
            third = coord.fuse_station_records(records, commit_id="order-7701")
            self.assertEqual(third["fault_score"], first["fault_score"])
            self.assertEqual(list(coord.get_active_snapshot().weights_flat), list(ledger_w1))
        finally:
            coord.close()

    def test_retry_with_altered_records_still_returns_original_order(self) -> None:
        coord = HvdcDgaCoordinator(":memory:")
        try:
            first = coord.fuse_station_records(_records(seed=1), commit_id="order-8802")
            altered = _records(seed=99)
            altered[0]["concentrations_ppm"]["h2"] = 9000.0  # type: ignore[index]
            replay = coord.fuse_station_records(altered, commit_id="order-8802")
            self.assertTrue(replay["commit"]["deduplicated"])
            self.assertEqual(replay["fault_score"], first["fault_score"])
            self.assertEqual(replay["summary"], first["summary"])
        finally:
            coord.close()

    def test_original_decision_survives_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = str(Path(tmpdir) / "ledger.db")
            coord = HvdcDgaCoordinator(db)
            first = coord.fuse_station_records(_records(), commit_id="order-9903")
            coord.close()

            reopened = HvdcDgaCoordinator(db)
            try:
                replay = reopened.fuse_station_records(_records(), commit_id="order-9903")
                self.assertTrue(replay["commit"]["deduplicated"])
                self.assertEqual(replay["fault_score"], first["fault_score"])
                self.assertEqual(replay["commit"]["lock_rev"], first["commit"]["lock_rev"])
            finally:
                reopened.close()

    def test_failed_commit_leaves_accumulator_consistent_with_ledger(self) -> None:
        coord = HvdcDgaCoordinator(":memory:")
        try:
            records = _records()
            snap = coord.get_active_snapshot()
            with self.assertRaises(OptimisticLockConflict):
                coord.fuse_station_records(
                    records, commit_id="order-lock", expected_lock_rev=snap.lock_rev + 5
                )
            # In-memory accumulator must not have applied the uncommitted delta.
            status = coord.get_snapshot_status()
            self.assertEqual(
                list(coord.get_active_snapshot().weights_flat),
                list(status["active_snapshot"]["weights_flat"]),
            )
            # Retry with the correct revision commits cleanly and consistently.
            ok = coord.fuse_station_records(records, commit_id="order-lock")
            self.assertFalse(ok["commit"]["deduplicated"])
            self.assertEqual(
                ok["commit"]["weights_flat"], ok["fault_score"]["weights_flat"]
            )
            self.assertEqual(
                list(coord.get_active_snapshot().weights_flat),
                [float(w) for w in ok["commit"]["weights_flat"]],
            )
        finally:
            coord.close()


class TestSplitFullParityThroughCoordinator(unittest.TestCase):
    def test_shuffled_micro_batches_match_full_batch_including_ledger(self) -> None:
        samples = generate_synthetic_station_stream(48, seed=7)
        base = _to_records(samples)
        shuffled = list(base)
        random.Random(99).shuffle(shuffled)

        results: dict[str, dict[str, object]] = {}
        plans = {
            "full": (base, 4096),
            "micro8": (base, 8),
            "single": (base, 1),
            "shuffled5": (shuffled, 5),
        }
        ledger_weights: dict[str, tuple[float, ...]] = {}
        for name, (recs, mbs) in plans.items():
            coord = HvdcDgaCoordinator(":memory:")
            try:
                results[name] = coord.fuse_station_records(
                    recs, commit_id=f"parity-{name}", micro_batch_size=mbs
                )
                ledger_weights[name] = coord.get_active_snapshot().weights_flat
            finally:
                coord.close()

        ref = results["full"]
        for name in ("micro8", "single", "shuffled5"):
            out = results[name]
            self.assertEqual(out["summary"], ref["summary"], name)
            self.assertEqual(out["fault_score"], ref["fault_score"], name)
            self.assertEqual(out["arbitration"], ref["arbitration"], name)
            self.assertEqual(out["commit"]["shard_ids"], ref["commit"]["shard_ids"], name)
            self.assertEqual(list(ledger_weights[name]), list(ledger_weights["full"]), name)


class TestCrashResume(unittest.TestCase):
    def test_pending_shards_recovered_after_restart_exactly_once(self) -> None:
        records = _records(count=9)
        with tempfile.TemporaryDirectory() as tmpdir:
            db = str(Path(tmpdir) / "ledger.db")

            ref = HvdcDgaCoordinator(":memory:")
            ref_res = ref.fuse_station_records(records, commit_id="order-9")
            ref_weights = ref.get_active_snapshot().weights_flat
            ref.close()

            crashed = HvdcDgaCoordinator(db)
            with mock.patch.object(
                crashed._ledger, "commit_fusion_snapshot", side_effect=RuntimeError("power-loss")
            ):
                with self.assertRaises(RuntimeError):
                    crashed.fuse_station_records(records, commit_id="order-9")
            crashed.close()

            resumed = HvdcDgaCoordinator(db)
            try:
                status = resumed.get_snapshot_status()
                self.assertEqual([p["commit_id"] for p in status["pending_ingests"]], ["order-9"])
                self.assertEqual(
                    status["pending_ingests"][0]["shard_ids"],
                    sorted({r["shard_id"] for r in records}),
                )

                report = resumed.resume_pending_shards()
                self.assertEqual(report["attempted"], 1)
                self.assertEqual(report["committed"], 1)
                self.assertEqual(report["still_pending"], [])
                self.assertEqual(
                    list(resumed.get_active_snapshot().weights_flat), list(ref_weights)
                )

                # Resume is idempotent; retry of the same order replays the original.
                second = resumed.resume_pending_shards()
                self.assertEqual(second["attempted"], 0)
                retry = resumed.fuse_station_records(records, commit_id="order-9")
                self.assertTrue(retry["commit"]["deduplicated"])
                self.assertEqual(retry["fault_score"], ref_res["fault_score"])
                self.assertEqual(
                    list(resumed.get_active_snapshot().weights_flat), list(ref_weights)
                )
            finally:
                resumed.close()

    def test_completed_commit_leaves_no_pending_intake(self) -> None:
        coord = HvdcDgaCoordinator(":memory:")
        try:
            coord.fuse_station_records(_records(), commit_id="order-done")
            status = coord.get_snapshot_status()
            self.assertEqual(status["pending_ingests"], [])
            report = coord.resume_pending_shards()
            self.assertEqual(report["attempted"], 0)
        finally:
            coord.close()


class TestShiftArbitration(unittest.TestCase):
    CUT = 1_700_000_050_000

    def _shift_records(self) -> list[dict[str, object]]:
        def rec(st: str, shard: str, ts: int, seq: int, h2: float) -> dict[str, object]:
            return {
                "station_id": st,
                "transformer_id": "T01",
                "sample_ts_ms": ts,
                "seq_id": seq,
                "shard_id": shard,
                "calib_version": "calib-v1",
                "concentrations_ppm": {
                    "h2": h2, "ch4": 15.0, "c2h2": 0.6,
                    "co": 220.0, "c2h4": 14.0, "c2h6": 10.0,
                },
            }

        return [
            rec("CS-A", "sh-a-1", self.CUT - 3000, 1, 31.0),
            rec("CS-A", "sh-a-1", self.CUT - 2000, 2, 33.0),
            rec("CS-A", "sh-a-2", self.CUT - 1000, 3, 35.0),
            rec("CS-B", "sh-b-1", self.CUT - 500, 4, 29.0),
            rec("CS-B", "sh-b-late", self.CUT + 5000, 5, 88.0),
        ]

    def test_sparse_station_scoped_without_neighbor_borrowing(self) -> None:
        coord = HvdcDgaCoordinator(":memory:")
        try:
            out = coord.plan_shift_output(
                self._shift_records(),
                shift_cutoff_ts_ms=self.CUT,
                expected_stations=["CS-A", "CS-B", "CS-C"],
                shift_id="shift-night-1",
            )
            scope = out["shift_scope"]
            self.assertEqual(scope["in_scope_shards"], ["sh-a-1", "sh-a-2", "sh-b-1"])
            self.assertEqual(scope["deferred_shards"], ["sh-b-late"])
            self.assertEqual(scope["absent_stations"], ["CS-C"])
            self.assertAlmostEqual(scope["coverage_ratio"], 2.0 / 3.0, places=12)
            self.assertFalse(scope["borrow_neighbor_data"])
            self.assertEqual(
                scope["station_shard_map"],
                {"CS-A": ["sh-a-1", "sh-a-2"], "CS-B": ["sh-b-1"]},
            )
            # Deterministic across repeated arbitration calls.
            again = coord.plan_shift_output(
                self._shift_records(),
                shift_cutoff_ts_ms=self.CUT,
                expected_stations=["CS-A", "CS-B", "CS-C"],
                shift_id="shift-night-1",
            )
            self.assertEqual(out, again)
        finally:
            coord.close()

    def test_shift_cutoff_fusion_matches_manual_in_scope_fusion(self) -> None:
        coord = HvdcDgaCoordinator(":memory:")
        try:
            records = self._shift_records()
            fused_cutoff = coord.fuse_station_records(
                records, commit_id="shift-cut", cutoff_ts_ms=self.CUT
            )
            in_scope_only = [r for r in records if r["sample_ts_ms"] <= self.CUT]  # type: ignore[operator]
            fused_manual = coord.fuse_station_records(in_scope_only, commit_id="shift-manual")
            self.assertEqual(
                fused_cutoff["summary"]["feature_vector"],
                fused_manual["summary"]["feature_vector"],
            )
            self.assertEqual(
                fused_cutoff["summary"]["shard_ids"], ["sh-a-1", "sh-a-2", "sh-b-1"]
            )
        finally:
            coord.close()

    def test_http_shift_and_resume_routes(self) -> None:
        coord = HvdcDgaCoordinator(":memory:")
        try:
            router = DgaRouter(coord)
            code, body = router.dispatch(
                "POST",
                "/api/v1/shifts/arbitrate",
                {
                    "records": self._shift_records(),
                    "shift_cutoff_ts_ms": self.CUT,
                    "expected_stations": ["CS-A", "CS-B", "CS-C"],
                },
            )
            self.assertEqual(code, 200)
            self.assertEqual(body["shift_scope"]["absent_stations"], ["CS-C"])

            code_resume, resume_body = router.dispatch("POST", "/api/v1/ingest/resume", {})
            self.assertEqual(code_resume, 200)
            self.assertIn("attempted", resume_body)

            code_400, err = router.dispatch("POST", "/api/v1/shifts/arbitrate", {})
            self.assertEqual(code_400, 400)
            self.assertIn("error", err)
        finally:
            coord.close()


class TestMicroBatchStressBudget(unittest.TestCase):
    def test_400_item_microbatch_within_twice_full_batch(self) -> None:
        verifier = ChromaReplayVerifier()
        probe = verifier.run_microbatch_budget_probe(items=400, micro_batch_size=8)
        self.assertLessEqual(probe["time_ratio"], 2.0)
        self.assertLessEqual(probe["mem_ratio"], 2.0)
        self.assertLessEqual(probe["feature_parity_diff"], 1e-12)
        self.assertTrue(probe["budget_ok"])

    def test_linear_benchmark_includes_microbatch_budget(self) -> None:
        verifier = ChromaReplayVerifier()
        report = verifier.run_linear_benchmark(items=400, micro_batch_size=8)
        self.assertTrue(report.microbatch_budget_ok)
        self.assertTrue(report.linear_budget_ok)
        self.assertLessEqual(report.micro_full_time_ratio, 2.0)
        self.assertLessEqual(report.micro_full_mem_ratio, 2.0)


if __name__ == "__main__":
    unittest.main()
