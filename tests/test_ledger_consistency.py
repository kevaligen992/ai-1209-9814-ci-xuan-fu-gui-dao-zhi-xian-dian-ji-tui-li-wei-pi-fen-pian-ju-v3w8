"""Ledger consistency tests: rollback fencing, restart recovery, dual-service
convergence, shard/order invariance, and history-scaling guards."""

from __future__ import annotations

import gc
import json
import random
import statistics
import tempfile
import threading
import time
import tracemalloc
import unittest
from dataclasses import replace
from pathlib import Path

from maglev_stator_thrust.guideway_slices import StatorReading
from maglev_stator_thrust.http_api import StatorApiRouter
from maglev_stator_thrust.levitation_ckpt import (
    OptimisticLockConflict,
    RevokedBatchError,
)
from maglev_stator_thrust.pipeline import StatorPropulsionPipeline
from maglev_stator_thrust.propulsion_probe import PropulsionParityProbe

CUTOFF = 1_733_740_860_000


def _batch_readings(probe: PropulsionParityProbe, tag: str, count: int, seed: int) -> list[dict]:
    readings = list(probe.generate_guideway_telemetry(count, seed=seed, cutoff_ts_ms=CUTOFF))
    return [
        {**r.to_dict(), "reading_id": f"{tag}-{i:04d}"}
        for i, r in enumerate(readings)
    ]


def _anomaly_readings(tag: str, count: int = 8) -> list[dict]:
    """Reverse-thrust eddy braking sector that the fence quarantines."""
    rows = []
    for i in range(count):
        rows.append(
            StatorReading(
                reading_id=f"{tag}-{i:03d}",
                sector_id="SEC-EDDY-HOT",
                substation_id="SUB-X1",
                event_ts_ms=CUTOFF - 1_000 - i * 100,
                airgap_mm=10.1,
                id_current_a=410.0,
                iq_current_a=680.0,
                stator_temp_c=66.0,
                speed_mps=92.0,
                measured_thrust_n=-9_000.0,
            ).to_dict()
        )
    return rows


def _commit_with_retry(pipe: StatorPropulsionPipeline, batch_key: str, readings, attempts: int = 128):
    import sqlite3

    for _ in range(attempts):
        try:
            tip = pipe.get_versions_state()["active_version"]
            return pipe.commit_batch(batch_key, tip, CUTOFF, readings, batch_size=4)
        except OptimisticLockConflict:
            continue
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc).lower():
                raise
            continue  # transient writer contention; retry like a real client
    raise AssertionError(f"commit for {batch_key} never converged")


class TestRollbackFencing(unittest.TestCase):
    def setUp(self) -> None:
        self.probe = PropulsionParityProbe()

    def test_voided_batch_rejected_but_valid_replay_survives(self) -> None:
        pipe = StatorPropulsionPipeline(":memory:")
        try:
            c1 = pipe.commit_batch("cycle_a", 1, CUTOFF, _batch_readings(self.probe, "A", 12, 11))
            c2 = pipe.commit_batch("cycle_b", c1["active_version"], CUTOFF, _batch_readings(self.probe, "B", 12, 12))
            rb = pipe.rollback(target_version=c1["active_version"])
            self.assertIn(c2["active_version"], rb["revoked_versions"])

            # Voided batch must never again receive a success receipt.
            with self.assertRaises(RevokedBatchError):
                pipe.commit_batch("cycle_b", c1["active_version"], CUTOFF, _batch_readings(self.probe, "B", 12, 12))

            # Still-valid batch keeps its idempotent replay receipt.
            replay = pipe.commit_batch("cycle_a", 1, CUTOFF, _batch_readings(self.probe, "A", 12, 11))
            self.assertTrue(replay["commit"]["idempotent_replay"])
            self.assertEqual(replay["commit"]["version"], c1["active_version"])

            # The restored tip accepts genuinely new batches.
            c3 = pipe.commit_batch("cycle_c", c1["active_version"], CUTOFF, _batch_readings(self.probe, "C", 8, 13))
            self.assertFalse(c3["commit"]["idempotent_replay"])
            self.assertGreater(c3["active_version"], c2["active_version"])
        finally:
            pipe.close()

    def test_router_maps_voided_batch_replay_to_409(self) -> None:
        pipe = StatorPropulsionPipeline(":memory:")
        try:
            router = StatorApiRouter(pipe)
            r1 = _batch_readings(self.probe, "R1", 6, 21)
            r2 = _batch_readings(self.probe, "R2", 6, 22)
            code1, res1 = router.dispatch("POST", "/api/v1/stator/commit", json.dumps(
                {"batch_key": "rt_1", "expected_version": 1, "cutoff_ts_ms": CUTOFF, "readings": r1}
            ).encode())
            self.assertEqual(code1, 201)
            code2, res2 = router.dispatch("POST", "/api/v1/stator/commit", json.dumps(
                {"batch_key": "rt_2", "expected_version": res1["active_version"], "cutoff_ts_ms": CUTOFF, "readings": r2}
            ).encode())
            self.assertEqual(code2, 201)
            code_rb, _ = router.dispatch(
                "POST", "/api/v1/stator/rollback",
                json.dumps({"target_version": res1["active_version"]}).encode(),
            )
            self.assertEqual(code_rb, 200)

            code_void, void_res = router.dispatch("POST", "/api/v1/stator/commit", json.dumps(
                {"batch_key": "rt_2", "expected_version": 1, "cutoff_ts_ms": CUTOFF, "readings": r2}
            ).encode())
            self.assertEqual(code_void, 409)
            self.assertEqual(void_res["kind"], "RevokedBatchError")

            code_ok, ok_res = router.dispatch("POST", "/api/v1/stator/commit", json.dumps(
                {"batch_key": "rt_1", "expected_version": 1, "cutoff_ts_ms": CUTOFF, "readings": r1}
            ).encode())
            self.assertEqual(code_ok, 200)
            self.assertTrue(ok_res["commit"]["idempotent_replay"])
        finally:
            pipe.close()

    def test_revoked_eddy_holds_hidden_from_current_but_traceable(self) -> None:
        pipe = StatorPropulsionPipeline(":memory:")
        try:
            c1 = pipe.commit_batch("nb_1", 1, CUTOFF, _batch_readings(self.probe, "N1", 10, 31))
            c2 = pipe.commit_batch("nb_anom", c1["active_version"], CUTOFF, _anomaly_readings("ANOM"))
            state = pipe.get_versions_state()
            self.assertEqual(len(state["eddy_holds"]), 1)
            self.assertEqual(state["eddy_holds"][0]["sector_id"], "SEC-EDDY-HOT")
            self.assertEqual(state["eddy_holds"][0]["status"], "active")
            self.assertEqual(state["revoked_eddy_holds"], [])

            pipe.rollback(target_version=c1["active_version"])
            state = pipe.get_versions_state()
            self.assertEqual(state["eddy_holds"], [])
            self.assertEqual(len(state["revoked_eddy_holds"]), 1)
            revoked = state["revoked_eddy_holds"][0]
            self.assertEqual(revoked["sector_id"], "SEC-EDDY-HOT")
            self.assertEqual(revoked["action"], "quarantine")
            self.assertEqual(revoked["status"], "revoked")
            self.assertEqual(revoked["version"], c2["active_version"])
        finally:
            pipe.close()

    def test_restart_restores_revoked_versions_holds_and_fencing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_file = str(Path(tmp) / "levitation.sqlite3")
            pipe = StatorPropulsionPipeline(db_path=db_file)
            c1 = pipe.commit_batch("persist_a", 1, CUTOFF, _batch_readings(self.probe, "PA", 10, 41))
            c2 = pipe.commit_batch("persist_anom", c1["active_version"], CUTOFF, _anomaly_readings("PAM"))
            c3 = pipe.commit_batch("persist_b", c2["active_version"], CUTOFF, _batch_readings(self.probe, "PB", 10, 42))
            pipe.rollback(target_version=c1["active_version"])
            before = pipe.get_versions_state()
            pipe.close()

            reopened = StatorPropulsionPipeline(db_path=db_file)
            try:
                after = reopened.get_versions_state()
                self.assertEqual(after["active_version"], before["active_version"])
                self.assertEqual(after["revoked_versions"], [c2["active_version"], c3["active_version"]])
                self.assertEqual(after["revoked_versions"], before["revoked_versions"])
                self.assertEqual(after["eddy_holds"], [])
                self.assertEqual(len(after["revoked_eddy_holds"]), 1)
                self.assertEqual(
                    after["global_thrust"]["exact_thrust_ratio"],
                    before["global_thrust"]["exact_thrust_ratio"],
                )
                self.assertEqual(after["model_state"]["weights"], before["model_state"]["weights"])

                # Voided batches stay fenced after restart; valid replay still works.
                with self.assertRaises(RevokedBatchError):
                    reopened.commit_batch("persist_b", 1, CUTOFF, _batch_readings(self.probe, "PB", 10, 42))
                replay = reopened.commit_batch("persist_a", 1, CUTOFF, _batch_readings(self.probe, "PA", 10, 41))
                self.assertTrue(replay["commit"]["idempotent_replay"])
            finally:
                reopened.close()


class TestDualServiceConvergence(unittest.TestCase):
    def setUp(self) -> None:
        self.probe = PropulsionParityProbe()

    def _assert_views_align(self, pa, pb) -> None:
        sa, sb = pa.get_versions_state(), pb.get_versions_state()
        self.assertEqual(sa["active_version"], sb["active_version"])
        self.assertEqual(sa["revoked_versions"], sb["revoked_versions"])
        self.assertEqual(
            sa["global_thrust"]["exact_thrust_ratio"], sb["global_thrust"]["exact_thrust_ratio"]
        )
        self.assertEqual(
            sa["global_thrust"]["exact_weighted_ratio"], sb["global_thrust"]["exact_weighted_ratio"]
        )
        self.assertEqual(
            [h["hold_id"] for h in sa["eddy_holds"]], [h["hold_id"] for h in sb["eddy_holds"]]
        )
        self.assertEqual(sa["model_state"]["weights"], sb["model_state"]["weights"])

    def test_interleaved_commit_rollback_retract_converge(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_file = str(Path(tmp) / "shared.sqlite3")
            pa = StatorPropulsionPipeline(db_path=db_file)
            pb = StatorPropulsionPipeline(db_path=db_file)
            try:
                _commit_with_retry(pa, "dual_a1", _batch_readings(self.probe, "DA1", 10, 51))
                self._assert_views_align(pa, pb)
                _commit_with_retry(pb, "dual_b1", _batch_readings(self.probe, "DB1", 10, 52))
                self._assert_views_align(pa, pb)
                _commit_with_retry(pa, "dual_a2", _anomaly_readings("DA2"))
                self._assert_views_align(pa, pb)

                pa.rollback(target_version=2)
                self._assert_views_align(pa, pb)

                # Voided batch is fenced on BOTH services.
                for svc in (pa, pb):
                    with self.assertRaises(RevokedBatchError):
                        svc.commit_batch("dual_a2", 2, CUTOFF, _anomaly_readings("DA2"))

                pb.retract_sector("dual_b1", "SEC-GUIDE-02")
                self._assert_views_align(pa, pb)

                _commit_with_retry(pb, "dual_b2", _batch_readings(self.probe, "DB2", 10, 53))
                self._assert_views_align(pa, pb)
            finally:
                pa.close()
                pb.close()

            # Restart both services: the converged view must survive.
            qa = StatorPropulsionPipeline(db_path=db_file)
            qb = StatorPropulsionPipeline(db_path=db_file)
            try:
                self._assert_views_align(qa, qb)
            finally:
                qa.close()
                qb.close()

    def test_concurrent_committers_serialize_consistently(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_file = str(Path(tmp) / "concurrent.sqlite3")
            pa = StatorPropulsionPipeline(db_path=db_file)
            pb = StatorPropulsionPipeline(db_path=db_file)
            errors: list[BaseException] = []
            try:
                def worker(pipe: StatorPropulsionPipeline, tag: str) -> None:
                    for idx in range(4):
                        try:
                            _commit_with_retry(pipe, f"{tag}_{idx}", _batch_readings(self.probe, f"{tag}{idx}", 8, 61 + idx))
                        except BaseException as exc:  # noqa: BLE001 - collected for assertion
                            errors.append(exc)

                threads = [
                    threading.Thread(target=worker, args=(pa, "TA")),
                    threading.Thread(target=worker, args=(pb, "TB")),
                    threading.Thread(target=worker, args=(pa, "TC")),
                    threading.Thread(target=worker, args=(pb, "TD")),
                ]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=60.0)
                self.assertFalse(errors, f"concurrent workers failed: {errors!r}")

                sa, sb = pa.get_versions_state(), pb.get_versions_state()
                self.assertEqual(sa["active_version"], sb["active_version"])
                self.assertEqual(sa["active_version"], 1 + 16)
                self.assertEqual(
                    sa["global_thrust"]["exact_thrust_ratio"], sb["global_thrust"]["exact_thrust_ratio"]
                )
                committed = [c for c in sa["checkpoints"] if c["status"] == "committed"]
                self.assertEqual(len(committed), 17)
            finally:
                pa.close()
                pb.close()


class TestShardOrderInvariance(unittest.TestCase):
    def setUp(self) -> None:
        self.probe = PropulsionParityProbe()
        self.readings = _batch_readings(self.probe, "INV", 36, 71)

    def _commit_fresh(self, readings, batch_size: int):
        pipe = StatorPropulsionPipeline(":memory:")
        try:
            result = pipe.commit_batch("inv_key", 1, CUTOFF, readings, batch_size=batch_size)
            state = pipe.get_versions_state()
            return result, state
        finally:
            pipe.close()

    def test_out_of_order_shards_match_whole_batch(self) -> None:
        full_res, full_state = self._commit_fresh(self.readings, batch_size=64)

        shards = [self.readings[i : i + 7] for i in range(0, len(self.readings), 7)]
        shard_order = [3, 0, 5, 2, 1, 4]
        out_of_order = [item for idx in shard_order for item in shards[idx]]
        random.Random(7).shuffle(out_of_order)
        shard_res, shard_state = self._commit_fresh(out_of_order, batch_size=5)

        self.assertEqual(full_res["canonical_digest"], shard_res["canonical_digest"])
        self.assertEqual(
            full_res["reduced_batch"]["exact_thrust_ratio"], shard_res["reduced_batch"]["exact_thrust_ratio"]
        )
        self.assertEqual(
            full_res["reduced_batch"]["exact_weighted_ratio"], shard_res["reduced_batch"]["exact_weighted_ratio"]
        )
        self.assertEqual(full_res["model_state"]["weights"], shard_res["model_state"]["weights"])
        self.assertEqual(full_res["model_state"]["bias"], shard_res["model_state"]["bias"])
        self.assertEqual(
            full_state["global_thrust"]["exact_thrust_ratio"],
            shard_state["global_thrust"]["exact_thrust_ratio"],
        )

    def test_single_item_slices_match_micro_slices(self) -> None:
        micro_res, _ = self._commit_fresh(self.readings, batch_size=4)
        single_res, _ = self._commit_fresh(self.readings, batch_size=1)
        self.assertEqual(micro_res["canonical_digest"], single_res["canonical_digest"])
        self.assertEqual(micro_res["model_state"]["weights"], single_res["model_state"]["weights"])
        self.assertEqual(
            micro_res["reduced_batch"]["exact_thrust_ratio"], single_res["reduced_batch"]["exact_thrust_ratio"]
        )


class TestHistoryScalingGuard(unittest.TestCase):
    """Tenfold historical growth must at most double new-batch cost (time & memory)."""

    def test_commit_cost_bounded_as_history_grows(self) -> None:
        probe = PropulsionParityProbe()
        batch_len = 24
        base_history = 40

        def make_batch(idx: int):
            rows = list(probe.generate_guideway_telemetry(batch_len, seed=9000 + idx, cutoff_ts_ms=CUTOFF))
            return [replace(r, reading_id=f"SC-{idx:05d}-{i:03d}") for i, r in enumerate(rows)]

        pipe = StatorPropulsionPipeline(":memory:")
        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        try:
            version = 1

            def commit_one(idx: int) -> float:
                nonlocal version
                start = time.perf_counter_ns()
                res = pipe.commit_batch(f"scale_{idx:05d}", version, CUTOFF, make_batch(idx), batch_size=6)
                elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000.0
                version = res["active_version"]
                return elapsed_ms

            def measured_peak_kb(idx: int) -> float:
                # Reclaim cyclic garbage first so the peak reflects the marginal
                # cost of this commit alone, not GC-timing artifacts.
                gc.collect()
                tracemalloc.reset_peak()
                commit_one(idx)
                return tracemalloc.get_traced_memory()[1] / 1024.0

            latencies_base: list[float] = []
            for idx in range(base_history):
                latencies_base.append(commit_one(idx))
            time_base = statistics.median(latencies_base[-12:])

            peaks_base = [measured_peak_kb(idx) for idx in range(base_history, base_history + 8)]
            mem_base = statistics.median(peaks_base)

            next_idx = base_history + 8
            for idx in range(next_idx, base_history * 10):
                commit_one(idx)
            latencies_grown: list[float] = []
            for idx in range(base_history * 10, base_history * 10 + 12):
                latencies_grown.append(commit_one(idx))
            time_grown = statistics.median(latencies_grown)

            peaks_grown = [
                measured_peak_kb(idx) for idx in range(base_history * 10 + 12, base_history * 10 + 20)
            ]
            mem_grown = statistics.median(peaks_grown)
        finally:
            if not was_tracing:
                tracemalloc.stop()
            pipe.close()

        self.assertLessEqual(
            time_grown, time_base * 2.0,
            f"commit latency grew {time_base:.3f}ms -> {time_grown:.3f}ms beyond 2x",
        )
        self.assertLessEqual(
            mem_grown, mem_base * 2.0,
            f"commit peak memory grew {mem_base:.1f}KB -> {mem_grown:.1f}KB beyond 2x",
        )


if __name__ == "__main__":
    unittest.main()
