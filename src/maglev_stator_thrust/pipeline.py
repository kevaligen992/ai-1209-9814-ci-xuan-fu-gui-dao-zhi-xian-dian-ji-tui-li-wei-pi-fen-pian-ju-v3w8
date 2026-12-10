"""End-to-end stator propulsion pipeline coordinating slicing, reduction, and checkpoints."""

from __future__ import annotations

from dataclasses import replace
from fractions import Fraction
import json
import threading
from typing import Any, Sequence

from .airgap_flux_norm.service import AirgapFluxNormalizer
from .eddy_drift_fence.contracts import DriftFenceConfig, VersionFenceViolation
from .eddy_drift_fence.service import EddyDriftFence
from .guideway_slices.contracts import SlicePolicy, StatorReading
from .guideway_slices.service import GuidewaySliceEngine
from .levitation_ckpt.contracts import (
    OptimisticLockConflict,
    RollbackResult,
    SegmentAlreadyRetractedError,
    SegmentBatchRecord,
)
from .levitation_ckpt.service import LevitationCheckpointStore
from .propulsion_probe.service import PropulsionParityProbe
from .stator_seg_reduce.contracts import SegmentAccumulator
from .stator_seg_reduce.service import ExactSegmentReducer
from .thrust_step_acc.contracts import StaleControlVersionError, StepConfig
from .thrust_step_acc.service import ThrustGradientAccumulator


class StatorPropulsionPipeline:
    """Thread-safe coordinator across slicing, normalization, reduction, stepping, and SQLite WAL.

    The SQLite ledger is the single source of truth shared by every service
    instance attached to the same database file. Each instance keeps an
    in-memory projection (trainer, drift fence, global thrust accumulator)
    guarded by a sync token of ``(ledger_generation, tip_version, tip_digest)``;
    any token mismatch forces a full re-projection from the ledger before the
    request proceeds, so concurrent peers and restarts always converge.
    """

    def __init__(
        self,
        db_path: str = ":memory:",
        step_config: StepConfig | None = None,
        drift_config: DriftFenceConfig | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._slicer = GuidewaySliceEngine()
        self._normalizer = AirgapFluxNormalizer()
        self._reducer = ExactSegmentReducer()
        self._store = LevitationCheckpointStore(db_path=db_path)
        tip = self._store.get_active_checkpoint()
        self._trainer = ThrustGradientAccumulator(step_config, tip.weights, tip.bias, tip.version)
        self._fence = EddyDriftFence(config=drift_config, active_version=tip.version)
        self._probe = PropulsionParityProbe()
        self._global_acc: SegmentAccumulator = self._reducer.empty_accumulator("ALL")
        self._synced_token: tuple[int, int, str] | None = None
        self._sync_with_store()

    def close(self) -> None:
        with self._lock:
            self._store.close()

    @property
    def store(self) -> LevitationCheckpointStore:
        return self._store

    @property
    def trainer(self) -> ThrustGradientAccumulator:
        return self._trainer

    @property
    def fence(self) -> EddyDriftFence:
        return self._fence

    @property
    def reducer(self) -> ExactSegmentReducer:
        return self._reducer

    def _parse_readings(self, raw_readings: Sequence[StatorReading | dict[str, Any]]) -> list[StatorReading]:
        parsed: list[StatorReading] = []
        for item in raw_readings:
            if isinstance(item, StatorReading):
                parsed.append(item)
            elif isinstance(item, dict):
                parsed.append(StatorReading.from_dict(item))
            else:
                raise TypeError(f"unsupported reading type: {type(item).__name__}")
        return parsed

    @staticmethod
    def _strip_ids(acc: SegmentAccumulator) -> SegmentAccumulator:
        """Drop per-reading ids so the long-lived global projection stays O(batch)."""
        return replace(acc, reading_ids=frozenset())

    def _rebuild_active_accumulator(self) -> SegmentAccumulator:
        """Re-project the global accumulator from the ledger's active segments."""
        acc = self._reducer.empty_accumulator("ALL")
        for seg_rec in self._store.list_segment_batches(include_retracted=False):
            readings = [StatorReading.from_dict(r) for r in json.loads(seg_rec.payload_json)]
            seg_acc = self._reducer.reduce_readings(readings, sector_id="ALL")
            acc = self._reducer.merge_two(acc, self._strip_ids(seg_acc), sector_id="ALL")
        return acc

    def _sync_with_store(self) -> None:
        """Re-project in-memory state whenever the shared ledger has moved on."""
        generation, tip = self._store.get_ledger_state()
        token = (generation, tip.version, tip.digest)
        if token == self._synced_token:
            return
        self._trainer.reset_to_checkpoint(tip.version, tip.weights, tip.bias, tip.active_count)
        self._fence.apply_rollback_fence(tip.version, self._store.list_revoked_versions())
        self._global_acc = self._rebuild_active_accumulator()
        self._synced_token = token

    def _subtract_segments_from_global(self, seg_records: Sequence[SegmentBatchRecord]) -> None:
        """Exactly subtract invalidated segment contributions from the global projection."""
        for seg_rec in seg_records:
            readings = [StatorReading.from_dict(r) for r in json.loads(seg_rec.payload_json)]
            sub_acc = self._strip_ids(self._reducer.reduce_readings(readings, sector_id="ALL"))
            self._global_acc = self._reducer.subtract_accumulators(self._global_acc, sub_acc, sector_id="ALL")
        if self._global_acc.active_count > 0:
            self._global_acc = replace(self._global_acc, peak_temp_mc=self._store.max_active_segment_peak_mc())

    def _merge_chunk_moments(self, chunks: Sequence[Sequence[StatorReading]]) -> tuple:
        channels = (
            ("airgap_mm", lambda r: r.airgap_mm),
            ("id_current_a", lambda r: r.id_current_a),
            ("iq_current_a", lambda r: r.iq_current_a),
            ("stator_temp_c", lambda r: r.stator_temp_c),
        )
        return tuple(
            self._normalizer.merge_many_moments(
                (self._normalizer.compute_channel_moments(name, [fn(r) for r in c]) for c in chunks), name
            )
            for name, fn in channels
        )

    def commit_batch(
        self,
        batch_key: str,
        expected_version: int,
        cutoff_ts_ms: int,
        raw_readings: Sequence[StatorReading | dict[str, Any]],
        window_span_ms: int = 60_000,
        batch_size: int = 4,
    ) -> dict[str, Any]:
        """Slice, normalize, reduce, drift-gate, step model, and commit atomically."""
        with self._lock:
            self._sync_with_store()
            readings = self._parse_readings(raw_readings)
            policy = SlicePolicy(cutoff_ts_ms=cutoff_ts_ms, window_span_ms=window_span_ms)
            active_all, diag = self._slicer.filter_active_readings(readings, policy)
            digest = self._slicer.compute_canonical_digest(active_all)

            replay = self._store.resolve_batch_replay(batch_key, digest)
            if replay is not None:
                return {
                    "commit": replay.to_dict(),
                    "active_version": self._synced_token[1],
                    "slice_active_count": diag.active_count,
                    "canonical_digest": digest,
                }

            active_version = self._synced_token[1]
            if expected_version != active_version:
                raise OptimisticLockConflict(f"expected_version={expected_version} != active={active_version}")
            self._fence.verify_version(expected_version)

            segments = self._slicer.slice_by_sector(readings, policy)
            segment_accs = [self._reducer.reduce_segment(seg) for seg in segments]
            sector_reduced = [self._reducer.finalize(acc) for acc in segment_accs]
            sector_payloads = {
                seg.sector_id: json.dumps([r.to_dict() for r in seg.active_readings], separators=(",", ":"))
                for seg in segments
            }
            drift = self._fence.evaluate_sectors(sector_reduced, control_version=expected_version)
            chunks = self._slicer.partition_readings(active_all, batch_size=max(1, batch_size)).partitions

            shared_moments = self._merge_chunk_moments(chunks) if chunks else None
            batch_acc = (
                self._reducer.merge_many((self._reducer.reduce_readings(c, sector_id="ALL") for c in chunks), sector_id="ALL")
                if chunks else self._reducer.empty_accumulator("ALL")
            )
            batch_reduced = self._reducer.finalize(batch_acc)

            staged = ThrustGradientAccumulator(
                self._trainer.config, self._trainer.state.weights, self._trainer.state.bias, expected_version
            )
            buffers = []
            for chunk in chunks:
                ordered = sorted(chunk, key=lambda r: r.canonical_key())
                profile = self._normalizer.normalize_readings("CHUNK", ordered, shared_moments=shared_moments)
                sample_w = [drift.attenuation_map.get(r.sector_id, 1.0) for r in ordered]
                buffers.append(staged.compute_micro_buffer(profile.standardized_features, ordered, sample_w, expected_version))
            cand_state, step_audit = staged.apply_buffer(staged.merge_buffers(buffers), batch_reduced.mean_speed_mps)

            commit_res = self._store.commit_checkpoint(
                batch_key, expected_version, digest, cand_state, sector_reduced, sector_payloads, drift.decisions,
                expected_generation=self._synced_token[0],
            )
            if commit_res.idempotent_replay:
                # A peer service committed the same batch_key first; adopt the ledger view.
                self._sync_with_store()
                return {
                    "commit": commit_res.to_dict(),
                    "active_version": self._synced_token[1],
                    "slice_active_count": diag.active_count,
                    "canonical_digest": digest,
                }

            step_audit = replace(step_audit, new_version=commit_res.version)
            self._trainer.reset_to_checkpoint(
                commit_res.version, cand_state.weights, cand_state.bias,
                self._trainer.state.accumulated_samples + step_audit.applied_samples,
            )
            self._fence.advance_version(commit_res.version)
            self._global_acc = self._reducer.merge_two(
                self._global_acc, self._strip_ids(batch_acc), sector_id="ALL"
            )
            self._synced_token = (commit_res.ledger_generation, commit_res.version, digest)

            return {
                "commit": commit_res.to_dict(),
                "active_version": commit_res.version,
                "canonical_digest": digest,
                "slice_active_count": diag.active_count,
                "slice_dropped_future": diag.dropped_future,
                "slice_dropped_padding": diag.dropped_padding,
                "slice_dropped_coasting": diag.dropped_coasting,
                "reduced_batch": batch_reduced.to_dict(),
                "drift_fence": drift.to_dict(),
                "step_audit": step_audit.to_dict(),
                "model_state": self._trainer.state.to_dict(),
            }

    def retract_sector(self, batch_key: str, sector_id: str) -> dict[str, Any]:
        """Retract a late/faulty committed sector and update exact global thrust state."""
        with self._lock:
            self._sync_with_store()
            try:
                seg_rec = self._store.mark_segment_retracted(
                    batch_key, sector_id, expected_generation=self._synced_token[0]
                )
            except OptimisticLockConflict:
                # A peer mutated the ledger since our sync; re-project and retry once.
                self._sync_with_store()
                seg_rec = self._store.mark_segment_retracted(
                    batch_key, sector_id, expected_generation=self._synced_token[0]
                )
            except SegmentAlreadyRetractedError:
                return self._already_retracted_response(batch_key, sector_id)
            return self._finish_retraction(batch_key, sector_id, seg_rec)

    def _finish_retraction(
        self, batch_key: str, sector_id: str, seg_rec: SegmentBatchRecord
    ) -> dict[str, Any]:
        with self._lock:
            retracted = [StatorReading.from_dict(r) for r in json.loads(seg_rec.payload_json)]
            sub_acc = self._reducer.reduce_readings(retracted, sector_id="ALL")
            retracted_ids = sorted(sub_acc.reading_ids)
            thrust_delta = -float(Fraction(sub_acc.thrust_sum_un, self._reducer.micro_scale))

            before_acc = self._global_acc
            after_acc = self._reducer.subtract_accumulators(
                before_acc,
                self._strip_ids(sub_acc),
                sector_id="ALL",
                peak_temp_mc=self._store.max_active_segment_peak_mc(),
            )
            self._global_acc = self._rebuild_active_accumulator()
            exact_match = after_acc == self._global_acc
            self._synced_token = (seg_rec.ledger_generation, self._synced_token[1], self._synced_token[2])
            return {
                "batch_key": batch_key,
                "sector_id": sector_id,
                "retracted_ids": retracted_ids,
                "removed_count": sub_acc.active_count,
                "thrust_delta_n": thrust_delta,
                "exact_match_after_rebuild": exact_match,
                "already_retracted": False,
                "remaining_global_thrust": self._reducer.finalize(self._global_acc).to_dict(),
            }

    def _already_retracted_response(self, batch_key: str, sector_id: str) -> dict[str, Any]:
        return {
            "batch_key": batch_key,
            "sector_id": sector_id,
            "retracted_ids": [],
            "removed_count": 0,
            "thrust_delta_n": 0.0,
            "exact_match_after_rebuild": True,
            "already_retracted": True,
            "remaining_global_thrust": self._reducer.finalize(self._global_acc).to_dict(),
        }

    def rollback(self, target_version: int) -> dict[str, Any]:
        """Roll back ledger tip and isolate stale downstream trainer, fence, and reducer."""
        with self._lock:
            self._sync_with_store()
            try:
                rb: RollbackResult = self._store.rollback_to_version(
                    target_version, expected_generation=self._synced_token[0]
                )
            except OptimisticLockConflict:
                # A peer mutated the ledger since our sync; re-project and retry once.
                self._sync_with_store()
                rb = self._store.rollback_to_version(
                    target_version, expected_generation=self._synced_token[0]
                )
            self._trainer.reset_to_checkpoint(rb.restored_version, rb.restored_weights, rb.restored_bias, rb.restored_active_count)
            self._fence.apply_rollback_fence(rb.restored_version, self._store.list_revoked_versions())
            self._subtract_segments_from_global(rb.invalidated_segments)
            restored = self._store.get_checkpoint(rb.restored_version)
            restored_digest = restored.digest if restored is not None else ""
            self._synced_token = (rb.ledger_generation, rb.restored_version, restored_digest)
            return {
                "rollback": rb.to_dict(),
                "active_version": rb.restored_version,
                "revoked_versions": sorted(self._fence.revoked_versions),
                "model_state": self._trainer.state.to_dict(),
                "global_thrust": self._reducer.finalize(self._global_acc).to_dict(),
            }

    def get_versions_state(self) -> dict[str, Any]:
        with self._lock:
            self._sync_with_store()
            generation, tip = self._store.get_ledger_state()
            return {
                "active_version": tip.version,
                "ledger_generation": generation,
                "model_state": self._trainer.state.to_dict(),
                "global_thrust": self._reducer.finalize(self._global_acc).to_dict(),
                "revoked_versions": sorted(self._fence.revoked_versions),
                "checkpoints": [c.to_dict() for c in self._store.list_checkpoints()],
                "segment_batches": [s.to_dict() for s in self._store.list_segment_batches()],
                "eddy_holds": [h.to_dict() for h in self._store.list_eddy_holds(status="active")],
                "revoked_eddy_holds": [h.to_dict() for h in self._store.list_eddy_holds(status="revoked")],
            }

    def run_fault_replay(self, sample_count: int = 24) -> dict[str, Any]:
        """Run full topology parity, stale-version conflict, retraction, and rollback replay."""
        cutoff = 1_733_740_860_000
        readings = self._probe.generate_guideway_telemetry(sample_count, seed=31, cutoff_ts_ms=cutoff)
        parity = self._probe.run_parity_suite(readings, cutoff_ts_ms=cutoff, micro_batch_size=3)

        replay_pipe = StatorPropulsionPipeline(db_path=":memory:")
        try:
            c1 = replay_pipe.commit_batch("replay_cycle_01", 1, cutoff, readings[:12], batch_size=3)
            c2 = replay_pipe.commit_batch("replay_cycle_02", c1["active_version"], cutoff, readings[12:], batch_size=4)
            stale_rejected = False
            try:
                replay_pipe.commit_batch("replay_stale_03", 1, cutoff, readings[:4])
            except (OptimisticLockConflict, VersionFenceViolation, StaleControlVersionError):
                stale_rejected = True

            retract_res = replay_pipe.retract_sector("replay_cycle_02", "SEC-GUIDE-01")
            rb_res = replay_pipe.rollback(target_version=c1["active_version"])
            fence_blocked = False
            try:
                replay_pipe.fence.verify_version(c2["active_version"])
            except VersionFenceViolation:
                fence_blocked = True

            return {
                "parity_suite": parity.to_dict(),
                "fault_checks": {
                    "stale_version_rejected": stale_rejected,
                    "retraction_removed_count": retract_res["removed_count"],
                    "retraction_exact_match": retract_res["exact_match_after_rebuild"],
                    "rollback_restored_version": rb_res["active_version"],
                    "rollback_invalidated_versions": rb_res["rollback"]["invalidated_versions"],
                    "revoked_version_blocked_by_fence": fence_blocked,
                },
                "all_fault_checks_passed": (
                    parity.all_passed and stale_rejected and retract_res["exact_match_after_rebuild"] and fence_blocked
                ),
            }
        finally:
            replay_pipe.close()
