"""SQLite WAL checkpoint store with BEGIN IMMEDIATE optimistic concurrency."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from typing import Sequence

from ..eddy_drift_fence.contracts import SectorDriftDecision
from ..stator_seg_reduce.contracts import ReducedSectorThrust
from ..thrust_step_acc.contracts import ThrustModelState
from .contracts import (
    CheckpointRecord,
    CommitResult,
    EddyHoldRecord,
    IdempotencyDigestMismatch,
    OptimisticLockConflict,
    RevokedBatchError,
    RollbackResult,
    SegmentAlreadyRetractedError,
    SegmentBatchRecord,
)

SCHEMA_SQL = (
    "CREATE TABLE IF NOT EXISTS levitation_versions ("
    "version INTEGER PRIMARY KEY, batch_key TEXT NOT NULL UNIQUE, parent_version INTEGER NOT NULL, "
    "weights_json TEXT NOT NULL, bias REAL NOT NULL, total_thrust_n REAL NOT NULL, "
    "active_count INTEGER NOT NULL, status TEXT NOT NULL, digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL);"
    "CREATE TABLE IF NOT EXISTS segment_batches ("
    "batch_key TEXT NOT NULL, sector_id TEXT NOT NULL, version INTEGER NOT NULL, "
    "reading_count INTEGER NOT NULL, exact_thrust_ratio TEXT NOT NULL, peak_temp_mc INTEGER NOT NULL DEFAULT -1000000, "
    "retracted INTEGER NOT NULL DEFAULT 0, payload_json TEXT NOT NULL, PRIMARY KEY (batch_key, sector_id));"
    "CREATE TABLE IF NOT EXISTS eddy_holds ("
    "hold_id INTEGER PRIMARY KEY AUTOINCREMENT, version INTEGER NOT NULL, sector_id TEXT NOT NULL, "
    "action TEXT NOT NULL, anomaly_score REAL NOT NULL, reason TEXT NOT NULL);"
    "CREATE TABLE IF NOT EXISTS ledger_meta ("
    "meta_key TEXT PRIMARY KEY, meta_value TEXT NOT NULL);"
    "CREATE INDEX IF NOT EXISTS idx_levitation_status ON levitation_versions (status, version);"
)

_GENERATION_KEY = "ledger_generation"
_HOLD_STATUS_BY_VERSION = {"committed": "active", "rolled_back": "revoked"}
EMPTY_PEAK_MC = -1_000_000


class LevitationCheckpointStore:
    """Durable SQLite WAL ledger for stator checkpoints, segments, and eddy holds.

    Every mutating transaction bumps a monotonically increasing ledger
    generation so that peer processes sharing the same database file can
    detect commits, retractions, and rollbacks they did not perform.
    """

    def __init__(
        self,
        db_path: str = ":memory:",
        initial_weights: tuple[float, float, float, float] = (0.15, 0.35, 0.95, -0.10),
        initial_bias: float = 48.0,
    ) -> None:
        self._db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        if self._db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._conn.execute("PRAGMA busy_timeout=10000;")
        self._conn.executescript(SCHEMA_SQL)
        self._migrate_segment_peak_column()
        self._seed_genesis(initial_weights, initial_bias)

    def _migrate_segment_peak_column(self) -> None:
        """Add peak_temp_mc to databases created before the column existed."""
        columns = {row["name"] for row in self._conn.execute("PRAGMA table_info(segment_batches)").fetchall()}
        if "peak_temp_mc" not in columns:
            self._conn.execute(
                "ALTER TABLE segment_batches ADD COLUMN peak_temp_mc INTEGER NOT NULL DEFAULT -1000000"
            )

    def _seed_genesis(self, weights: tuple[float, float, float, float], bias: float) -> None:
        with self._lock:
            if self._conn.execute("SELECT 1 FROM levitation_versions WHERE version = 1").fetchone() is None:
                self._conn.execute(
                    "INSERT INTO levitation_versions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (1, "genesis_epoch_01", 0, json.dumps(list(weights)), float(bias), 0.0, 0, "committed", "genesis", int(time.time() * 1000)),
                )
            if self._conn.execute(
                "SELECT 1 FROM ledger_meta WHERE meta_key = ?", (_GENERATION_KEY,)
            ).fetchone() is None:
                self._conn.execute(
                    "INSERT INTO ledger_meta (meta_key, meta_value) VALUES (?, ?)", (_GENERATION_KEY, "0")
                )

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _row_to_checkpoint(self, row: sqlite3.Row) -> CheckpointRecord:
        w = json.loads(row["weights_json"])
        return CheckpointRecord(
            int(row["version"]), str(row["batch_key"]), int(row["parent_version"]),
            (float(w[0]), float(w[1]), float(w[2]), float(w[3])), float(row["bias"]),
            float(row["total_thrust_n"]), int(row["active_count"]),
            str(row["status"]), str(row["digest"]), int(row["created_at_ms"]),
        )

    @staticmethod
    def _row_to_segment(row: sqlite3.Row, ledger_generation: int = 0) -> SegmentBatchRecord:
        return SegmentBatchRecord(
            str(row["batch_key"]), int(row["version"]), str(row["sector_id"]),
            int(row["reading_count"]), str(row["exact_thrust_ratio"]),
            bool(row["retracted"]), str(row["payload_json"]), ledger_generation,
        )

    def _read_generation(self) -> int:
        row = self._conn.execute(
            "SELECT meta_value FROM ledger_meta WHERE meta_key = ?", (_GENERATION_KEY,)
        ).fetchone()
        return int(row["meta_value"]) if row is not None else 0

    def _bump_generation(self) -> int:
        """Increment the ledger generation; must run inside a write transaction."""
        new_gen = self._read_generation() + 1
        self._conn.execute(
            "INSERT INTO ledger_meta (meta_key, meta_value) VALUES (?, ?) "
            "ON CONFLICT(meta_key) DO UPDATE SET meta_value = excluded.meta_value",
            (_GENERATION_KEY, str(new_gen)),
        )
        return new_gen

    def get_ledger_state(self) -> tuple[int, CheckpointRecord]:
        """Atomically read the ledger generation and the active tip checkpoint."""
        with self._lock:
            self._conn.execute("BEGIN")
            try:
                generation = self._read_generation()
                row = self._conn.execute(
                    "SELECT * FROM levitation_versions WHERE status = 'committed' ORDER BY version DESC LIMIT 1"
                ).fetchone()
                self._conn.execute("COMMIT")
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise
            if row is None:
                raise RuntimeError("levitation_versions has no committed checkpoint")
            return generation, self._row_to_checkpoint(row)

    def get_active_checkpoint(self) -> CheckpointRecord:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM levitation_versions WHERE status = 'committed' ORDER BY version DESC LIMIT 1"
            ).fetchone()
            if row is None:
                raise RuntimeError("levitation_versions has no committed checkpoint")
            return self._row_to_checkpoint(row)

    def get_checkpoint(self, version: int) -> CheckpointRecord | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM levitation_versions WHERE version = ?", (version,)).fetchone()
            return self._row_to_checkpoint(row) if row is not None else None

    def get_checkpoint_by_key(self, batch_key: str) -> CheckpointRecord | None:
        """Indexed point lookup of a checkpoint (any status) by its idempotency key."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM levitation_versions WHERE batch_key = ?", (batch_key,)
            ).fetchone()
            return self._row_to_checkpoint(row) if row is not None else None

    def list_checkpoints(self) -> tuple[CheckpointRecord, ...]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM levitation_versions ORDER BY version ASC").fetchall()
            return tuple(self._row_to_checkpoint(r) for r in rows)

    def list_revoked_versions(self) -> tuple[int, ...]:
        """Versions permanently invalidated by rollback (survives restarts)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT version FROM levitation_versions WHERE status = 'rolled_back' ORDER BY version ASC"
            ).fetchall()
            return tuple(int(r["version"]) for r in rows)

    def list_segment_batches(self, include_retracted: bool = True) -> tuple[SegmentBatchRecord, ...]:
        with self._lock:
            sql = "SELECT * FROM segment_batches ORDER BY version ASC, sector_id ASC" if include_retracted else (
                "SELECT * FROM segment_batches WHERE retracted = 0 ORDER BY version ASC, sector_id ASC"
            )
            rows = self._conn.execute(sql).fetchall()
            return tuple(self._row_to_segment(r) for r in rows)

    def get_segment_batch(self, batch_key: str, sector_id: str) -> SegmentBatchRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM segment_batches WHERE batch_key = ? AND sector_id = ?", (batch_key, sector_id)
            ).fetchone()
            return self._row_to_segment(row) if row is not None else None

    def max_active_segment_peak_mc(self) -> int:
        """Peak stator temperature (milli-celsius) across non-retracted segments."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(peak_temp_mc), ?) AS p FROM segment_batches WHERE retracted = 0",
                (EMPTY_PEAK_MC,),
            ).fetchone()
            return int(row["p"])

    def list_eddy_holds(self, status: str | None = None) -> tuple[EddyHoldRecord, ...]:
        """Eddy-current holds annotated with their version's ledger status.

        ``status='active'`` returns only holds of still-committed versions (the
        current alarms); ``status='revoked'`` returns holds invalidated by
        rollback (kept for audit); ``None`` returns both.
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT h.hold_id, h.version, h.sector_id, h.action, h.anomaly_score, h.reason, v.status AS v_status "
                "FROM eddy_holds h JOIN levitation_versions v ON h.version = v.version ORDER BY h.hold_id ASC"
            ).fetchall()
            holds = tuple(
                EddyHoldRecord(
                    int(r["hold_id"]), int(r["version"]), str(r["sector_id"]), str(r["action"]),
                    float(r["anomaly_score"]), str(r["reason"]),
                    _HOLD_STATUS_BY_VERSION.get(str(r["v_status"]), "active"),
                )
                for r in rows
            )
            if status is None:
                return holds
            return tuple(h for h in holds if h.status == status)

    def _classify_existing_key(self, existing: sqlite3.Row, batch_key: str, digest: str) -> CommitResult:
        """Resolve a replay against an existing ledger row inside a transaction."""
        if str(existing["status"]) != "committed":
            raise RevokedBatchError(
                f"batch_key={batch_key} belongs to version {int(existing['version'])} invalidated by rollback"
            )
        if str(existing["digest"]) != digest:
            raise IdempotencyDigestMismatch(f"batch_key={batch_key} already exists with different digest")
        return CommitResult(
            True, True, int(existing["version"]), batch_key,
            "idempotent replay matched existing checkpoint", self._read_generation(),
        )

    def resolve_batch_replay(self, batch_key: str, digest: str) -> CommitResult | None:
        """Transactionally classify a resubmitted batch_key.

        Returns the replay receipt for a still-committed batch, raises for a
        revoked or divergent one, and returns ``None`` when the key is new.
        """
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM levitation_versions WHERE batch_key = ?", (batch_key,)
                ).fetchone()
                result = None if existing is None else self._classify_existing_key(existing, batch_key, digest)
                self._conn.execute("COMMIT")
                return result
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def _check_generation(self, expected_generation: int | None) -> None:
        """Optimistic concurrency on the ledger generation (catches peer mutations)."""
        if expected_generation is not None and self._read_generation() != expected_generation:
            raise OptimisticLockConflict(
                f"ledger generation advanced beyond {expected_generation}; resync and retry"
            )

    def commit_checkpoint(
        self,
        batch_key: str,
        expected_version: int,
        digest: str,
        model_state: ThrustModelState,
        reduced_sectors: Sequence[ReducedSectorThrust],
        sector_payloads: dict[str, str],
        drift_decisions: Sequence[SectorDriftDecision],
        expected_generation: int | None = None,
    ) -> CommitResult:
        """Atomically commit a new version using BEGIN IMMEDIATE optimistic concurrency."""
        if not batch_key.strip():
            raise ValueError("batch_key must be non-empty")

        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute("SELECT * FROM levitation_versions WHERE batch_key = ?", (batch_key,)).fetchone()
                if existing is not None:
                    result = self._classify_existing_key(existing, batch_key, digest)
                    self._conn.execute("COMMIT")
                    return result

                self._check_generation(expected_generation)
                tip = self._conn.execute(
                    "SELECT version FROM levitation_versions WHERE status = 'committed' ORDER BY version DESC LIMIT 1"
                ).fetchone()
                active_ver = int(tip["version"]) if tip is not None else 0
                if expected_version != active_ver:
                    self._conn.execute("ROLLBACK")
                    raise OptimisticLockConflict(f"expected_version={expected_version} conflicts with active={active_ver}")

                max_row = self._conn.execute("SELECT COALESCE(MAX(version), 0) AS m FROM levitation_versions").fetchone()
                next_ver = int(max_row["m"]) + 1
                total_thrust = sum(sec.total_thrust_n for sec in reduced_sectors)
                active_count = sum(sec.active_count for sec in reduced_sectors)

                self._conn.execute(
                    "INSERT INTO levitation_versions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        next_ver, batch_key, active_ver, json.dumps(list(model_state.weights)),
                        float(model_state.bias), float(total_thrust), int(active_count),
                        "committed", digest, int(time.time() * 1000),
                    ),
                )
                for sec in reduced_sectors:
                    peak_mc = int(round(sec.peak_stator_temp_c * 1_000)) if sec.active_count > 0 else EMPTY_PEAK_MC
                    self._conn.execute(
                        "INSERT INTO segment_batches "
                        "(batch_key, sector_id, version, reading_count, exact_thrust_ratio, peak_temp_mc, retracted, payload_json) "
                        "VALUES (?, ?, ?, ?, ?, ?, 0, ?)",
                        (batch_key, sec.sector_id, next_ver, sec.active_count, sec.exact_thrust_ratio, peak_mc, sector_payloads.get(sec.sector_id, "[]")),
                    )
                for dec in drift_decisions:
                    if dec.action in {"quarantine", "attenuate"}:
                        self._conn.execute(
                            "INSERT INTO eddy_holds (version, sector_id, action, anomaly_score, reason) VALUES (?, ?, ?, ?, ?)",
                            (next_ver, dec.sector_id, dec.action, float(dec.anomaly_score), dec.reason),
                        )
                generation = self._bump_generation()
                self._conn.execute("COMMIT")
                return CommitResult(True, False, next_ver, batch_key, f"committed version {next_ver}", generation)
            except sqlite3.IntegrityError:
                # A peer service committed the same batch_key between our replay
                # check and INSERT; reclassify against the now-visible row.
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                return self.resolve_batch_replay(batch_key, digest)
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def mark_segment_retracted(
        self,
        batch_key: str,
        sector_id: str,
        expected_generation: int | None = None,
    ) -> SegmentBatchRecord:
        """Flag a previously committed sector batch as retracted inside BEGIN IMMEDIATE."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._check_generation(expected_generation)
                row = self._conn.execute(
                    "SELECT * FROM segment_batches WHERE batch_key = ? AND sector_id = ?", (batch_key, sector_id)
                ).fetchone()
                if row is None:
                    self._conn.execute("ROLLBACK")
                    raise KeyError(f"segment batch not found: {batch_key}/{sector_id}")
                if int(row["retracted"]):
                    self._conn.execute("ROLLBACK")
                    raise SegmentAlreadyRetractedError(f"segment batch already retracted: {batch_key}/{sector_id}")
                cursor = self._conn.execute(
                    "UPDATE segment_batches SET retracted = 1 WHERE batch_key = ? AND sector_id = ? AND retracted = 0",
                    (batch_key, sector_id),
                )
                if cursor.rowcount != 1:
                    self._conn.execute("ROLLBACK")
                    raise SegmentAlreadyRetractedError(f"segment batch already retracted: {batch_key}/{sector_id}")
                generation = self._bump_generation()
                self._conn.execute("COMMIT")
                return SegmentBatchRecord(
                    str(row["batch_key"]), int(row["version"]), str(row["sector_id"]),
                    int(row["reading_count"]), str(row["exact_thrust_ratio"]), True,
                    str(row["payload_json"]), generation,
                )
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def rollback_to_version(
        self,
        target_version: int,
        expected_generation: int | None = None,
    ) -> RollbackResult:
        """Roll back committed versions newer than target_version and isolate stale tips."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._check_generation(expected_generation)
                target_row = self._conn.execute(
                    "SELECT * FROM levitation_versions WHERE version = ? AND status = 'committed'", (target_version,)
                ).fetchone()
                if target_row is None:
                    self._conn.execute("ROLLBACK")
                    raise ValueError(f"target_version={target_version} is not an active committed version")

                tip_row = self._conn.execute(
                    "SELECT version FROM levitation_versions WHERE status = 'committed' ORDER BY version DESC LIMIT 1"
                ).fetchone()
                current_tip = int(tip_row["version"])
                if target_version > current_tip:
                    self._conn.execute("ROLLBACK")
                    raise ValueError(f"target_version={target_version} exceeds active tip {current_tip}")

                inv_rows = self._conn.execute(
                    "SELECT version FROM levitation_versions WHERE version > ? AND status = 'committed' ORDER BY version ASC",
                    (target_version,),
                ).fetchall()
                invalidated = tuple(int(r["version"]) for r in inv_rows)
                invalidated_segments: tuple[SegmentBatchRecord, ...] = ()
                generation = self._read_generation()
                if invalidated:
                    seg_rows = self._conn.execute(
                        "SELECT * FROM segment_batches WHERE version > ? AND retracted = 0 ORDER BY version ASC, sector_id ASC",
                        (target_version,),
                    ).fetchall()
                    invalidated_segments = tuple(self._row_to_segment(r) for r in seg_rows)
                    self._conn.execute(
                        "UPDATE levitation_versions SET status = 'rolled_back' WHERE version > ? AND status = 'committed'",
                        (target_version,),
                    )
                    self._conn.execute("UPDATE segment_batches SET retracted = 1 WHERE version > ?", (target_version,))
                    generation = self._bump_generation()

                self._conn.execute("COMMIT")
                ckpt = self._row_to_checkpoint(target_row)
                return RollbackResult(
                    current_tip, ckpt.version, invalidated, ckpt.weights, ckpt.bias, ckpt.active_count,
                    invalidated_segments, generation,
                )
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise
