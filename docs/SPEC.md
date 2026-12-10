# Data & API Specification: Maglev Stator Thrust Service

## 1. Telemetry Reading Schema (`StatorReading`)

| Field | Type | Constraints / Semantics |
| --- | --- | --- |
| `reading_id` | `str` | Unique telemetry slot identifier (deduplicated per slice) |
| `sector_id` | `str` | Guideway stator sector identifier (e.g., `SEC-EAST-01`) |
| `substation_id` | `str` | Wayside traction substation identifier (e.g., `SUB-E01`) |
| `event_ts_ms` | `int` | Event timestamp in epoch milliseconds; must satisfy `<= cutoff_ts_ms` |
| `airgap_mm` | `float` | Levitation airgap in millimeters; physical bounds `[2.0, 25.0]` |
| `id_current_a` | `float` | Direct-axis stator phase current in amperes; `abs <= 2500.0` |
| `iq_current_a` | `float` | Quadrature-axis thrust current in amperes; `abs <= 2500.0` |
| `stator_temp_c` | `float` | Stator winding temperature in Celsius; bounds `[-40.0, 220.0]` |
| `speed_mps` | `float` | Vehicle speed in meters per second; bounds `[-5.0, 250.0]` |
| `measured_thrust_n` | `float` | Measured longitudinal electromagnetic thrust in newtons; `abs <= 500000.0` |
| `coasting_flag` | `bool` | Excluded when `SlicePolicy.exclude_coasting` is enabled |
| `is_padding` | `bool` | Padding slot; excluded with strictly zero contribution |
| `sensor_valid` | `bool` | Sensor health bit; `false` excludes slot |
| `control_epoch` | `int` | Source control epoch metadata |

## 2. SQLite WAL Persistence Schema

- `levitation_versions`:
  - `version INTEGER PRIMARY KEY`
  - `batch_key TEXT NOT NULL UNIQUE`
  - `parent_version INTEGER NOT NULL`
  - `weights_json TEXT NOT NULL` (4-element float array)
  - `bias REAL NOT NULL`
  - `total_thrust_n REAL NOT NULL`
  - `active_count INTEGER NOT NULL`
  - `status TEXT NOT NULL` (`committed` or `rolled_back`)
  - `digest TEXT NOT NULL` (SHA-256 canonical slice digest)
  - `created_at_ms INTEGER NOT NULL`
- `segment_batches`:
  - Composite primary key `(batch_key, sector_id)`
  - Stores `version`, `reading_count`, `exact_thrust_ratio`, `peak_temp_mc` (milli-celsius segment peak), `retracted` (`0`/`1`), and canonical `payload_json`.
- `eddy_holds`:
  - `hold_id INTEGER PRIMARY KEY AUTOINCREMENT`
  - Records `version`, `sector_id`, `action` (`quarantine` or `attenuate`), `anomaly_score`, and `reason`.
  - A hold's effective status is derived by joining its `version` to `levitation_versions.status`: holds of `committed` versions are `active` (current alarms); holds of `rolled_back` versions are `revoked` (kept for audit only).
- `ledger_meta`:
  - `meta_key TEXT PRIMARY KEY`, `meta_value TEXT NOT NULL`
  - Holds the monotonically increasing `ledger_generation` counter, bumped inside every mutating transaction (commit, retraction, rollback) so peer service instances sharing the database file can detect ledger changes they did not perform.

## 3. HTTP Endpoints

### `GET /healthz`
Returns `200 OK`:
```json
{"status": "ok", "service": "maglev-stator-thrust", "active_version": 1}
```

### `GET /routes`
Returns `200 OK` with the full list of supported HTTP routes and methods.

### `POST /api/v1/stator/commit`
Request JSON:
```json
{
  "batch_key": "east_corridor_cycle_01",
  "expected_version": 1,
  "cutoff_ts_ms": 1733740860000,
  "window_span_ms": 60000,
  "batch_size": 4,
  "readings": []
}
```
Responses:
- `201 Created`: New checkpoint committed.
- `200 OK`: Idempotent replay with matching `batch_key` and canonical digest for a still-committed batch.
- `400 Bad Request`: Missing required fields or malformed JSON.
- `409 Conflict`: Optimistic version/generation mismatch, revoked control version, divergent digest for an existing `batch_key`, or resubmission of a `batch_key` invalidated by rollback (`RevokedBatchError`). A rolled-back batch never again receives a success receipt, while a still-committed batch always keeps its idempotent replay receipt.

### `GET /api/v1/stator/versions`
Returns `200 OK` with `active_version`, `ledger_generation`, `model_state`, `global_thrust`, `revoked_versions`, `checkpoints`, `segment_batches`, `eddy_holds` (current alarms of committed versions only), and `revoked_eddy_holds` (alarms invalidated by rollback, retained for audit). All fields are re-synchronized with the shared ledger on every request, so concurrent service instances and post-restart processes observe the same state.

### `POST /api/v1/stator/retract`
Request JSON: `{"batch_key": "...", "sector_id": "..."}`
Responses: `200 OK` with exact `retracted_ids`, `removed_count`, `thrust_delta_n`, and rebuilt `remaining_global_thrust`; a repeated retraction of the same segment is an idempotent no-op (`already_retracted: true`, `removed_count: 0`); `404 Not Found` if segment does not exist.

### `POST /api/v1/stator/rollback`
Request JSON: `{"target_version": 1}`
Responses: `200 OK` with `rollback`, `active_version`, `revoked_versions`, restored `model_state`, and rebuilt `global_thrust`; `400 Bad Request` if `target_version` is invalid.

## 4. CLI Contract (`python3 -m maglev_stator_thrust.cli`)

- `demo`: Commits east/west sample payloads, verifies idempotent replay, and prints structured JSON diagnostics.
- `bench --items N --batches B`: Emits `items`, `batches`, `total_elapsed_ms`, `throughput_items_per_sec`, `p95_ms`, and `peak_memory_kb`.
- `fault-replay --items N`: Emits six-topology parity results, stale-version/retraction/rollback fault checks, and linear memory scaling probe JSON.
- `serve --host H --port P --db PATH`: Serves the JSON HTTP API using `ThreadingHTTPServer`.

## 5. Phase-2 Schema Extensions

1. Add optional `corridor_id` partitioning to `levitation_versions` and `segment_batches` for multi-line deployments.
2. Add optional `retraction_reason` audit metadata to `POST /api/v1/stator/retract`.
