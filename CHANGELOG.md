# Changelog


## [0.6.0] - 2026-12-16

### Changed

- **Breaking:** Support `autumn-web` 0.12. The plugin now needs `autumn-web`
  0.12. Apps on `autumn-web` 0.11 stay on 0.5.0.
- The fleet has the name `duckdb` (`FLEET_NAME`). It joins the slot
  ownership that the app shares between its fleets (`join_ownership`).

## Unreleased

## [0.5.0] - 2026-12-01

### Added

- Feature `lake`: `ParquetLakeSink`, a sink for the Autumn `LakeSink` seam.
  It writes the replicas of a SQLite fleet as Parquet files under its own
  prefix, with one manifest per member and generation. A load exports only
  changed members. It takes slot fleets. `ParquetLake::query` runs DuckDB
  over the files with the plugin deadline, interrupt, limits and
  `memory_limit`. `ParquetLake::members` and the `_autumn_lake_tenants`
  table list the members.
- A DuckDB fleet can be a sidecar of another fleet, for example the SQLite
  fleet: `DuckDbFleetPlugin::sidecar_of` and `attach_sidecar`. The DuckDB
  file follows the keys and the slot ownership of that fleet. A delete of the
  primary database deletes the DuckDB file.
- `DuckDbEngine::on_rebuild` and `DuckDbFleetPlugin::on_rebuild`: hooks that
  fill a new file from the tenant source. `FleetEngine::rebuild` runs them.
- `spawn_sidecar_fence`: it closes the sidecar files of lost slots.
- `DuckDbError::Fleet`, `FleetFailure` and `From<FleetError> for
  DuckDbError`: a fleet error keeps its HTTP status, for example 421 for a
  non-owner. `is_retryable` is `true` for a full fleet.
- `instance_defaults`, `DEFAULT_THREADS`, `DEFAULT_MEMORY_LIMIT`,
  `DEFAULT_MAX_CONNECTIONS` and `DEFAULT_REBUILD_TIMEOUT`.
- `DuckDbEngine::rebuild_timeout`, and the `ship_mode` and
  `rebuild_timeout_secs` keys of `[duckdb_fleet]`.

### Fixed

- `DuckDbFleetPlugin::config` applies the `.duckdb` default when
  `fleet.path` is `None`. It kept core's `.db` name before. Fixes #12.

### Changed

- **Breaking:** A fleet file counts the memory that DuckDB holds, not its
  `memory_limit`. The engine reads `duckdb_memory()` at the open and after
  each call. The count is the smaller of that figure and `resident_bytes`.
  Before the first read, it is `resident_bytes`. `resident_bytes` is now a
  ceiling, so a small value caps each file. The budget admits more files than
  before. The figure is a snapshot, not a peak. Set the budget with margin.
- **Breaking:** The default ship mode of `DuckDbEngine` is
  `ShipMode::Rebuild`. Set `ship_mode = "generations"` (or call
  `ship_every`) to ship generations. `ship_every_secs` needs
  `ship_mode = "generations"`.
- **Breaking:** `FleetDuckDb::for_key` returns `DuckDbError`.
  `DuckDbFleetConfig::ship_every` and `resident_bytes` are `Option`s.
- **Breaking:** Each fleet database gets one thread,
  `memory_limit = "256MiB"` and four connections, unless
  `[duckdb_fleet.engine]` sets them. This can lower the throughput.
- **Breaking:** The default file name is `{bucket}/{tenant}.duckdb` (or
  `{bucket}/slot-{slot}.duckdb`). A fleet with no `path` does not find its
  old `.db` files. Set `path` to keep them.
- **Breaking:** `DuckDbEngine::new` reads the resident ceiling from
  `memory_limit`. `validate` needs `resident_bytes` when
  `engine.memory_limit` is not a size above 0. `ship_every_secs` is 1 to
  86400.
- A new fleet file comes from a staging file. The path never holds a
  partial file.

## [0.4.0] - 2026-11-20

### Changed

- **Breaking:** Support `autumn-web` 0.11. The plugin now needs `autumn-web`
  0.11. Apps on `autumn-web` 0.10 stay on 0.3.0.

### Added

- The `fleet` feature: `DuckDbEngine`, `DuckDbFleetPlugin` and the
  `FleetDuckDb` extractor. Each tenant or slot gets its own DuckDB file in an
  Autumn database fleet. The engine passes the Autumn fleet conformance kit.

## [0.3.0] - 2026-11-06

### Changed

- **Breaking:** Support `autumn-web` 0.10. The plugin now needs `autumn-web`
  0.10 and Rust 1.97. Apps on `autumn-web` 0.9 stay on 0.2.0.

## Unreleased

## [0.5.0] - 2026-12-01

## 0.2.0 — 2026-10-31

### Changed

- Support `autumn-web` 0.9. The plugin now needs `autumn-web` 0.9.

## 0.1.0

- Require `autumn-web` 0.8.
- `DuckDbPlugin` and the `DuckDb` extractor. `DuckDb::open` and `DuckDb::shutdown` for use without the plugin.
- `DuckDbQuery` with bound parameters, `execute`, `fetch`, `fetch_as`, `fetch_optional`, `fetch_optional_as`, `fetch_one` and `fetch_one_as`.
- Per-query `timeout` and `max_rows`.
- `DuckDb::with_connection` for the full `duckdb` API.
- `Value`, `Row` and `Param` types. Serde decoding of rows.
- A timeout and a connection limit for each call. A row limit and a byte limit for each fetch.
- The plugin interrupts timed-out, dropped and open-at-shutdown calls.
- Each call gets a new connection, so no session state leaks between calls.
- Safe defaults: no external access, no extension auto-install or auto-load, a locked configuration.
- Refusal of SQL with more than one statement.
- Setup hooks that run before the plugin disables external access and locks the configuration.
- A readiness check, Prometheus metrics and a `CHECKPOINT` at shutdown.
- Features: `bundled` (default), `parquet` and `json`.
