# autumn-plugin-duckdb

An [Autumn](https://github.com/autumn-foundation/autumn) plugin for [DuckDB](https://duckdb.org). Handlers run SQL with bound parameters and get typed rows.

- Bound parameters: prepared statements. One statement for each query.
- Typed rows: `serde` decodes rows into your structs, tuples or scalars.
- Limits: a timeout, a connection limit, and a row limit and a byte limit for each fetch. The plugin interrupts timed-out and dropped queries.
- Safe defaults: no file access, no extension downloads and a locked configuration after startup.
- Isolation: each call gets a new connection. No session state reaches the next call.
- Operations: a readiness check, Prometheus metrics and a `CHECKPOINT` at shutdown.
- Tests: use an in-memory database. The tests need no server.

## Install

```toml
[dependencies]
autumn-plugin-duckdb = "0.4"
```

```rust,no_run
use autumn_plugin_duckdb::{DuckDb, DuckDbPlugin, DuckDbResultExt as _};
use autumn_web::prelude::*;

#[derive(serde::Deserialize, serde::Serialize)]
struct Total {
    region: String,
    total: f64,
}

#[get("/totals/{year}")]
async fn totals(db: DuckDb, Path(year): Path<i32>) -> AutumnResult<Json<Vec<Total>>> {
    let rows = db
        .query("SELECT region, sum(amount) AS total FROM sales WHERE year = ? GROUP BY region")
        .bind(year)
        .fetch_as::<Total>()
        .await
        .or_http()?;
    Ok(Json(rows))
}

#[autumn_web::main]
async fn main() {
    autumn_web::app()
        .plugin(DuckDbPlugin::new().setup(|conn| {
            conn.execute_batch("CREATE TABLE IF NOT EXISTS sales (region TEXT, year INT, amount DOUBLE)")
        }))
        .routes(routes![totals])
        .run()
        .await;
}
```

An app can have one `DuckDbPlugin` only. Use `ATTACH` in a setup hook for more databases, or a fleet for one database for each tenant. See [Fleets](#fleets).

The `bundled` feature is on by default. It builds DuckDB from source, so the first build takes some minutes. Turn it off to link a system `libduckdb`. The `parquet` and `json` features build those extensions into DuckDB. They also turn on `bundled`.

## Configuration

The plugin reads `[duckdb]` in `autumn.toml`. Profile sections and profile files override it. `AUTUMN_DUCKDB__<KEY>` variables override all files. A list variable has comma-separated items.

```toml
[duckdb]
path = "data/app.duckdb"          # Default: ":memory:".
access_mode = "automatic"         # "automatic", "read_only" or "read_write".
threads = 4                       # Optional. Default: the DuckDB default.
memory_limit = "2GB"              # Optional. Default: the DuckDB default.
max_connections = 8               # 1 to 1024. Calls in use at the same time.
timeout_ms = 30000                # 1 to 86400000. Includes the wait for a connection.
max_rows = 10000                  # More rows give an error.
max_result_bytes = 67108864       # More bytes of values give an error.
enable_external_access = false    # If true, SQL can read and write files and URLs.
allowed_directories = ["data/"]   # SQL can use these directories when external access is off.
autoinstall_extensions = false    # If true, DuckDB downloads known extensions.
autoload_extensions = false       # If true, DuckDB loads installed extensions.
lock_configuration = true         # If true, SQL cannot change settings after startup.
health_check = true               # Adds the `duckdb` readiness check.
checkpoint_on_shutdown = true     # Runs CHECKPOINT on a writable file at shutdown.

[duckdb.settings]                 # Other DuckDB options. TOML only.
default_order = "desc"
```

Do not put a key in `settings` that the plugin sets, for example `threads` or `enable_external_access`. Do not put `search_path` or `schema` there: they apply to one connection only. `read_only` needs a file. The plugin does not support MotherDuck paths (`md:`).

Change values in code with `DuckDbPlugin::configure`. Give the full configuration with `DuckDbPlugin::config`.

## Startup

The plugin opens the database in these steps:

1. Open with the access mode, the threads, the memory limit, the extension flags and `settings`.
2. Set `allowed_directories`.
3. Run the setup hooks, in order. They have full file access. Use them to create tables, load data or `LOAD` an extension.
4. Disable external access, unless `enable_external_access` is `true`.
5. Lock the configuration, unless `lock_configuration` is `false`.

A bad configuration or a failed setup hook stops the boot.

Setup hooks run on the root connection. Each call gets a new connection. So only database objects reach the calls: tables, views, macros, `ATTACH` and `LOAD`. Session state does not: `SET search_path`, `USE`, `SET VARIABLE`, temp tables and temp views.

## Queries

A call is one query or one `with_connection` closure.

| Method | Result |
|--------|--------|
| `execute()` | The changed row count. Use it for DDL, `INSERT`, `UPDATE` and `DELETE`. `INSERT ... RETURNING` and `CREATE TABLE ... AS` give 0. |
| `fetch()` | All rows as `Row` values. |
| `fetch_as::<T>()` | All rows as `T`. A struct reads by column name. A tuple reads by position. |
| `fetch_optional()`, `fetch_optional_as::<T>()` | The first row, if any. The plugin reads no more rows. |
| `fetch_one()`, `fetch_one_as::<T>()` | The first row. No row gives `DuckDbError::NotFound`. |

A row with one column also decodes into the column type: `fetch_one_as::<i64>()` for `SELECT count(*) ...`, or `fetch_one_as::<Vec<f64>>()` for `SELECT list(price) ...`.

`timeout(duration)` and `max_rows(n)` replace the configuration for one query.

DuckDB makes the full result before the plugin reads it. The row limit and the byte limit protect the app, not DuckDB. Use `LIMIT` in the SQL and `memory_limit` for DuckDB.

`DuckDb::with_connection` runs a closure on a new connection, on a blocking thread. Use it for the full `duckdb` API, for example a transaction or an appender. The timeout applies, but the row limit and the byte limit do not. DuckDB rolls back a transaction that the closure leaves open. At the timeout, the call returns. The closure continues until DuckDB stops its query. To return an app error, return `Ok(Err(app_error))` from the closure.

`DuckDb::open` opens a database without the plugin, for example in a test or a tool. Call `DuckDb::shutdown` when you do not need it.

### Parameters

Use `?` or `$1` in the SQL and `bind` for each value. The plugin compares the counts before the run. A mismatch gives `DuckDbError::ParameterCount`.

| Rust value | `Param` |
|------------|---------|
| `bool` | `Bool` |
| `i8` to `i64` | `Int` |
| `u8` to `u64` | `UInt` |
| `i128` | `HugeInt` |
| `u128` | `UHugeInt` |
| `isize`, `usize` | `Int`, `UInt` |
| `f32`, `f64` | `Float` |
| `&str`, `String` | `Text` |
| `Vec<u8>`, `&[u8]` | `Blob` |
| `None` | `Null` |

DuckDB casts text to the parameter type if the SQL gives the type, for example `d > ?` for a `DATE` column. In a function call, cast the parameter in the SQL: `year(?::DATE)`.

SQL text with more than one statement gives `DuckDbError::MultipleStatements`. SQL text that ends in an open literal or block comment gives `DuckDbError::OpenLiteral`. The plugin checks this before the call, because `duckdb-rs` runs each statement before the last one in `prepare`.

### Values

| DuckDB type | `Value` |
|-------------|---------|
| `TINYINT` to `BIGINT` | `Int` |
| `UTINYINT` to `UBIGINT` | `UInt` |
| `HUGEINT`, `UHUGEINT` | `HugeInt`, `UHugeInt` |
| `FLOAT`, `DOUBLE` | `Float` |
| `DECIMAL` | `Decimal` (exact text) |
| `VARCHAR`, `ENUM`, `UUID` | `Text` |
| `BLOB`, `BIT`, `GEOMETRY` | `Blob` |
| `DATE`, `TIME`, `TIMESTAMP` | `Date`, `Time`, `Timestamp` (ISO 8601 text) |
| `TIMESTAMPTZ` | `Timestamp` (ISO 8601 text in UTC, with `Z`) |
| `INTERVAL` | `Interval` |
| `LIST`, `ARRAY` | `List` |
| `STRUCT`, `MAP` | `Struct`, `Map` |
| `UNION` | the member value |

The plugin refuses `TIME_NS`, `TIMETZ`, `BIT`, `BIGNUM` and `VARIANT` columns with `DuckDbError::UnsupportedType`, because `duckdb-rs` loses data. Cast them to `VARCHAR` in the SQL. A `TIMESTAMPTZ` in a `UNION` has no `Z`.

A decimal decodes into `f64` or `String`. A decimal with no fraction also decodes into an integer type. A `HUGEINT` decodes into `i64` if it fits. `SUM` gives a `HUGEINT`.

A `Row` serializes as a JSON object. A map serializes as an object if each key is a scalar, or else as a list of `{key, value}` entries. JSON has no `NaN` or infinity: they become `null`.

## Errors

`or_http()` (from `DuckDbResultExt`) and `DuckDbError::into_autumn` give an `AutumnError` with the status in this table. The `?` operator also converts, but it always gives status 500.

| Error | Status |
|-------|--------|
| `NotFound` | 404 |
| `Database` with the class `Constraint` | 409 |
| `Timeout` | 504 |
| `Cancelled`, `ShuttingDown`, a write conflict | 503 |
| all other errors | 500 |

`is_retryable()` is `true` for a write conflict only. A timed-out query can have changed data before the interrupt.

The error text and the debug text show the DuckDB error class only, for example `Catalog`. `DuckDbError::detail` gives the full message. Do not show it to users. It can hold SQL text and key values. The plugin decode messages name the column but not the value. A custom `Deserialize` impl can put a value in its own message.

## Fleets

The `fleet` feature gives each tenant (or each slot) its own DuckDB file. Autumn core runs the fleet: keys, paths, opens, idle closes, the memory budget, slot ownership and fencing. The plugin gives the DuckDB engine and the `FleetDuckDb` extractor. The `fleet` feature turns on the `sqlite` feature of `autumn-web`, because core replication needs it.

```toml
[dependencies]
autumn-plugin-duckdb = { version = "0.4", features = ["fleet"] }
```

### A sidecar of the SQLite fleet

Use this mode for per-tenant analytics next to a SQLite fleet (`[database.fleet]`). The DuckDB file of a tenant follows the SQLite database of that tenant:

- It uses the same keys, so it uses the same slot and the same owner. The sidecar never claims slots.
- When the SQLite database opens, the sidecar opens the DuckDB file, if it is there.
- The first `FleetDuckDb` use makes a missing file. The rebuild hooks fill it.
- A delete, a restore or a new owner of the SQLite database deletes the DuckDB file. The next use rebuilds it.

```rust,no_run
# #[cfg(feature = "fleet")]
# mod example {
use autumn_plugin_duckdb::fleet::{DuckDbFleetPlugin, FleetDuckDb};
use autumn_plugin_duckdb::DuckDbResultExt as _;
use autumn_web::db::fleet::SqliteEngine;
use autumn_web::prelude::*;

#[get("/events/count")]
async fn count(db: FleetDuckDb) -> AutumnResult<String> {
    let n: i64 = db.query("SELECT count(*) FROM events").fetch_one_as().await.or_http()?;
    Ok(n.to_string())
}

pub async fn run() {
    autumn_web::app()
        .plugin(
            DuckDbFleetPlugin::new()
                .sidecar_of::<SqliteEngine>()
                .setup(|conn| conn.execute_batch("CREATE TABLE IF NOT EXISTS events (at TIMESTAMP, kind TEXT)"))
                .on_rebuild(|key, db| async move {
                    // Read the source rows of `key` and insert them into `db`.
                    let _ = (key, db);
                    Ok(())
                }),
        )
        .routes(routes![count])
        .run()
        .await;
}
# }
# fn main() {}
```

The rebuild hooks run after the lockdown, so SQL in a hook cannot read files. Read the source rows in Rust. Then insert them with `bind` or an appender. Do not turn on external access for a hook: each tenant could then read the files of the other tenants.

Rules for a sidecar:

- The sidecar root must not be the SQLite fleet root.
- The mode must be the SQLite fleet mode.
- The ship mode must be `rebuild`.
- Do not set `[duckdb_fleet.ownership]`.
- `FleetDuckDb` makes a file for each tenant it gets. Let only known tenants reach it, for example with the Autumn tenancy middleware.
- At shutdown, Autumn releases the slots before the sidecar closes its files. The sidecar closes the files of a lost slot within one second.

### A fleet with its own ownership

Without `sidecar_of`, the DuckDB fleet stands alone. With `[duckdb_fleet.ownership]`, it claims its own slot ranges.

### Configuration

The plugin reads `[duckdb_fleet]`. The top keys are the Autumn fleet keys, as in `[database.fleet]`. `engine` has the `[duckdb]` keys, except `path`:

```toml
[duckdb_fleet]
mode = "tenant"                      # one file for each tenant; "slot" gives one for each slot
root = "data/analytics"
create_on_demand = true              # a sidecar always creates a missing file
path = "{bucket}/{tenant}.duckdb"    # the default; "{bucket}/slot-{slot}.duckdb" in slot mode
max_resident_bytes = 4294967296      # the memory budget of all open files
ship_mode = "rebuild"                # "rebuild" (no replica) or "generations"
# ship_every_secs = 60               # the interval of "generations": 1 to 86400
# resident_bytes = 268435456         # the most that one file counts; default: engine.memory_limit
rebuild_timeout_secs = 300           # the time limit of the rebuild hooks of one build: 1 to 86400

[duckdb_fleet.engine]                # a key that is not set gets the fleet default
threads = 1                          # the fleet default
memory_limit = "256MiB"              # the fleet default
max_connections = 4                  # the fleet default
```

`AUTUMN_DUCKDB_FLEET__ROOT` and `AUTUMN_DUCKDB_FLEET__OWNERSHIP__OWNER` set `root` and `ownership.owner`.

### Replication

`ship_mode = "generations"` ships each file to a replica. The plugin installs replication at startup, before the first open. Set the replica in `[duckdb_fleet.replica]`. It has the keys of `[replication]`. With no table, the plugin uses an enabled `[replication]` section. A table with `enabled = false` turns the replica off.

```toml
[duckdb_fleet]
mode = "tenant"
root = "data/analytics"
ship_mode = "generations"
ship_every_secs = 30

[duckdb_fleet.replica]
path = "/mnt/replicas"               # or a [duckdb_fleet.replica.s3] table
```

- A fleet with ownership restores a missing file from the replica. A takeover on an empty volume reads each file at its newest generation.
- Without a replica, a takeover opens empty files. With ownership and `ship_mode = "generations"`, the plugin logs one warning at startup.
- The health check has the `replication:fleet` indicator.
- The plugin stores replica objects under `<prefix>/<profile>/duckdb/`. A SQLite fleet can share the destination.
- An enabled `[replication]` section also makes Autumn replicate its SQLite control database. Use `[duckdb_fleet.replica]` with a non-SQLite app.
- Ownership turns on `restore_missing`. Set `restore_missing = true` to restore with no ownership. Then the plugin logs a warning: nothing fences the old owner.
- Without a control database, a failed purge of a deleted replica is not retried. The plugin logs a warning.
- Use one fleet for each control database. The tombstone table has no fleet column.
- The plugin does not check a replica bucket against `[storage.s3]`. Use another bucket.
- A sidecar does not install replication. Its primary does.
- Shutdown closes each file, ships its last generation and stops the loop.
- `ship_mode = "rebuild"` ignores all replica settings.

### Behavior

- The extractor opens the file of the request tenant. It gives `400` with no tenant and `421` when another host owns the slot. `FleetDuckDb::for_key(&state, tenant)` opens a file in a job. Its error is `DuckDbError::Fleet`, with the same status.
- Each file has the table `autumn_fleet.identity`. It holds the tenant key and the ownership epoch. A file of another key, or of a newer epoch, does not open.
- Rebuild mode is the default. The file holds derived data: the rebuild hooks make it again from the tenant source. A restore runs the hooks on a new file. `ship_mode = "generations"` ships the file to the replica. See Replication.
- The engine builds a new file in a staging file. It puts the file at its path only after the hooks succeed. A failed build keeps the old file.
- Each file counts the memory that DuckDB holds (`duckdb_memory()`), at most `resident_bytes`. Above `max_resident_bytes`, the fleet closes the oldest idle file. The count leaves out the idle process. The RSS is higher. Set the budget with margin.
- A snapshot waits for the calls of the file, runs `CHECKPOINT` and copies the file.
- The plugin closes idle files, and all files at shutdown, in each role.
- All other rules stay. Each call runs on a blocking thread and has a deadline with an interrupt. Each call gets a new connection. External access stays off. The plugin locks the configuration.
- The engine passes the Autumn fleet conformance kit (`autumn_web::plugin_conformance::fleet`).

## A Parquet fleet lake

The `lake` feature gives `ParquetLakeSink`, a sink for the Autumn `LakeSink` seam. It turns the replicas of a SQLite fleet into a Parquet lake. DuckDB queries the lake. The feature turns on `fleet` and `parquet`.

```toml
[dependencies]
autumn-plugin-duckdb = { version = "0.4", features = ["lake"] }
```

```rust,no_run
# #[cfg(feature = "lake")]
# mod example {
use std::sync::Arc;

use autumn_plugin_duckdb::lake::ParquetLakeSink;
use autumn_plugin_duckdb::DuckDbConfig;
use autumn_web::db::fleet::DatabaseFleet;
use autumn_web::replication::ReplicaDestination;

/// `destination` is the replica destination of the fleet replication.
pub async fn tenant_counts(
    fleet: &DatabaseFleet,
    destination: Arc<dyn ReplicaDestination>,
) -> Result<(), Box<dyn std::error::Error>> {
    // The core lake runs the inclusion rule. It reads the tombstones of the fleet.
    let lake = fleet.lake()?;
    let mut config = DuckDbConfig::default();
    config.memory_limit = Some("1GiB".to_owned());
    let sink = ParquetLakeSink::open(destination, "app/prod/lake/parquet")
        .await?
        .outside_root(fleet.root())
        .with_config(config)?;
    let load = lake.load(sink).await?;
    let counts = load
        .lake
        .query("SELECT _autumn_tenant, count(*) AS n FROM notes GROUP BY 1 ORDER BY 1")
        .fetch()
        .await?;
    println!("{} tenants, {} skipped", counts.len(), load.skipped.len());
    Ok(())
}
# }
# fn main() {}
```

What the sink does:

- Core runs the inclusion rule. A tombstoned or purged tenant never reaches the sink. The next load deletes its files. Core applies the rule to each database, so in a slot fleet the rows of a deleted tenant stay in their slot.
- The sink writes one Parquet file for each member and table: `<prefix>/data/<table>/_autumn_tenant=<id>/_autumn_date=<date>/<state>.parquet`. A slot member uses `_autumn_slot=<slot>`. The date is the UTC date of the replica state.
- It keeps one manifest for each member and generation: `<prefix>/manifests/<kind>/<name>/<state>.json`. The manifests are the catalog. There is no DuckLake and no catalog database.
- A load exports only changed members. A member with the same replica state keeps its files. A member with a lost file is exported again.
- Each row has `_autumn_tenant`. A tenant member gives its id. A slot member gives the `tenant_id` column of the row, or `NULL`. So the sink takes slot fleets.
- After each load, the sink deletes each key under `<prefix>/manifests/` and `<prefix>/data/` that no current manifest names. Use one loader for each prefix. Use another prefix for `as_of` loads.
- A manifest of a newer version stops `open`, so an old build does not delete a new lake.
- The sink skips a manifest that names a key of another member or state. The next load deletes it.
- A destination failure fails the load. A member failure is an `Ingest` error: `skip_failed_tenants` skips it.
- The export has no deadline. It runs on the blocking thread of the core load.

Queries:

- `ParquetLake::query` gives a `DuckDbQuery`. The deadline, the interrupt, the row limit, the byte limit and `memory_limit` of the `DuckDbConfig` apply.
- Each table is a view. The first column is `_autumn_tenant`. The table `_autumn_lake_tenants` lists the members, with the columns of the core table and then `member`. `ParquetLake::members` gives the same list.
- Send one query: `SELECT`, `WITH`, `VALUES` or `FROM`. The lake puts it in a subquery, so it cannot write files or change settings. Do not end the SQL with a comment after a `;`.
- The sink turns off external access and locks the configuration. It downloads the files into a scratch directory with mode `0700`. `allowed_directories` names only that directory. `read_in_place(root)` reads the files of a `FileDestination` at `root` with no copy.
- `outside_root(root)` refuses a scratch directory under the fleet root, as the core lake does. It does not check a `read_in_place` root.
- Nulls sort first on `ASC`, as in SQLite. Set `default_null_order` in `settings` to change it.
- The last `ParquetLake` clone and its last call remove the scratch directory, on the thread that drops them.

Types: SQLite types are dynamic. Parquet types are fixed. A column gets the type of its stored values:

- Integers give `BIGINT`, reals give `DOUBLE`, text gives `VARCHAR` and blobs give `BLOB`.
- Integers and reals give `DOUBLE`. An integer above 2^53 then loses precision, and a whole number reads as a real.
- Other mixes give `VARCHAR`. DuckDB casts each value to text, for example a blob to `\x00`. Text sorts as text.
- A column with no value takes its declared type: `INT` gives `BIGINT`, `REAL`, `FLOA` or `DOUB` gives `DOUBLE`, `BLOB` gives `BLOB`. Each other type gives `VARCHAR`.
- A view casts each file to one type for each column, by the same rules. DuckDB sums a `BIGINT` column as a `HUGEINT`.

## Operations

- Readiness: the `duckdb` indicator runs `SELECT 1` on the root connection. It stays up when all connections are in use.
- Metrics: `duckdb_calls_started_total`, `duckdb_calls_total{outcome}`, `duckdb_calls_open` and `duckdb_rows_returned_total`.
- Shutdown: calls work while Autumn drains the requests. Then the shutdown hook refuses new calls, interrupts open calls and runs `CHECKPOINT` on a writable file. If Autumn ends the process before the hook, the WAL keeps the data.
- Logs: the plugin does not log SQL text, parameter values or DuckDB messages.

## Compatibility

- `autumn-web` 0.11.
- DuckDB 1.5 through the `duckdb` crate `~1.10505`. `duckdb-rs` puts each DuckDB release in a minor version, so an upgrade is a new minor version of this crate.
- Rust 1.97 or later.

## License

Apache-2.0.
