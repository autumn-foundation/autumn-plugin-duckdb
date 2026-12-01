# Planning

This document records the plan for `autumn-plugin-duckdb`. It uses three methods: brainstorming, reverse brainstorming and six thinking hats. The last sections give the decisions, the architecture and the TDD plan.

## Goal

An Autumn app runs DuckDB SQL from a handler. The app does one install step. The plugin keeps time, memory and file access in limits.

## 1. Brainstorming

Write all ideas first. Do not judge them in this step.

1. A handler extractor `DuckDb` that gives a database handle.
2. A fluent query builder: `duckdb.query(sql).bind(v).fetch_as::<T>()`.
3. Bind parameters with DuckDB prepared statements.
4. Decode rows into `serde` structs by column name.
5. A `Value` type for each DuckDB type, with lists, structs and maps.
6. Date, time and timestamp values as ISO 8601 text.
7. A connection pool. DuckDB calls block, so they run on blocking threads.
8. A query timeout that interrupts the query in DuckDB.
9. Interrupt the query when the caller drops the future.
10. Interrupt all open queries at app shutdown.
11. A `CHECKPOINT` at shutdown for a file database.
12. A row limit and a byte limit for each result.
13. Read `[duckdb]` in `autumn.toml`, with profiles and `AUTUMN_DUCKDB__*` variables.
14. An in-memory database or a file database. A read-only mode.
15. DuckDB settings: `threads`, `memory_limit` and other keys.
16. Disable external access by default. Allow a list of directories.
17. Disable extension auto-install and auto-load by default.
18. Lock the DuckDB configuration after startup.
19. A setup hook: Rust code that runs on the database before requests.
20. `with_connection`: run Rust code on a pooled connection, for example a transaction or an appender.
21. A readiness check that runs `SELECT 1`.
22. Prometheus metrics: calls by outcome, open calls, rows returned.
23. Map DuckDB error classes to HTTP status codes.
24. Arrow and Polars results.
25. Streaming rows.
26. MotherDuck (cloud DuckDB) support.
27. A migration runner.
28. A test fake.
29. More than one database in one app.

## 2. Reverse brainstorming

Question: "How can we make this plugin fail?" Each answer gives a countermeasure.

| How to make it fail | Countermeasure |
|---------------------|----------------|
| Put user input into the SQL text. | Bind values with prepared statements. Do not format SQL. |
| Send two statements in one string. `duckdb-rs` runs all but the last statement in `prepare`. | Count the statements outside literals and comments. Refuse more than one. DuckDB is the test oracle. |
| Send the wrong number of parameters. | Compare the parameter count before the run. Give a typed error. |
| Read `/etc/passwd` with `read_csv` through an injected query. | Disable external access by default. Allow only listed directories. |
| Turn the limits off again with `SET`. | Lock the configuration after startup. |
| Download an extension at run time. | Disable auto-install and auto-load. |
| Block the async runtime with a slow query. | Run each DuckDB call on a blocking thread. |
| Run a query without end. | Use a deadline. At the deadline, interrupt the query. |
| Lose an interrupt that comes before the query starts. | Mark the ticket as cancelled. Repeat the interrupt until the call ends. |
| Leave a query running after a client disconnects. | A drop guard interrupts the query. |
| Use more connections than the limit. | A semaphore permit stays with the connection until the blocking call ends. |
| Give the next caller a connection with an open transaction. `is_autocommit` always gives `true`. | Always send `ROLLBACK` on return. Drop the connection on an unexpected error. |
| Read a very large result into memory. | A row limit and a byte limit. Too much gives an error, not a partial result. |
| Lose data at shutdown. | Run `CHECKPOINT` on a writable file database. |
| Open an in-memory database in read-only mode. | Validation refuses it. |
| Log secrets or personal data. | Do not log SQL text, parameter values or DuckDB messages. A constraint message can hold a key value. |
| Send internal DuckDB messages to HTTP clients. | The error text gives the DuckDB error class only. `detail()` gives the full message. |
| Panic in a request path. | No `unwrap`, `expect` or `panic` in library code. Clippy denies them. |
| Start with a bad configuration and fail later. | Validate in `build`. Open the database in the startup hook. A failure stops the boot. |
| Change a managed setting through `settings`. | Validation refuses managed keys in `settings`. |
| Make tests slow or flaky. | Tests use in-memory DuckDB. No test uses the network. |

## 3. Six thinking hats

### White hat (facts)

- Autumn 0.8 gives `Plugin`, `on_startup`, `on_shutdown`, `health_indicator`, `metrics_source` and `config_section`.
- The `duckdb` crate 1.10505 wraps DuckDB. The `bundled` feature builds DuckDB from source.
- A `Connection` is `Send` but not `Sync`. `try_clone` gives a new connection to the same database.
- `InterruptHandle::interrupt` stops the running query on one connection. The query fails with an `INTERRUPT Error`.
- An interrupt before the query starts has no effect. A probe proved it.
- `Connection::prepare` runs each statement before the last one. It does not refuse a batch.
- `Connection::is_autocommit` always gives `true`.
- DuckDB error messages can hold SQL text and key values.
- `duckdb-rs` cannot bind lists, structs or maps as parameters.
- One process can open a file database for writes. Many processes can open it read-only.
- DuckDB error messages start with the error class, for example `Catalog Error: ...`.

### Red hat (feelings)

- Users want one line of setup and one line for a query.
- A query that reads server files is the worst result. File access must be off by default.
- Silent truncation of results feels unsafe.

### Black hat (risks)

- The bundled build compiles C++. The first build is slow. CI must cache it.
- DuckDB can change error text between releases. The class parser must accept unknown text.
- A timestamp with a time zone and one without give the same `duckdb-rs` value. We give UTC text for both.
- A blocking thread keeps running after a timeout until DuckDB sees the interrupt.

### Yellow hat (benefits)

- In-memory DuckDB is fast and real. Tests need no fake and no network.
- Prepared statements remove the main SQL injection path.
- A locked configuration and no external access limit the damage of an injection.

### Green hat (new ideas)

- A setup hook runs with full access before the plugin disables external access and locks the configuration. It can create views and load data.
- `with_connection` gives the full `duckdb` API under the same timeout.
- A property test compares our date text with DuckDB's own cast.

### Blue hat (process)

- Pure modules first. Each gets a `# Contract` section and tests.
- Glue modules next. Each gets tests on in-memory DuckDB.
- Each cycle is red, then green, then refactor. Each phase gets a commit.
- At the end, review agents check the code from different angles.

## 4. Decisions

### In scope

Ideas 1 to 23. Idea 29 is in scope through the fleet. See section 8.

### Out of scope

| Idea | Reason |
|------|--------|
| 24. Arrow and Polars | Large dependencies. `with_connection` gives the `duckdb` Arrow API. |
| 25. Streaming rows | The row limit covers the main need. Add later if users ask. |
| 26. MotherDuck | It needs the network. Validation refuses `md:` paths. |
| 27. Migrations | Use the setup hook. |
| 28. A test fake | In-memory DuckDB is the test database. |

## 5. Architecture

| Module | Kind | Job |
|--------|------|-----|
| `config` | pure | `DuckDbConfig`, layering and validation. |
| `param` | pure | `Param`, the bound value type. |
| `statement` | pure | Counts the statements in SQL text. |
| `temporal` | pure | Date, time and timestamp text. |
| `value` | pure | `Value` and `Row`. Conversion from DuckDB values. Result size. |
| `decode` | pure | Serde decoding of `Value` and `Row`. |
| `error` | data | `DuckDbError`, the error class and the HTTP status map. |
| `pool` | glue | The connection pool and the open steps. |
| `client` | glue | `DuckDb` and `DuckDbQuery`: run, timeout, interrupt, limits. |
| `plugin` | glue | `DuckDbPlugin` and the extractor. |
| `health` | glue | The readiness check. |
| `metrics` | glue | Counters and the metrics source. |
| `memory` | pure | Parses DuckDB memory text, for example `256MiB`, into bytes. |
| `fleet` | glue | `DuckDbEngine`, `DuckDbFleetPlugin`, `FleetDuckDb` and the sidecar (feature `fleet`). |
| `catalog` | pure | Keys, manifests, column types and view SQL of the Parquet lake (feature `lake`). |
| `lake` | glue | `ParquetLakeSink` and `ParquetLake` (feature `lake`). |

## 6. TDD plan

Each item is one cycle. Red: write a test that fails. Green: write the minimum code. Refactor: clean up with all tests green.

1. `statement`: counts in plain SQL, literals, identifiers, dollar quotes and comments. Property: the count equals the DuckDB count.
2. `temporal`: known dates, times and timestamps. Property: date text equals the DuckDB cast.
3. `param`: each Rust type converts to the correct `Param`.
4. `value`: each DuckDB value converts. Size counts text, blobs and nested values.
5. `decode`: structs, options, numbers, decimals, lists, maps and enums decode. Wrong types give an error.
6. `error`: the class parser and the HTTP status map.
7. `config`: defaults, TOML, profile layers, environment variables and validation.
8. `pool`: open, access limits, lock, reuse and rollback on return.
9. `client`: fetch, execute, parameter count, limits, timeout, drop and shutdown.
10. `plugin`: the extractor, health, metrics and boot errors, in `TestApp`.

## 7. Review

Five review agents read the code after the build. Each agent had one angle. Each finding got a red test first, then a fix.

| Angle | Main findings |
|-------|---------------|
| Security | Three lexer gaps let a second statement run: `\r` ends a line comment, `$` continues a word, and dollar-quote tags can have non-ASCII letters. The debug text of `DuckDbError` showed the DuckDB message. The byte limit counted empty items as 0. |
| Correctness and concurrency | Reused connections kept session state: `USE`, temp tables, variables, prepared statements. The shutdown watch refused calls while Autumn drained the requests. A timed-out call can have changed data, but `Timeout` was retryable. |
| DuckDB semantics | `TIME_NS` panics in `duckdb-rs`. `TIMETZ`, `BIT` and `BIGNUM` lose data. A nested `UHUGEINT` wraps. `TIMESTAMPTZ` text had no `Z`. A map with a nested key did not serialize to JSON. A whole decimal did not decode into an integer. |
| API and documentation | `shutdown`, `fetch_one`, per-query `timeout` and `max_rows` were missing. `duckdb` needed a `~` pin. Some docs did not match the code. Some text did not follow ASD-STE100. |
| Test quality | Two timing tests failed under CPU load. The statement oracle could not make the three lexer gaps. Some contract lines had no test. |

### Changes after the review

- A new property test checks the safety rule of the lexer: the count is never lower than the statements that DuckDB runs. The lexer fails closed on an open literal or block comment.
- Each call gets a new connection. `try_clone` is fast. This removes the idle list, the rollback on release and the release race.
- The plugin reads the column types before the first row. It refuses the lossy types and keeps nested facts, for example the `Z` of `TIMESTAMPTZ`.
- The shutdown hook alone shuts the handle down. The WAL keeps the data if Autumn ends the process first.
- Timing tests use signals, not sleeps.

### Out of scope for 0.1

- Streaming rows. DuckDB makes the full result first. `LIMIT` and `memory_limit` limit DuckDB.
- A per-connection setup hook. Setup hooks create database objects only.
- `TIMESTAMPTZ` inside a `UNION` has no `Z`: `duckdb-rs` does not give the member type.

## 8. Fleets: one DuckDB for each tenant

Autumn 0.11 gives fleet seams: `FleetEngine`, `FleetLifecycle`, `resolve` and `resolve_key`. Autumn core does the keys, the paths, the eviction, the memory budget and the ownership. This crate gives the DuckDB engine. Autumn core gets nothing DuckDB-specific.

### Brainstorming

1. `DuckDbEngine` opens `{bucket}/{tenant}.duckdb`.
2. A reserved table holds the key and the epoch.
3. `snapshot` runs `CHECKPOINT` and copies the file.
4. A sidecar: the DuckDB file follows the keys of the SQLite fleet.
5. The sidecar shares the slot ownership of the SQLite fleet.
6. The SQLite `on_open` opens the DuckDB file. `release` closes it. `on_delete` deletes it.
7. The default ship mode is `Rebuild`: the DuckDB file holds derived data.
8. A rebuild hook fills a new file from the tenant source.
9. `Generations` ships the file to a replica. It is an opt-in.
10. `FleetDuckDb` maps `FleetError` to `DuckDbError` and keeps the status.
11. `FleetDuckDb::for_key` for jobs.
12. Low defaults for each file: one thread and 256 MiB.
13. `resident_bytes` is a ceiling from `memory_limit`. Section 11 adds the measured figure.
14. The fleet memory budget closes the oldest idle file.
15. A DuckDB fleet with its own ownership, with no SQLite fleet.

### Reverse brainstorming

| How to make it fail | Countermeasure |
|---------------------|----------------|
| Copy the file of tenant A to the path of tenant B. | The identity table holds the key. The open refuses another key. |
| An old owner opens the file after a new owner. | The identity table holds the epoch. The open refuses a newer epoch. |
| Two fleets claim slots on one ownership store. | The sidecar uses the ownership of its primary fleet. It never claims. |
| The sidecar keeps a file of a slot that the host lost. | A loop closes the files of lost slots. Each open checks the owner. |
| The sidecar and the primary share a root. Their path locks collide. | The sidecar refuses the root of its primary. |
| The primary and the sidecar use other key modes. | The sidecar refuses a mode that is not the primary mode. |
| A sidecar hook blocks the primary open. | The hooks start work on a task. They never wait. |
| A rebuild hook opens the primary of the same key. It waits for itself. | The hooks run the DuckDB open on a task, after the primary open. |
| A delete of the primary leaves the DuckDB file. | `on_delete` deletes the DuckDB file. |
| A missing file stays empty. | A new file runs the rebuild hooks. A failed hook deletes the file, so the next open tries again. |
| A rebuild lowers the epoch stamp. | The rebuild reads the old stamp and writes it again. |
| Many open files use all memory. | One thread and 256 MiB for each file. The fleet budget closes idle files. |
| The resident count does not match the DuckDB limit. | The ceiling comes from `memory_limit`. Section 11 counts the measured figure. |
| A non-owner gets a 500. | `DuckDbError::Fleet` keeps the Autumn status: 421 stays 421. |
| A fleet error shows a DuckDB message. | The engine puts the error class only in a fleet error. |

### Six thinking hats

**White hat (facts).**

- `FleetLifecycle::on_open` runs on a blocking thread. `release` and `on_delete` run on an async thread.
- `DatabaseFleet::install_ownership` takes a shared `FleetOwnership`. It does not claim.
- `ShipMode::Rebuild` ships nothing. A restore calls `FleetEngine::rebuild`. A deleted database is not rebuilt.
- DuckDB reads `memory_limit` text with the units KB, MB, GB, TB (1000) and KiB, MiB, GiB, TiB (1024).
- `AutumnError::from(FleetError)` sets the fleet status and the `Retry-After` header.

**Red hat (feelings).**

- A tenant must never see the data of another tenant.
- Analytics must not slow down the source database.

**Black hat (risks).**

- A lifecycle hook that waits can block the SQLite fleet.
- Two fleets on one ownership store end the leases of each other.
- `FleetDuckDb` can open a file for a tenant with no source. The rebuild hooks then make an empty file. Countermeasure: let only known tenants reach the extractor.
- At shutdown, Autumn releases the slots before the sidecar closes its files. The sidecar fence closes them within one second.

**Yellow hat (benefits).**

- The app gets per-tenant analytics with one builder call.
- Rebuild mode needs no object storage.
- The conformance kit tests the engine contract.

**Green hat (new ideas).**

- The rebuild hook gets a `DuckDb` handle. It can use `with_connection` and an appender.
- The sidecar warms the DuckDB file when the primary opens.

**Blue hat (process).**

- Contract first: the `memory` module and the `fleet` contract.
- Red: tests for the parse, the error map, the defaults, the rebuild and the sidecar.
- Green: the minimum code. Refactor with all gates green.
- Review agents check the code from more than one angle.

### Decisions

- `DuckDbEngine` uses `ShipMode::Rebuild` by default. `ship_every` selects `Generations`.
- `DuckDbEngine::on_rebuild` adds a hook. It runs on a new file and on `FleetEngine::rebuild`.
- `DuckDbFleetPlugin::sidecar_of::<E>()` follows the fleet of engine `E`. It shares the ownership. It never claims.
- The sidecar always creates a missing file, on the first `FleetDuckDb` use.
- The sidecar `on_open` uses a background open. It makes no file, so a sweep of the primary stays cheap.
- `release` deletes the sidecar file: a restore or a new owner makes the derived data stale.
- The tasks of one key run in order. A late open never follows a delete.
- A build uses a staging file. A failed build keeps the old file.
- `instance_defaults()`: `threads = 1`, `memory_limit = "256MiB"`, `max_connections = 4`.
- The ceiling is `memory_limit` in bytes. The `resident_bytes` key overrides it. Section 11 counts the measured figure.
- `FleetDuckDb::for_key` returns `DuckDbError`. `DuckDbError::Fleet` holds the `FleetError`.

### TDD plan

1. `memory`: units, decimals, case, spaces, bad text. Property: the parse equals the DuckDB value.
2. `error`: `Fleet` keeps the status, hides the detail and converts to an `AutumnError` with the status.
3. `fleet` engine: `Rebuild` by default, the defaults, the resident bytes, the rebuild hook and `rebuild`.
4. `fleet` conformance: the kit passes in `Rebuild` mode, with a rebuild restore, and in `Generations` mode.
5. `fleet` sidecar: two tenants are isolated. A non-owner gets 421. A delete removes the file. The budget closes an idle file. A rebuild fills a missing file.

### Review

Four review agents read the fleet change. Each agent had one angle. Each fix got a test first.

| Angle | Main findings |
|-------|---------------|
| Correctness and concurrency | A restore or a new owner of the primary left a stale sidecar file. A crash during a build left a partial file. `rebuild` deleted the old file before the new file was ready. Sidecar tasks of one key ran in any order. A background primary open made sidecar files. |
| Security and rules | The rebuild hooks had no deadline. `read_stamp` opened DuckDB with the default extension flags. A stamp that could not be read became 0. A memory limit of 0 bytes escaped the budget. A very large `ship_every_secs` panics in Autumn. |
| API and documentation | The `Retry-After` text, the CHANGELOG breaking changes and some ASD-STE100 sentences needed fixes. |
| Test quality | Some asserts passed for the wrong reason. The plugin startup hook and the ownership path had no test. |

## 9. A Parquet lake on the `LakeSink` seam

Autumn 0.11 gives the `LakeSink` seam. Core lists the replicas, applies the tombstone rule, asks the sink `has`, restores each other member and calls `add`. The core lake is one SQLite file. This crate adds a Parquet lake that DuckDB queries.

### Brainstorming

1. `ParquetLakeSink` implements `LakeSink`. `finish` gives a `ParquetLake`.
2. One Parquet file for each member and table.
3. Keys: `<prefix>/data/<table>/_autumn_tenant=<id>/_autumn_date=<date>/<state>.parquet`.
4. A slot member uses `_autumn_slot=<slot>` in the key.
5. Each row has an `_autumn_tenant` column. A tenant member gives its id. A slot member gives the `tenant_id` column of the row.
6. One manifest for each member and generation: `<prefix>/manifests/<kind>/<name>/<state>.json`.
7. `has` compares the generation in the manifest. `keep` restores nothing.
8. `finish` deletes each manifest and each data file that no current manifest names.
9. The sink reads the restored SQLite file with Diesel. DuckDB has no SQLite reader without the network.
10. A DuckDB appender loads the rows into a staging table. `COPY` writes the Parquet file.
11. The column type comes from the stored values, not only from the declared type.
12. The manifest records the type of each column. The view casts each column to one type.
13. `ParquetLake::query` returns a `DuckDbQuery`. Deadline, interrupt, row limit and `memory_limit` apply.
14. The query wraps the SQL in `SELECT * FROM (...)`. So SQL cannot write files.
15. The sink downloads the Parquet set into a private scratch directory. `allowed_directories` names it.
16. `read_in_place` reads the files of a file destination where they are. No copy.
17. A DuckLake catalog. A catalog database.
18. Arrow output.

### Reverse brainstorming

| How to make it fail | Countermeasure |
|---------------------|----------------|
| Put the lake under `<base>/fleet/`. Core lists it as a database. | Refuse a prefix with a `fleet` segment. |
| A table name has `/`, `:` or `..`. The key escapes or the destination refuses it. | Encode each key segment. Keep only ASCII letters, digits, `_` and `-`. |
| `Notes` and `notes` become two views. | Group tables by the ASCII lower case name, as SQLite does. |
| One tenant stores text in an `INTEGER` column. The union of the files fails. | The manifest records the type. The view casts to the join of the types: `VARCHAR` for a mix. |
| A column is all `NULL`. Its Parquet type breaks the cast to another type. | Write an all-`NULL` column as `VARCHAR`. It casts to each type. |
| `BLOB` and `VARCHAR` files union to `BLOB`. Text becomes bytes. | The view casts. DuckDB does not pick the type. |
| A load fails after it writes part of a member. | `add` deletes the files that it wrote. `finish` deletes each file that no manifest names. |
| A crash leaves two manifests for one member. | `has` accepts a manifest with the same generation. `finish` deletes the others. |
| A tombstoned or purged tenant stays in the lake. | Core never gives it to `has` or `add`. `finish` deletes it. |
| SQL writes into the scratch directory with `COPY`. | The query wraps the SQL as a subquery. `COPY` is not valid there. |
| SQL reads `/etc/passwd`. | External access stays off. `allowed_directories` names the lake directory only. |
| A query runs without end or uses all memory. | The `DuckDb` handle gives the deadline, the interrupt, the row limit and `memory_limit`. |
| The scratch directory goes away while a query runs. | The `DuckDb` handle keeps the directory until the last clone drops. |
| An error shows a DuckDB message with a key value. | A `LakeError` holds the DuckDB error class only. |
| Tests need the network. | Tests use a file destination and temporary directories. |

### Six thinking hats

**White hat (facts).**

- `LakeMember::file` is a checkpointed SQLite file. Core removes it after `add`.
- `LakeGeneration` holds the generation id, the WAL position and the effective time. Two equal values restore the same data.
- Core calls `has` only for included members. A deleted or purged tenant never reaches the sink.
- Destination keys refuse `:`, `\`, empty segments, `.` and `..`.
- DuckDB 1.5 reads Parquet under `allowed_directories` with external access off.
- `union_by_name` widens `BIGINT` and `DOUBLE` to `DOUBLE`. It fails for `BLOB` and a number. It turns `VARCHAR` and `BLOB` into `BLOB`.
- An empty table gives a valid Parquet file with its schema.

**Red hat (feelings).**

- Operators want the same answer from both lakes.
- A load that copies every tenant again each time feels wasteful.

**Black hat (risks).**

- SQLite types are dynamic. Parquet types are fixed. A mixed column loses its storage class: it becomes text.
- Two loaders on one prefix delete the files of each other. One loader for each prefix.
- `read_in_place` reads live files. A later load can delete a file that an old lake reads.

**Yellow hat (benefits).**

- Parquet is columnar and compressed. DuckDB scans it fast.
- A second load exports only changed members.
- Other tools can read the Parquet files.

**Green hat (new ideas).**

- The view reads one `read_parquet` list for each file schema. Most tables have one schema, so one list.
- `_autumn_tenant` in each file lets DuckDB skip row groups by statistics.

**Blue hat (process).**

- Contract first: the pure `catalog` module.
- Red: tests for keys, the type rule, the view SQL and the query wrap.
- Green: the minimum code.
- Red: fleet tests against the core SQLite lake on the same fleet. Green: the `lake` module.
- Refactor with all gates green. Then review agents check the change from more than one angle.

### Decisions

- Feature `lake` = `fleet`, `parquet` and `autumn-web/sqlite`.
- No DuckLake and no catalog database. Core inclusion and the manifest files are the catalog.
- A column type is the join of its stored classes: integer gives `BIGINT`, real gives `DOUBLE`, text gives `VARCHAR`, blob gives `BLOB`. `BIGINT` and `DOUBLE` join to `DOUBLE`. Other mixes join to `VARCHAR`.
- SQLite casts each value to the file type. A column with no value uses `VARCHAR` in the file.
- The view type of a column joins the file types. With no value in any file, the declared affinity selects the type.
- The sink takes slots. A slot row gets `_autumn_tenant` from its `tenant_id` column, or `NULL`.
- The date in the key is the UTC date of the effective time of the generation.
- `finish` deletes unnamed files. A failed delete fails the load. The next load tries again.

### TDD plan

1. `catalog`: segment encoding, member directories, keys, the affinity rule, the type join, the view SQL, the query wrap.
2. `lake`: a tenant fleet. The Parquet lake matches the core lake: counts, rows and per-tenant counts.
3. `lake`: a second load exports only the changed tenant. A third load exports nothing.
4. `lake`: a deleted tenant and a purged tenant leave the lake and the destination.
5. `lake`: a slot fleet loads. Mixed types and all-`NULL` columns query.
6. `lake`: the deadline, the row limit and the file access rules apply to lake queries.

### Review

Four review agents read the lake change. Each agent had one angle. Each fix got a test first.

| Angle | Main findings |
|-------|---------------|
| Correctness and crash safety | `has` trusted a manifest with lost data files, so each later load failed. A failed manifest put could leave the manifest. A newer manifest version was deleted. The keep-alive did not cover an abandoned call. |
| Security and rules | The scratch directories were not private. Manifest keys from the destination were trusted. `with_config` could turn external access on. Glob characters in a path changed the file list. |
| Data semantics | An all-`NULL` column with NUMERIC affinity became `DOUBLE`, so a date compare failed. A mixed value got its text from SQLite in one member and from DuckDB across members. Nulls sorted last, not first as in SQLite. |
| API, docs and tests | No `outside_root`, no member list and no `prefix`. Some docs did not match the code. Some tests passed for the wrong reason, and one shared a short timeout with ordinary reads. |

### Changes after the review

- `open` lists the data keys. `has` needs each data key of the manifest, so a lost file is exported again.
- `add` deletes the manifest key after a failed put. A newer manifest version stops `open`.
- `read_catalog` skips a manifest that names a key outside its member or the prefix.
- The pool keeps the scratch directory. Each lease keeps the pool.
- Scratch directories have mode `0700`. The sink turns off external access and locks the configuration. It refuses glob characters and `.tmp-`.
- An all-`NULL` column takes `VARCHAR` unless its declared type is `INT`, `REAL`, `FLOA`, `DOUB` or `BLOB`.
- The appender casts each value with the DuckDB rules, as the view does. So a value has one text form.
- The lake sets `default_null_order` to the SQLite order.
- `outside_root`, `prefix`, `ParquetLake::members` and the table `_autumn_lake_tenants`.

### Second review

One agent checked the fixes. It confirmed them and found smaller gaps. Each fix got a test first.

- A manifest must name the exact keys of its member and state. A manifest of acme cannot name a file of globex.
- The version check reads each key under `manifests/`, not only `.json` keys.
- A failed export deletes each key that it wrote, also a key that a held manifest names.
- The glob check reads the scratch path as given. A canonical Windows path starts with `\\?\`.
- `_autumn_lake_tenants` has the columns of the core table first, with the core time text.
- A user `null_order` or `default_null_order` wins.
- The VARCHAR appender casts the slot tenant, as each other value.

### Known limits

- A column that mixes integers and reals is `DOUBLE`. A whole number reads as a real, and an integer above 2^53 loses precision.
- A mixed column is text. Core keeps the storage class of each value.
- `-0.0` keeps its sign. Core gives `0.0`.

## 10. Fleet replication (issue 10)

The fleet plugin never installed replication. `ship_every_secs` did nothing. A takeover opened empty files.

### Brainstorming

1. Install replication in the plugin from `[duckdb_fleet.replica]`.
2. Read `[replication]` when no replica table exists.
3. Wait for a core installer (autumn#3768) and do nothing now.
4. Add a `DuckDbFleetPlugin::replication(...)` builder.
5. Fail the boot when ownership has no replica.
6. Log one warning when ownership has no replica.
7. Force `restore_missing` when replication is on.
8. Register the `replication:fleet` indicator.
9. Stop the loop at shutdown. The sweeper ships the last generation.
10. Put the decision in a pure function.

### Reverse brainstorming

| How to make it fail | Countermeasure |
|---------------------|----------------|
| Install after the first open. | Install before ownership and before any open. |
| Install twice. | A sidecar never installs. A second install is an error. |
| Ship a rebuild-mode fleet and lose the point of the mode. | A replica with `ship_mode = "rebuild"` is a config error. A global `[replication]` is ignored. |
| Restore a file on two hosts. | `restore_missing` is on only with ownership, or when the config sets it. |
| Log a secret from the replica config. | Log no replica config. Log only `restore_missing`. |
| Warn on each open. | Warn once, at boot. |
| Leak the loop thread. | Stop and join the loop at shutdown. |

### Six thinking hats

- White: core 0.11 has `install_replication` and `FleetReplication`. `replication::build` needs a SQLite URL. `clock_arc` is private.
- Red: a user lost 97,534 rows with no warning. The missing warning is the bug.
- Black: core changes the API soon. Keep the glue in one function.
- Yellow: one new config field. The `fleet` feature turns on `sqlite`.
- Green: the plan is one pure `plan` function and one `install` function.
- Blue: red tests, green code, refactor, review.

### Decisions

- `DuckDbFleetConfig::replica` holds the `[duckdb_fleet.replica]` table. It has the keys of `[replication]`. `enabled` is true when not set.
- With no replica table, an enabled `[replication]` is the replica.
- `fleet` turns on the `sqlite` feature of `autumn-web`: core replication needs it.
- `restore_missing` is on with ownership, or when the fleet key is on.
- Tombstones need the control pool. Without it, the plugin logs a warning.
- Ownership, generations mode and no replica: one warning at boot.
- A sidecar never installs replication. Its primary does.
- The fleet table decides. `enabled = false` turns the replica off, also with an app `[replication]`.
- The plugin uses the app clock and wires the restore check, as core does.
- Shutdown does not join the loop thread: a stuck upload must not hold it.
- Known limits: no shared-bucket check, and one fleet for each control database.

## 11. Measured resident bytes (issue 11)

The fleet budget counted a fixed guess. A lab measured 16 MB for each file against 64 MB counted.

### Brainstorming

1. Run `duckdb_memory()` in `resident_bytes`. Rejected: the seam forbids blocking.
2. Cache the figure in `DuckDb`. Refresh it after each call.
3. Refresh it at the open and after `exclusive`.
4. Read the process RSS. Rejected: it is not per file.
5. Keep the key `resident_bytes` as a ceiling for the figure.
6. Document the count as a ceiling only. Rejected: the budget stays a count of files.
7. Add a floor key. Rejected: no use case.

### Reverse brainstorming

| How to make it fail | Countermeasure |
|---------------------|----------------|
| The figure is not set yet, so the budget counts zero. | Before the first read, count the ceiling. |
| The read fails, for example on a closed pool. | Keep the last figure. A failed read never lowers it. |
| The read blocks the fleet lock. | `resident_bytes` reads an atomic only. |
| The read slows each call. | One small query after the lease ends. Errors are ignored. |
| The figure exceeds the ceiling. | The count is the smaller of the two. |
| The read breaks the call result or the interrupt. | It runs after the call ends. It ignores its error. |
| An idle file counts near zero, so the budget never closes it. | Accepted. `max_open` still limits the files. A floor key is future work. |

### Six thinking hats

**White hat.** `resident_bytes` runs with the fleet lock held. It must not block.
`SELECT sum(memory_usage_bytes) FROM duckdb_memory()` gives the buffer manager use.

**Red hat.** An operator must trust the budget. A wrong budget either wastes memory or closes hot files.

**Black hat.** The figure leaves out the idle process and the thread stacks. RSS stays higher.
The figure is a snapshot after a call, not a peak. It can lag one call.

**Yellow hat.** The budget now follows real use. The key `resident_bytes` still works as a ceiling.

**Green hat.** `memory::counted` is a pure function. `DuckDb` keeps the cache.

**Blue hat.** Contract first (`memory`, `fleet`). Red tests next. Green code last. Then review.

### Decisions

- The count of one file is the smaller of the measured figure and the ceiling.
- The ceiling is `resident_bytes`. The default is `memory_limit` in bytes.
- With no figure yet, the count is the ceiling.
- `DuckDb` refreshes the figure after each call, after `exclusive` and at the open.
- The refresh uses the root connection, after the call frees its permit. A failed refresh keeps the old figure.

### TDD plan

1. `memory::counted`: no figure, a figure below, equal to and above the ceiling.
2. `DuckDb`: the figure is known at the open. It follows the data, `exclusive` and a timed-out call. A closed handle keeps it.
3. `DuckDbEngine`: the count follows the data and stays under the ceiling.
4. Fleet: the budget counts the measured figure, not `memory_limit`.
