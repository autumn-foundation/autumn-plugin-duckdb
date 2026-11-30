#![allow(clippy::unwrap_used, reason = "a test fails on a bad fixture")]

use std::collections::BTreeSet;
use std::path::Path as FsPath;
use std::sync::Mutex;
use std::time::Duration;

use autumn_web::config::{DatabaseConfig, DatabaseFleetConfig};
use autumn_web::db::fleet::{DatabaseFleet, FleetDatabase};
use autumn_web::db::fleet_lake::{FleetLake, LakeLoad, LakeValue, SkipReason};
use autumn_web::db::fleet_replication::FleetReplication;
use autumn_web::db::fleet_tombstones::FleetTombstones;
use autumn_web::fleet_layout::FleetMode;
use autumn_web::reexports::{diesel, diesel_async};
use autumn_web::replication::destination::DestinationError;
use autumn_web::replication::{FileDestination, ReplicationSettings};

use super::*;
use crate::error::DuckDbError;
use crate::value::Value;

const BASE: &str = "app/test";
const PREFIX: &str = "app/test/lake/parquet";

// ── Fixture ─────────────────────────────────────────────────────────────────

/// A destination that records each key that a put writes.
struct Recording {
    inner: FileDestination,
    puts: Mutex<Vec<String>>,
}

impl Recording {
    /// The member directories of the Parquet files put since the last call.
    fn exported(&self) -> BTreeSet<String> {
        self.puts
            .lock()
            .unwrap()
            .drain(..)
            .filter(|key| key.ends_with(".parquet"))
            .filter_map(|key| {
                let partition = key.split('/').nth(6)?;
                Some(partition.to_owned())
            })
            .collect()
    }
}

impl ReplicaDestination for Recording {
    fn describe(&self) -> String {
        self.inner.describe()
    }
    fn put(&self, key: &str, body: &[u8]) -> Result<(), DestinationError> {
        self.puts.lock().unwrap().push(key.to_owned());
        self.inner.put(key, body)
    }
    fn put_file(&self, key: &str, path: &FsPath) -> Result<(), DestinationError> {
        self.puts.lock().unwrap().push(key.to_owned());
        self.inner.put_file(key, path)
    }
    fn get(&self, key: &str) -> Result<Vec<u8>, DestinationError> {
        self.inner.get(key)
    }
    fn get_to_file(&self, key: &str, path: &FsPath) -> Result<(), DestinationError> {
        self.inner.get_to_file(key, path)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, DestinationError> {
        self.inner.list(prefix)
    }
    fn delete(&self, key: &str) -> Result<(), DestinationError> {
        self.inner.delete(key)
    }
}

struct Host {
    tmp: tempfile::TempDir,
    fleet: DatabaseFleet,
    recording: Arc<Recording>,
    tombstones: Arc<FleetTombstones>,
    scratch: PathBuf,
}

fn host(mode: FleetMode, retention: Duration) -> Host {
    let tmp = tempfile::tempdir().unwrap();
    let scratch = tmp.path().join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let fleet = DatabaseFleet::builder(DatabaseFleetConfig {
        mode,
        root: tmp.path().join("fleet").display().to_string(),
        path: None,
        max_open: 8,
        max_resident_bytes: 0,
        pool_size: 2,
        create_on_demand: Some(true),
        idle_close_secs: 0,
        restore_missing: false,
        ownership: None,
        replica_retention_after_delete: retention,
        restore_check_sample: 0,
        replication_workers: 4,
        min_residency: Duration::from_secs(2),
        max_open_policy: autumn_web::config::FleetMaxOpenPolicy::Soft,
        mmap_size: 0,
        cache_size_kib: 0,
    })
    .connect_timeout_secs(60)
    .build()
    .unwrap();
    let recording = Arc::new(Recording {
        inner: FileDestination::new(tmp.path().join("replicas")).unwrap(),
        puts: Mutex::new(Vec::new()),
    });
    let control = autumn_web::db::create_pool(&DatabaseConfig {
        url: Some(format!(
            "sqlite://{}",
            tmp.path().join("control.db").display()
        )),
        connect_timeout_secs: 60,
        ..Default::default()
    })
    .unwrap()
    .unwrap();
    let clock: Arc<dyn autumn_web::time::ClockSource> = Arc::new(autumn_web::time::SystemClock);
    let tombstones = Arc::new(FleetTombstones::new(control, Arc::clone(&clock)));
    let replication = Arc::new(
        FleetReplication::new(
            Arc::clone(&recording) as Arc<dyn ReplicaDestination>,
            ReplicationSettings {
                database_path: PathBuf::new(),
                root: BASE.to_owned(),
                sync_interval: Duration::from_secs(1),
                snapshot_interval: Duration::from_secs(3600),
                max_wal_bytes: 4 * 1024 * 1024,
                retention: Duration::from_secs(24 * 3600),
                verify_interval: None,
            },
            Duration::from_secs(30),
            false,
            clock,
        )
        .with_tombstones(Arc::clone(&tombstones))
        .with_retention_after_delete(retention),
    );
    assert!(fleet.install_replication(replication).is_ok());
    Host {
        tmp,
        fleet,
        recording,
        tombstones,
        scratch,
    }
}

async fn exec(db: &FleetDatabase, sql: &str) {
    let mut conn = db.pool().get().await.unwrap();
    diesel_async::RunQueryDsl::execute(diesel::sql_query(sql), &mut *conn)
        .await
        .unwrap();
}

impl Host {
    fn destination(&self) -> Arc<dyn ReplicaDestination> {
        Arc::clone(&self.recording) as Arc<dyn ReplicaDestination>
    }

    /// Runs `statements` on the database of `id`, then closes it, so its replica holds every commit.
    async fn ship(&self, id: &str, statements: &[&str]) {
        let key = self.fleet.key_for(id).unwrap();
        let db = self.fleet.open(&key).await.unwrap();
        for sql in statements {
            exec(&db, sql).await;
        }
        drop(db);
        self.fleet.close(&key).await;
    }

    fn lake(&self) -> FleetLake {
        FleetLake::new(self.destination(), BASE)
            .with_tombstones(Arc::clone(&self.tombstones))
            .with_scratch_dir(&self.scratch)
    }

    async fn sink(&self) -> ParquetLakeSink {
        ParquetLakeSink::open(self.destination(), PREFIX)
            .await
            .unwrap()
            .with_scratch_dir(&self.scratch)
    }

    async fn load(&self) -> LakeLoad<ParquetLake> {
        self.lake().load(self.sink().await).await.unwrap()
    }

    /// The keys under the lake prefix.
    fn lake_keys(&self, under: &str) -> Vec<String> {
        self.recording.list(&format!("{PREFIX}/{under}/")).unwrap()
    }
}

const NOTES: &str = "CREATE TABLE notes (body TEXT NOT NULL, n INTEGER, price REAL, data BLOB)";

async fn three_tenants(host: &Host) {
    host.ship(
        "acme",
        &[
            NOTES,
            "INSERT INTO notes VALUES ('a1', 1, 1.5, x'01'), ('a2', 2, NULL, NULL)",
            "CREATE TABLE tags (tag TEXT)",
            "INSERT INTO tags VALUES ('red'), ('blue')",
        ],
    )
    .await;
    host.ship(
        "globex",
        &[NOTES, "INSERT INTO notes VALUES ('g1', 10, 0.1, x'ff')"],
    )
    .await;
    host.ship(
        "initech",
        &[
            NOTES,
            "INSERT INTO notes VALUES ('i1', 100, 2.25, NULL), ('i2', NULL, 0.2, x'0a0b'), \
             ('i3', 300, NULL, NULL)",
            "CREATE TABLE tags (tag TEXT, weight INTEGER)",
            "INSERT INTO tags VALUES ('green', 3)",
        ],
    )
    .await;
}

/// One value in a form that both lakes give.
#[derive(Debug, Clone, PartialEq)]
enum Cell {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

fn core_cell(value: &LakeValue) -> Cell {
    match value {
        LakeValue::Null => Cell::Null,
        LakeValue::Integer(v) => Cell::Int(*v),
        LakeValue::Real(v) => Cell::Real(*v),
        LakeValue::Text(v) => Cell::Text(v.clone()),
        LakeValue::Blob(v) => Cell::Blob(v.clone()),
    }
}

fn lake_cell(value: &Value) -> Cell {
    match value {
        Value::Null => Cell::Null,
        Value::Int(v) => Cell::Int(*v),
        // DuckDB sums a `BIGINT` as a `HUGEINT`.
        Value::HugeInt(v) => Cell::Int(i64::try_from(*v).unwrap()),
        Value::Float(v) => Cell::Real(*v),
        Value::Text(v) => Cell::Text(v.clone()),
        Value::Blob(v) => Cell::Blob(v.clone()),
        other => panic!("unexpected value {other:?}"),
    }
}

/// The rows of `sql` from the core SQLite lake.
async fn core_rows(host: &Host, sql: &str) -> Vec<Vec<Cell>> {
    let snapshot = host.lake().materialize().await.unwrap();
    let rows = snapshot.query(sql).await.unwrap();
    rows.rows
        .iter()
        .map(|row| row.iter().map(core_cell).collect())
        .collect()
}

/// The rows of `sql` from the Parquet lake.
async fn parquet_rows(lake: &ParquetLake, sql: &str) -> Vec<Vec<Cell>> {
    lake.query(sql)
        .fetch()
        .await
        .unwrap()
        .iter()
        .map(|row| row.values().iter().map(lake_cell).collect())
        .collect()
}

fn tenants_of(load: &LakeLoad<ParquetLake>) -> Vec<String> {
    load.members
        .iter()
        .map(|member| member.key.name())
        .collect()
}

// ── The lake matches the core lake ──────────────────────────────────────────

const MATCHES: [&str; 5] = [
    "SELECT COUNT(*) FROM notes",
    "SELECT _autumn_tenant, COUNT(*), SUM(n) FROM notes GROUP BY 1 ORDER BY 1",
    "SELECT _autumn_tenant, body, n, price, data FROM notes ORDER BY 1, 2",
    "SELECT _autumn_tenant, tag, weight FROM tags ORDER BY 1, 2",
    "SELECT _autumn_tenant, COUNT(*) FROM tags GROUP BY 1 ORDER BY 1",
];

#[tokio::test]
async fn results_match_the_core_lake() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    three_tenants(&host).await;
    let load = host.load().await;
    assert_eq!(
        tenants_of(&load),
        ["tenant:acme", "tenant:globex", "tenant:initech"]
    );
    assert_eq!(load.lake.tables(), ["notes", "tags"]);
    for sql in MATCHES {
        let core = core_rows(&host, sql).await;
        let parquet = parquet_rows(&load.lake, sql).await;
        assert!(!core.is_empty(), "{sql}");
        assert_eq!(parquet, core, "{sql}");
    }
    // Spot checks of the shared answer.
    assert_eq!(parquet_rows(&load.lake, MATCHES[0]).await, [[Cell::Int(6)]]);
    assert_eq!(
        parquet_rows(&load.lake, MATCHES[4]).await,
        [
            vec![Cell::Text("acme".to_owned()), Cell::Int(2)],
            vec![Cell::Text("initech".to_owned()), Cell::Int(1)],
        ]
    );
}

#[tokio::test]
async fn the_files_follow_the_layout() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    three_tenants(&host).await;
    let load = host.load().await;
    let data = host.lake_keys("data");
    assert_eq!(data.len(), 5, "{data:?}");
    let acme = data
        .iter()
        .find(|key| {
            key.starts_with(&format!(
                "{PREFIX}/data/notes/_autumn_tenant=acme/_autumn_date="
            ))
        })
        .unwrap();
    assert!(acme.ends_with(".parquet"), "{acme}");
    let manifests = host.lake_keys("manifests");
    assert_eq!(manifests.len(), 3, "{manifests:?}");
    assert!(manifests[0].starts_with(&format!("{PREFIX}/manifests/tenant/acme/")));
    // Nothing is written under the fleet listing of core.
    let fleet = host.recording.list(&format!("{BASE}/fleet/")).unwrap();
    assert!(fleet.iter().all(|key| !key.contains("parquet")));
    drop(load);
}

// ── Incremental loads ───────────────────────────────────────────────────────

#[tokio::test]
async fn a_second_load_exports_only_changed_tenants() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    three_tenants(&host).await;
    let first = host.load().await;
    assert!(first.members.iter().all(|member| member.restored));
    assert_eq!(
        host.recording.exported(),
        [
            "_autumn_tenant=acme",
            "_autumn_tenant=globex",
            "_autumn_tenant=initech"
        ]
        .map(str::to_owned)
        .into()
    );
    let before = host.lake_keys("data");

    host.ship(
        "globex",
        &["INSERT INTO notes VALUES ('g2', 20, NULL, NULL)"],
    )
    .await;
    let second = host.load().await;
    let restored: Vec<(String, bool)> = second
        .members
        .iter()
        .map(|member| (member.key.name(), member.restored))
        .collect();
    assert_eq!(
        restored,
        [
            ("tenant:acme".to_owned(), false),
            ("tenant:globex".to_owned(), true),
            ("tenant:initech".to_owned(), false),
        ]
    );
    assert_eq!(
        host.recording.exported(),
        BTreeSet::from(["_autumn_tenant=globex".to_owned()])
    );
    // The old globex file is gone. The other files stay.
    let after = host.lake_keys("data");
    assert_eq!(after.len(), before.len());
    let gone: Vec<_> = before.iter().filter(|key| !after.contains(key)).collect();
    assert_eq!(gone.len(), 1, "{gone:?}");
    assert!(gone[0].contains("_autumn_tenant=globex"));
    assert_eq!(host.lake_keys("manifests").len(), 3);
    for sql in MATCHES {
        assert_eq!(
            parquet_rows(&second.lake, sql).await,
            core_rows(&host, sql).await,
            "{sql}"
        );
    }

    // No change: nothing is exported.
    let third = host.load().await;
    assert!(third.members.iter().all(|member| !member.restored));
    assert!(host.recording.exported().is_empty());
    assert_eq!(
        parquet_rows(&third.lake, MATCHES[1]).await,
        parquet_rows(&second.lake, MATCHES[1]).await
    );
}

// ── Tombstoned and purged tenants ───────────────────────────────────────────

#[tokio::test]
async fn deleted_and_purged_tenants_leave_the_lake() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    three_tenants(&host).await;
    host.load().await;

    // A purge: the replica of globex goes at once.
    let globex = host.fleet.key_for("globex").unwrap();
    assert!(host.fleet.delete(&globex).await.unwrap());
    // A tombstone row with no marker yet.
    host.tombstones
        .record("tenant:initech", Duration::from_secs(3600), true, "test")
        .await
        .unwrap();

    let load = host.load().await;
    assert_eq!(tenants_of(&load), ["tenant:acme"]);
    assert!(
        load.skipped
            .iter()
            .any(|skip| skip.name == "initech" && skip.reason == SkipReason::Deleted)
    );
    // Only initech had `tags.weight`, so neither lake has it now.
    for sql in MATCHES.iter().filter(|sql| !sql.contains("weight")) {
        assert_eq!(
            parquet_rows(&load.lake, sql).await,
            core_rows(&host, sql).await,
            "{sql}"
        );
    }
    // The files and the manifests of both tenants are gone.
    let keys = [host.lake_keys("data"), host.lake_keys("manifests")].concat();
    assert!(!keys.is_empty());
    assert!(
        keys.iter()
            .all(|key| !key.contains("globex") && !key.contains("initech")),
        "{keys:?}"
    );
}

#[tokio::test]
async fn a_tombstone_marker_excludes_a_retained_replica() {
    let host = host(FleetMode::Tenant, Duration::from_secs(3600));
    three_tenants(&host).await;
    host.load().await;
    let globex = host.fleet.key_for("globex").unwrap();
    assert!(host.fleet.delete(&globex).await.unwrap());

    let load = host.load().await;
    assert_eq!(tenants_of(&load), ["tenant:acme", "tenant:initech"]);
    let rows = parquet_rows(&load.lake, "SELECT COUNT(*) FROM notes WHERE body = 'g1'").await;
    assert_eq!(rows, [[Cell::Int(0)]]);
    assert!(
        host.lake_keys("data")
            .iter()
            .all(|key| !key.contains("globex"))
    );
}

// ── Slot fleets ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_slot_fleet_loads_with_the_tenant_of_each_row() {
    let host = host(FleetMode::Slot, Duration::ZERO);
    let table = "CREATE TABLE IF NOT EXISTS notes (body TEXT, tenant_id TEXT)";
    let other = "CREATE TABLE IF NOT EXISTS settings (k TEXT)";
    for (tenant, body) in [("acme", "a1"), ("globex", "g1"), ("acme", "a2")] {
        host.ship(
            tenant,
            &[
                table,
                other,
                &format!("INSERT INTO notes VALUES ('{body}', '{tenant}')"),
                "INSERT INTO settings VALUES ('x')",
            ],
        )
        .await;
    }
    let load = host.load().await;
    assert!(!load.members.is_empty());
    assert!(
        load.members
            .iter()
            .all(|member| matches!(member.key, FleetDbKey::Slot(_)))
    );
    assert_eq!(
        parquet_rows(
            &load.lake,
            "SELECT _autumn_tenant, COUNT(*) FROM notes GROUP BY 1 ORDER BY 1"
        )
        .await,
        [
            vec![Cell::Text("acme".to_owned()), Cell::Int(2)],
            vec![Cell::Text("globex".to_owned()), Cell::Int(1)],
        ]
    );
    // A table with no `tenant_id` column gives `NULL`.
    assert_eq!(
        parquet_rows(
            &load.lake,
            "SELECT COUNT(*), COUNT(_autumn_tenant) FROM settings"
        )
        .await,
        [[Cell::Int(3), Cell::Int(0)]]
    );
    assert!(
        host.lake_keys("data")
            .iter()
            .all(|key| key.contains("/_autumn_slot="))
    );
}

// ── Types ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn mixed_and_empty_columns_query() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    let table = "CREATE TABLE t (n INTEGER, x, b BLOB)";
    host.ship(
        "acme",
        &[table, "INSERT INTO t VALUES (1, 1, x'00'), (2, 2.5, NULL)"],
    )
    .await;
    // Text in an INTEGER column, and a blob mixed with an integer.
    host.ship("globex", &[table, "INSERT INTO t VALUES ('n/a', 7, 5)"])
        .await;
    // No values: each column is all NULL.
    host.ship(
        "initech",
        &[table, "INSERT INTO t VALUES (NULL, NULL, NULL)"],
    )
    .await;
    let load = host.load().await;
    let rows = parquet_rows(
        &load.lake,
        "SELECT _autumn_tenant, n, x, b FROM t ORDER BY 1, 2",
    )
    .await;
    let text = |value: &str| Cell::Text(value.to_owned());
    assert_eq!(
        rows,
        [
            vec![text("acme"), text("1"), Cell::Real(1.0), text("\\x00")],
            vec![text("acme"), text("2"), Cell::Real(2.5), Cell::Null],
            vec![text("globex"), text("n/a"), Cell::Real(7.0), text("5")],
            vec![text("initech"), Cell::Null, Cell::Null, Cell::Null],
        ]
    );
}

// ── Failures ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_member_with_the_tag_column_fails_and_leaves_nothing() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    three_tenants(&host).await;
    host.ship(
        "hooli",
        &[
            "CREATE TABLE a (x INTEGER)",
            "INSERT INTO a VALUES (1)",
            "CREATE TABLE z (_autumn_tenant TEXT)",
        ],
    )
    .await;
    let error = host.lake().load(host.sink().await).await.unwrap_err();
    assert!(
        matches!(error, LakeError::ReservedColumn { ref table, .. } if table == "z"),
        "{error}"
    );
    // The failed add removed the file of table `a`.
    assert!(
        host.lake_keys("data")
            .iter()
            .all(|key| !key.contains("hooli"))
    );

    let load = host
        .lake()
        .skip_failed_tenants()
        .load(host.sink().await)
        .await
        .unwrap();
    assert_eq!(
        tenants_of(&load),
        ["tenant:acme", "tenant:globex", "tenant:initech"]
    );
    assert!(matches!(load.skipped[0].reason, SkipReason::Failed(_)));
    assert!(
        [host.lake_keys("data"), host.lake_keys("manifests")]
            .concat()
            .iter()
            .all(|key| !key.contains("hooli"))
    );
}

#[tokio::test]
async fn a_stray_or_unreadable_key_is_removed() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    three_tenants(&host).await;
    let stray = format!("{PREFIX}/data/notes/old.parquet");
    let bad = format!("{PREFIX}/manifests/tenant/acme/bad.json");
    host.recording.put(&stray, b"x").unwrap();
    host.recording.put(&bad, b"{").unwrap();
    let load = host.load().await;
    assert_eq!(parquet_rows(&load.lake, MATCHES[0]).await, [[Cell::Int(6)]]);
    let keys = [host.lake_keys("data"), host.lake_keys("manifests")].concat();
    assert!(!keys.contains(&stray));
    assert!(!keys.contains(&bad));
}

#[tokio::test]
async fn a_prefix_under_the_fleet_listing_is_refused() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    for prefix in [
        format!("{BASE}/fleet/lake"),
        String::new(),
        "a/../b".to_owned(),
    ] {
        let error = ParquetLakeSink::open(host.destination(), prefix.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(error, LakeError::Destination(_)),
            "{prefix}: {error}"
        );
    }
}

#[tokio::test]
async fn a_bad_config_is_refused() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    let config = DuckDbConfig {
        max_connections: 0,
        ..DuckDbConfig::default()
    };
    let error = host.sink().await.with_config(config).unwrap_err();
    assert!(matches!(error, LakeError::Query(_)), "{error}");
}

#[tokio::test]
async fn an_empty_fleet_gives_an_empty_lake() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    let load = host.load().await;
    assert!(load.members.is_empty());
    assert!(load.lake.tables().is_empty());
    let error = load
        .lake
        .query("SELECT * FROM notes")
        .fetch()
        .await
        .unwrap_err();
    assert_eq!(error.class(), Some("Catalog"));
}

// ── Queries keep the plugin rules ───────────────────────────────────────────

#[tokio::test]
async fn queries_keep_the_limits_and_the_file_rules() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    three_tenants(&host).await;
    let config = DuckDbConfig {
        max_rows: 2,
        timeout_ms: 300,
        memory_limit: Some("64MiB".to_owned()),
        ..DuckDbConfig::default()
    };
    let sink = host.sink().await.with_config(config).unwrap();
    let lake = host.lake().load(sink).await.unwrap().lake;

    // The row limit.
    let error = lake.query("SELECT * FROM notes").fetch().await.unwrap_err();
    assert!(matches!(error, DuckDbError::TooManyRows { .. }), "{error}");
    // Bound values and a trailing `;`.
    let rows = lake
        .query("SELECT COUNT(*) FROM notes WHERE _autumn_tenant = ?;")
        .bind("initech")
        .fetch_one_as::<i64>()
        .await
        .unwrap();
    assert_eq!(rows, 3);
    // The memory limit.
    let limit: String = lake
        .query("SELECT current_setting('memory_limit')")
        .fetch_one_as()
        .await
        .unwrap();
    assert!(limit.starts_with("64"), "{limit}");
    // The deadline interrupts a slow query.
    let error = lake
        .query("SELECT count(*) FROM range(100000) a, range(10000000) b")
        .fetch()
        .await
        .unwrap_err();
    assert!(matches!(error, DuckDbError::Timeout { .. }), "{error}");
    // No file outside the lake. No write into the lake. One statement.
    for sql in [
        "SELECT * FROM read_csv('/etc/passwd')",
        "COPY (SELECT 1) TO 'x.parquet'",
        "SET lock_configuration = false",
    ] {
        let error = lake.query(sql).fetch().await.unwrap_err();
        assert!(
            matches!(error, DuckDbError::Database { .. }),
            "{sql}: {error}"
        );
    }
    let error = lake.query("SELECT 1; SELECT 2").fetch().await.unwrap_err();
    assert!(
        matches!(error, DuckDbError::MultipleStatements { .. }),
        "{error}"
    );
    lake.shutdown().await;
    let error = lake.query("SELECT 1").fetch().await.unwrap_err();
    assert!(matches!(error, DuckDbError::ShuttingDown), "{error}");
}

// ── Files ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn the_scratch_copy_goes_after_the_last_handle() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    three_tenants(&host).await;
    let lake = host.load().await.lake;
    let dir = lake.directory().to_path_buf();
    assert!(dir.starts_with(&host.scratch), "{}", dir.display());
    assert!(dir.exists());
    let query = lake.query("SELECT COUNT(*) FROM notes");
    drop(lake);
    // A query made before the drop still reads the files.
    assert_eq!(query.fetch_one_as::<i64>().await.unwrap(), 6);
    assert!(!dir.exists());
    // The export directory is gone too.
    assert_eq!(std::fs::read_dir(&host.scratch).unwrap().count(), 0);
}

#[tokio::test]
async fn read_in_place_reads_the_destination_files() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    three_tenants(&host).await;
    let replicas = host.tmp.path().join("replicas");
    let sink = host.sink().await.read_in_place(&replicas);
    let lake = host.lake().load(sink).await.unwrap().lake;
    assert_eq!(lake.directory(), replicas.join(PREFIX));
    assert_eq!(
        lake.query("SELECT COUNT(*) FROM notes")
            .fetch_one_as::<i64>()
            .await
            .unwrap(),
        6
    );
    drop(lake);
    assert!(!host.lake_keys("data").is_empty(), "in-place files stay");
}

#[tokio::test]
async fn the_debug_text_names_the_prefix() {
    let host = host(FleetMode::Tenant, Duration::ZERO);
    let text = format!("{:?}", host.sink().await);
    assert!(text.contains(PREFIX), "{text}");
}
