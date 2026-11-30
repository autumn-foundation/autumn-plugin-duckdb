#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;

use std::sync::atomic::{AtomicUsize, Ordering};

use autumn_web::config::{DatabaseConfig, DatabaseFleetConfig};
use autumn_web::db::fleet::SqliteEngine;
use autumn_web::db::fleet_ownership::{SlotOwnershipStore, SqlSlotOwnership};
use autumn_web::db::fleet_replication::FleetReplication;
use autumn_web::db::fleet_tombstones::FleetTombstones;
use autumn_web::db::{RuntimeConnection, create_pool};
use autumn_web::plugin_conformance::CheckStatus;
use autumn_web::plugin_conformance::fleet::{FleetFixture, run_fleet_conformance};
use autumn_web::reexports::diesel_async::pooled_connection::deadpool::Pool;
use autumn_web::replication::{FileDestination, ReplicaDestination, ReplicationSettings};

use axum::extract::FromRequestParts as _;
use axum::response::IntoResponse as _;

use super::*;

/// The kit fixture.
///
/// With `replicated`, the engine ships generations to a local directory.
/// With `rebuilt`, the restore rebuilds the file.
struct Fixture {
    replicated: bool,
    rebuilt: bool,
}

/// The fixture in rebuild mode, with no restore.
const PLAIN: Fixture = Fixture {
    replicated: false,
    rebuilt: false,
};

fn control_pool(dir: &Path) -> Pool<RuntimeConnection> {
    create_pool(&DatabaseConfig {
        url: Some(format!("sqlite://{}", dir.join("control.db").display())),
        ..Default::default()
    })
    .unwrap()
    .unwrap()
}

impl FleetFixture for Fixture {
    type Engine = DuckDbEngine;

    // The trait needs an `async fn`. This body has no `.await`, and Clippy
    // flags that. Older Clippy releases do not know the lint.
    #[allow(
        unknown_lints,
        clippy::unused_async_trait_impl,
        reason = "the FleetFixture trait sets the signature"
    )]
    async fn fleet(
        &self,
        config: DatabaseFleetConfig,
    ) -> Result<DatabaseFleet<DuckDbEngine>, String> {
        let scratch = Path::new(&config.root)
            .parent()
            .ok_or("the root has no parent")?
            .to_path_buf();
        let mut engine = DuckDbEngine::new(DuckDbConfig::default())
            .resident_bytes(1024)
            .setup(|conn| {
                conn.execute_batch("CREATE TABLE IF NOT EXISTS kv (n BIGINT, v VARCHAR)")
            });
        if self.replicated {
            engine = engine.ship_every(Duration::from_hours(1));
        }
        let fleet = DatabaseFleet::with_engine(&config, engine).map_err(|e| e.to_string())?;
        if self.replicated {
            let destination: Arc<dyn ReplicaDestination> = Arc::new(
                FileDestination::new(scratch.join("replicas")).map_err(|e| e.to_string())?,
            );
            let clock = Arc::new(autumn_web::time::SystemClock);
            let tombstones = Arc::new(FleetTombstones::new(
                control_pool(&scratch),
                Arc::clone(&clock) as _,
            ));
            let replication = Arc::new(
                FleetReplication::new(
                    destination,
                    ReplicationSettings {
                        database_path: PathBuf::new(),
                        root: "app/kit".to_owned(),
                        sync_interval: Duration::from_secs(1),
                        snapshot_interval: Duration::from_hours(1),
                        max_wal_bytes: 4 * 1024 * 1024,
                        retention: Duration::from_hours(24),
                        verify_interval: None,
                    },
                    Duration::from_secs(30),
                    false,
                    clock,
                )
                .with_tombstones(tombstones),
            );
            fleet
                .install_replication(replication)
                .map_err(|_| "replication is installed twice".to_owned())?;
        }
        Ok(fleet)
    }

    async fn restore(
        &self,
        fleet: &DatabaseFleet<DuckDbEngine>,
        key: &FleetDbKey,
    ) -> Option<Result<(), FleetError>> {
        if self.replicated || self.rebuilt {
            Some(fleet.restore_latest(key).await)
        } else {
            None
        }
    }

    async fn write(&self, handle: &DuckDb, value: &str) -> Result<(), String> {
        handle
            .query("INSERT INTO kv SELECT coalesce(max(n), 0) + 1, ? FROM kv")
            .bind(value)
            .execute()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    async fn read(&self, handle: &DuckDb) -> Result<Vec<String>, String> {
        let rows = handle
            .query("SELECT v FROM kv ORDER BY n")
            .fetch()
            .await
            .map_err(|e| e.to_string())?;
        Ok(rows
            .iter()
            .map(|row| match row.get("v") {
                Some(crate::Value::Text(text)) => text.clone(),
                other => format!("{other:?}"),
            })
            .collect())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_engine_passes_the_fleet_conformance_kit() {
    let scratch = tempfile::tempdir().unwrap();
    let report = run_fleet_conformance("duckdb", &PLAIN, scratch.path()).await;
    assert!(report.passed(), "{}", report.to_text_report());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rebuilt_engine_passes_the_delete_restore_check() {
    let scratch = tempfile::tempdir().unwrap();
    let fixture = Fixture {
        replicated: false,
        rebuilt: true,
    };
    let report = run_fleet_conformance("duckdb", &fixture, scratch.path()).await;
    assert!(report.passed(), "{}", report.to_text_report());
    let check = report
        .checks
        .iter()
        .find(|check| check.name == "fleet-delete-restore")
        .unwrap();
    assert_eq!(check.status, CheckStatus::Pass, "{}", check.message);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replicated_engine_passes_every_check() {
    let scratch = tempfile::tempdir().unwrap();
    let fixture = Fixture {
        replicated: true,
        rebuilt: false,
    };
    let report = run_fleet_conformance("duckdb", &fixture, scratch.path()).await;
    assert!(report.passed(), "{}", report.to_text_report());
    for check in &report.checks {
        assert_eq!(
            check.status,
            CheckStatus::Pass,
            "{}: {}",
            check.name,
            check.message
        );
    }
}

fn fleet_config(root: &Path) -> DatabaseFleetConfig {
    let mut table = toml::Table::new();
    table.insert("mode".to_owned(), "tenant".into());
    table.insert("root".to_owned(), root.display().to_string().into());
    table.insert("create_on_demand".to_owned(), true.into());
    toml::Value::Table(table).try_into().unwrap()
}

fn key(fleet: &DatabaseFleet<DuckDbEngine>, tenant: &str) -> FleetDbKey {
    fleet.key_for(tenant).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unchanged_database_snapshots_to_the_same_bytes() {
    let scratch = tempfile::tempdir().unwrap();
    let fleet = PLAIN
        .fleet(fleet_config(&scratch.path().join("fleet")))
        .await
        .unwrap();
    let key = key(&fleet, "acme");
    let db = fleet.open(&key).await.unwrap();
    PLAIN.write(db.handle(), "one").await.unwrap();
    let path = fleet.path_of(&key);
    let snap = |n: &str| {
        let dir = scratch.path().join(n);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    };
    let (a, b) = (snap("a"), snap("b"));
    let first = fleet
        .engine()
        .snapshot(db.handle(), &path, &a)
        .await
        .unwrap();
    let second = fleet
        .engine()
        .snapshot(db.handle(), &path, &b)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(&first[0]).unwrap(),
        std::fs::read(&second[0]).unwrap()
    );
    let c = snap("c");
    PLAIN.write(db.handle(), "two").await.unwrap();
    let third = fleet
        .engine()
        .snapshot(db.handle(), &path, &c)
        .await
        .unwrap();
    assert_ne!(
        std::fs::read(&first[0]).unwrap(),
        std::fs::read(&third[0]).unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_database_snapshots_its_file() {
    let scratch = tempfile::tempdir().unwrap();
    let fleet = PLAIN
        .fleet(fleet_config(&scratch.path().join("fleet")))
        .await
        .unwrap();
    let key = key(&fleet, "acme");
    let db = fleet.open(&key).await.unwrap();
    PLAIN.write(db.handle(), "kept").await.unwrap();
    let handle = db.handle().clone();
    drop(db);
    fleet.close(&key).await;
    assert!(handle.is_closed());
    assert!(!fleet.engine().in_use(&handle));
    let dir = scratch.path().join("copy");
    std::fs::create_dir_all(&dir).unwrap();
    let files = fleet
        .engine()
        .snapshot(&handle, &fleet.path_of(&key), &dir)
        .await
        .unwrap();
    assert_eq!(files.len(), 1);
    assert!(files[0].is_file());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_epoch_stamp_is_the_stamp_of_the_open() {
    let scratch = tempfile::tempdir().unwrap();
    let engine = DuckDbEngine::new(DuckDbConfig::default());
    let fleet =
        DatabaseFleet::with_engine(&fleet_config(&scratch.path().join("f")), engine).unwrap();
    let key = key(&fleet, "acme");
    let path = fleet.path_of(&key);
    assert_eq!(fleet.engine().epoch_stamp(&key, &path).unwrap(), None);
    let token = FencingToken::try_from(7_i64).unwrap();
    let db = fleet.engine().open(&key, &path, Some(token)).await.unwrap();
    fleet.engine().close(&db);
    drop(db);
    assert_eq!(fleet.engine().epoch_stamp(&key, &path).unwrap(), Some(7));
    let older = FencingToken::try_from(3_i64).unwrap();
    let err = fleet
        .engine()
        .open(&key, &path, Some(older))
        .await
        .unwrap_err();
    assert!(
        matches!(err, FleetError::NewerEpoch { found: 7, .. }),
        "{err}"
    );
    assert!(fleet.engine().remove(&key, &path).unwrap());
    assert!(!fleet.engine().remove(&key, &path).unwrap());
}

#[test]
fn a_file_with_no_identity_has_no_stamp() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("plain.duckdb");
    Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE t (x INT)")
        .unwrap();
    let engine = DuckDbEngine::new(DuckDbConfig::default());
    let fleet = DatabaseFleet::with_engine(&fleet_config(scratch.path()), engine).unwrap();
    let key = key(&fleet, "acme");
    assert_eq!(fleet.engine().epoch_stamp(&key, &path).unwrap(), None);
    assert_eq!(fleet.engine().sidecars(&path), vec![wal_of(&path)]);
    assert!(fleet.engine().exists(&path));
    assert!(!fleet.engine().exists(scratch.path()));
}

#[test]
fn a_bad_file_gives_an_epoch_stamp_error() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("bad.duckdb");
    std::fs::write(&path, b"not a database").unwrap();
    let engine = DuckDbEngine::new(DuckDbConfig::default());
    let fleet = DatabaseFleet::with_engine(&fleet_config(scratch.path()), engine).unwrap();
    let key = key(&fleet, "acme");
    let err = fleet.engine().epoch_stamp(&key, &path).unwrap_err();
    assert!(matches!(err, FleetError::Io { .. }), "{err}");
}

struct MapEnv(HashMap<String, String>);

impl Env for MapEnv {
    fn var(&self, key: &str) -> Result<String, std::env::VarError> {
        self.0
            .get(key)
            .cloned()
            .ok_or(std::env::VarError::NotPresent)
    }
}

fn table(text: &str) -> toml::Table {
    text.parse().unwrap()
}

#[test]
fn the_config_reads_the_fleet_and_the_engine_keys() {
    let config = DuckDbFleetConfig::from_table(
        "duckdb_fleet",
        table(
            r#"
            mode = "tenant"
            root = "data/tenants"
            max_resident_bytes = 4096
            ship_mode = "generations"
            ship_every_secs = 5
            resident_bytes = 1024
            [engine]
            threads = 2
            max_connections = 3
            [ownership]
            owner = "host-a"
            "#,
        ),
    )
    .unwrap();
    assert_eq!(config.fleet.root, "data/tenants");
    assert_eq!(config.fleet.max_resident_bytes, 4096);
    assert_eq!(config.ship_every, Some(Duration::from_secs(5)));
    assert_eq!(config.resident_bytes, Some(1024));
    assert_eq!(config.engine.threads, Some(2));
    assert_eq!(config.engine.max_connections, 3);
    assert_eq!(config.fleet.ownership.as_ref().unwrap().owner, "host-a");
    assert!(matches!(
        config.engine().ship_mode(),
        ShipMode::Generations { every } if every == Duration::from_secs(5)
    ));
    let engine = DuckDbFleetConfig::new(fleet_config(Path::new("x"))).engine();
    assert!(format!("{engine:?}").contains("resident_bytes"));
    assert!(matches!(engine.ship_mode(), ShipMode::Rebuild));
}

#[test]
fn the_config_refuses_bad_values() {
    let cases = [
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\npath = \"x\"",
            "engine.path",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nengine = 3",
            "engine must be a table",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\nbogus = 1",
            "engine",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nship_mode = \"generations\"\nship_every_secs = \"x\"",
            "ship_every_secs",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nship_mode = \"generations\"\nship_every_secs = 0",
            "ship_every_secs",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nship_every_secs = 5",
            "ship_every_secs",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nship_mode = \"stream\"",
            "ship_mode",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nship_mode = 1",
            "ship_mode",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\nmemory_limit = \"80%\"",
            "resident_bytes",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nresident_bytes = -1",
            "resident_bytes",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nresident_bytes = 0",
            "resident_bytes",
        ),
        ("mode = \"tenant\"\nroot = \" \"", "root"),
        ("root = \"r\"", "fleet"),
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\naccess_mode = \"read_only\"",
            "engine.access_mode",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\nmax_connections = 0",
            "engine.max_connections",
        ),
    ];
    for (text, needle) in cases {
        let err = DuckDbFleetConfig::from_table("duckdb_fleet", table(text)).unwrap_err();
        assert!(err.to_string().contains(needle), "{text}: {err}");
    }
}

#[test]
fn variables_set_the_root_and_the_owner() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("autumn.toml"),
        "[duckdb_fleet]\nmode = \"tenant\"\nroot = \"from-file\"\n",
    )
    .unwrap();
    let env = MapEnv(HashMap::from([
        (
            "AUTUMN_MANIFEST_DIR".to_owned(),
            dir.path().display().to_string(),
        ),
        (
            "AUTUMN_DUCKDB_FLEET__ROOT".to_owned(),
            "from-env".to_owned(),
        ),
        (
            "AUTUMN_DUCKDB_FLEET__OWNERSHIP__OWNER".to_owned(),
            "host-b".to_owned(),
        ),
    ]));
    let config = DuckDbFleetConfig::resolve_with_env("duckdb_fleet", &env).unwrap();
    assert_eq!(config.fleet.root, "from-env");
    assert_eq!(config.fleet.ownership.unwrap().owner, "host-b");
}

#[test]
fn the_plugin_resolves_an_explicit_config() {
    let good = DuckDbFleetConfig::new(fleet_config(Path::new("data")));
    assert!(DuckDbFleetPlugin::resolve(&FleetSource::Explicit(Box::new(good.clone()))).is_ok());
    let mut bad = good;
    bad.resident_bytes = Some(0);
    assert!(DuckDbFleetPlugin::resolve(&FleetSource::Explicit(Box::new(bad))).is_err());
    let plugin = DuckDbFleetPlugin::default()
        .config_section("tenants")
        .setup(|_| Ok(()));
    let text = format!("{plugin:?}");
    assert!(
        text.contains("tenants") && text.contains("setups: 1"),
        "{text}"
    );
    assert_eq!(plugin.name(), FLEET_PLUGIN_NAME);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_runtime_closes_every_database_at_shutdown() {
    let scratch = tempfile::tempdir().unwrap();
    let config = DuckDbFleetConfig::new(fleet_config(&scratch.path().join("fleet")));
    let state = AppState::for_test();
    let runtime = start(&state, &config, config.engine(), None).await.unwrap();
    let lease = FleetDuckDb::for_key(&state, "acme").await.unwrap();
    lease.query("SELECT 1").execute().await.unwrap();
    let handle = (*lease).clone();
    assert_eq!(runtime.fleet.open_keys().len(), 1);
    drop(lease);
    runtime.shutdown().await;
    assert!(handle.is_closed());
}

#[tokio::test(flavor = "multi_thread")]
async fn ownership_needs_a_store() {
    let scratch = tempfile::tempdir().unwrap();
    let mut table = toml::Table::new();
    table.insert("mode".to_owned(), "tenant".into());
    table.insert(
        "root".to_owned(),
        scratch.path().display().to_string().into(),
    );
    let mut ownership = toml::Table::new();
    ownership.insert("owner".to_owned(), "host-a".into());
    table.insert("ownership".to_owned(), ownership.into());
    let config = DuckDbFleetConfig::new(toml::Value::Table(table).try_into().unwrap());
    let state = AppState::for_test();
    let err = start(&state, &config, config.engine(), None)
        .await
        .err()
        .unwrap();
    assert!(err.contains("ownership"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_extractor_opens_the_database_of_the_request_key() {
    let scratch = tempfile::tempdir().unwrap();
    let config = DuckDbFleetConfig::new(fleet_config(&scratch.path().join("fleet")));
    let state = AppState::for_test();
    let runtime = start(&state, &config, config.engine(), None).await.unwrap();

    let (mut parts, ()) = http::Request::new(()).into_parts();
    parts
        .extensions
        .insert(autumn_web::sharding::ShardKeyOverride("acme".to_owned()));
    let db = FleetDuckDb::from_request_parts(&mut parts, &state)
        .await
        .unwrap();
    db.query("SELECT 1").execute().await.unwrap();
    assert_eq!(runtime.fleet.open_keys().len(), 1);
    drop(db);

    // With no key and no config, the request gets a 503.
    let (mut parts, ()) = http::Request::new(()).into_parts();
    let err = FleetDuckDb::from_request_parts(&mut parts, &state)
        .await
        .err()
        .unwrap();
    assert_eq!(err.status(), http::StatusCode::SERVICE_UNAVAILABLE);
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_extractor_needs_a_fleet() {
    let state = AppState::for_test();
    let (mut parts, ()) = http::Request::new(()).into_parts();
    parts
        .extensions
        .insert(autumn_web::sharding::ShardKeyOverride("acme".to_owned()));
    let err = FleetDuckDb::from_request_parts(&mut parts, &state)
        .await
        .err()
        .unwrap();
    assert_eq!(err.status(), http::StatusCode::SERVICE_UNAVAILABLE);
    assert!(FleetDuckDb::for_key(&state, "acme").await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn setup_hooks_run_at_open() {
    let scratch = tempfile::tempdir().unwrap();
    let config = DuckDbFleetConfig::new(fleet_config(&scratch.path().join("fleet")));
    let engine = config
        .engine()
        .ship_every(Duration::from_secs(5))
        .resident_bytes(1024)
        .setup(|conn| conn.execute_batch("CREATE TABLE IF NOT EXISTS notes (body VARCHAR)"));
    let text = format!("{engine:?}");
    assert!(
        text.contains("setups: 1") && text.contains("resident_bytes: 1024"),
        "{text}"
    );
    assert!(matches!(
        engine.ship_mode(),
        ShipMode::Generations { every } if every == Duration::from_secs(5)
    ));
    let state = AppState::for_test();
    let runtime = start(&state, &config, engine, None).await.unwrap();
    let db = FleetDuckDb::for_key(&state, "acme").await.unwrap();
    db.query("INSERT INTO notes VALUES ('hi')")
        .execute()
        .await
        .unwrap();
    assert_eq!(runtime.fleet.engine().resident_bytes(&db), 1024);
    drop(db);
    runtime.shutdown().await;
}

#[test]
fn remove_reports_a_missing_file() {
    let scratch = tempfile::tempdir().unwrap();
    let engine = DuckDbEngine::new(DuckDbConfig::default());
    let fleet = DatabaseFleet::with_engine(
        &fleet_config(&scratch.path().join("fleet")),
        DuckDbEngine::new(DuckDbConfig::default()),
    )
    .unwrap();
    let key = key(&fleet, "acme");
    let path = scratch.path().join("gone.duckdb");
    assert!(!engine.remove(&key, &path).unwrap());
    std::fs::write(&path, b"x").unwrap();
    std::fs::write(wal_of(&path), b"x").unwrap();
    assert!(engine.remove(&key, &path).unwrap());
    assert!(!path.exists() && !wal_of(&path).exists());
    assert!(!engine.exists(&path));
    assert_eq!(engine.sidecars(&path), vec![wal_of(&path)]);
}

// ── Defaults, resident bytes and ship mode ──────────────────────────────────

const MIB: u64 = 1024 * 1024;

#[test]
fn the_instance_defaults_are_small() {
    let defaults = instance_defaults();
    assert_eq!(defaults.threads, Some(DEFAULT_THREADS));
    assert_eq!(defaults.memory_limit.as_deref(), Some(DEFAULT_MEMORY_LIMIT));
    assert_eq!(defaults.max_connections, DEFAULT_MAX_CONNECTIONS);
    assert_eq!(DEFAULT_THREADS, 1);
    assert_eq!(DEFAULT_RESIDENT_BYTES, 256 * MIB);
    let config = DuckDbFleetConfig::new(fleet_config(Path::new("data")));
    assert_eq!(config.engine, defaults);
    assert_eq!(config.ship_every, None);
    assert_eq!(config.resident_bytes, None);
    assert_eq!(
        config.fleet.path.as_deref(),
        Some("{bucket}/{tenant}.duckdb")
    );
}

#[test]
fn the_engine_table_keeps_the_defaults_that_it_does_not_set() {
    let config = DuckDbFleetConfig::from_table(
        "duckdb_fleet",
        table("mode = \"tenant\"\nroot = \"r\"\n[engine]\nthreads = 2"),
    )
    .unwrap();
    assert_eq!(config.engine.threads, Some(2));
    assert_eq!(
        config.engine.memory_limit.as_deref(),
        Some(DEFAULT_MEMORY_LIMIT)
    );
    assert_eq!(config.engine.max_connections, DEFAULT_MAX_CONNECTIONS);
    assert!(matches!(config.engine().ship_mode(), ShipMode::Rebuild));
    let slots = DuckDbFleetConfig::from_table(
        "duckdb_fleet",
        table("mode = \"slot\"\nroot = \"r\"\nship_mode = \"generations\""),
    )
    .unwrap();
    assert_eq!(
        slots.fleet.path.as_deref(),
        Some("{bucket}/slot-{slot}.duckdb")
    );
    assert_eq!(slots.ship_every, Some(DEFAULT_SHIP_EVERY));
    let own = DuckDbFleetConfig::from_table(
        "duckdb_fleet",
        table("mode = \"tenant\"\nroot = \"r\"\npath = \"{tenant}.db\"\nship_mode = \"rebuild\"\nresident_bytes = 7\n[engine]\nmemory_limit = \"80%\""),
    )
    .unwrap();
    assert_eq!(own.fleet.path.as_deref(), Some("{tenant}.db"));
    assert_eq!(own.ship_every, None);
    assert_eq!(own.resident_bytes, Some(7));
}

#[test]
fn the_default_ship_mode_is_rebuild() {
    let engine = DuckDbEngine::new(DuckDbConfig::default());
    assert!(matches!(engine.ship_mode(), ShipMode::Rebuild));
    let engine = engine.ship_every(Duration::from_secs(9));
    assert_eq!(engine.ship_mode().every(), Some(Duration::from_secs(9)));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_resident_bytes_follow_the_memory_limit() {
    let scratch = tempfile::tempdir().unwrap();
    let template = DuckDbConfig {
        memory_limit: Some("64MiB".to_owned()),
        ..DuckDbConfig::default()
    };
    let fleet = DatabaseFleet::with_engine(
        &fleet_config(&scratch.path().join("f")),
        DuckDbEngine::new(template.clone()),
    )
    .unwrap();
    let db = fleet.open(&key(&fleet, "acme")).await.unwrap();
    assert_eq!(fleet.engine().resident_bytes(db.handle()), 64 * MIB);
    assert_eq!(fleet.resident_bytes(), 64 * MIB);
    let pinned = DuckDbEngine::new(template).resident_bytes(5);
    assert_eq!(FleetEngine::resident_bytes(&pinned, db.handle()), 5);
    let unknown = DuckDbEngine::new(DuckDbConfig::default());
    assert_eq!(
        FleetEngine::resident_bytes(&unknown, db.handle()),
        DEFAULT_RESIDENT_BYTES
    );
    drop(db);
    fleet.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_budget_closes_the_oldest_idle_database() {
    let scratch = tempfile::tempdir().unwrap();
    let mut config = DuckDbFleetConfig::new(fleet_config(&scratch.path().join("fleet")));
    config.engine.memory_limit = Some("64MiB".to_owned());
    config.fleet.max_resident_bytes = 64 * MIB + 1;
    let state = AppState::for_test();
    let runtime = start(&state, &config, config.engine(), None).await.unwrap();
    let old = FleetDuckDb::for_key(&state, "old").await.unwrap();
    old.query("SELECT 1").execute().await.unwrap();
    assert_eq!(runtime.fleet.resident_bytes(), 64 * MIB);
    drop(old);
    let new = FleetDuckDb::for_key(&state, "new").await.unwrap();
    let fleet = runtime.fleet.clone();
    let only_new = fleet.key_for("new").unwrap();
    assert!(eventually(|| fleet.open_keys() == [only_new.clone()]).await);
    drop(new);
    runtime.shutdown().await;
}

// ── Rebuild ─────────────────────────────────────────────────────────────────

/// A tenant source for rebuild hooks: tenant name to values.
#[derive(Clone, Default)]
struct Source {
    rows: Arc<Mutex<HashMap<String, Vec<String>>>>,
    runs: Arc<AtomicUsize>,
}

impl Source {
    fn put(&self, tenant: &str, values: &[&str]) {
        self.rows.lock().unwrap().insert(
            tenant.to_owned(),
            values.iter().map(|v| (*v).to_owned()).collect(),
        );
    }

    fn engine(&self, template: DuckDbConfig) -> DuckDbEngine {
        let source = self.clone();
        DuckDbEngine::new(template)
            .setup(|conn| conn.execute_batch("CREATE TABLE IF NOT EXISTS kv (n BIGINT, v VARCHAR)"))
            .on_rebuild(move |key, db| {
                let source = source.clone();
                async move {
                    source.runs.fetch_add(1, Ordering::SeqCst);
                    let values = source
                        .rows
                        .lock()
                        .unwrap()
                        .get(key.tenant().map_or("", |id| id.as_str()))
                        .cloned()
                        .unwrap_or_default();
                    for value in values {
                        PLAIN
                            .write(&db, &value)
                            .await
                            .map_err(|_| DuckDbError::Cancelled)?;
                    }
                    Ok(())
                }
            })
    }
}

async fn values(db: &DuckDb) -> Vec<String> {
    PLAIN.read(db).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_file_is_rebuilt_from_the_source() {
    let scratch = tempfile::tempdir().unwrap();
    let source = Source::default();
    source.put("acme", &["a", "b"]);
    let fleet = DatabaseFleet::with_engine(
        &fleet_config(&scratch.path().join("f")),
        source.engine(DuckDbConfig::default()),
    )
    .unwrap();
    let key = key(&fleet, "acme");
    let db = fleet.open(&key).await.unwrap();
    assert_eq!(values(db.handle()).await, ["a", "b"]);
    PLAIN.write(db.handle(), "local").await.unwrap();
    drop(db);
    fleet.close(&key).await;

    // A reopen of a file on disk runs no rebuild.
    let db = fleet.open(&key).await.unwrap();
    assert_eq!(values(db.handle()).await, ["a", "b", "local"]);
    assert_eq!(source.runs.load(Ordering::SeqCst), 1);
    drop(db);
    fleet.close(&key).await;

    // The file is lost. The next open makes it again from the source.
    let path = fleet.path_of(&key);
    std::fs::remove_file(&path).unwrap();
    source.put("acme", &["a", "b", "c"]);
    let db = fleet.open(&key).await.unwrap();
    assert_eq!(values(db.handle()).await, ["a", "b", "c"]);
    assert_eq!(source.runs.load(Ordering::SeqCst), 2);
    drop(db);
    fleet.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_rebuild_refuses_the_open_and_removes_the_file() {
    let scratch = tempfile::tempdir().unwrap();
    let engine = DuckDbEngine::new(DuckDbConfig::default())
        .on_rebuild(|_, _| async { Err(DuckDbError::Cancelled) });
    let fleet =
        DatabaseFleet::with_engine(&fleet_config(&scratch.path().join("f")), engine).unwrap();
    let key = key(&fleet, "acme");
    let err = fleet.open(&key).await.unwrap_err();
    assert_eq!(
        err.http_status(),
        http::StatusCode::SERVICE_UNAVAILABLE,
        "{err}"
    );
    assert!(!fleet.path_of(&key).exists());
    assert!(!wal_of(&fleet.path_of(&key)).exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rebuild_keeps_the_stamp_and_drops_the_local_data() {
    let scratch = tempfile::tempdir().unwrap();
    let source = Source::default();
    source.put("acme", &["s"]);
    let fleet = DatabaseFleet::with_engine(
        &fleet_config(&scratch.path().join("f")),
        source.engine(DuckDbConfig::default()),
    )
    .unwrap();
    let key = key(&fleet, "acme");
    let path = fleet.path_of(&key);
    let token = FencingToken::try_from(7_i64).unwrap();
    let db = fleet.engine().open(&key, &path, Some(token)).await.unwrap();
    PLAIN.write(&db, "local").await.unwrap();
    fleet.engine().close(&db);
    drop(db);
    fleet.engine().rebuild(&key, &path).await.unwrap();
    assert_eq!(fleet.engine().epoch_stamp(&key, &path).unwrap(), Some(7));
    let db = fleet.open(&key).await.unwrap();
    assert_eq!(values(db.handle()).await, ["s"]);
    drop(db);

    // A restore in rebuild mode calls the rebuild.
    source.put("acme", &["t"]);
    fleet.restore_latest(&key).await.unwrap();
    let db = fleet.open(&key).await.unwrap();
    assert_eq!(values(db.handle()).await, ["t"]);
    assert_eq!(source.runs.load(Ordering::SeqCst), 3);
    drop(db);
    fleet.close_all().await;
}

// ── Errors ──────────────────────────────────────────────────────────────────

#[test]
fn a_fleet_error_keeps_its_status() {
    let err = DuckDbError::from(FleetError::NotOwner {
        name: "acme".to_owned(),
        slot: 3,
    });
    assert_eq!(err.status(), http::StatusCode::MISDIRECTED_REQUEST);
    assert!(err.to_string().contains("does not own slot 3"), "{err}");
    assert!(!err.is_retryable());
    assert_eq!(err.detail(), None);
    assert_eq!(err.class(), None);
    let debug = format!("{err:?}");
    assert!(debug.contains("421") && !debug.contains("acme"), "{debug}");
    assert_eq!(err.clone(), err);
    assert_ne!(err, DuckDbError::Cancelled);
    assert_eq!(
        err.into_autumn().status(),
        http::StatusCode::MISDIRECTED_REQUEST
    );
}

#[test]
fn a_full_fleet_gives_retry_after() {
    let err = DuckDbError::from(FleetError::AtCapacity {
        name: "acme".to_owned(),
        max_open: 2,
        retry_after_secs: 4,
    });
    assert!(err.is_retryable());
    assert_eq!(err.status(), http::StatusCode::SERVICE_UNAVAILABLE);
    // A shared error keeps the status but not the header.
    let shared = err.clone();
    let response = shared.into_autumn().into_response();
    assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
    assert!(response.headers().get("retry-after").is_none());
    // The last copy gives the Autumn core error, with the header.
    let response = err.into_autumn().into_response();
    assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers().get("retry-after").unwrap(), "4");
}

// ── Isolation ───────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn two_tenants_are_isolated() {
    let scratch = tempfile::tempdir().unwrap();
    let config = DuckDbFleetConfig::new(fleet_config(&scratch.path().join("fleet")));
    let engine = config
        .engine()
        .setup(|conn| conn.execute_batch("CREATE TABLE IF NOT EXISTS kv (n BIGINT, v VARCHAR)"));
    let state = AppState::for_test();
    let runtime = start(&state, &config, engine, None).await.unwrap();
    let acme = FleetDuckDb::for_key(&state, "acme").await.unwrap();
    let globex = FleetDuckDb::for_key(&state, "globex").await.unwrap();
    PLAIN.write(&acme, "a").await.unwrap();
    PLAIN.write(&globex, "g").await.unwrap();
    assert_eq!(values(&acme).await, ["a"]);
    assert_eq!(values(&globex).await, ["g"]);
    let (a, g) = (
        runtime.fleet.path_of(acme.0.key()),
        runtime.fleet.path_of(globex.0.key()),
    );
    assert_ne!(a, g);
    assert!(
        a.to_string_lossy().ends_with("acme.duckdb"),
        "{}",
        a.display()
    );
    // SQL of one tenant cannot attach the file of another.
    let attach = acme
        .query(format!("ATTACH '{}' AS other", g.display()))
        .execute()
        .await;
    assert!(attach.is_err());
    drop((acme, globex));
    runtime.shutdown().await;
}

// ── Sidecar ─────────────────────────────────────────────────────────────────

/// Waits up to ten seconds for `done`. Sidecar hooks run on tasks.
async fn eventually(mut done: impl FnMut() -> bool) -> bool {
    for _ in 0..1000 {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    done()
}

/// A `SQLite` primary fleet and a DuckDB sidecar fleet in one app state.
struct Pair {
    primary: DatabaseFleet<SqliteEngine>,
    duck: DatabaseFleet<DuckDbEngine>,
    state: AppState,
    source: Source,
}

impl Pair {
    fn new(scratch: &Path) -> Self {
        let primary = DatabaseFleet::builder(fleet_config(&scratch.join("sqlite")))
            .build()
            .unwrap();
        let source = Source::default();
        let config = DuckDbFleetConfig::new(fleet_config(&scratch.join("duck")));
        let duck = DatabaseFleet::with_engine(&config.fleet, source.engine(config.engine.clone()))
            .unwrap();
        let state = AppState::for_test();
        state.insert_extension(primary.clone());
        state.insert_extension(duck.clone());
        Self {
            primary,
            duck,
            state,
            source,
        }
    }

    fn duck_key(&self, tenant: &str) -> FleetDbKey {
        self.duck.key_for(tenant).unwrap()
    }
}

/// Claims the slot of `tenant` for the primary fleet.
async fn own(
    primary: &DatabaseFleet<SqliteEngine>,
    scratch: &Path,
    tenant: &str,
) -> Arc<FleetOwnership> {
    let store = SqlSlotOwnership::new(
        control_pool(scratch),
        Arc::new(autumn_web::time::SystemClock),
    );
    store.ensure_schema().await.unwrap();
    let store: Arc<dyn SlotOwnershipStore> = Arc::new(store);
    let slot = primary.key_for(tenant).unwrap().routing_slot();
    let ownership = Arc::new(
        FleetOwnership::new(
            store,
            OwnerId::new("host-a").unwrap(),
            vec![SlotRange::new(slot, slot).unwrap()],
            Duration::from_secs(30),
        )
        .unwrap(),
    );
    primary
        .start_ownership(Arc::clone(&ownership))
        .await
        .unwrap();
    ownership
}

/// A tenant in another slot than `tenant`.
fn other_slot(fleet: &DatabaseFleet<DuckDbEngine>, tenant: &str) -> String {
    let slot = fleet.key_for(tenant).unwrap().routing_slot();
    (0..1000)
        .map(|n| format!("t{n}"))
        .find(|name| fleet.key_for(name).unwrap().routing_slot() != slot)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_primary_open_warms_and_rebuilds_the_sidecar() {
    let scratch = tempfile::tempdir().unwrap();
    let pair = Pair::new(scratch.path());
    pair.source.put("acme", &["x"]);
    attach_sidecar(&pair.primary, &pair.duck).unwrap();
    let db = pair
        .primary
        .open(&pair.primary.key_for("acme").unwrap())
        .await
        .unwrap();
    let key = pair.duck_key("acme");
    let path = pair.duck.path_of(&key);
    assert!(eventually(|| path.is_file() && pair.source.runs.load(Ordering::SeqCst) == 1).await);
    drop(db);
    let lease = FleetDuckDb::for_key(&pair.state, "acme").await.unwrap();
    assert_eq!(values(&lease).await, ["x"]);
    drop(lease);
    pair.duck.close_all().await;
    pair.primary.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_of_the_primary_removes_the_sidecar() {
    let scratch = tempfile::tempdir().unwrap();
    let pair = Pair::new(scratch.path());
    attach_sidecar(&pair.primary, &pair.duck).unwrap();
    let primary_key = pair.primary.key_for("acme").unwrap();
    drop(pair.primary.open(&primary_key).await.unwrap());
    let lease = FleetDuckDb::for_key(&pair.state, "acme").await.unwrap();
    PLAIN.write(&lease, "gone").await.unwrap();
    drop(lease);
    let path = pair.duck.path_of(&pair.duck_key("acme"));
    assert!(path.is_file());
    assert!(pair.primary.delete(&primary_key).await.unwrap());
    assert!(eventually(|| !path.exists() && pair.duck.open_keys().is_empty()).await);
    assert!(!wal_of(&path).exists());
    pair.duck.close_all().await;
    pair.primary.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_non_owner_gets_a_421() {
    let scratch = tempfile::tempdir().unwrap();
    let pair = Pair::new(scratch.path());
    let ownership = own(&pair.primary, scratch.path(), "acme").await;
    attach_sidecar(&pair.primary, &pair.duck).unwrap();
    let other = other_slot(&pair.duck, "acme");

    let err = FleetDuckDb::for_key(&pair.state, &other).await.unwrap_err();
    assert_eq!(err.status(), http::StatusCode::MISDIRECTED_REQUEST, "{err}");
    let (mut parts, ()) = http::Request::new(()).into_parts();
    parts
        .extensions
        .insert(autumn_web::sharding::ShardKeyOverride(other.clone()));
    let rejection = FleetDuckDb::from_request_parts(&mut parts, &pair.state)
        .await
        .err()
        .unwrap();
    assert_eq!(rejection.status(), http::StatusCode::MISDIRECTED_REQUEST);
    assert!(!pair.duck.path_of(&pair.duck_key(&other)).exists());

    // The owner opens the file under the epoch of the primary.
    let slot = pair.duck_key("acme").routing_slot();
    let lease = FleetDuckDb::for_key(&pair.state, "acme").await.unwrap();
    assert_eq!(lease.0.epoch(), ownership.epoch_for(slot));
    drop(lease);
    pair.duck.close_all().await;
    pair.primary.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_sidecar_closes_a_file_of_a_lost_slot() {
    let scratch = tempfile::tempdir().unwrap();
    let pair = Pair::new(scratch.path());
    let stop = CancellationToken::new();
    // With no ownership, the fence has nothing to do.
    assert!(spawn_sidecar_fence(pair.duck.clone(), stop.clone()).is_none());
    let ownership = own(&pair.primary, scratch.path(), "acme").await;
    attach_sidecar(&pair.primary, &pair.duck).unwrap();
    let fence = spawn_sidecar_fence(pair.duck.clone(), stop.clone()).unwrap();
    drop(FleetDuckDb::for_key(&pair.state, "acme").await.unwrap());
    assert_eq!(pair.duck.open_keys().len(), 1);
    let slot = pair.duck_key("acme").routing_slot();
    let newer = FencingToken::try_from(
        i64::try_from(ownership.epoch_for(slot).unwrap().get()).unwrap() + 1,
    )
    .unwrap();
    assert!(ownership.lose(slot, newer));
    assert!(eventually(|| pair.duck.open_keys().is_empty()).await);
    stop.cancel();
    fence.await.unwrap();
    pair.primary.close_all().await;
}

#[test]
fn a_sidecar_needs_its_own_root_and_the_primary_mode() {
    let scratch = tempfile::tempdir().unwrap();
    let primary = DatabaseFleet::builder(fleet_config(scratch.path()))
        .build()
        .unwrap();
    let same_root = DatabaseFleet::with_engine(
        &fleet_config(scratch.path()),
        DuckDbEngine::new(DuckDbConfig::default()),
    )
    .unwrap();
    let err = attach_sidecar(&primary, &same_root).unwrap_err();
    assert!(err.to_string().contains("root"), "{err}");
    let mut slots = fleet_config(&scratch.path().join("duck"));
    slots.mode = autumn_web::fleet_layout::FleetMode::Slot;
    let slot_fleet =
        DatabaseFleet::with_engine(&slots, DuckDbEngine::new(DuckDbConfig::default())).unwrap();
    let err = attach_sidecar(&primary, &slot_fleet).unwrap_err();
    assert!(err.to_string().contains("mode"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_plugin_follows_the_primary_fleet() {
    let scratch = tempfile::tempdir().unwrap();
    let primary = DatabaseFleet::builder(fleet_config(&scratch.path().join("sqlite")))
        .build()
        .unwrap();
    let ownership = own(&primary, scratch.path(), "acme").await;
    let state = AppState::for_test();
    state.insert_extension(primary.clone());
    let config = DuckDbFleetConfig::new(fleet_config(&scratch.path().join("duck")));
    let follow = follow::<SqliteEngine>();
    let runtime = start(&state, &config, config.engine(), Some(&follow))
        .await
        .unwrap();
    assert!(
        runtime
            .fleet
            .ownership()
            .is_some_and(|o| Arc::ptr_eq(o, &ownership))
    );
    drop(
        primary
            .open(&primary.key_for("acme").unwrap())
            .await
            .unwrap(),
    );
    let key = runtime.fleet.key_for("acme").unwrap();
    let path = runtime.fleet.path_of(&key);
    assert!(eventually(|| path.is_file()).await);
    runtime.shutdown().await;
    // The sidecar does not release the slots of its primary.
    assert!(ownership.epoch_for(key.routing_slot()).is_some());
    primary.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_plugin_refuses_a_bad_sidecar() {
    let scratch = tempfile::tempdir().unwrap();
    let config = DuckDbFleetConfig::new(fleet_config(&scratch.path().join("duck")));
    let follow = follow::<SqliteEngine>();
    let state = AppState::for_test();
    let err = start(&state, &config, config.engine(), Some(&follow))
        .await
        .err()
        .unwrap();
    assert!(err.contains("primary"), "{err}");

    let mut owned = config.clone();
    owned.fleet.ownership = DuckDbFleetConfig::from_table(
        "duckdb_fleet",
        table("mode = \"tenant\"\nroot = \"r\"\n[ownership]\nowner = \"host-a\""),
    )
    .unwrap()
    .fleet
    .ownership;
    let err = start(&state, &owned, owned.engine(), Some(&follow))
        .await
        .err()
        .unwrap();
    assert!(err.contains("ownership"), "{err}");

    let plugin = DuckDbFleetPlugin::new()
        .sidecar_of::<SqliteEngine>()
        .on_rebuild(|_, _| async { Ok(()) });
    let text = format!("{plugin:?}");
    assert!(
        text.contains("sidecar: true") && text.contains("rebuilds: 1"),
        "{text}"
    );
}

#[test]
fn the_readme_config_is_valid() {
    let readme = include_str!("../../README.md");
    let start = readme.find("```toml\n[duckdb_fleet]").unwrap() + "```toml\n".len();
    let end = start + readme[start..].find("```").unwrap();
    let mut file: toml::Table = readme[start..end].parse().unwrap();
    let section = file.remove("duckdb_fleet").unwrap();
    let toml::Value::Table(section) = section else {
        panic!("[duckdb_fleet] is not a table");
    };
    let config = DuckDbFleetConfig::from_table("duckdb_fleet", section).unwrap();
    assert_eq!(config.engine, instance_defaults());
    assert!(matches!(config.engine().ship_mode(), ShipMode::Rebuild));
}
