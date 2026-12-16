#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;

use std::sync::atomic::{AtomicUsize, Ordering};

use autumn_web::config::ReplicationConfig;
use autumn_web::config::{DatabaseConfig, DatabaseFleetConfig};
use autumn_web::db::fleet::SqliteEngine;
use autumn_web::db::fleet_ownership::{
    FleetOwnership, OwnerId, SlotOwnershipStore, SlotRange, SqlSlotOwnership,
};
use autumn_web::db::fleet_replication::FLEET_REPLICATION_INDICATOR;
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
        // The engine ships generations, so the log replay check skips.
        let expected = if check.name == "fleet-log-replay" {
            CheckStatus::Skip
        } else {
            CheckStatus::Pass
        };
        assert_eq!(check.status, expected, "{}: {}", check.name, check.message);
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
            "mode = \"tenant\"\nroot = \"r\"\nship_mode = \"generations\"\nship_every_secs = 86401",
            "ship_every_secs",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nrebuild_timeout_secs = 0",
            "rebuild_timeout_secs",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nrebuild_timeout_secs = 86401",
            "rebuild_timeout_secs",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nrebuild_timeout_secs = \"x\"",
            "rebuild_timeout_secs",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\nmemory_limit = \"0.4B\"",
            "resident_bytes",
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
fn an_explicit_config_with_no_path_gets_the_duckdb_name() {
    for (mode, want) in [
        (FleetMode::Tenant, "{bucket}/{tenant}.duckdb"),
        (FleetMode::Slot, "{bucket}/slot-{slot}.duckdb"),
    ] {
        let mut config = DuckDbFleetConfig::new(fleet_config(Path::new("data")));
        config.fleet.mode = mode;
        config.fleet.path = None;
        let resolved =
            DuckDbFleetPlugin::resolve(&FleetSource::Explicit(Box::new(config))).unwrap();
        assert_eq!(resolved.fleet.path.as_deref(), Some(want));
    }
    let mut bare = DuckDbFleetConfig::new(fleet_config(Path::new("data")));
    bare.fleet.path = None;
    let resolved = DuckDbFleetPlugin::resolve(&FleetSource::Explicit(Box::new(bare))).unwrap();
    let engine = Source::default().engine(resolved.engine.clone());
    let fleet = DatabaseFleet::with_engine(&resolved.fleet, engine).unwrap();
    let path = fleet.path_of(&fleet.key_for("acme").unwrap());
    assert_eq!(path.extension().and_then(|e| e.to_str()), Some("duckdb"));
    let mut own = DuckDbFleetConfig::new(fleet_config(Path::new("data")));
    own.fleet.path = Some("{tenant}.db".to_owned());
    let resolved = DuckDbFleetPlugin::resolve(&FleetSource::Explicit(Box::new(own))).unwrap();
    assert_eq!(resolved.fleet.path.as_deref(), Some("{tenant}.db"));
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
    let timed = DuckDbFleetConfig::from_table(
        "duckdb_fleet",
        table("mode = \"tenant\"\nroot = \"r\"\nrebuild_timeout_secs = 9"),
    )
    .unwrap();
    assert_eq!(timed.rebuild_timeout, Duration::from_secs(9));
    assert!(format!("{:?}", timed.engine()).contains("rebuild_timeout: 9s"));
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
async fn the_resident_bytes_are_the_measured_figure() {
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
    let idle = fleet.engine().resident_bytes(db.handle());
    assert!(idle < 16 * MIB, "an idle file counted {idle}");
    assert_eq!(fleet.resident_bytes(), idle);
    db.handle()
        .query("CREATE TABLE big AS SELECT random() AS x FROM range(2000000)")
        .execute()
        .await
        .unwrap();
    let loaded = fleet.engine().resident_bytes(db.handle());
    assert!(loaded >= idle + 4 * MIB, "{loaded}");
    drop(db);
    fleet.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_resident_bytes_key_is_a_ceiling() {
    let scratch = tempfile::tempdir().unwrap();
    let template = DuckDbConfig {
        memory_limit: Some("64MiB".to_owned()),
        ..DuckDbConfig::default()
    };
    let fleet = DatabaseFleet::with_engine(
        &fleet_config(&scratch.path().join("f")),
        DuckDbEngine::new(template.clone()).resident_bytes(5),
    )
    .unwrap();
    let db = fleet.open(&key(&fleet, "acme")).await.unwrap();
    assert_eq!(fleet.engine().resident_bytes(db.handle()), 5);
    drop(db);
    fleet.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_ceiling_counts_when_the_figure_is_unknown() {
    let db = DuckDb::open(DuckDbConfig::default()).await.unwrap();
    let engine = DuckDbEngine::new(DuckDbConfig::default());
    db.forget_memory();
    assert_eq!(
        FleetEngine::resident_bytes(&engine, &db),
        DEFAULT_RESIDENT_BYTES
    );
    db.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_budget_closes_the_oldest_idle_database() {
    let scratch = tempfile::tempdir().unwrap();
    let mut config = DuckDbFleetConfig::new(fleet_config(&scratch.path().join("fleet")));
    config.engine.memory_limit = Some("64MiB".to_owned());
    config.fleet.max_resident_bytes = 4 * MIB;
    let state = AppState::for_test();
    let runtime = start(&state, &config, config.engine(), None).await.unwrap();
    let old = FleetDuckDb::for_key(&state, "old").await.unwrap();
    old.query("CREATE TABLE big AS SELECT random() AS x FROM range(2000000)")
        .execute()
        .await
        .unwrap();
    assert!(runtime.fleet.resident_bytes() >= 4 * MIB);
    drop(old);
    let new = FleetDuckDb::for_key(&state, "new").await.unwrap();
    let fleet = runtime.fleet.clone();
    let only_new = fleet.key_for("new").unwrap();
    assert!(eventually(|| fleet.open_keys() == [only_new.clone()]).await);
    drop(new);
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_files_count_less_than_a_quarter_of_their_limits() {
    let scratch = tempfile::tempdir().unwrap();
    let mut config = DuckDbFleetConfig::new(fleet_config(&scratch.path().join("fleet")));
    config.engine.memory_limit = Some("64MiB".to_owned());
    let state = AppState::for_test();
    let runtime = start(&state, &config, config.engine(), None).await.unwrap();
    let mut held = Vec::new();
    for tenant in ["a", "b", "c"] {
        let db = FleetDuckDb::for_key(&state, tenant).await.unwrap();
        db.query("SELECT 1").execute().await.unwrap();
        held.push(db);
    }
    assert!(runtime.fleet.resident_bytes() < 3 * 64 * MIB / 4);
    drop(held);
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
async fn a_failed_rebuild_refuses_the_open_and_the_next_open_tries_again() {
    let scratch = tempfile::tempdir().unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&runs);
    let root = scratch.path().join("f");
    let fleet_root = root.clone();
    let engine = DuckDbEngine::new(DuckDbConfig::default()).on_rebuild(move |key, _| {
        let run = seen.fetch_add(1, Ordering::SeqCst);
        let fleet = DatabaseFleet::with_engine(
            &fleet_config(&fleet_root),
            DuckDbEngine::new(DuckDbConfig::default()),
        )
        .unwrap();
        // The build fills a staging file. The path has no file yet.
        let at_path = fleet.path_of(&key).exists();
        async move {
            assert!(!at_path, "a partial file is at the path");
            if run == 0 {
                Err(DuckDbError::Cancelled)
            } else {
                Ok(())
            }
        }
    });
    let fleet = DatabaseFleet::with_engine(&fleet_config(&root), engine).unwrap();
    let key = key(&fleet, "acme");
    let err = fleet.open(&key).await.unwrap_err();
    assert!(
        matches!(&err, FleetError::Unavailable { detail, .. } if detail.contains("rebuild hook")),
        "{err}"
    );
    let path = fleet.path_of(&key);
    assert!(!path.exists());
    assert!(!staging_of(&path).exists());
    let db = fleet.open(&key).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert!(path.is_file() && !staging_of(&path).exists());
    drop(db);
    fleet.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rebuild_hook_error_shows_the_class_only() {
    let scratch = tempfile::tempdir().unwrap();
    let engine = DuckDbEngine::new(DuckDbConfig::default()).on_rebuild(|_, _| async {
        Err(DuckDbError::Database {
            class: "Constraint".to_owned(),
            detail: "secret-123".to_owned(),
        })
    });
    let fleet =
        DatabaseFleet::with_engine(&fleet_config(&scratch.path().join("f")), engine).unwrap();
    let err = fleet
        .open(&key(&fleet, "acme"))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("Constraint") && !err.contains("secret-123"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_rebuild_stops_at_the_timeout() {
    let scratch = tempfile::tempdir().unwrap();
    let engine = DuckDbEngine::new(DuckDbConfig::default())
        .rebuild_timeout(Duration::from_millis(50))
        .on_rebuild(|_, _| std::future::pending());
    assert!(format!("{engine:?}").contains("rebuild_timeout: 50ms"));
    let fleet =
        DatabaseFleet::with_engine(&fleet_config(&scratch.path().join("f")), engine).unwrap();
    let key = key(&fleet, "acme");
    let err = fleet.open(&key).await.unwrap_err();
    assert!(
        matches!(&err, FleetError::Unavailable { detail, .. } if detail.contains("did not end")),
        "{err}"
    );
    assert!(!fleet.path_of(&key).exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_rebuild_keeps_the_old_file() {
    let scratch = tempfile::tempdir().unwrap();
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let failing = Arc::clone(&fail);
    let engine = DuckDbEngine::new(DuckDbConfig::default())
        .setup(|conn| conn.execute_batch("CREATE TABLE IF NOT EXISTS kv (n BIGINT, v VARCHAR)"))
        .on_rebuild(move |_, _| {
            let fail = failing.load(Ordering::SeqCst);
            async move {
                if fail {
                    Err(DuckDbError::Cancelled)
                } else {
                    Ok(())
                }
            }
        });
    let fleet =
        DatabaseFleet::with_engine(&fleet_config(&scratch.path().join("f")), engine).unwrap();
    let key = key(&fleet, "acme");
    let path = fleet.path_of(&key);
    let token = FencingToken::try_from(7_i64).unwrap();
    let db = fleet.engine().open(&key, &path, Some(token)).await.unwrap();
    PLAIN.write(&db, "kept").await.unwrap();
    fleet.engine().close(&db);
    drop(db);
    fail.store(true, Ordering::SeqCst);
    assert!(fleet.engine().rebuild(&key, &path).await.is_err());
    assert_eq!(fleet.engine().epoch_stamp(&key, &path).unwrap(), Some(7));
    assert!(!staging_of(&path).exists());
    let db = fleet.open(&key).await.unwrap();
    assert_eq!(values(db.handle()).await, ["kept"]);
    drop(db);
    fleet.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rebuild_of_a_bad_file_is_refused() {
    let scratch = tempfile::tempdir().unwrap();
    let fleet = DatabaseFleet::with_engine(
        &fleet_config(&scratch.path().join("f")),
        DuckDbEngine::new(DuckDbConfig::default()),
    )
    .unwrap();
    let key = key(&fleet, "acme");
    let path = fleet.path_of(&key);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"not a database").unwrap();
    let err = fleet.engine().rebuild(&key, &path).await.unwrap_err();
    assert!(matches!(err, FleetError::Io { .. }), "{err}");
    assert_eq!(std::fs::read(&path).unwrap(), b"not a database");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_never_lowers_the_stamp() {
    let scratch = tempfile::tempdir().unwrap();
    let fleet = DatabaseFleet::with_engine(
        &fleet_config(&scratch.path().join("f")),
        DuckDbEngine::new(DuckDbConfig::default()),
    )
    .unwrap();
    let key = key(&fleet, "acme");
    let path = fleet.path_of(&key);
    let engine = fleet.engine();
    for (epoch, stamp) in [(Some(7), 7), (None, 7), (Some(9), 9)] {
        let token = epoch.map(|e: i64| FencingToken::try_from(e).unwrap());
        let db = engine.open(&key, &path, token).await.unwrap();
        engine.close(&db);
        drop(db);
        assert_eq!(engine.epoch_stamp(&key, &path).unwrap(), Some(stamp));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slot_fleet_opens_and_rebuilds_slot_files() {
    let scratch = tempfile::tempdir().unwrap();
    let source = Source::default();
    let mut config = fleet_config(&scratch.path().join("f"));
    config.mode = autumn_web::fleet_layout::FleetMode::Slot;
    let config = DuckDbFleetConfig::new(config);
    let fleet =
        DatabaseFleet::with_engine(&config.fleet, source.engine(config.engine.clone())).unwrap();
    let key = fleet.key_for("acme").unwrap();
    let db = fleet.open(&key).await.unwrap();
    PLAIN.write(db.handle(), "s").await.unwrap();
    drop(db);
    let path = fleet.path_of(&key);
    assert!(
        path.to_string_lossy().contains("slot-"),
        "{}",
        path.display()
    );
    assert!(path.to_string_lossy().ends_with(".duckdb"));
    assert_eq!(source.runs.load(Ordering::SeqCst), 1);
    fleet.close_all().await;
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
    let text = err.to_string();
    assert!(
        text.starts_with("the DuckDB fleet refused the call: "),
        "{text}"
    );
    assert!(text.contains("does not own slot 3"), "{text}");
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
    assert_eq!(attach.unwrap_err().class(), Some("Permission"));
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
            Duration::from_hours(1),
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
async fn the_primary_open_opens_the_sidecar_file() {
    let scratch = tempfile::tempdir().unwrap();
    let pair = Pair::new(scratch.path());
    pair.source.put("acme", &["x"]);
    attach_sidecar(&pair.primary, &pair.duck).unwrap();

    // The first use makes the file with the rebuild hooks.
    let lease = FleetDuckDb::for_key(&pair.state, "acme").await.unwrap();
    assert_eq!(values(&lease).await, ["x"]);
    drop(lease);
    let key = pair.duck_key("acme");
    pair.duck.close(&key).await;
    assert!(pair.duck.open_keys().is_empty());

    // A primary open opens the file again. It runs no rebuild.
    let db = pair
        .primary
        .open(&pair.primary.key_for("acme").unwrap())
        .await
        .unwrap();
    assert!(eventually(|| pair.duck.open_keys() == [key.clone()]).await);
    assert_eq!(pair.source.runs.load(Ordering::SeqCst), 1);
    drop(db);
    pair.duck.close_all().await;
    pair.primary.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restore_of_the_primary_rebuilds_the_sidecar() {
    let scratch = tempfile::tempdir().unwrap();
    let pair = Pair::new(scratch.path());
    pair.source.put("acme", &["old"]);
    attach_sidecar(&pair.primary, &pair.duck).unwrap();
    let primary_key = pair.primary.key_for("acme").unwrap();
    drop(pair.primary.open(&primary_key).await.unwrap());
    let lease = FleetDuckDb::for_key(&pair.state, "acme").await.unwrap();
    assert_eq!(values(&lease).await, ["old"]);
    drop(lease);
    let path = pair.duck.path_of(&pair.duck_key("acme"));

    // The primary has no replica, so the restore fails. It releases the files first.
    pair.source.put("acme", &["new"]);
    assert!(pair.primary.restore_latest(&primary_key).await.is_err());
    assert!(eventually(|| !path.exists()).await);
    // The delete task can still hold the key (410) after the file is gone. Wait for it to end.
    let mut lease = FleetDuckDb::for_key(&pair.state, "acme").await;
    for _ in 0..1000 {
        match &lease {
            Err(DuckDbError::Fleet(failure)) if failure.status() == http::StatusCode::GONE => {
                tokio::time::sleep(Duration::from_millis(10)).await;
                lease = FleetDuckDb::for_key(&pair.state, "acme").await;
            }
            _ => break,
        }
    }
    let lease = lease.unwrap();
    assert_eq!(values(&lease).await, ["new"]);
    drop(lease);
    pair.duck.close_all().await;
    pair.primary.close_all().await;
}

#[test]
fn a_sidecar_hook_with_no_runtime_does_nothing() {
    let scratch = tempfile::tempdir().unwrap();
    let duck = DatabaseFleet::with_engine(
        &fleet_config(scratch.path()),
        DuckDbEngine::new(DuckDbConfig::default()),
    )
    .unwrap();
    let key = duck.key_for("acme").unwrap();
    let sidecar = DuckDbSidecar::new(duck);
    FleetLifecycle::<SqliteEngine>::release(&sidecar, &key);
    FleetLifecycle::<SqliteEngine>::on_delete(&sidecar, &key);
    assert!(sidecar.queue_is_empty());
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
    assert!(
        matches!(&err, DuckDbError::Fleet(f) if matches!(f.error(), FleetError::NotOwner { .. })),
        "{err}"
    );
    assert_eq!(err.status(), http::StatusCode::MISDIRECTED_REQUEST);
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
    let err = FleetDuckDb::for_key(&pair.state, "acme").await.unwrap_err();
    assert_eq!(err.status(), http::StatusCode::MISDIRECTED_REQUEST);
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
    let generations = DatabaseFleet::with_engine(
        &fleet_config(&scratch.path().join("gen")),
        DuckDbEngine::new(DuckDbConfig::default()).ship_every(Duration::from_mins(1)),
    )
    .unwrap();
    let err = attach_sidecar(&primary, &generations).unwrap_err();
    assert!(err.to_string().contains("rebuild"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sidecar_with_its_own_ownership_is_refused() {
    let scratch = tempfile::tempdir().unwrap();
    let pair = Pair::new(scratch.path());
    let other = DatabaseFleet::builder(fleet_config(&scratch.path().join("other")))
        .build()
        .unwrap();
    let ownership = own(&other, scratch.path(), "acme").await;
    pair.duck.install_ownership(ownership).unwrap();
    // The primary has no ownership, but the sidecar has one.
    let err = attach_sidecar(&pair.primary, &pair.duck).unwrap_err();
    assert!(err.to_string().contains("ownership"), "{err}");
    // The primary has another ownership.
    let primary_ownership = own(&pair.primary, scratch.path(), "acme").await;
    let err = attach_sidecar(&pair.primary, &pair.duck).unwrap_err();
    assert!(err.to_string().contains("ownership"), "{err}");
    drop(primary_ownership);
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
    // The sidecar always makes a missing file.
    let lease = FleetDuckDb::for_key(&state, "acme").await.unwrap();
    assert!(runtime.fleet.path_of(&key).is_file());
    assert_eq!(lease.0.epoch(), ownership.epoch_for(key.routing_slot()));
    drop(lease);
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

#[test]
fn the_readme_replica_config_is_valid() {
    let readme = include_str!("../../README.md");
    let marker = readme.find("path = \"/mnt/replicas\"").unwrap();
    let start = readme[..marker].rfind("```toml\n").unwrap() + "```toml\n".len();
    let end = marker + readme[marker..].find("```").unwrap();
    let mut file: toml::Table = readme[start..end].parse().unwrap();
    let Some(toml::Value::Table(section)) = file.remove("duckdb_fleet") else {
        panic!("[duckdb_fleet] is not a table");
    };
    let config = DuckDbFleetConfig::from_table("duckdb_fleet", section).unwrap();
    assert!(config.replica.is_some());
    assert!(matches!(
        config.engine().ship_mode(),
        ShipMode::Generations { .. }
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fleet_with_ownership_claims_and_releases_its_slots() {
    let scratch = tempfile::tempdir().unwrap();
    let mut config = DuckDbFleetConfig::from_table(
        "duckdb_fleet",
        table("mode = \"tenant\"\nroot = \"r\"\ncreate_on_demand = true\n[ownership]\nowner = \"host-a\""),
    )
    .unwrap();
    config.fleet.root = scratch.path().join("fleet").display().to_string();
    let state = AppState::for_test().with_pool(control_pool(scratch.path()));
    let runtime = start(&state, &config, config.engine(), None).await.unwrap();
    let ownership = Arc::clone(runtime.fleet.ownership().unwrap());
    let lease = FleetDuckDb::for_key(&state, "acme").await.unwrap();
    let slot = lease.0.key().routing_slot();
    assert!(lease.0.epoch().is_some());
    assert_eq!(lease.0.epoch(), ownership.epoch_for(slot));
    drop(lease);
    runtime.shutdown().await;
    // The fleet claimed its slots, so it releases them at shutdown.
    assert_eq!(ownership.epoch_for(slot), None);
}

/// The text of a fleet section with a replica and ownership.
fn replica_text(scratch: &Path, ownership: Option<&str>, extra: &str) -> String {
    let owner = ownership.map_or_else(String::new, |owner| {
        format!("[ownership]\nowner = \"{owner}\"\n")
    });
    format!(
        "mode = \"tenant\"\nroot = \"{root}\"\ncreate_on_demand = true\n{extra}\n{owner}\n\
         [replica]\npath = \"{replicas}\"\n",
        root = scratch.join("fleet").display(),
        replicas = scratch.join("replicas").display(),
    )
}

const GENERATIONS: &str = "ship_mode = \"generations\"\nship_every_secs = 3600";

fn replicated(scratch: &Path, owner: &str, root: &str) -> DuckDbFleetConfig {
    let text = replica_text(scratch, Some(owner), GENERATIONS);
    let mut config = DuckDbFleetConfig::from_table("duckdb_fleet", table(&text)).unwrap();
    config.fleet.root = scratch.join(root).display().to_string();
    config
}

#[test]
fn a_replica_table_is_read() {
    let scratch = tempfile::tempdir().unwrap();
    let text = replica_text(scratch.path(), None, GENERATIONS);
    let config = DuckDbFleetConfig::from_table("duckdb_fleet", table(&text)).unwrap();
    let replica = config.replica.unwrap();
    assert!(replica.enabled);
    assert!(replica.path.unwrap().ends_with("replicas"));
    let plain = DuckDbFleetConfig::new(fleet_config(scratch.path()));
    assert!(plain.replica.is_none());
}

#[test]
fn a_replica_needs_generations_mode() {
    let scratch = tempfile::tempdir().unwrap();
    let text = replica_text(scratch.path(), None, "");
    let err = DuckDbFleetConfig::from_table("duckdb_fleet", table(&text)).unwrap_err();
    assert!(err.to_string().contains("replica"), "{err}");
    assert!(err.to_string().contains("generations"), "{err}");
}

#[test]
fn a_replica_without_a_destination_is_refused() {
    let text = format!("mode = \"tenant\"\nroot = \"r\"\n{GENERATIONS}\n[replica]\nrpo_secs = 5\n");
    let err = DuckDbFleetConfig::from_table("duckdb_fleet", table(&text)).unwrap_err();
    assert!(err.to_string().contains("is not valid"), "{err}");
}

#[test]
fn a_replica_must_be_a_table() {
    let text = format!("mode = \"tenant\"\nroot = \"r\"\n{GENERATIONS}\nreplica = 1\n");
    let err = DuckDbFleetConfig::from_table("duckdb_fleet", table(&text)).unwrap_err();
    assert!(err.to_string().contains("must be a table"), "{err}");
}

fn app_replication(path: &str) -> ReplicationConfig {
    ReplicationConfig {
        enabled: true,
        path: Some(path.to_owned()),
        ..ReplicationConfig::default()
    }
}

#[test]
fn the_replica_plan_follows_the_config() {
    let mut config = DuckDbFleetConfig::new(fleet_config(Path::new("r")));
    let app = app_replication("app-replicas");
    // Rebuild mode: nothing ships.
    assert!(matches!(
        replica_plan(&config, Some(&app)),
        ReplicaPlan::None
    ));
    config.ship_every = Some(Duration::from_mins(1));
    // The app section is the replica.
    let ReplicaPlan::Install(found) = replica_plan(&config, Some(&app)) else {
        panic!("the app section must be the replica");
    };
    assert_eq!(found.path.as_deref(), Some("app-replicas"));
    // The fleet table wins.
    config.replica = Some(app_replication("fleet-replicas"));
    let ReplicaPlan::Install(found) = replica_plan(&config, Some(&app)) else {
        panic!("the fleet table must be the replica");
    };
    assert_eq!(found.path.as_deref(), Some("fleet-replicas"));
    // A disabled fleet table opts out of the app section.
    config.replica = Some(ReplicationConfig {
        enabled: false,
        ..app_replication("fleet-replicas")
    });
    assert!(matches!(
        replica_plan(&config, Some(&app)),
        ReplicaPlan::None
    ));
    // A disabled app section is no replica.
    config.replica = None;
    let off = ReplicationConfig::default();
    assert!(matches!(
        replica_plan(&config, Some(&off)),
        ReplicaPlan::None
    ));
    assert!(matches!(replica_plan(&config, None), ReplicaPlan::None));
    // Ownership with no replica needs the warning.
    config.fleet.ownership = Some(
        DuckDbFleetConfig::from_table(
            "duckdb_fleet",
            table("mode = \"tenant\"\nroot = \"r\"\n[ownership]\nowner = \"host-a\""),
        )
        .unwrap()
        .fleet
        .ownership
        .unwrap(),
    );
    assert!(matches!(
        replica_plan(&config, None),
        ReplicaPlan::WarnUnreplicated
    ));
    // Rebuild mode rebuilds from the source: no warning.
    config.ship_every = None;
    assert!(matches!(replica_plan(&config, None), ReplicaPlan::None));
}

/// Records the warnings of one thread.
///
/// The subscriber sees only the thread that sets it. Use `current_thread` tests.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

/// Reads the `message` field of an event.
struct Message(String);

impl tracing::field::Visit for Message {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() == tracing::Level::WARN {
            let mut message = Message(String::new());
            event.record(&mut message);
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(message.0);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// The warnings of `start` with `config`. `pool` gives the control database.
async fn warnings_of(config: &DuckDbFleetConfig, scratch: &Path, pool: bool) -> Vec<String> {
    let warnings = Warnings::default();
    let _guard = tracing::subscriber::set_default(warnings.clone());
    let mut state = AppState::for_test();
    if pool {
        state = state.with_pool(control_pool(scratch));
    }
    let runtime = start(&state, config, config.engine(), None).await.unwrap();
    runtime.shutdown().await;
    warnings
        .0
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

#[tokio::test(flavor = "current_thread")]
async fn ownership_without_a_replica_warns_once() {
    let scratch = tempfile::tempdir().unwrap();
    let text = format!(
        "mode = \"tenant\"\nroot = \"{}\"\n{GENERATIONS}\n[ownership]\nowner = \"host-a\"\n",
        scratch.path().join("fleet").display()
    );
    let config = DuckDbFleetConfig::from_table("duckdb_fleet", table(&text)).unwrap();
    let found = warnings_of(&config, scratch.path(), true).await;
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("ownership but no replica"), "{found:?}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_replica_with_ownership_does_not_warn() {
    let scratch = tempfile::tempdir().unwrap();
    let config = replicated(scratch.path(), "host-a", "fleet");
    assert!(warnings_of(&config, scratch.path(), true).await.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn a_replica_without_a_control_database_warns() {
    let scratch = tempfile::tempdir().unwrap();
    let text = replica_text(scratch.path(), None, GENERATIONS);
    let config = DuckDbFleetConfig::from_table("duckdb_fleet", table(&text)).unwrap();
    let found = warnings_of(&config, scratch.path(), false).await;
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("no control database"), "{found:?}");
}

#[tokio::test(flavor = "current_thread")]
async fn restore_missing_without_ownership_warns() {
    let scratch = tempfile::tempdir().unwrap();
    let text = replica_text(
        scratch.path(),
        None,
        &format!("{GENERATIONS}\nrestore_missing = true"),
    );
    let config = DuckDbFleetConfig::from_table("duckdb_fleet", table(&text)).unwrap();
    let found = warnings_of(&config, scratch.path(), true).await;
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("no ownership"), "{found:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_replica_stops_the_start() {
    let scratch = tempfile::tempdir().unwrap();
    let state = AppState::for_test().with_pool(control_pool(scratch.path()));
    // A prefix with `..` makes a key that is not valid.
    let mut config = replicated(scratch.path(), "host-a", "fleet");
    if let Some(replica) = config.replica.as_mut() {
        replica.prefix = Some("../x".to_owned());
    }
    let err = start(&state, &config, config.engine(), None)
        .await
        .err()
        .unwrap();
    assert!(err.contains("replica prefix"), "{err}");
    // An empty destination path builds no destination.
    let mut config = replicated(scratch.path(), "host-a", "fleet");
    if let Some(replica) = config.replica.as_mut() {
        replica.path = Some(String::new());
    }
    assert!(start(&state, &config, config.engine(), None).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_install_is_refused() {
    let scratch = tempfile::tempdir().unwrap();
    let config = replicated(scratch.path(), "host-a", "fleet");
    let state = AppState::for_test().with_pool(control_pool(scratch.path()));
    let runtime = start(&state, &config, config.engine(), None).await.unwrap();
    let replica = config.replica.clone().unwrap();
    let err = install_replica(&state, &config, &runtime.fleet, replica)
        .await
        .err()
        .unwrap();
    assert!(err.contains("already replicates"), "{err}");
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_ships_the_last_write() {
    let scratch = tempfile::tempdir().unwrap();
    let first = replicated(scratch.path(), "host-a", "fleet-a");
    let state = AppState::for_test().with_pool(control_pool(scratch.path()));
    let runtime = start(&state, &first, first.engine(), None).await.unwrap();
    let lease = FleetDuckDb::for_key(&state, "acme").await.unwrap();
    lease
        .query("CREATE TABLE people AS SELECT range AS n FROM range(10)")
        .execute()
        .await
        .unwrap();
    drop(lease);
    // No `ship_now`: the shutdown flush ships the file.
    runtime.shutdown().await;
    let second = replicated(scratch.path(), "host-b", "fleet-b");
    let state = AppState::for_test().with_pool(control_pool(scratch.path()));
    let runtime = start(&state, &second, second.engine(), None).await.unwrap();
    let lease = FleetDuckDb::for_key(&state, "acme").await.unwrap();
    let rows = lease
        .query("SELECT sum(n)::BIGINT AS total FROM people")
        .fetch()
        .await
        .unwrap();
    assert_eq!(rows[0].get("total"), Some(&crate::Value::Int(45)));
    drop(lease);
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_fleet_health_has_the_replication_indicator() {
    let scratch = tempfile::tempdir().unwrap();
    let config = replicated(scratch.path(), "host-a", "fleet");
    let state = AppState::for_test().with_pool(control_pool(scratch.path()));
    let runtime = start(&state, &config, config.engine(), None).await.unwrap();
    assert!(runtime.fleet.replication().is_some());
    assert!(
        state
            .health_indicator_registry()
            .contains(FLEET_REPLICATION_INDICATOR)
    );
    runtime.shutdown().await;
    // A fleet with no replica has no indicator.
    let plain = DuckDbFleetConfig::new(fleet_config(&scratch.path().join("plain")));
    let state = AppState::for_test();
    let runtime = start(&state, &plain, plain.engine(), None).await.unwrap();
    assert!(runtime.fleet.replication().is_none());
    assert!(
        !state
            .health_indicator_registry()
            .contains(FLEET_REPLICATION_INDICATOR)
    );
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_takeover_on_an_empty_root_reads_every_row() {
    let scratch = tempfile::tempdir().unwrap();
    let first = replicated(scratch.path(), "host-a", "fleet-a");
    let state = AppState::for_test().with_pool(control_pool(scratch.path()));
    let runtime = start(&state, &first, first.engine(), None).await.unwrap();
    let tenants = ["acme", "globex", "initech"];
    for tenant in tenants {
        let lease = FleetDuckDb::for_key(&state, tenant).await.unwrap();
        lease
            .query("CREATE TABLE people AS SELECT range AS n FROM range(1000)")
            .execute()
            .await
            .unwrap();
        runtime.fleet.ship_now(lease.0.key()).await.unwrap();
    }
    // The first host goes away. Its files stay on its own volume.
    assert!(
        scratch
            .path()
            .join("replicas")
            .read_dir()
            .unwrap()
            .next()
            .is_some()
    );
    runtime.shutdown().await;
    let second = replicated(scratch.path(), "host-b", "fleet-b");
    assert!(!scratch.path().join("fleet-b").exists());
    let state = AppState::for_test().with_pool(control_pool(scratch.path()));
    let runtime = start(&state, &second, second.engine(), None).await.unwrap();
    for tenant in tenants {
        let lease = FleetDuckDb::for_key(&state, tenant).await.unwrap();
        let rows = lease
            .query("SELECT sum(n)::BIGINT AS total FROM people")
            .fetch()
            .await
            .unwrap();
        assert_eq!(
            rows[0].get("total"),
            Some(&crate::Value::Int(499_500)),
            "{tenant}"
        );
    }
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_named_fleet_joins_the_shared_slot_ownership() {
    let scratch = tempfile::tempdir().unwrap();
    let mut table = toml::Table::new();
    table.insert("mode".to_owned(), "tenant".into());
    table.insert(
        "root".to_owned(),
        scratch.path().join("fleet").display().to_string().into(),
    );
    let mut ownership = toml::Table::new();
    ownership.insert("owner".to_owned(), "host-a".into());
    table.insert("ownership".to_owned(), ownership.into());
    let config = DuckDbFleetConfig::new(toml::Value::Table(table).try_into().unwrap());
    let state = AppState::for_test().with_pool(control_pool(scratch.path()));
    let runtime = start(&state, &config, config.engine(), None).await.unwrap();
    assert_eq!(runtime.fleet.display_name(), FLEET_NAME);
    let shared = autumn_web::fleet::shared_ownership(&state).expect("a shared ownership");
    let own = runtime.fleet.ownership().expect("the fleet has ownership");
    assert!(Arc::ptr_eq(&shared, own));
    runtime.shutdown().await;
}
