//! DuckDB fleets: one DuckDB file for each tenant or slot (feature `fleet`).
//!
//! # Contract
//!
//! [`DuckDbEngine`] is the DuckDB engine of an Autumn [`DatabaseFleet`]. Autumn core does the keys,
//! the paths, the opens, the eviction, the memory budget, the ownership and the fence.
//! The engine does the rest:
//!
//! - `open` opens the file with the engine configuration and runs the setup hooks.
//!   The table `autumn_fleet.identity` holds the key name and the epoch.
//!   One transaction checks and writes them. DuckDB lets one process open a file for writes,
//!   so the check and the stamp are atomic.
//! - `open` refuses a file of another key ([`FleetError::Misplaced`]) and a newer epoch
//!   ([`FleetError::NewerEpoch`]). It never lowers the stamp.
//! - A new file comes from a build: a staging file, the stamp, the rebuild hooks and `CHECKPOINT`.
//!   Then a link puts it at the path. So the path never holds a partial file.
//!   A failed build, or a build past the rebuild timeout, refuses the open. The next open tries again.
//! - `rebuild` reads the stamp, builds a new file with it and renames it over the old file.
//!   A failed build keeps the old file. A stamp that cannot be read stops the rebuild.
//! - `close` refuses new calls and interrupts open calls. With no open call, it runs `CHECKPOINT`.
//!   DuckDB closes the file when the last call ends.
//! - `snapshot` waits for all connections of the pool, runs `CHECKPOINT`, and copies the file.
//!   A file with no write since the last snapshot gives the same bytes.
//! - `remove` deletes the file and its `.wal` file.
//! - With `ship_every` and a replica, startup installs core replication before the first open.
//!   The replica is `[duckdb_fleet.replica]`. With no table, it is an enabled `[replication]`.
//! - A fleet with ownership restores a missing file from the replica.
//! - With ownership, `ship_every` and no replica, startup logs one warning.
//! - A sidecar never installs replication. Its primary does.
//! - The ship mode is [`ShipMode::Rebuild`]: the file holds derived data. `ship_every` selects
//!   [`ShipMode::Generations`].
//! - `resident_bytes` counts the memory that DuckDB holds for the file, from `duckdb_memory()`.
//!   The handle reads it at the open, after each call and after `exclusive`.
//!   The figure is a snapshot after a call, not a peak. The fleet reads a cached value.
//!   Before the first read, or if no read worked, the count is the ceiling.
//!   The ceiling is the `memory_limit` in bytes. [`DuckDbEngine::resident_bytes`] overrides it.
//!   With no size in `memory_limit`, it is [`DEFAULT_RESIDENT_BYTES`].
//!   The figure leaves out the idle process, the thread stacks and the allocator. The RSS is higher.
//!   An idle file can count near zero. `max_open` still limits the files.
//! - A fleet error has the DuckDB error class only, never the DuckDB message.
//!
//! [`DuckDbFleetPlugin`] reads `[duckdb_fleet]`, makes the fleet and puts it in the app state.
//! [`FleetDuckDb`] is the extractor. It opens the database of the request tenant.
//! A [`FleetError`] becomes [`DuckDbError::Fleet`] with the same HTTP status.
//!
//! - With `[duckdb_fleet.ownership]`, the plugin claims its slot ranges before the first open.
//! - With [`DuckDbFleetPlugin::sidecar_of`], the fleet is a sidecar. See [`attach_sidecar`].
//!   It uses the ownership of its primary fleet. It never claims or releases slots.
//! - The plugin closes idle databases, and closes all databases at shutdown. This runs in each role:
//!   a role that opens a database must also close it.

use std::borrow::Cow;
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_web::app::AppBuilder;
use autumn_web::config::{DatabaseFleetConfig, Env, ReplicationConfig};
use autumn_web::db::DbState;
use autumn_web::db::fleet::{DatabaseFleet, FleetDatabase, FleetError, FleetLifecycle};
use autumn_web::db::fleet_engine::{FleetEngine, ShipMode};
use autumn_web::db::fleet_ownership::{FleetOwnership, OWNERSHIP_INDICATOR, OwnerId, SlotRange};
use autumn_web::db::fleet_replication::{FLEET_REPLICATION_INDICATOR, FleetReplication};
use autumn_web::db::fleet_tombstones::FleetTombstones;
use autumn_web::fleet::FleetLease;
use autumn_web::fleet_layout::{FleetDbKey, FleetMode};
use autumn_web::lock::FencingToken;
use autumn_web::plugin::Plugin;
use autumn_web::reexports::tokio_util::sync::CancellationToken;
use autumn_web::replication::{ReplicationSettings, build_destination, segment::root_prefix};
use autumn_web::{AppState, AutumnError};
use duckdb::Connection;
use tokio::sync::oneshot;

use crate::client::DuckDb;
use crate::config::{AccessMode, ConfigError, DuckDbConfig, layered_section};
use crate::error::DuckDbError;
use crate::metrics::Metrics;
use crate::pool::Setup;

/// The plugin name of [`DuckDbFleetPlugin`] in Autumn diagnostics.
pub const FLEET_PLUGIN_NAME: &str = "autumn-plugin-duckdb-fleet";

/// The default section of [`DuckDbFleetConfig`].
pub const DEFAULT_FLEET_SECTION: &str = "duckdb_fleet";

/// The default interval between two shipped generations.
pub const DEFAULT_SHIP_EVERY: Duration = Duration::from_mins(1);

/// The default memory that the fleet counts for one open database: 256 MiB.
pub const DEFAULT_RESIDENT_BYTES: u64 = 256 * 1024 * 1024;

/// The default time limit of all rebuild hooks of one build.
pub const DEFAULT_REBUILD_TIMEOUT: Duration = Duration::from_mins(5);

/// The longest `ship_every` and rebuild timeout that the configuration accepts: one day.
const MAX_INTERVAL: Duration = Duration::from_hours(24);

/// The default DuckDB threads of one database in a fleet.
pub const DEFAULT_THREADS: u32 = 1;

/// The default DuckDB memory limit of one database in a fleet.
pub const DEFAULT_MEMORY_LIMIT: &str = "256MiB";

/// The default connection limit of one database in a fleet.
pub const DEFAULT_MAX_CONNECTIONS: usize = 4;

/// The DuckDB configuration of one database in a fleet, sized for many open databases.
///
/// It is [`DuckDbConfig::default`] with [`DEFAULT_THREADS`], [`DEFAULT_MEMORY_LIMIT`] and
/// [`DEFAULT_MAX_CONNECTIONS`].
#[must_use]
pub fn instance_defaults() -> DuckDbConfig {
    DuckDbConfig {
        threads: Some(DEFAULT_THREADS),
        memory_limit: Some(DEFAULT_MEMORY_LIMIT.to_owned()),
        max_connections: DEFAULT_MAX_CONNECTIONS,
        ..DuckDbConfig::default()
    }
}

/// A rebuild hook: it fills a new database from the tenant source.
type RebuildHook = Arc<
    dyn Fn(FleetDbKey, DuckDb) -> Pin<Box<dyn Future<Output = Result<(), DuckDbError>> + Send>>
        + Send
        + Sync,
>;

/// Wraps an async rebuild closure.
fn rebuild_hook<F, Fut>(hook: F) -> RebuildHook
where
    F: Fn(FleetDbKey, DuckDb) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), DuckDbError>> + Send + 'static,
{
    Arc::new(move |key, db| Box::pin(hook(key, db)))
}

/// The DuckDB engine of an Autumn fleet. See the module contract.
pub struct DuckDbEngine {
    template: DuckDbConfig,
    setups: Vec<Setup>,
    rebuilds: Vec<RebuildHook>,
    metrics: Arc<Metrics>,
    ship_every: Option<Duration>,
    resident_bytes: u64,
    rebuild_timeout: Duration,
}

impl DuckDbEngine {
    /// Makes an engine that opens each file with `template`. The fleet sets the path.
    #[must_use]
    pub fn new(template: DuckDbConfig) -> Self {
        let resident_bytes = template
            .memory_limit
            .as_deref()
            .and_then(crate::memory::parse)
            .unwrap_or(DEFAULT_RESIDENT_BYTES);
        Self {
            template,
            setups: Vec::new(),
            rebuilds: Vec::new(),
            metrics: Arc::default(),
            ship_every: None,
            resident_bytes,
            rebuild_timeout: DEFAULT_REBUILD_TIMEOUT,
        }
    }

    /// Sets the time limit of all rebuild hooks of one build. The default is [`DEFAULT_REBUILD_TIMEOUT`].
    ///
    /// At the limit, the build fails and the engine deletes the new file.
    #[must_use]
    pub const fn rebuild_timeout(mut self, timeout: Duration) -> Self {
        self.rebuild_timeout = timeout;
        self
    }

    /// Selects [`ShipMode::Generations`]: the fleet ships a generation each `every`.
    ///
    /// The default is [`ShipMode::Rebuild`]: no replica.
    #[must_use]
    pub const fn ship_every(mut self, every: Duration) -> Self {
        self.ship_every = Some(every);
        self
    }

    /// Adds an async hook that fills a new database from the tenant source.
    ///
    /// It runs when the open makes a new file, and in [`FleetEngine::rebuild`].
    /// It gets the key and the open database. The hooks run after the lockdown: SQL cannot read files.
    /// Read the source in Rust. Then insert the rows with [`Param`](crate::Param) or an appender.
    /// A failed hook, or a hook past the rebuild timeout, refuses the open. The old file stays.
    #[must_use]
    pub fn on_rebuild<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(FleetDbKey, DuckDb) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), DuckDbError>> + Send + 'static,
    {
        self.rebuilds.push(rebuild_hook(hook));
        self
    }

    /// Sets the most memory that the fleet counts for one open database.
    ///
    /// The fleet counts the memory that DuckDB holds, but never more than this ceiling.
    /// The default is the `memory_limit` of the template in bytes, else [`DEFAULT_RESIDENT_BYTES`].
    /// The fleet budget closes idle databases with the count.
    #[must_use]
    pub const fn resident_bytes(mut self, bytes: u64) -> Self {
        self.resident_bytes = bytes;
        self
    }

    /// Adds Rust code that runs on each database at open, for example to create tables.
    #[must_use]
    pub fn setup(
        mut self,
        hook: impl Fn(&Connection) -> duckdb::Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.setups.push(Arc::new(hook));
        self
    }

    fn config_for(&self, path: &Path) -> DuckDbConfig {
        let mut config = self.template.clone();
        config.path = path.display().to_string();
        config
    }

    /// Opens the file and stamps it. A failed stamp closes the database.
    async fn open_stamped(
        &self,
        key: &FleetDbKey,
        path: &Path,
        epoch: u64,
    ) -> Result<DuckDb, FleetError> {
        let db = DuckDb::open_with(
            self.config_for(path),
            self.setups.clone(),
            Arc::clone(&self.metrics),
        )
        .await
        .map_err(engine_error("open database"))?;
        let name = key.name();
        let stamped = db
            .exclusive(move |conn| Ok(stamp(conn, &name, epoch)?))
            .await
            .map_err(engine_error("stamp database"))
            .and_then(|stamped| stamped);
        if let Err(err) = stamped {
            close_blocking(&db).await;
            return Err(err);
        }
        Ok(db)
    }

    /// Builds a complete file at `path`: a staging file, the stamp and the rebuild hooks.
    ///
    /// Then a link puts a new file at `path`, or a rename replaces the old file.
    /// So `path` never holds a partial file. A failure deletes the staging file.
    async fn build(
        &self,
        key: &FleetDbKey,
        path: &Path,
        epoch: u64,
        replace: bool,
    ) -> Result<(), FleetError> {
        let staging = staging_of(path);
        let file = staging.clone();
        blocking("build database", move || {
            remove_files(&file)?;
            prepare(&file).map(drop)
        })
        .await?;
        let built = match self.open_stamped(key, &staging, epoch).await {
            Ok(db) => {
                let filled = self.run_rebuilds(key, &db).await;
                let flushed = match filled {
                    Ok(()) => db
                        .exclusive(|root| Ok(root.execute_batch("CHECKPOINT")?))
                        .await
                        .map_err(engine_error("build database")),
                    Err(err) => Err(err),
                };
                close_blocking(&db).await;
                flushed
            }
            Err(err) => Err(err),
        };
        let (file, target) = (staging.clone(), path.to_path_buf());
        let placed = match built {
            Ok(()) => blocking("build database", move || place(&file, &target, replace)).await,
            Err(err) => Err(err),
        };
        if placed.is_err()
            && let Err(undo) = blocking("build database", move || remove_files(&staging)).await
        {
            tracing::warn!(%undo, "a DuckDB staging file was not deleted");
        }
        placed
    }

    /// Runs the rebuild hooks in order, within the rebuild timeout.
    async fn run_rebuilds(&self, key: &FleetDbKey, db: &DuckDb) -> Result<(), FleetError> {
        let failed = |detail: String| FleetError::Unavailable {
            name: key.name(),
            detail,
        };
        let hooks = async {
            for hook in &self.rebuilds {
                hook(key.clone(), db.clone())
                    .await
                    .map_err(|err| failed(format!("a rebuild hook failed: {}", safe_text(&err))))?;
            }
            Ok(())
        };
        tokio::time::timeout(self.rebuild_timeout, hooks)
            .await
            .map_err(|_| {
                failed(format!(
                    "the rebuild hooks did not end in {:?}",
                    self.rebuild_timeout
                ))
            })?
    }
}

impl std::fmt::Debug for DuckDbEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckDbEngine")
            .field("setups", &self.setups.len())
            .field("rebuilds", &self.rebuilds.len())
            .field("ship_every", &self.ship_every)
            .field("resident_bytes", &self.resident_bytes)
            .field("rebuild_timeout", &self.rebuild_timeout)
            .finish_non_exhaustive()
    }
}

/// The text of `err` for a fleet error: the DuckDB class only, never the DuckDB message.
fn safe_text(err: &DuckDbError) -> String {
    err.class().map_or_else(|| err.to_string(), str::to_owned)
}

/// Makes an I/O fleet error. The text has the error class only, not the DuckDB message.
fn engine_error(op: &'static str) -> impl FnOnce(DuckDbError) -> FleetError {
    move |err| FleetError::Io {
        op,
        detail: safe_text(&err),
    }
}

/// Runs file work on a blocking thread.
async fn blocking<T: Send + 'static>(
    op: &'static str,
    work: impl FnOnce() -> Result<T, FleetError> + Send + 'static,
) -> Result<T, FleetError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| FleetError::Io {
            op,
            detail: "the blocking task stopped".to_owned(),
        })?
}

/// Closes `db` on a blocking thread: the close can run `CHECKPOINT`.
async fn close_blocking(db: &DuckDb) {
    let db = db.clone();
    if tokio::task::spawn_blocking(move || db.close_now())
        .await
        .is_err()
    {
        tracing::warn!("the DuckDB close task stopped");
    }
}

/// Makes the directory of `path`. Returns `true` if no file is at `path`.
///
/// It also deletes a staging file that a stopped build of this process left.
fn prepare(path: &Path) -> Result<bool, FleetError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(io_error("create directory"))?;
    }
    let missing = !path.is_file();
    if missing {
        remove_files(&staging_of(path))?;
    }
    Ok(missing)
}

/// Deletes the file at `path` and its `.wal` file. Returns `false` if no file was there.
fn remove_files(path: &Path) -> Result<bool, FleetError> {
    let removed = match std::fs::remove_file(path) {
        Ok(()) => true,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => return Err(io_error("delete database")(err)),
    };
    match std::fs::remove_file(wal_of(path)) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(io_error("delete database")(err)),
    }
    Ok(removed)
}

/// Reads the epoch stamp of the file at `path`. A file with no identity table has no stamp.
fn read_stamp(path: &Path) -> Result<Option<u64>, FleetError> {
    if !path.is_file() {
        return Ok(None);
    }
    let read = || -> duckdb::Result<Option<u64>> {
        let flags = duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)?
            .with("autoinstall_known_extensions", "false")?
            .with("autoload_known_extensions", "false")?
            .with("enable_external_access", "false")?;
        let conn = Connection::open_with_flags(path, flags)?;
        let known: i64 = conn.query_row(
            "SELECT count(*) FROM duckdb_tables() \
             WHERE schema_name = 'autumn_fleet' AND table_name = 'identity'",
            [],
            |row| row.get(0),
        )?;
        if known == 0 {
            return Ok(None);
        }
        let mut statement = conn.prepare("SELECT epoch FROM autumn_fleet.identity")?;
        let mut rows = statement.query([])?;
        match rows.next()? {
            Some(row) => Ok(Some(row.get(0)?)),
            None => Ok(None),
        }
    };
    read().map_err(|err| engine_error("read epoch stamp")(DuckDbError::from(err)))
}

fn io_error(op: &'static str) -> impl FnOnce(std::io::Error) -> FleetError {
    move |err| FleetError::Io {
        op,
        detail: err.to_string(),
    }
}

/// The staging file of `path` for this process: the engine builds a new file there.
///
/// The name has the process id, so two processes never share a staging file.
fn staging_of(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(format!(".building-{}", std::process::id()));
    PathBuf::from(name)
}

/// Puts the built staging file at `path`.
///
/// The build ran `CHECKPOINT` and closed the file, so a WAL file has no data.
/// A new file uses a hard link: it fails if another process put a file there first.
/// Then the engine opens that file. A rebuild renames over the old file.
fn place(staging: &Path, path: &Path, replace: bool) -> Result<(), FleetError> {
    let failed = io_error("build database");
    match std::fs::metadata(wal_of(staging)) {
        Ok(wal) if wal.len() > 0 => {
            return Err(FleetError::Io {
                op: "build database",
                detail: "the new file has data in its WAL".to_owned(),
            });
        }
        Ok(_) => std::fs::remove_file(wal_of(staging)).map_err(io_error("build database"))?,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(failed(err)),
    }
    if replace {
        // The old WAL first: an old WAL must never meet the new file.
        match std::fs::remove_file(wal_of(path)) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(io_error("build database")(err)),
        }
        return std::fs::rename(staging, path).map_err(io_error("build database"));
    }
    match std::fs::hard_link(staging, path) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(failed(err)),
    }
    std::fs::remove_file(staging).map_err(io_error("build database"))
}

/// The DuckDB `.wal` file of `path`.
fn wal_of(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".wal");
    PathBuf::from(name)
}

/// Checks and writes the key and the epoch in one transaction.
fn stamp(conn: &Connection, name: &str, epoch: u64) -> duckdb::Result<Result<(), FleetError>> {
    conn.execute_batch(
        "BEGIN TRANSACTION;
         CREATE SCHEMA IF NOT EXISTS autumn_fleet;
         CREATE TABLE IF NOT EXISTS autumn_fleet.identity (name VARCHAR NOT NULL, epoch UBIGINT NOT NULL);",
    )?;
    let decided = decide(conn, name, epoch);
    match decided {
        Ok(Ok(())) => conn.execute_batch("COMMIT")?,
        _ => conn.execute_batch("ROLLBACK")?,
    }
    decided
}

fn decide(conn: &Connection, name: &str, epoch: u64) -> duckdb::Result<Result<(), FleetError>> {
    let found: Option<(String, u64)> = {
        let mut statement = conn.prepare("SELECT name, epoch FROM autumn_fleet.identity")?;
        let mut rows = statement.query([])?;
        match rows.next()? {
            Some(row) => Some((row.get(0)?, row.get(1)?)),
            None => None,
        }
    };
    let Some((found, stamp)) = found else {
        conn.execute(
            "INSERT INTO autumn_fleet.identity VALUES (?, ?)",
            duckdb::params![name, epoch],
        )?;
        return Ok(Ok(()));
    };
    if found != name {
        return Ok(Err(FleetError::Misplaced {
            name: name.to_owned(),
            found,
        }));
    }
    if epoch > 0 && stamp > epoch {
        return Ok(Err(FleetError::NewerEpoch {
            name: name.to_owned(),
            epoch,
            found: stamp,
        }));
    }
    if epoch > stamp {
        conn.execute(
            "UPDATE autumn_fleet.identity SET epoch = ?",
            duckdb::params![epoch],
        )?;
    }
    Ok(Ok(()))
}

impl FleetEngine for DuckDbEngine {
    type Handle = DuckDb;

    async fn open(
        &self,
        key: &FleetDbKey,
        path: &Path,
        epoch: Option<FencingToken>,
    ) -> Result<DuckDb, FleetError> {
        let file = path.to_path_buf();
        let created = blocking("create directory", move || prepare(&file)).await?;
        let epoch = epoch.map_or(0, FencingToken::get);
        if created {
            self.build(key, path, epoch, false).await?;
        }
        self.open_stamped(key, path, epoch).await
    }

    fn close(&self, handle: &DuckDb) {
        handle.close_now();
    }

    fn in_use(&self, handle: &DuckDb) -> bool {
        handle.is_busy()
    }

    async fn snapshot(
        &self,
        handle: &DuckDb,
        path: &Path,
        dir: &Path,
    ) -> Result<Vec<PathBuf>, FleetError> {
        let file = path.file_name().ok_or_else(|| FleetError::Io {
            op: "snapshot database",
            detail: "the path has no file name".to_owned(),
        })?;
        let copy = dir.join(file);
        let source = path.to_path_buf();
        let target = copy.clone();
        if handle.is_closed() {
            blocking("snapshot database", move || {
                std::fs::copy(source, target).map_err(io_error("snapshot database"))
            })
            .await?;
        } else {
            handle
                .exclusive(move |root| {
                    root.execute_batch("CHECKPOINT")?;
                    Ok(std::fs::copy(source, target))
                })
                .await
                .map_err(engine_error("snapshot database"))?
                .map_err(io_error("snapshot database"))?;
        }
        Ok(vec![copy])
    }

    fn remove(&self, _key: &FleetDbKey, path: &Path) -> Result<bool, FleetError> {
        remove_files(path)
    }

    fn resident_bytes(&self, handle: &DuckDb) -> u64 {
        crate::memory::counted(handle.memory_used(), self.resident_bytes)
    }

    fn ship_mode(&self) -> ShipMode {
        self.ship_every
            .map_or(ShipMode::Rebuild, |every| ShipMode::Generations { every })
    }

    fn exists(&self, path: &Path) -> bool {
        path.is_file()
    }

    fn sidecars(&self, path: &Path) -> Vec<PathBuf> {
        vec![wal_of(path)]
    }

    fn epoch_stamp(&self, _key: &FleetDbKey, path: &Path) -> Result<Option<u64>, FleetError> {
        read_stamp(path)
    }

    async fn rebuild(&self, key: &FleetDbKey, path: &Path) -> Result<(), FleetError> {
        // Keep the stamp: a rebuild never lowers it. A stamp that cannot be read stops the rebuild.
        let file = path.to_path_buf();
        let epoch = blocking("rebuild database", move || {
            Ok(read_stamp(&file)?.unwrap_or(0))
        })
        .await?;
        self.build(key, path, epoch, true).await
    }
}

/// The DuckDB database of the request tenant, from a [`DuckDbFleetPlugin`] fleet.
///
/// It derefs to [`DuckDb`]. The fleet keeps the database open while the value lives.
///
/// The rejection is the fleet error status: `400` with no tenant, `421` when another host owns the
/// slot, and `503` with no fleet.
#[derive(Debug, Clone)]
pub struct FleetDuckDb(pub FleetLease<DuckDbEngine>);

impl FleetDuckDb {
    /// Opens the database of `key` with no request, for example in a job or a task.
    ///
    /// # Errors
    ///
    /// Returns [`DuckDbError::Fleet`] with the error of [`autumn_web::fleet::resolve_key`].
    pub async fn for_key(state: &AppState, key: &str) -> Result<Self, DuckDbError> {
        autumn_web::fleet::resolve_key::<DuckDbEngine>(state, key)
            .await
            .map(Self)
            .map_err(DuckDbError::from)
    }
}

impl std::ops::Deref for FleetDuckDb {
    type Target = DuckDb;

    fn deref(&self) -> &DuckDb {
        self.0.handle()
    }
}

impl axum::extract::FromRequestParts<AppState> for FleetDuckDb {
    type Rejection = AutumnError;

    async fn from_request_parts(
        parts: &mut http::request::Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        autumn_web::fleet::resolve::<DuckDbEngine>(parts, state)
            .await
            .map(Self)
            .map_err(|err| DuckDbError::from(err).into_autumn())
    }
}

/// A [`FleetError`] in a [`DuckDbError::Fleet`]. It keeps the Autumn status.
///
/// The debug text shows the status only. Two failures are equal only if they share one error.
#[derive(Clone)]
pub struct FleetFailure(Arc<FleetError>);

impl FleetFailure {
    /// The fleet error.
    #[must_use]
    pub fn error(&self) -> &FleetError {
        &self.0
    }

    /// The HTTP status of the fleet error.
    #[must_use]
    pub fn status(&self) -> http::StatusCode {
        self.0.http_status()
    }

    /// Converts to the [`AutumnError`] of Autumn core: the fleet status and `Retry-After`.
    ///
    /// A shared error (a clone is alive) keeps the status but has no `Retry-After`.
    pub(crate) fn into_autumn(self) -> AutumnError {
        let status = self.status();
        match Arc::try_unwrap(self.0) {
            Ok(err) => AutumnError::from(err),
            Err(shared) => AutumnError::internal_server_error(Self(shared)).with_status(status),
        }
    }
}

impl std::fmt::Display for FleetFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::fmt::Debug for FleetFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FleetFailure")
            .field("status", &self.status().as_u16())
            .finish_non_exhaustive()
    }
}

impl std::error::Error for FleetFailure {}

impl PartialEq for FleetFailure {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl From<FleetError> for DuckDbError {
    fn from(err: FleetError) -> Self {
        Self::Fleet(FleetFailure(Arc::new(err)))
    }
}

/// Makes `sidecar` follow the keys of `primary`, for example a `SQLite` fleet.
///
/// - The sidecar shares the slot ownership of `primary`. It never claims slots.
/// - The sidecar holds derived data. It must use [`ShipMode::Rebuild`].
/// - An open of a `primary` database opens the sidecar file, if it is there.
/// - A delete, a restore or a new owner of a `primary` database deletes the sidecar file.
///   The next open rebuilds it.
/// - The hooks start their work on a task. The tasks of one key run in order.
///
/// Attach once, after the ownership of `primary` starts and before its first open.
/// Then call [`spawn_sidecar_fence`]. It closes the sidecar files of lost slots.
///
/// # Errors
///
/// Returns [`FleetError::Io`] if the fleets have other modes or share a root,
/// if the sidecar is not in rebuild mode, or if the sidecar has its own ownership.
pub fn attach_sidecar<E: FleetEngine>(
    primary: &DatabaseFleet<E>,
    sidecar: &DatabaseFleet<DuckDbEngine>,
) -> Result<(), FleetError> {
    let refuse = |detail: String| FleetError::Io {
        op: "attach the DuckDB sidecar",
        detail,
    };
    if primary.mode() != sidecar.mode() {
        return Err(refuse(format!(
            "the sidecar mode {:?} is not the primary mode {:?}",
            sidecar.mode(),
            primary.mode()
        )));
    }
    let canonical =
        |path: &Path| std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if canonical(primary.root()) == canonical(sidecar.root()) {
        return Err(refuse(
            "the sidecar root must not be the primary root".to_owned(),
        ));
    }
    if !matches!(sidecar.engine().ship_mode(), ShipMode::Rebuild) {
        return Err(refuse(
            "a sidecar holds derived data: it must use rebuild mode".to_owned(),
        ));
    }
    match (primary.ownership(), sidecar.ownership()) {
        (Some(ownership), Some(own)) if Arc::ptr_eq(own, ownership) => {}
        (_, Some(_)) => {
            return Err(refuse(
                "the sidecar has its own ownership: remove it".to_owned(),
            ));
        }
        (Some(ownership), None) => sidecar.install_ownership(Arc::clone(ownership))?,
        (None, None) => {}
    }
    primary.add_lifecycle(Arc::new(DuckDbSidecar::new(sidecar.clone())));
    Ok(())
}

/// The longest time between two fence checks of a sidecar.
const FENCE_EVERY: Duration = Duration::from_secs(1);

/// Starts a task that closes the sidecar databases of lost slots, until `stop`.
///
/// Each open also checks the owner. This task closes the databases that are open already.
/// Returns `None` if the sidecar has no ownership.
#[must_use]
pub fn spawn_sidecar_fence(
    sidecar: DatabaseFleet<DuckDbEngine>,
    stop: CancellationToken,
) -> Option<tokio::task::JoinHandle<()>> {
    let ownership = Arc::clone(sidecar.ownership()?);
    Some(tokio::spawn(async move {
        loop {
            let fenced = sidecar.fence_unowned();
            if fenced > 0 {
                tracing::warn!(fenced, "the DuckDB sidecar closed databases of lost slots");
            }
            let tick = tokio::time::Instant::now() + FENCE_EVERY;
            let wake = ownership.next_lapse().map_or(tick, |lapse| lapse.min(tick));
            tokio::select! {
                () = stop.cancelled() => break,
                () = tokio::time::sleep_until(wake) => {}
            }
        }
    }))
}

/// For each key name: the id of the last sidecar task and a signal at its end.
type TaskQueue = HashMap<String, (u64, oneshot::Receiver<()>)>;

/// The lifecycle hooks of a DuckDB sidecar on a primary fleet. See [`attach_sidecar`].
///
/// `on_open` runs on a blocking thread. `release` and `on_delete` run on an async thread.
/// So each hook starts its work on a task and does not wait.
/// Each task of a key waits for the task before it, so a late open never follows a delete.
struct DuckDbSidecar {
    duck: DatabaseFleet<DuckDbEngine>,
    queue: Arc<Mutex<TaskQueue>>,
    next: AtomicU64,
}

impl DuckDbSidecar {
    fn new(duck: DatabaseFleet<DuckDbEngine>) -> Self {
        Self {
            duck,
            queue: Arc::default(),
            next: AtomicU64::new(0),
        }
    }

    /// Returns `true` when no task waits or runs.
    #[cfg(test)]
    fn queue_is_empty(&self) -> bool {
        self.queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    /// Runs `work` on the sidecar database of `name`, on a task, after the earlier tasks of `name`.
    fn spawn<F, Fut>(&self, op: &'static str, name: String, work: F)
    where
        F: FnOnce(DatabaseFleet<DuckDbEngine>, FleetDbKey) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), FleetError>> + Send + 'static,
    {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(op, "the DuckDB sidecar has no Tokio runtime");
            return;
        };
        let id = self.next.fetch_add(1, AtomicOrdering::Relaxed);
        let (done, wait) = oneshot::channel::<()>();
        let before = self
            .queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.clone(), (id, wait))
            .map(|(_, before)| before);
        let (duck, queue) = (self.duck.clone(), Arc::clone(&self.queue));
        runtime.spawn(async move {
            // The next task waits until `done` drops.
            let _done = done;
            if let Some(before) = before {
                let _ = before.await;
            }
            let result = match duck.key_for_name(&name) {
                Ok(key) => work(duck, key).await,
                Err(err) => Err(err),
            };
            if let Err(err) = result {
                tracing::warn!(
                    op,
                    status = err.http_status().as_u16(),
                    "a DuckDB sidecar step failed"
                );
            }
            let mut queue = queue.lock().unwrap_or_else(PoisonError::into_inner);
            if queue.get(&name).is_some_and(|(last, _)| *last == id) {
                queue.remove(&name);
            }
        });
    }
}

impl<E: FleetEngine> FleetLifecycle<E> for DuckDbSidecar {
    fn on_open(&self, db: &FleetDatabase<E>) -> Result<(), String> {
        // A background open: it makes no file and runs no rebuild. A sweep of the primary stays cheap.
        self.spawn("open", db.key().name(), |duck, key| async move {
            match duck.open_background(&key).await {
                Ok(_) | Err(FleetError::NotFound { .. }) => Ok(()),
                Err(err) => Err(err),
            }
        });
        Ok(())
    }

    fn release(&self, key: &FleetDbKey) {
        // The primary file changes: a restore, a new owner or a delete. The derived file is stale.
        self.spawn("delete", key.name(), |duck, key| async move {
            duck.delete(&key).await.map(drop)
        });
    }

    fn on_delete(&self, key: &FleetDbKey) {
        self.spawn("delete", key.name(), |duck, key| async move {
            duck.delete(&key).await.map(drop)
        });
    }
}

/// Finds the primary fleet in the app state and attaches the sidecar to it.
type Follow =
    Box<dyn Fn(&AppState, &DatabaseFleet<DuckDbEngine>) -> Result<(), String> + Send + Sync>;

/// Makes the [`Follow`] of a primary fleet of engine `E`.
fn follow<E: FleetEngine>() -> Follow {
    Box::new(|state, sidecar| {
        let primary = autumn_web::fleet::fleet_of::<E>(state).ok_or_else(|| {
            format!(
                "the sidecar found no primary fleet of {}",
                std::any::type_name::<E>()
            )
        })?;
        attach_sidecar(&primary, sidecar).map_err(|err| err.to_string())
    })
}

/// The configuration of a DuckDB fleet.
///
/// ```toml
/// [duckdb_fleet]
/// mode = "tenant"
/// root = "data/tenants"
/// path = "{bucket}/{tenant}.duckdb"
/// max_resident_bytes = 4294967296
/// ship_mode = "generations"
/// ship_every_secs = 60
/// resident_bytes = 268435456
///
/// [duckdb_fleet.engine]
/// memory_limit = "256MiB"
/// threads = 2
/// max_connections = 4
///
/// [duckdb_fleet.ownership]
/// owner = "host-a"
///
/// [duckdb_fleet.replica]
/// path = "/mnt/replicas"
/// ```
///
/// The top keys are the Autumn fleet keys (`[database.fleet]`), and these keys:
///
/// - `ship_mode`: `"rebuild"` (the default, no replica) or `"generations"`.
/// - `ship_every_secs`: the interval of `"generations"`. The default is 60.
/// - `resident_bytes`: the most memory that one open database counts. The default is `engine.memory_limit` in bytes.
/// - `rebuild_timeout_secs`: the time limit of all rebuild hooks of one build. The default is 300.
/// - `replica`: a table with the `[replication]` keys. `enabled` is `true` when not set. It needs `ship_mode = "generations"`.
///   With no table, an enabled `[replication]` section is the replica.
///
/// `engine` has the `[duckdb]` keys, except `path`. A key that it does not set comes from
/// [`instance_defaults`]. The variables `AUTUMN_DUCKDB_FLEET__ROOT` and
/// `AUTUMN_DUCKDB_FLEET__OWNERSHIP__OWNER` set `root` and `ownership.owner`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DuckDbFleetConfig {
    /// The Autumn fleet keys.
    pub fleet: DatabaseFleetConfig,
    /// The DuckDB configuration of each database. The fleet sets the path.
    pub engine: DuckDbConfig,
    /// The interval between two shipped generations. `None` selects rebuild mode: no replica.
    pub ship_every: Option<Duration>,
    /// The most memory that the fleet counts for one open database. `None` reads `engine.memory_limit`.
    pub resident_bytes: Option<u64>,
    /// The time limit of all rebuild hooks of one build.
    pub rebuild_timeout: Duration,
    /// The replica of `ship_mode = "generations"`. `None` reads the `[replication]` section of the app.
    pub replica: Option<ReplicationConfig>,
}

impl DuckDbFleetConfig {
    /// Makes a configuration with `fleet`, [`instance_defaults`] and rebuild mode.
    ///
    /// With no `path` in `fleet`, the path is `{bucket}/{tenant}.duckdb` or `{bucket}/slot-{slot}.duckdb`.
    #[must_use]
    pub fn new(fleet: DatabaseFleetConfig) -> Self {
        Self {
            fleet: with_duckdb_path(fleet),
            engine: instance_defaults(),
            ship_every: None,
            resident_bytes: None,
            rebuild_timeout: DEFAULT_REBUILD_TIMEOUT,
            replica: None,
        }
    }

    /// Reads `[section]` from the app files and the environment.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if a file is not valid TOML or a value is not valid.
    pub fn resolve(section: &str) -> Result<Self, ConfigError> {
        autumn_web::dotenv::os_env_with_dotenv().map_or_else(
            |_| Self::resolve_with_env(section, &autumn_web::config::OsEnv),
            |env| Self::resolve_with_env(section, &env),
        )
    }

    /// Reads `[section]` with `env` as the environment.
    ///
    /// # Errors
    ///
    /// See [`resolve`](Self::resolve).
    pub fn resolve_with_env(section: &str, env: &dyn Env) -> Result<Self, ConfigError> {
        let mut table = layered_section(section, env)?;
        let prefix = env_prefix(section);
        if let Ok(root) = env.var(&format!("{prefix}__ROOT")) {
            table.insert("root".to_owned(), toml::Value::String(root));
        }
        if let Ok(owner) = env.var(&format!("{prefix}__OWNERSHIP__OWNER")) {
            let ownership = table
                .entry("ownership")
                .or_insert_with(|| toml::Value::Table(toml::Table::new()));
            if let toml::Value::Table(ownership) = ownership {
                ownership.insert("owner".to_owned(), toml::Value::String(owner));
            }
        }
        Self::from_table(section, table)
    }

    /// Reads a configuration from the TOML table of `[section]`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] for an unknown key or a value that is not valid.
    pub fn from_table(section: &str, mut table: toml::Table) -> Result<Self, ConfigError> {
        let bad = |key: &str, err: &dyn std::fmt::Display| {
            ConfigError(format!("[{section}] {key}: {err}"))
        };
        let engine = match table.remove("engine") {
            None => instance_defaults(),
            Some(toml::Value::Table(mut engine)) => {
                if engine.contains_key("path") {
                    return Err(ConfigError(format!(
                        "{section}.engine.path must not be set: the fleet sets the path"
                    )));
                }
                let max = i64::try_from(DEFAULT_MAX_CONNECTIONS).unwrap_or(i64::MAX);
                for (key, value) in [
                    ("threads", i64::from(DEFAULT_THREADS).into()),
                    ("memory_limit", DEFAULT_MEMORY_LIMIT.into()),
                    ("max_connections", max.into()),
                ] {
                    engine.entry(key).or_insert(value);
                }
                toml::Value::Table(engine)
                    .try_into()
                    .map_err(|err| bad("engine", &err))?
            }
            Some(_) => return Err(ConfigError(format!("{section}.engine must be a table"))),
        };
        let generations = match table.remove("ship_mode") {
            None => false,
            Some(toml::Value::String(mode)) if mode == "rebuild" => false,
            Some(toml::Value::String(mode)) if mode == "generations" => true,
            Some(_) => return Err(bad("ship_mode", &"must be \"rebuild\" or \"generations\"")),
        };
        let ship_every = match table.remove("ship_every_secs") {
            None => generations.then_some(DEFAULT_SHIP_EVERY),
            Some(_) if !generations => {
                return Err(bad("ship_every_secs", &"needs ship_mode = \"generations\""));
            }
            Some(value) => Some(Duration::from_secs(
                value
                    .as_integer()
                    .and_then(|v| u64::try_from(v).ok())
                    .ok_or_else(|| bad("ship_every_secs", &"must be a whole number of seconds"))?,
            )),
        };
        let rebuild_timeout = match table.remove("rebuild_timeout_secs") {
            None => DEFAULT_REBUILD_TIMEOUT,
            Some(value) => Duration::from_secs(
                value
                    .as_integer()
                    .and_then(|v| u64::try_from(v).ok())
                    .ok_or_else(|| {
                        bad("rebuild_timeout_secs", &"must be a whole number of seconds")
                    })?,
            ),
        };
        let resident_bytes = match table.remove("resident_bytes") {
            None => None,
            Some(value) => Some(
                value
                    .as_integer()
                    .and_then(|v| u64::try_from(v).ok())
                    .ok_or_else(|| bad("resident_bytes", &"must be a whole number"))?,
            ),
        };
        let replica = match table.remove("replica") {
            None => None,
            Some(toml::Value::Table(mut replica)) => {
                replica
                    .entry("enabled")
                    .or_insert(toml::Value::Boolean(true));
                Some(
                    toml::Value::Table(replica)
                        .try_into::<ReplicationConfig>()
                        .map_err(|err| bad("replica", &err))?,
                )
            }
            Some(_) => return Err(bad("replica", &"must be a table")),
        };
        let fleet: DatabaseFleetConfig = toml::Value::Table(table)
            .try_into()
            .map_err(|err| bad("fleet", &err))?;
        let config = Self {
            fleet: with_duckdb_path(fleet),
            engine,
            ship_every,
            resident_bytes,
            rebuild_timeout,
            replica,
        };
        config.validate_section(section)?;
        Ok(config)
    }

    /// Checks each value.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] that names the first key that is not valid.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_section(DEFAULT_FLEET_SECTION)
    }

    fn validate_section(&self, section: &str) -> Result<(), ConfigError> {
        let fail = |key: &str, rule: &str| Err(ConfigError(format!("{section}.{key} {rule}")));
        if self.fleet.root.trim().is_empty() {
            return fail("root", "must be a directory");
        }
        if self.resident_bytes == Some(0) {
            return fail("resident_bytes", "must be 1 or more");
        }
        if self
            .ship_every
            .is_some_and(|every| every.is_zero() || every > MAX_INTERVAL)
        {
            return fail("ship_every_secs", "must be 1 to 86400");
        }
        if let Some(replica) = &self.replica {
            if self.ship_every.is_none() {
                return fail("replica", "needs ship_mode = \"generations\"");
            }
            if let Some(error) = replica.validation_errors().first() {
                return fail("replica", &format!("is not valid: {error}"));
            }
        }
        if self.rebuild_timeout.is_zero() || self.rebuild_timeout > MAX_INTERVAL {
            return fail("rebuild_timeout_secs", "must be 1 to 86400");
        }
        let sized = self
            .engine
            .memory_limit
            .as_deref()
            .and_then(crate::memory::parse)
            .is_some_and(|bytes| bytes > 0);
        if self.resident_bytes.is_none() && !sized {
            return fail(
                "resident_bytes",
                "must be set when engine.memory_limit is not a size above 0, for example \"256MiB\"",
            );
        }
        if self.engine.access_mode == AccessMode::ReadOnly {
            return fail(
                "engine.access_mode",
                "must not be `read_only`: the fleet writes a stamp",
            );
        }
        let mut engine = self.engine.clone();
        "fleet.duckdb".clone_into(&mut engine.path);
        engine.validate_section(&format!("{section}.engine"))
    }

    /// Makes the engine of this configuration.
    #[must_use]
    pub fn engine(&self) -> DuckDbEngine {
        let mut engine =
            DuckDbEngine::new(self.engine.clone()).rebuild_timeout(self.rebuild_timeout);
        if let Some(every) = self.ship_every {
            engine = engine.ship_every(every);
        }
        if let Some(bytes) = self.resident_bytes {
            engine = engine.resident_bytes(bytes);
        }
        engine
    }
}

/// Sets the DuckDB file name in a fleet configuration with no `path`.
fn with_duckdb_path(mut fleet: DatabaseFleetConfig) -> DatabaseFleetConfig {
    if fleet.path.is_none() {
        let path = match fleet.mode {
            FleetMode::Tenant => "{bucket}/{tenant}.duckdb",
            FleetMode::Slot => "{bucket}/slot-{slot}.duckdb",
        };
        fleet.path = Some(path.to_owned());
    }
    fleet
}

fn env_prefix(section: &str) -> String {
    let name: String = section
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect();
    format!("AUTUMN_{name}")
}

enum FleetSource {
    Section(String),
    Explicit(Box<DuckDbFleetConfig>),
}

/// The running parts of a fleet: the idle sweeper, the ownership loop and the replication loop.
struct FleetRuntime {
    fleet: DatabaseFleet<DuckDbEngine>,
    stop: CancellationToken,
    maintenance: tokio::task::JoinHandle<()>,
    ownership: Option<OwnershipTask>,
    replication: Option<ReplicationTask>,
}

/// The replication loop of a fleet.
struct ReplicationTask {
    replication: Arc<FleetReplication>,
}

impl Drop for ReplicationTask {
    /// Stops the loop thread when a start fails. `stop` can run more than once.
    fn drop(&mut self) {
        self.replication.stop();
    }
}

/// What a fleet does about its replica.
#[derive(Debug)]
enum ReplicaPlan {
    /// Install replication with this configuration.
    Install(Box<ReplicationConfig>),
    /// The fleet has ownership and ships generations, but has no replica.
    /// A takeover then starts empty.
    WarnUnreplicated,
    /// Nothing ships.
    None,
}

/// It chooses the replica. The fleet table decides when it exists, also with `enabled = false`.
/// With no table, an enabled `[replication]` section of the app is the replica.
///
/// Only the generations mode ships. In rebuild mode, the hooks make a new file.
fn replica_plan(config: &DuckDbFleetConfig, app: Option<&ReplicationConfig>) -> ReplicaPlan {
    if config.ship_every.is_none() {
        return ReplicaPlan::None;
    }
    let replica = config.replica.as_ref().map_or(app, Some);
    let replica = replica.filter(|replica| replica.enabled);
    match replica {
        Some(replica) => ReplicaPlan::Install(Box::new(replica.clone())),
        None if config.fleet.ownership.is_some() => ReplicaPlan::WarnUnreplicated,
        None => ReplicaPlan::None,
    }
}

/// The time that the shutdown waits after the final flush budget.
const SHUTDOWN_SLACK: Duration = Duration::from_secs(5);

/// The health turns down at this multiple of the RPO. Core uses the same value.
const LAG_ALERT_MULTIPLIER: u32 = 3;

/// Installs replication on `fleet` and starts its loop. Call it before the first open.
async fn install_replica(
    state: &AppState,
    config: &DuckDbFleetConfig,
    fleet: &DatabaseFleet<DuckDbEngine>,
    replica: ReplicationConfig,
) -> Result<ReplicationTask, String> {
    let for_build = replica.clone();
    let destination = tokio::task::spawn_blocking(move || build_destination(&for_build, None))
        .await
        .map_err(|err| err.to_string())?
        .map_err(|err| err.to_string())?;
    // A DuckDB fleet has its own prefix. So a SQLite fleet can share the destination.
    let root = format!(
        "{}/duckdb",
        root_prefix(replica.prefix.as_deref(), state.profile())
    );
    autumn_web::replication::destination::validate_key(&root)
        .map_err(|err| format!("replica prefix: {err}"))?;
    let settings = ReplicationSettings {
        database_path: PathBuf::from(&config.fleet.root),
        root,
        sync_interval: replica.sync_interval(),
        snapshot_interval: Duration::from_secs(replica.snapshot_interval_secs.max(1)),
        max_wal_bytes: replica.max_wal_bytes,
        retention: Duration::from_secs(replica.retention_hours.max(1).saturating_mul(3600)),
        verify_interval: replica.verify_interval(),
    };
    // Ownership fences the old owner. Without it, a restore can split a database.
    let restore_missing = config.fleet.restore_missing || config.fleet.ownership.is_some();
    let clock = DbState::clock(state);
    let mut replication = FleetReplication::new(
        destination,
        settings,
        replica.rpo().saturating_mul(LAG_ALERT_MULTIPLIER),
        restore_missing,
        Arc::clone(&clock),
    )
    .with_final_flush(Duration::from_secs(
        state.config_arc().server.shutdown_timeout_secs,
    ))
    .with_retention_after_delete(config.fleet.replica_retention_after_delete)
    .with_ship_workers(config.fleet.replication_workers)
    .with_restore_check(
        replica.verify_interval(),
        if state.capabilities().restore_check {
            config.fleet.restore_check_sample
        } else {
            0
        },
    );
    if config.fleet.restore_missing && config.fleet.ownership.is_none() {
        tracing::warn!(
            "restore_missing is on with no ownership: nothing fences the old owner, so two hosts can write one database"
        );
    }
    if let Some(control) = state.pool() {
        replication =
            replication.with_tombstones(Arc::new(FleetTombstones::new(control.clone(), clock)));
    } else {
        tracing::warn!(
            "the DuckDB fleet has no control database: a failed purge of a deleted replica is not retried"
        );
    }
    let replication = Arc::new(replication);
    fleet
        .install_replication(Arc::clone(&replication))
        .map_err(|_| "the fleet already replicates".to_owned())?;
    if let Err(err) = state.health_indicator_registry().register(
        FLEET_REPLICATION_INDICATOR,
        autumn_web::actuator::IndicatorGroup::HealthOnly,
        replication.indicator(),
    ) {
        tracing::warn!("{err}");
    }
    let task = ReplicationTask { replication };
    // The loop thread ends when `stop` runs. Nothing joins it: a stuck upload must not hold the shutdown.
    drop(
        task.replication
            .spawn_loop()
            .map_err(|err| format!("could not start the replication thread: {err}"))?,
    );
    tracing::info!(restore_missing, "the DuckDB fleet replicates");
    Ok(task)
}

/// The ownership loop of a fleet, or the fence task of a sidecar.
struct OwnershipTask {
    stop: CancellationToken,
    handle: tokio::task::JoinHandle<()>,
    /// `true` if the fleet claimed its slots. A sidecar does not release the slots of its primary.
    release: bool,
}

impl FleetRuntime {
    async fn shutdown(self) {
        self.stop.cancel();
        // The sweeper closes each file and ships its last generation. Bound the wait by the flush budget.
        let wait = self.replication.as_ref().map_or(Duration::MAX, |task| {
            task.replication
                .final_flush()
                .saturating_add(SHUTDOWN_SLACK)
        });
        let _ = tokio::time::timeout(wait, self.maintenance).await;
        if let Some(task) = self.ownership {
            task.stop.cancel();
            let _ = task.handle.await;
            if task.release && self.fleet.release_ownership().await {
                tracing::info!("the DuckDB fleet released its slot ranges");
            }
        }
        if let Some(task) = self.replication {
            task.replication.stop();
        }
    }
}

/// Makes a fleet of DuckDB databases and puts it in the app state.
///
/// ```rust,no_run
/// use autumn_plugin_duckdb::fleet::{DuckDbFleetPlugin, FleetDuckDb};
///
/// #[autumn_web::get("/count")]
/// async fn count(db: FleetDuckDb) -> autumn_web::AutumnResult<String> {
///     let rows = db.query("SELECT 1").fetch().await.map_err(|e| e.into_autumn())?;
///     Ok(rows.len().to_string())
/// }
///
/// # async fn run() {
/// autumn_web::app()
///     .plugin(DuckDbFleetPlugin::new())
///     .routes(autumn_web::routes![count])
///     .run()
///     .await;
/// # }
/// ```
#[must_use]
pub struct DuckDbFleetPlugin {
    source: FleetSource,
    setups: Vec<Setup>,
    rebuilds: Vec<RebuildHook>,
    follow: Option<Follow>,
}

impl Default for DuckDbFleetPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl DuckDbFleetPlugin {
    /// Makes a plugin that reads `[duckdb_fleet]`.
    pub fn new() -> Self {
        Self {
            source: FleetSource::Section(DEFAULT_FLEET_SECTION.to_owned()),
            setups: Vec::new(),
            rebuilds: Vec::new(),
            follow: None,
        }
    }

    /// Makes the fleet a sidecar of the fleet of engine `E`, for example `SqliteEngine`.
    ///
    /// The DuckDB files follow the keys and the slot ownership of that fleet. See [`attach_sidecar`].
    pub fn sidecar_of<E: FleetEngine>(mut self) -> Self {
        self.follow = Some(follow::<E>());
        self
    }

    /// Adds an async hook that fills a new database from the tenant source.
    ///
    /// See [`DuckDbEngine::on_rebuild`].
    pub fn on_rebuild<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(FleetDbKey, DuckDb) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), DuckDbError>> + Send + 'static,
    {
        self.rebuilds.push(rebuild_hook(hook));
        self
    }

    /// Reads `[section]` instead of `[duckdb_fleet]`.
    pub fn config_section(mut self, section: impl Into<String>) -> Self {
        self.source = FleetSource::Section(section.into());
        self
    }

    /// Uses `config` and reads no files or variables.
    ///
    /// With no `fleet.path`, the path is `{bucket}/{tenant}.duckdb`. Slot mode uses `{bucket}/slot-{slot}.duckdb`.
    pub fn config(mut self, config: DuckDbFleetConfig) -> Self {
        self.source = FleetSource::Explicit(Box::new(config));
        self
    }

    /// Adds Rust code that runs on each database at open, for example to create tables.
    ///
    /// Setup hooks run in order, before the plugin disables external access and locks the configuration.
    pub fn setup(
        mut self,
        hook: impl Fn(&Connection) -> duckdb::Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.setups.push(Arc::new(hook));
        self
    }

    fn resolve(source: &FleetSource) -> Result<DuckDbFleetConfig, ConfigError> {
        match source {
            FleetSource::Section(section) => DuckDbFleetConfig::resolve(section),
            FleetSource::Explicit(config) => {
                config.validate()?;
                let mut config = (**config).clone();
                config.fleet = with_duckdb_path(config.fleet);
                Ok(config)
            }
        }
    }
}

impl std::fmt::Debug for DuckDbFleetPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let source = match &self.source {
            FleetSource::Section(section) => section.as_str(),
            FleetSource::Explicit(_) => "(explicit)",
        };
        f.debug_struct("DuckDbFleetPlugin")
            .field("config", &source)
            .field("setups", &self.setups.len())
            .field("rebuilds", &self.rebuilds.len())
            .field("sidecar", &self.follow.is_some())
            .finish()
    }
}

/// Starts the fleet: ownership first, then the idle sweeper.
async fn start(
    state: &AppState,
    config: &DuckDbFleetConfig,
    engine: DuckDbEngine,
    follow: Option<&Follow>,
) -> Result<FleetRuntime, String> {
    let mut settings = config.fleet.clone();
    if follow.is_some() {
        if settings.ownership.is_some() {
            return Err(
                "a sidecar uses the ownership of its primary fleet: remove the ownership section"
                    .to_owned(),
            );
        }
        // A sidecar always makes a missing file. The rebuild hooks fill it.
        settings.create_on_demand = Some(true);
    }
    let fleet = DatabaseFleet::with_engine(&settings, engine).map_err(|e| e.to_string())?;
    // A sidecar follows its primary. The primary ships.
    let plan = if follow.is_some() {
        ReplicaPlan::None
    } else {
        replica_plan(config, state.config_arc().replication.as_deref())
    };
    let replication = match plan {
        ReplicaPlan::Install(replica) => {
            Some(install_replica(state, config, &fleet, *replica).await?)
        }
        ReplicaPlan::WarnUnreplicated => {
            tracing::warn!(
                "the DuckDB fleet has ownership but no replica: a takeover opens empty files; \
                 set [duckdb_fleet.replica] or [replication]"
            );
            None
        }
        ReplicaPlan::None => None,
    };
    let ownership = match (follow, &config.fleet.ownership) {
        (Some(follow), _) => {
            follow(state, &fleet)?;
            let stop = CancellationToken::new();
            spawn_sidecar_fence(fleet.clone(), stop.clone()).map(|handle| OwnershipTask {
                stop,
                handle,
                release: false,
            })
        }
        (None, None) => None,
        (None, Some(settings)) => {
            let store = autumn_web::fleet::ownership_store(state)
                .ok_or("fleet ownership needs a control database or a fleet_ownership_store")?;
            store.ensure_schema().await.map_err(|e| e.to_string())?;
            let ranges = settings
                .ranges()?
                .into_iter()
                .map(|(start, end)| SlotRange::new(start, end))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            let owner = OwnerId::new(settings.owner.as_str()).map_err(|e| e.to_string())?;
            let ownership = Arc::new(
                FleetOwnership::new(
                    store,
                    owner,
                    ranges,
                    Duration::from_secs(settings.lease_secs),
                )
                .map_err(|e| e.to_string())?,
            );
            fleet
                .start_ownership(Arc::clone(&ownership))
                .await
                .map_err(|e| e.to_string())?;
            if let Err(err) = state.health_indicator_registry().register(
                OWNERSHIP_INDICATOR,
                autumn_web::actuator::IndicatorGroup::HealthOnly,
                ownership.indicator(),
            ) {
                tracing::warn!("{err}");
            }
            let stop = CancellationToken::new();
            let handle = fleet.spawn_ownership(stop.clone());
            Some(OwnershipTask {
                stop,
                handle,
                release: true,
            })
        }
    };
    let stop = CancellationToken::new();
    let maintenance = fleet.spawn_maintenance(stop.clone());
    state.insert_extension(fleet.clone());
    Ok(FleetRuntime {
        fleet,
        stop,
        maintenance,
        ownership,
        replication,
    })
}

impl Plugin for DuckDbFleetPlugin {
    fn name(&self) -> Cow<'static, str> {
        Cow::Borrowed(FLEET_PLUGIN_NAME)
    }

    fn build(self, app: AppBuilder) -> AppBuilder {
        let Self {
            source,
            setups,
            rebuilds,
            follow,
        } = self;
        let follow = Arc::new(follow);
        let resolved = Arc::new(Self::resolve(&source));
        let runtime: Arc<Mutex<Option<FleetRuntime>>> = Arc::default();
        let on_start = Arc::clone(&runtime);
        app.on_startup(move |state| {
            let resolved = Arc::clone(&resolved);
            let runtime = Arc::clone(&on_start);
            let setups = setups.clone();
            let rebuilds = rebuilds.clone();
            let follow = Arc::clone(&follow);
            async move {
                let fail = |err: &dyn std::fmt::Display| {
                    AutumnError::internal_server_error_msg(format!("{FLEET_PLUGIN_NAME}: {err}"))
                };
                let config = resolved.as_ref().clone().map_err(|err| fail(&err))?;
                let mut engine = config.engine();
                engine.setups = setups;
                engine.rebuilds = rebuilds;
                let started = start(&state, &config, engine, follow.as_ref().as_ref())
                    .await
                    .map_err(|err| fail(&err))?;
                *runtime.lock().unwrap_or_else(PoisonError::into_inner) = Some(started);
                tracing::info!("the DuckDB fleet is ready");
                Ok(())
            }
        })
        .on_shutdown(move || {
            let runtime = runtime
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            async move {
                if let Some(runtime) = runtime {
                    runtime.shutdown().await;
                }
            }
        })
    }
}

#[cfg(test)]
mod tests;
