//! The connection pool and the open steps.
//!
//! # Contract
//!
//! [`open`] opens the database in these steps:
//!
//! 1. Open with the access mode, the threads, the memory limit, the extension flags and `settings`.
//! 2. Set `allowed_directories`.
//! 3. Run the setup hooks, in order. They have full file access.
//! 4. Disable external access, unless `enable_external_access` is `true`.
//! 5. Lock the configuration, unless `lock_configuration` is `false`.
//!
//! [`Pool`] gives each call one new connection:
//!
//! - A permit limits the connections in use to `max_connections`. [`Pool::acquire`] waits for a permit.
//! - [`Permit::connect`] makes a new connection from the root connection. The lease keeps the permit.
//! - A lease keeps the pool, so a value that the pool keeps lives until the last call ends.
//! - A dropped lease closes its connection. DuckDB rolls back an open transaction.
//!   So no session state, for example `USE` or a temp table, reaches the next call.
//! - After [`Pool::close`], `acquire` fails.
//! - The ping and the checkpoint use the root connection. They do not wait for a permit.
//!
//! Each function here that calls DuckDB blocks. Call it on a blocking thread. `acquire` does not call DuckDB.

use std::sync::{Arc, Mutex, PoisonError};

use duckdb::Connection;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::{AccessMode, DuckDbConfig};
use crate::error::DuckDbError;

/// Rust code that runs on the database at startup.
///
/// It runs before the plugin disables external access and locks the configuration.
pub(crate) type Setup = Arc<dyn Fn(&Connection) -> duckdb::Result<()> + Send + Sync>;

/// Opens the database. See the module contract.
pub(crate) fn open(config: &DuckDbConfig, setups: &[Setup]) -> Result<Connection, DuckDbError> {
    let conn = Connection::open_with_flags(&config.path, flags(config)?)?;
    if !config.allowed_directories.is_empty() {
        let list = config
            .allowed_directories
            .iter()
            .map(|dir| quote(dir))
            .collect::<Vec<_>>()
            .join(", ");
        conn.execute_batch(&format!("SET allowed_directories = [{list}]"))?;
    }
    for setup in setups {
        setup(&conn)?;
    }
    if !config.enable_external_access {
        conn.execute_batch("SET enable_external_access = false")?;
    }
    if config.lock_configuration {
        conn.execute_batch("SET lock_configuration = true")?;
    }
    Ok(conn)
}

/// Builds the DuckDB open flags.
fn flags(config: &DuckDbConfig) -> duckdb::Result<duckdb::Config> {
    let mode = match config.access_mode {
        AccessMode::Automatic => duckdb::AccessMode::Automatic,
        AccessMode::ReadOnly => duckdb::AccessMode::ReadOnly,
        AccessMode::ReadWrite => duckdb::AccessMode::ReadWrite,
    };
    let mut flags = duckdb::Config::default();
    for (key, value) in &config.settings {
        flags = flags.with(key, value)?;
    }
    flags = flags
        .access_mode(mode)?
        .with(
            "autoinstall_known_extensions",
            bool_text(config.autoinstall_extensions),
        )?
        .with(
            "autoload_known_extensions",
            bool_text(config.autoload_extensions),
        )?;
    if let Some(threads) = config.threads {
        flags = flags.threads(i64::from(threads))?;
    }
    if let Some(limit) = &config.memory_limit {
        flags = flags.max_memory(limit)?;
    }
    Ok(flags)
}

const fn bool_text(value: bool) -> &'static str {
    if value { "true" } else { "false" }
}

/// Returns `text` as a SQL string literal.
fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The connection pool.
pub(crate) struct Pool {
    root: Mutex<Option<Connection>>,
    permits: Arc<Semaphore>,
    size: usize,
    /// A value that lives as long as the pool, for example the files that views read.
    _keep: Option<Keep>,
}

/// A value that a pool keeps alive.
pub(crate) type Keep = Arc<dyn std::any::Any + Send + Sync>;

/// A right to open one connection.
pub(crate) struct Permit {
    pool: Arc<Pool>,
    permit: OwnedSemaphorePermit,
}

/// One connection and its permit.
pub(crate) struct Lease {
    conn: Connection,
    _permit: OwnedSemaphorePermit,
    _pool: Arc<Pool>,
}

impl Pool {
    /// Makes a pool of `size` connections from `root`.
    /// It keeps `keep` until the pool and its last lease drop.
    pub(crate) fn new(root: Connection, size: usize, keep: Option<Keep>) -> Arc<Self> {
        Arc::new(Self {
            root: Mutex::new(Some(root)),
            permits: Arc::new(Semaphore::new(size)),
            size,
            _keep: keep,
        })
    }

    /// Waits for a permit.
    pub(crate) async fn acquire(self: &Arc<Self>) -> Result<Permit, DuckDbError> {
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| DuckDbError::ShuttingDown)?;
        Ok(Permit {
            pool: Arc::clone(self),
            permit,
        })
    }

    /// Returns `true` if no permit is out.
    pub(crate) fn is_quiet(&self) -> bool {
        self.permits.available_permits() == self.size
    }

    /// Refuses new permits.
    pub(crate) fn close(&self) {
        self.permits.close();
    }

    #[cfg(feature = "fleet")]
    /// Waits for every permit. No call runs while the permit lives.
    pub(crate) async fn acquire_all(self: &Arc<Self>) -> Result<OwnedSemaphorePermit, DuckDbError> {
        let count = u32::try_from(self.size).map_err(|_| DuckDbError::ShuttingDown)?;
        Arc::clone(&self.permits)
            .acquire_many_owned(count)
            .await
            .map_err(|_| DuckDbError::ShuttingDown)
    }

    /// Runs `SELECT 1` on the root connection.
    pub(crate) fn ping(&self) -> Result<(), DuckDbError> {
        self.with_root(|root| root.execute_batch("SELECT 1"))
    }

    /// Runs `CHECKPOINT` on the root connection.
    pub(crate) fn checkpoint(&self) -> Result<(), DuckDbError> {
        self.with_root(|root| root.execute_batch("CHECKPOINT"))
    }

    /// Runs `work` on the root connection.
    pub(crate) fn with_root<T>(
        &self,
        work: impl FnOnce(&Connection) -> duckdb::Result<T>,
    ) -> Result<T, DuckDbError> {
        self.root
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map_or(Err(DuckDbError::ShuttingDown), |root| {
                work(root).map_err(DuckDbError::from)
            })
    }

    #[cfg(feature = "fleet")]
    /// Closes the root connection.
    ///
    /// DuckDB closes the database when the last open connection closes.
    pub(crate) fn drop_root(&self) {
        let root = self
            .root
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(root);
    }
}

impl Permit {
    /// Makes a new connection.
    pub(crate) fn connect(self) -> Result<Lease, DuckDbError> {
        let conn = self.pool.with_root(Connection::try_clone)?;
        Ok(Lease {
            conn,
            _permit: self.permit,
            _pool: self.pool,
        })
    }
}

impl Lease {
    /// The connection.
    pub(crate) const fn connection(&self) -> &Connection {
        &self.conn
    }
}

#[cfg(test)]
mod tests;
