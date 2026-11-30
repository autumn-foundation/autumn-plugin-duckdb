//! A Parquet fleet lake on the Autumn `LakeSink` seam (feature `lake`).
//!
//! ```text
//! open    ─► list <prefix>/manifests/: the catalog of the last load
//! has     ─► a manifest holds this generation: keep the member
//! add     ─► read the restored SQLite file, write one Parquet file per table, then the manifest
//! finish  ─► delete each key that no current manifest names, then open DuckDB over the files
//! query   ─► one query with the deadline, the interrupt, the limits and `memory_limit`
//! ```
//!
//! # Contract
//!
//! [`ParquetLakeSink`] implements [`LakeSink`]. Core runs the inclusion rule. A tombstoned or purged
//! tenant never reaches the sink, so `finish` deletes its files.
//!
//! - Keys and types follow `crate::catalog`. The sink writes only under its own prefix.
//!   No DuckLake and no catalog database: the manifests are the catalog.
//! - `has` is `true` when a manifest holds the same [`LakeGeneration`]. So a load exports only changed members.
//! - `add` reads each app table of the restored file: not `sqlite_*`, `_autumn_*` or `__diesel*`.
//!   It writes one Parquet file per table, then the manifest. On failure, it deletes the files that it wrote
//!   and returns [`LakeError::Ingest`] or [`LakeError::ReservedColumn`].
//! - Each row has `_autumn_tenant`. A tenant member gives its id. A slot member gives the text of the
//!   `tenant_id` column of the row, or `NULL` when the table has no such column. So the sink takes slots.
//! - `finish` deletes each manifest and data key that no current manifest names. A failed list or delete
//!   fails the load. Use one loader for each prefix.
//! - `finish` downloads the files into a private scratch directory, or reads them in place with
//!   [`ParquetLakeSink::read_in_place`]. Then it opens an in-memory DuckDB with one view per table.
//!   `allowed_directories` names that directory only. External access stays off by default.
//! - [`ParquetLake::query`] runs one query through [`DuckDb`]: the deadline, the interrupt, the row limit,
//!   the byte limit and `memory_limit` apply. The SQL becomes a subquery, so it cannot write files.
//! - A `LakeError` holds the DuckDB error class, never the DuckDB message.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use autumn_web::db::fleet_lake::{LakeError, LakeGeneration, LakeMember, LakeSink};
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::replication::destination::ReplicaDestination;

use crate::client::{DuckDb, DuckDbQuery};
use crate::config::DuckDbConfig;

/// Builds a [`ParquetLake`] from the members that core includes. See the module contract.
pub struct ParquetLakeSink {
    destination: Arc<dyn ReplicaDestination>,
    prefix: String,
    config: DuckDbConfig,
    scratch: Option<PathBuf>,
    in_place: Option<PathBuf>,
}

impl std::fmt::Debug for ParquetLakeSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetLakeSink")
            .field("destination", &self.destination.describe())
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl ParquetLakeSink {
    /// Reads the catalog under `prefix` in `destination`.
    ///
    /// Do not use a prefix under `<base>/fleet/`. Core lists it.
    ///
    /// # Errors
    ///
    /// [`LakeError::Destination`] for a bad prefix, or when the destination cannot be listed.
    pub async fn open(
        destination: Arc<dyn ReplicaDestination>,
        prefix: impl Into<String>,
    ) -> Result<Self, LakeError> {
        Ok(Self {
            destination,
            prefix: prefix.into(),
            config: DuckDbConfig::default(),
            scratch: None,
            in_place: None,
        })
    }

    /// Sets the DuckDB configuration of the export and the queries.
    ///
    /// The sink uses an in-memory database. It sets `path` and `allowed_directories`.
    ///
    /// # Errors
    ///
    /// [`LakeError::Query`] when the configuration is not valid.
    pub fn with_config(mut self, config: DuckDbConfig) -> Result<Self, LakeError> {
        self.config = config;
        Ok(self)
    }

    /// Makes the scratch directories under `parent`, which must exist. The default is the system
    /// temporary directory.
    #[must_use]
    pub fn with_scratch_dir(mut self, parent: impl Into<PathBuf>) -> Self {
        self.scratch = Some(parent.into());
        self
    }

    /// Reads the Parquet files in place. Each destination key is a file under `root`,
    /// as in a `FileDestination` at `root`. The sink then downloads nothing.
    ///
    /// A later load deletes the files of changed members. An older lake then fails its queries.
    #[must_use]
    pub fn read_in_place(mut self, root: impl Into<PathBuf>) -> Self {
        self.in_place = Some(root.into());
        self
    }
}

impl LakeSink for ParquetLakeSink {
    type Lake = ParquetLake;

    /// Each row has `_autumn_tenant`, so the sink takes slot databases.
    const TAKES_SLOTS: bool = true;

    fn add(&mut self, member: LakeMember<'_>) -> Result<(), LakeError> {
        Err(LakeError::Ingest {
            tenant: member.key.name(),
            detail: "not ready".to_owned(),
        })
    }

    fn has(&self, key: &FleetDbKey, generation: &LakeGeneration) -> bool {
        let _ = (key, generation);
        false
    }

    fn keep(&mut self, key: &FleetDbKey, generation: &LakeGeneration) -> Result<(), LakeError> {
        let _ = (key, generation);
        Ok(())
    }

    fn finish(self) -> Result<ParquetLake, LakeError> {
        Err(LakeError::Query("not ready".to_owned()))
    }
}

/// A loaded Parquet lake. Clones share the DuckDB database and the files.
#[derive(Clone)]
pub struct ParquetLake {
    db: DuckDb,
    tables: Vec<String>,
    dir: PathBuf,
}

impl std::fmt::Debug for ParquetLake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetLake")
            .field("tables", &self.tables)
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

impl ParquetLake {
    /// Makes a query over the lake. Bind values with [`DuckDbQuery::bind`].
    ///
    /// Send one `SELECT`, `WITH`, `VALUES` or `FROM` query. Each table is a view with the column
    /// `_autumn_tenant` first.
    pub fn query(&self, sql: impl AsRef<str>) -> DuckDbQuery {
        self.db.query(sql.as_ref())
    }

    /// The table names, sorted.
    #[must_use]
    pub fn tables(&self) -> &[String] {
        &self.tables
    }

    /// The directory that DuckDB reads.
    #[must_use]
    pub fn directory(&self) -> &Path {
        &self.dir
    }

    /// Refuses new queries and interrupts open queries.
    pub async fn shutdown(&self) {
        self.db.shutdown().await;
    }
}

#[cfg(test)]
mod tests;
