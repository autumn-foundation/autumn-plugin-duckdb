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
//! - `open` reads each key under `<prefix>/manifests/`. A newer version stops `open`. It skips a manifest
//!   that does not parse, has an older version, or names a key that is not the key of its member and state.
//! - `has` is `true` when a manifest holds the same [`LakeGeneration`] and each of its data keys exists.
//!   So a load exports only changed members, and a lost file is exported again.
//! - `add` reads each app table of the restored file: not `sqlite_*`, `_autumn_*` or `__diesel*`, and no view.
//!   It writes one Parquet file per table, then the manifest. On failure, it deletes each key that it wrote.
//!   A member failure gives [`LakeError::Ingest`] or [`LakeError::ReservedColumn`]: core can skip it.
//!   A destination failure gives [`LakeError::Destination`]: it fails the load.
//! - Each row has `_autumn_tenant`. A tenant member gives its id. A slot member gives the text of the
//!   `tenant_id` column of the row, or `NULL` when the table has no such column. So the sink takes slots.
//! - Core applies the tombstone rule to each member. A tombstoned tenant in a slot database stays in the lake.
//! - `finish` deletes each key under `<prefix>/manifests/` and `<prefix>/data/` that no current manifest names.
//!   A failed list or delete fails the load. Use one loader for each prefix, and one prefix for `as_of` loads.
//! - `finish` downloads the files into a scratch directory (mode `0700` on unix), or reads them in place with
//!   [`ParquetLakeSink::read_in_place`]. Then it opens an in-memory DuckDB with one view per table and the
//!   table `_autumn_lake_tenants`. `allowed_directories` names that directory only.
//! - The sink turns off external access and locks the configuration. Nulls sort first on `ASC`, as in SQLite,
//!   unless `settings` sets `default_null_order` or `null_order`.
//! - [`ParquetLakeSink::outside_root`] checks the scratch directories. It does not check a `read_in_place` root.
//! - [`ParquetLake::query`] runs one query through [`DuckDb`]: the deadline, the interrupt, the row limit,
//!   the byte limit and `memory_limit` apply. The SQL becomes a subquery, so it cannot write files.
//! - The export has no deadline. It runs on the blocking thread of the core load.
//! - A `LakeError` holds the DuckDB error class, never the DuckDB message.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use autumn_web::db::fleet_lake::{LakeError, LakeGeneration, LakeMember, LakeSink};
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::reexports::diesel::{self, Connection as _, RunQueryDsl as _};
use autumn_web::replication::destination::ReplicaDestination;
use diesel::sqlite::{Sqlite, SqliteConnection, SqliteType};
use duckdb::Connection;

use crate::catalog::{
    self, ColumnFile, MANIFEST_VERSION, Manifest, TENANT_COLUMN, TableFile, has_glob, quote_ident,
    quote_text,
};
use crate::client::{DuckDb, DuckDbQuery};
use crate::config::{AccessMode, DuckDbConfig, IN_MEMORY};
use crate::error::DuckDbError;
use crate::pool::{self, Keep, Setup};

/// The DuckDB table that holds the rows of one source table before the export.
const STAGE: &str = "_autumn_stage";

/// The column that names the tenant of a row in a slot database.
const SLOT_TENANT_COLUMN: &str = "tenant_id";

/// The DuckDB table with one row for each member of the lake. Core uses the same name.
pub const MEMBERS_TABLE: &str = autumn_web::db::fleet_lake::MANIFEST_TABLE;

/// The null order of the lake queries: the order of SQLite.
const NULL_ORDER: &str = "nulls_first_on_asc_last_on_desc";

/// Builds a [`ParquetLake`] from the members that core includes. See the module contract.
///
/// ```rust,no_run
/// # async fn run(
/// #     lake: autumn_web::db::fleet_lake::FleetLake,
/// #     destination: std::sync::Arc<dyn autumn_web::replication::ReplicaDestination>,
/// # ) -> Result<(), Box<dyn std::error::Error>> {
/// use autumn_plugin_duckdb::lake::ParquetLakeSink;
///
/// let sink = ParquetLakeSink::open(destination, "app/prod/lake/parquet").await?;
/// let load = lake.load(sink).await?;
/// let total: i64 = load
///     .lake
///     .query("SELECT count(*) FROM notes WHERE _autumn_tenant = ?")
///     .bind("acme")
///     .fetch_one_as()
///     .await?;
/// # let _ = total;
/// # Ok(())
/// # }
/// ```
pub struct ParquetLakeSink {
    destination: Arc<dyn ReplicaDestination>,
    prefix: String,
    config: DuckDbConfig,
    scratch: Option<PathBuf>,
    in_place: Option<PathBuf>,
    /// The fleet root. No scratch directory goes under it.
    root: Option<PathBuf>,
    /// The manifests of the last load, by member name.
    held: BTreeMap<String, Vec<(String, Manifest)>>,
    /// The data keys that exist at `open`.
    present: BTreeSet<String>,
    /// The manifest of each member in this load, by member name.
    current: BTreeMap<String, (String, Manifest)>,
    /// The export database. The first `add` opens it.
    writer: Option<Writer>,
}

/// The export database and its private directory.
struct Writer {
    conn: Connection,
    dir: tempfile::TempDir,
}

impl std::fmt::Debug for ParquetLakeSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetLakeSink")
            .field("destination", &self.destination.describe())
            .field("prefix", &self.prefix)
            .field("held", &self.held.len())
            .field("current", &self.current.len())
            .finish_non_exhaustive()
    }
}

impl ParquetLakeSink {
    /// Reads the catalog under `prefix` in `destination`.
    ///
    /// Do not use a prefix under `<base>/fleet/`. Core lists it.
    /// The catalog skips a manifest that does not parse or that names a bad key. `finish` deletes it.
    ///
    /// # Errors
    ///
    /// [`LakeError::Destination`] for a bad prefix, a manifest of a newer version,
    /// or when the destination cannot be read.
    pub async fn open(
        destination: Arc<dyn ReplicaDestination>,
        prefix: impl Into<String>,
    ) -> Result<Self, LakeError> {
        let prefix = catalog::check_prefix(&prefix.into()).map_err(LakeError::Destination)?;
        let (held, present) = {
            let destination = Arc::clone(&destination);
            let prefix = prefix.clone();
            tokio::task::spawn_blocking(move || read_catalog(destination.as_ref(), &prefix))
                .await
                .map_err(|error| LakeError::Task(error.to_string()))??
        };
        Ok(Self {
            destination,
            prefix,
            config: normalize(DuckDbConfig::default()),
            scratch: None,
            in_place: None,
            root: None,
            held,
            present,
            current: BTreeMap::new(),
            writer: None,
        })
    }

    /// Sets the DuckDB configuration of the export and the queries.
    ///
    /// The sink uses an in-memory database. It sets `path`, `access_mode`, `allowed_directories`,
    /// `checkpoint_on_shutdown`, `enable_external_access` and `lock_configuration`.
    ///
    /// # Errors
    ///
    /// [`LakeError::Query`] when the configuration is not valid. Core has no configuration variant.
    pub fn with_config(mut self, config: DuckDbConfig) -> Result<Self, LakeError> {
        let config = normalize(config);
        config
            .validate()
            .map_err(|error| LakeError::Query(error.to_string()))?;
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

    /// Refuses a scratch directory under `root`, the fleet root. A `root` that does not exist
    /// refuses nothing.
    #[must_use]
    pub fn outside_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.root = Some(root.into());
        self
    }

    /// The checked prefix of the lake keys.
    #[must_use]
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// A new private directory under the scratch parent.
    fn scratch_dir(&self, prefix: &str) -> Result<tempfile::TempDir, LakeError> {
        let scratch = |path: &Path, detail: &dyn std::fmt::Display| {
            LakeError::Scratch(format!("{}: {detail}", path.display()))
        };
        let parent = self.scratch.clone().unwrap_or_else(std::env::temp_dir);
        // The glob check reads the path as given: a canonical Windows path starts with `\\?\`.
        check_glob(&parent)?;
        let canonical = parent
            .canonicalize()
            .map_err(|error| scratch(&parent, &error))?;
        if let Some(root) = self
            .root
            .as_deref()
            .and_then(|root| root.canonicalize().ok())
            && canonical.starts_with(&root)
        {
            return Err(LakeError::UnderRoot {
                path: canonical,
                root,
            });
        }
        let mut builder = tempfile::Builder::new();
        builder.prefix(prefix);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        builder
            .tempdir_in(&parent)
            .map_err(|error| scratch(&parent, &error))
    }

    /// The export database. The first call opens it.
    fn writer(&mut self) -> Result<&Writer, LakeError> {
        if self.writer.is_none() {
            let dir = self.scratch_dir("autumn-parquet-export-")?;
            let conn = pool::open(&scoped_config(&self.config, dir.path()), &[])
                .map_err(|error| LakeError::Scratch(error.to_string()))?;
            self.writer = Some(Writer { conn, dir });
        }
        self.writer
            .as_ref()
            .ok_or_else(|| LakeError::Scratch("no export database".to_owned()))
    }

    /// Exports one member. It pushes each key that it writes to `written`.
    fn export(
        &mut self,
        member: &LakeMember<'_>,
        written: &mut Vec<String>,
    ) -> Result<(String, Manifest), LakeError> {
        let name = member.key.name();
        let failed = |detail: String| LakeError::Ingest {
            tenant: name.clone(),
            detail,
        };
        let uri = autumn_web::replication::file_uri(member.file)
            .map(|uri| format!("{uri}?mode=ro&immutable=1"))
            .ok_or_else(|| failed("the restored path is not valid Unicode".to_owned()))?;
        let mut source =
            SqliteConnection::establish(&uri).map_err(|error| failed(error.to_string()))?;
        let tables = app_tables(&mut source).map_err(|error| failed(error.to_string()))?;
        let (destination, prefix) = (Arc::clone(&self.destination), self.prefix.clone());
        let writer = self.writer()?;
        let mut files = Vec::with_capacity(tables.len());
        for (index, table) in tables.iter().enumerate() {
            let columns =
                describe(&mut source, table).map_err(|error| failed(error.to_string()))?;
            if columns
                .iter()
                .any(|column| column.name.eq_ignore_ascii_case(TENANT_COLUMN))
            {
                return Err(LakeError::ReservedColumn {
                    tenant: name.clone(),
                    table: table.clone(),
                });
            }
            let local = writer.dir.path().join(format!("{index}.parquet"));
            let rows = stage(
                &writer.conn,
                &mut source,
                member.key,
                table,
                &columns,
                &local,
            )
            .map_err(failed)?;
            let key = catalog::data_key(&prefix, table, member.key, member.generation);
            written.push(key.clone());
            let put = destination.put_file(&key, &local);
            let _ = std::fs::remove_file(&local);
            put.map_err(|error| LakeError::Destination(error.to_string()))?;
            files.push(TableFile {
                name: table.clone(),
                key,
                rows,
                columns,
            });
        }
        let manifest = Manifest {
            version: MANIFEST_VERSION,
            member: name.clone(),
            generation: member.generation.clone(),
            tables: files,
        };
        let key = catalog::manifest_key(&prefix, member.key, member.generation);
        let body = serde_json::to_vec(&manifest).map_err(|error| failed(error.to_string()))?;
        // A failed put can still store the object. So the cleanup deletes this key too.
        written.push(key.clone());
        destination
            .put(&key, &body)
            .map_err(|error| LakeError::Destination(error.to_string()))?;
        Ok((key, manifest))
    }

    /// Deletes each key under the prefix that no current manifest names.
    fn collect_garbage(&self) -> Result<(), LakeError> {
        let live: BTreeSet<&str> = self
            .current
            .values()
            .flat_map(|(key, manifest)| {
                std::iter::once(key.as_str())
                    .chain(manifest.tables.iter().map(|table| table.key.as_str()))
            })
            .collect();
        let destination = |error: autumn_web::replication::DestinationError| {
            LakeError::Destination(error.to_string())
        };
        for under in ["manifests", "data"] {
            let keys = self
                .destination
                .list(&format!("{}/{under}/", self.prefix))
                .map_err(destination)?;
            for key in keys.iter().filter(|key| !live.contains(key.as_str())) {
                self.destination.delete(key).map_err(destination)?;
            }
        }
        Ok(())
    }

    /// The directory that DuckDB reads, its owner, and the local path of each table file.
    fn materialize(&self) -> Result<Local, LakeError> {
        let keys = self
            .current
            .values()
            .flat_map(|(_, manifest)| manifest.tables.iter().map(|table| table.key.clone()));
        if let Some(root) = &self.in_place {
            check_glob(root)?;
            let paths = keys.map(|key| (key.clone(), root.join(&key))).collect();
            return Ok(Local {
                dir: root.join(&self.prefix),
                owner: None,
                paths,
            });
        }
        let dir = self.scratch_dir("autumn-parquet-lake-")?;
        let mut paths = BTreeMap::new();
        for key in keys {
            let relative = key
                .strip_prefix(&format!("{}/", self.prefix))
                .unwrap_or(&key);
            let target = dir.path().join(relative);
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent).map_err(|error| {
                    LakeError::Scratch(format!("{}: {error}", parent.display()))
                })?;
            }
            self.destination
                .get_to_file(&key, &target)
                .map_err(|error| LakeError::Destination(error.to_string()))?;
            paths.insert(key, target);
        }
        Ok(Local {
            dir: dir.path().to_path_buf(),
            owner: Some(dir),
            paths,
        })
    }
}

impl LakeSink for ParquetLakeSink {
    type Lake = ParquetLake;

    /// Each row has `_autumn_tenant`, so the sink takes slot databases.
    const TAKES_SLOTS: bool = true;

    fn add(&mut self, member: LakeMember<'_>) -> Result<(), LakeError> {
        let mut written = Vec::new();
        match self.export(&member, &mut written) {
            Ok(exported) => {
                self.current.insert(member.key.name(), exported);
                Ok(())
            }
            Err(error) => {
                // Leave no part of the member. A held manifest that names a deleted key is not
                // kept: the next `open` sees that the key is gone.
                for key in &written {
                    let _ = self.destination.delete(key);
                }
                Err(error)
            }
        }
    }

    fn has(&self, key: &FleetDbKey, generation: &LakeGeneration) -> bool {
        self.held.get(&key.name()).is_some_and(|manifests| {
            manifests.iter().any(|(_, manifest)| {
                &manifest.generation == generation
                    && manifest
                        .tables
                        .iter()
                        .all(|table| self.present.contains(&table.key))
            })
        })
    }

    fn keep(&mut self, key: &FleetDbKey, generation: &LakeGeneration) -> Result<(), LakeError> {
        let name = key.name();
        let found = self
            .held
            .get(&name)
            .and_then(|manifests| {
                manifests.iter().find(|(_, manifest)| {
                    &manifest.generation == generation
                        && manifest
                            .tables
                            .iter()
                            .all(|table| self.present.contains(&table.key))
                })
            })
            .cloned()
            .ok_or_else(|| LakeError::Ingest {
                tenant: name.clone(),
                detail: "the catalog holds no manifest for this generation".to_owned(),
            })?;
        self.current.insert(name, found);
        Ok(())
    }

    fn finish(mut self) -> Result<ParquetLake, LakeError> {
        // The export directory goes first.
        self.writer = None;
        self.collect_garbage()?;
        let Local { dir, owner, paths } = self.materialize()?;
        // Group the table files by the ASCII lower case name. The first spelling names the view.
        let mut views: BTreeMap<String, (String, ViewFiles<'_>)> = BTreeMap::new();
        for (_, manifest) in self.current.values() {
            for table in &manifest.tables {
                let path = paths
                    .get(&table.key)
                    .map(|path| path.display().to_string())
                    .ok_or_else(|| {
                        LakeError::Scratch(format!("no local file for {}", table.key))
                    })?;
                views
                    .entry(table.name.to_ascii_lowercase())
                    .or_insert_with(|| (table.name.clone(), Vec::new()))
                    .1
                    .push((path, &table.columns));
            }
        }
        let sql: Vec<String> = views
            .values()
            .map(|(name, files)| catalog::view_sql(name, files))
            .collect();
        let tables: Vec<String> = views.into_values().map(|(name, _)| name).collect();
        let members: Vec<ParquetMember> = self
            .current
            .values()
            .map(|(_, manifest)| ParquetMember {
                tenant: manifest.member.strip_prefix("tenant:").map(str::to_owned),
                name: manifest.member.clone(),
                generation: manifest.generation.clone(),
                rows: manifest.tables.iter().map(|table| table.rows).sum(),
            })
            .collect();
        let rows = members.clone();
        let setup: Setup = Arc::new(move |conn: &Connection| {
            sql.iter()
                .try_for_each(|statement| conn.execute_batch(statement))?;
            members_table(conn, &rows)
        });
        let keep = owner.map(|dir| Arc::new(dir) as Keep);
        let mut config = scoped_config(&self.config, &dir);
        if !["default_null_order", "null_order"]
            .iter()
            .any(|key| config.settings.contains_key(*key))
        {
            config
                .settings
                .insert("default_null_order".to_owned(), NULL_ORDER.to_owned());
        }
        let db = DuckDb::open_blocking(config, &[setup], Arc::default(), keep)
            .map_err(|error| LakeError::Query(error.to_string()))?;
        Ok(ParquetLake {
            db,
            tables,
            members,
            dir,
        })
    }
}

/// The local files of a lake.
struct Local {
    /// The directory that DuckDB reads.
    dir: PathBuf,
    /// The scratch directory, when the sink made one.
    owner: Option<tempfile::TempDir>,
    /// The local path of each data key.
    paths: BTreeMap<String, PathBuf>,
}

/// The local path and the columns of each file of one view.
type ViewFiles<'a> = Vec<(String, &'a [ColumnFile])>;

/// `config` with the settings that the sink owns.
fn normalize(mut config: DuckDbConfig) -> DuckDbConfig {
    IN_MEMORY.clone_into(&mut config.path);
    config.access_mode = AccessMode::Automatic;
    config.allowed_directories = Vec::new();
    config.checkpoint_on_shutdown = false;
    config.enable_external_access = false;
    config.lock_configuration = true;
    config
}

/// Refuses a local path that DuckDB would expand as a glob.
fn check_glob(path: &Path) -> Result<(), LakeError> {
    if has_glob(&path.display().to_string()) {
        return Err(LakeError::Scratch(format!(
            "{}: the path has a glob character",
            path.display()
        )));
    }
    Ok(())
}

/// Makes the members table and fills it with bound values.
fn members_table(conn: &Connection, members: &[ParquetMember]) -> duckdb::Result<()> {
    conn.execute_batch(&format!(
        "CREATE TABLE {} (tenant VARCHAR, generation VARCHAR, effective VARCHAR, \
         effective_ms BIGINT, member VARCHAR)",
        quote_ident(MEMBERS_TABLE)
    ))?;
    let mut insert = conn.prepare(&format!(
        "INSERT INTO {} VALUES (?, ?, ?, ?, ?)",
        quote_ident(MEMBERS_TABLE)
    ))?;
    for member in members {
        insert.execute(duckdb::params![
            member.tenant,
            member.generation.id,
            autumn_web::time::compat::rfc3339(member.generation.effective),
            member.generation.effective.as_millisecond(),
            member.name,
        ])?;
    }
    Ok(())
}

/// `config` with `dir` as the only allowed directory.
fn scoped_config(config: &DuckDbConfig, dir: &Path) -> DuckDbConfig {
    let mut config = config.clone();
    config.allowed_directories = vec![dir.join("").display().to_string()];
    config
}

/// The manifests under the prefix by member name, and the data keys that exist.
type Catalog = (BTreeMap<String, Vec<(String, Manifest)>>, BTreeSet<String>);

/// The version field alone. It reads a manifest of any version.
#[derive(serde::Deserialize)]
struct Versioned {
    version: u32,
}

/// Reads the catalog under the prefix. See the module contract.
fn read_catalog(destination: &dyn ReplicaDestination, prefix: &str) -> Result<Catalog, LakeError> {
    let failed = |error: autumn_web::replication::DestinationError| {
        LakeError::Destination(error.to_string())
    };
    let keys = destination
        .list(&format!("{prefix}/manifests/"))
        .map_err(failed)?;
    let mut held: BTreeMap<String, Vec<(String, Manifest)>> = BTreeMap::new();
    // Each key, not only `.json`: a newer layout also stops an older build.
    for key in keys {
        let body = destination.get(&key).map_err(failed)?;
        if let Ok(Versioned { version }) = serde_json::from_slice(&body)
            && version > MANIFEST_VERSION
        {
            return Err(LakeError::Destination(format!(
                "manifest {key} has version {version}; this crate reads version {MANIFEST_VERSION}"
            )));
        }
        if let Ok(manifest) = serde_json::from_slice::<Manifest>(&body)
            && manifest.version == MANIFEST_VERSION
            && names_own_keys(prefix, &key, &manifest)
        {
            held.entry(manifest.member.clone())
                .or_default()
                .push((key, manifest));
        }
    }
    let present = destination
        .list(&format!("{prefix}/data/"))
        .map_err(failed)?
        .into_iter()
        .collect();
    Ok((held, present))
}

/// Returns `true` when the manifest sits at the key of its member and state, and names only the
/// data keys of its member and state.
fn names_own_keys(prefix: &str, key: &str, manifest: &Manifest) -> bool {
    let generation = &manifest.generation;
    catalog::key_of(&manifest.member).is_some_and(|member| {
        catalog::manifest_key(prefix, &member, generation) == key
            && manifest.tables.iter().all(|table| {
                catalog::data_key(prefix, &table.name, &member, generation) == table.key
            })
    })
}

// ── SQLite source ───────────────────────────────────────────────────────────

#[derive(diesel::QueryableByName)]
struct ListedTable {
    #[diesel(sql_type = diesel::sql_types::Text)]
    name: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    kind: String,
}

#[derive(diesel::QueryableByName)]
struct SourceColumn {
    #[diesel(sql_type = diesel::sql_types::Text)]
    name: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    declared: String,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    hidden: i32,
}

/// One SQLite value.
enum Cell {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl Cell {
    fn into_duckdb(self) -> duckdb::types::Value {
        match self {
            Self::Null => duckdb::types::Value::Null,
            Self::Int(value) => duckdb::types::Value::BigInt(value),
            Self::Real(value) => duckdb::types::Value::Double(value),
            Self::Text(value) => duckdb::types::Value::Text(value),
            Self::Blob(value) => duckdb::types::Value::Blob(value),
        }
    }
}

/// One SQLite row with any number of columns.
struct Cells(Vec<Cell>);

impl diesel::QueryableByName<Sqlite> for Cells {
    fn build<'a>(
        row: &impl diesel::row::NamedRow<'a, Sqlite>,
    ) -> diesel::deserialize::Result<Self> {
        use diesel::row::Field as _;
        let count = row.field_count();
        let mut cells = Vec::with_capacity(count);
        for at in 0..count {
            let field = diesel::row::Row::get(row, at).ok_or("a row has fewer fields")?;
            let cell = field
                .value()
                .map_or(Cell::Null, |mut value| match value.value_type() {
                    Some(SqliteType::Long | SqliteType::Integer | SqliteType::SmallInt) => {
                        Cell::Int(value.read_long())
                    }
                    Some(SqliteType::Double | SqliteType::Float) => Cell::Real(value.read_double()),
                    Some(SqliteType::Text) => Cell::Text(value.read_text().to_owned()),
                    Some(SqliteType::Binary) => Cell::Blob(value.read_blob().to_vec()),
                    None => Cell::Null,
                });
            cells.push(cell);
        }
        Ok(Self(cells))
    }
}

/// The app tables of the source, sorted: not SQLite's, the framework's or Diesel's.
fn app_tables(conn: &mut SqliteConnection) -> Result<Vec<String>, diesel::result::Error> {
    let mut names: Vec<String> =
        diesel::sql_query("SELECT name, type AS kind FROM pragma_table_list WHERE schema = 'main'")
            .load::<ListedTable>(conn)?
            .into_iter()
            .filter(|table| table.kind == "table" && is_app_table(&table.name))
            .map(|table| table.name)
            .collect();
    names.sort();
    Ok(names)
}

/// A table the app owns.
fn is_app_table(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    !(lower.starts_with("sqlite_")
        || lower.starts_with("_autumn_")
        || lower.starts_with("__diesel"))
}

/// The columns of `table` and the type of their stored values.
fn describe(
    conn: &mut SqliteConnection,
    table: &str,
) -> Result<Vec<ColumnFile>, diesel::result::Error> {
    let columns: Vec<SourceColumn> = diesel::sql_query(
        "SELECT name, type AS declared, hidden FROM pragma_table_xinfo(?, 'main')",
    )
    .bind::<diesel::sql_types::Text, _>(table)
    .load::<SourceColumn>(conn)?
    .into_iter()
    // 1: a hidden column of a virtual table. 2, 3: generated.
    .filter(|column| column.hidden != 1)
    .collect();
    if columns.is_empty() {
        return Ok(Vec::new());
    }
    let classes = columns
        .iter()
        .map(|column| {
            format!(
                "group_concat(DISTINCT typeof({}))",
                quote_ident(&column.name)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let found = diesel::sql_query(format!("SELECT {classes} FROM main.{}", quote_ident(table)))
        .get_result::<Cells>(conn)?;
    Ok(columns
        .into_iter()
        .zip(found.0)
        .map(|(column, classes)| ColumnFile {
            stored: match classes {
                Cell::Text(classes) => catalog::file_type(&classes),
                _ => None,
            },
            name: column.name,
            declared: column.declared,
        })
        .collect())
}

/// Copies `table` into the stage table and writes it to `path`. Returns the rows.
fn stage(
    writer: &Connection,
    source: &mut SqliteConnection,
    key: &FleetDbKey,
    table: &str,
    columns: &[ColumnFile],
    path: &Path,
) -> Result<u64, String> {
    let duck = |error: duckdb::Error| DuckDbError::from(error).to_string();
    let definition = std::iter::once(format!("{} VARCHAR", quote_ident(TENANT_COLUMN)))
        .chain(
            columns
                .iter()
                .map(|column| format!("{} {}", quote_ident(&column.name), column.physical().sql())),
        )
        .collect::<Vec<_>>()
        .join(", ");
    writer
        .execute_batch(&format!("CREATE OR REPLACE TABLE {STAGE} ({definition})"))
        .map_err(duck)?;
    // A tenant member gives its id. A slot row gives its `tenant_id`.
    let (tenant, tenant_expr) = match key {
        FleetDbKey::Tenant { id, .. } => (Some(id.as_str().to_owned()), "NULL".to_owned()),
        FleetDbKey::Slot(_) => (
            None,
            columns
                .iter()
                .find(|column| column.name.eq_ignore_ascii_case(SLOT_TENANT_COLUMN))
                .map_or_else(
                    || "NULL".to_owned(),
                    // The VARCHAR appender casts it, as each other value.
                    |column| quote_ident(&column.name),
                ),
        ),
    };
    // Each value keeps its class. The appender casts it to the column type with the DuckDB rules,
    // as the view casts. So a value has one text form, inside one member and across members.
    let select = std::iter::once(tenant_expr)
        .chain(columns.iter().map(|column| quote_ident(&column.name)))
        .collect::<Vec<_>>()
        .join(", ");
    let query = format!("SELECT {select} FROM main.{}", quote_ident(table));
    let mut rows = 0_u64;
    {
        let mut appender = writer.appender(STAGE).map_err(duck)?;
        let cursor = diesel::sql_query(query)
            .load_iter::<Cells, diesel::connection::DefaultLoadingMode>(source)
            .map_err(|error| error.to_string())?;
        for row in cursor {
            let mut cells = row.map_err(|error| error.to_string())?.0;
            if let (Some(id), Some(first)) = (&tenant, cells.first_mut()) {
                *first = Cell::Text(id.clone());
            }
            appender
                .append_row(duckdb::appender_params_from_iter(
                    cells.into_iter().map(Cell::into_duckdb),
                ))
                .map_err(duck)?;
            rows += 1;
        }
        appender.flush().map_err(duck)?;
    }
    writer
        .execute_batch(&format!(
            "COPY {STAGE} TO {} (FORMAT parquet); DROP TABLE {STAGE}",
            quote_text(&path.display().to_string())
        ))
        .map_err(duck)?;
    Ok(rows)
}

/// One member of a [`ParquetLake`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ParquetMember {
    /// The member name, for example `tenant:acme` or `slot:00042`.
    pub name: String,
    /// The tenant id of a tenant member. `None` for a slot member.
    pub tenant: Option<String>,
    /// The replica state of the files.
    pub generation: LakeGeneration,
    /// The rows of the member in all tables.
    pub rows: u64,
}

/// A loaded Parquet lake. Clones share the DuckDB database and the files.
///
/// The last clone, and the last call, remove the scratch directory. The drop runs on that thread.
#[derive(Clone)]
pub struct ParquetLake {
    db: DuckDb,
    tables: Vec<String>,
    members: Vec<ParquetMember>,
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
    /// `_autumn_tenant` first. [`MEMBERS_TABLE`] lists the members.
    /// Do not end the SQL with a comment after a `;`: the plugin then counts two statements.
    pub fn query(&self, sql: impl AsRef<str>) -> DuckDbQuery {
        self.db.query(catalog::wrap_query(sql.as_ref()))
    }

    /// The table names, sorted.
    #[must_use]
    pub fn tables(&self) -> &[String] {
        &self.tables
    }

    /// The members, sorted by name.
    #[must_use]
    pub fn members(&self) -> &[ParquetMember] {
        &self.members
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
