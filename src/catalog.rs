//! Keys, manifests, column types and view SQL of the Parquet lake (feature `lake`).
//!
//! # Contract
//!
//! Keys:
//!
//! - [`segment`] keeps ASCII letters, digits, `_` and `-`. It writes each other byte as `%XX`.
//!   An empty text gives `%`. So a segment is never empty, `.` or `..`, and two texts never collide.
//! - [`member_dir`] is `tenant/<id>` or `slot/<NNNNN>`.
//! - [`state`] is the generation id, then `.<WAL index>.<sequence>` when the state has a segment.
//! - [`manifest_key`] is `<prefix>/manifests/<member>/<state>.json`.
//! - [`data_key`] is `<prefix>/data/<table>/<partition>/_autumn_date=<date>/<state>.parquet`.
//!   The table segment uses the ASCII lower case name. The partition is `_autumn_tenant=<id>`,
//!   or `_autumn_slot=<NNNNN>` for a slot. The date is the UTC date of the effective time.
//! - [`member_dir_of`] gives the member directory of a member name, or `None` for a bad name.
//! - [`check_prefix`] removes trailing `/`. It refuses a key that the destination refuses,
//!   a prefix with a `fleet` segment, the staging mark `.tmp-` and the glob characters `*?[{`.
//! - [`has_glob`] is `true` for a path with `*`, `?`, `[` or `{`. DuckDB expands them in a file list.
//!
//! Types:
//!
//! - [`LakeType::of_class`] maps a SQLite storage class: `integer` gives `BIGINT`, `real` gives `DOUBLE`,
//!   `text` gives `VARCHAR`, `blob` gives `BLOB`. `null` gives no type.
//! - [`LakeType::join`]: equal types give the type. `BIGINT` and `DOUBLE` give `DOUBLE`.
//!   Each other pair gives `VARCHAR`.
//! - [`file_type`] joins the classes of one column. With no value, it gives no type.
//! - [`affinity_type`] follows the SQLite affinity rules: `INT` gives `BIGINT`. `CHAR`, `CLOB` or `TEXT`
//!   gives `VARCHAR`. `BLOB` gives `BLOB`. `REAL`, `FLOA` or `DOUB` gives `DOUBLE`.
//!   No type and each other declared type give `VARCHAR`: such a column can hold each class.
//! - A column with no type is `VARCHAR` in the file, because `VARCHAR` casts to each type.
//!
//! Views:
//!
//! - [`view_sql`] makes one view over the files of one table.
//!   The first column is `_autumn_tenant`. Then each column, in the order of first use.
//!   Columns match by ASCII lower case name. The first spelling names the view column.
//! - The type of a view column joins its file types. With no type in any file,
//!   [`affinity_type`] of the first declared type selects it.
//! - Files with the same schema share one `read_parquet` list. The lists join with `UNION ALL`.
//!   Each list casts each column to the view type. A missing column is a typed `NULL`.
//!
//! Queries:
//!
//! - [`wrap_query`] removes trailing white space and `;`. It puts the SQL in `SELECT * FROM (...)`.
//!   A statement that is not a query then fails in DuckDB.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use autumn_web::db::fleet_lake::LakeGeneration;
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::replication::destination::validate_key;
use autumn_web::time::Timestamp;
use serde::{Deserialize, Serialize};

/// The tag column. Core uses the same name.
pub(crate) use autumn_web::db::fleet_lake::TENANT_COLUMN;

/// The version of the manifest format.
pub(crate) const MANIFEST_VERSION: u32 = 1;

/// The type of a lake column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LakeType {
    /// `BIGINT`.
    BigInt,
    /// `DOUBLE`.
    Double,
    /// `VARCHAR`.
    Varchar,
    /// `BLOB`.
    Blob,
}

impl LakeType {
    /// The DuckDB type name.
    pub(crate) const fn sql(self) -> &'static str {
        match self {
            Self::BigInt => "BIGINT",
            Self::Double => "DOUBLE",
            Self::Varchar => "VARCHAR",
            Self::Blob => "BLOB",
        }
    }

    /// The type of one SQLite storage class. `null` and unknown text give `None`.
    pub(crate) fn of_class(class: &str) -> Option<Self> {
        match class {
            "integer" => Some(Self::BigInt),
            "real" => Some(Self::Double),
            "text" => Some(Self::Varchar),
            "blob" => Some(Self::Blob),
            _ => None,
        }
    }

    /// The type that holds the values of both types.
    #[must_use]
    pub(crate) const fn join(self, other: Self) -> Self {
        match (self, other) {
            (Self::BigInt, Self::BigInt) => Self::BigInt,
            (Self::BigInt | Self::Double, Self::BigInt | Self::Double) => Self::Double,
            (Self::Blob, Self::Blob) => Self::Blob,
            _ => Self::Varchar,
        }
    }
}

/// The type of one column from its comma-separated SQLite classes.
pub(crate) fn file_type(classes: &str) -> Option<LakeType> {
    classes
        .split(',')
        .filter_map(LakeType::of_class)
        .reduce(LakeType::join)
}

/// The type for a declared SQLite column type, by the SQLite affinity rules.
pub(crate) fn affinity_type(declared: &str) -> LakeType {
    let upper = declared.to_ascii_uppercase();
    let has = |part: &str| upper.contains(part);
    if has("INT") {
        LakeType::BigInt
    } else if has("CHAR") || has("CLOB") || has("TEXT") {
        LakeType::Varchar
    } else if has("BLOB") {
        LakeType::Blob
    } else if has("REAL") || has("FLOA") || has("DOUB") {
        LakeType::Double
    } else {
        // No type and NUMERIC affinity.
        LakeType::Varchar
    }
}

/// One column of one Parquet file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ColumnFile {
    /// The column name.
    pub(crate) name: String,
    /// The declared SQLite type.
    pub(crate) declared: String,
    /// The type of the stored values. `None`: all values are `NULL`.
    pub(crate) stored: Option<LakeType>,
}

impl ColumnFile {
    /// The type in the Parquet file.
    pub(crate) fn physical(&self) -> LakeType {
        self.stored.unwrap_or(LakeType::Varchar)
    }
}

/// One table of one member: one Parquet file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TableFile {
    /// The table name in the source.
    pub(crate) name: String,
    /// The destination key of the Parquet file.
    pub(crate) key: String,
    /// The rows in the file.
    pub(crate) rows: u64,
    /// The columns after `_autumn_tenant`.
    pub(crate) columns: Vec<ColumnFile>,
}

/// The manifest of one member and generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Manifest {
    /// [`MANIFEST_VERSION`].
    pub(crate) version: u32,
    /// The member name, for example `tenant:acme`.
    pub(crate) member: String,
    /// The replica state of the files.
    pub(crate) generation: LakeGeneration,
    /// One entry for each table.
    pub(crate) tables: Vec<TableFile>,
}

/// One destination key segment for `text`.
pub(crate) fn segment(text: &str) -> String {
    if text.is_empty() {
        return "%".to_owned();
    }
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-' {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// The directory of a member: `tenant/<id>` or `slot/<NNNNN>`.
pub(crate) fn member_dir(key: &FleetDbKey) -> String {
    match key {
        FleetDbKey::Tenant { id, .. } => format!("tenant/{}", segment(id.as_str())),
        FleetDbKey::Slot(slot) => format!("slot/{slot:05}"),
    }
}

/// The directory of a member name, for example `tenant:acme`. `None` for a bad name.
pub(crate) fn member_dir_of(name: &str) -> Option<String> {
    use autumn_web::fleet_layout::{ParsedDbName, parse_db_name};
    match parse_db_name(name).ok()? {
        ParsedDbName::Tenant(id) => Some(format!("tenant/{}", segment(id.as_str()))),
        ParsedDbName::Slot(slot) => {
            let dir = format!("slot/{slot:05}");
            // Only the five-digit form names a slot.
            (name.strip_prefix("slot:") == Some(&dir[5..])).then_some(dir)
        }
    }
}

/// Returns `true` when `path` has a character that DuckDB expands in a file list.
pub(crate) fn has_glob(path: &str) -> bool {
    path.contains(['*', '?', '[', '{'])
}

/// The name of a replica state.
pub(crate) fn state(generation: &LakeGeneration) -> String {
    let id = segment(&generation.id);
    match generation.segment {
        Some((index, seq)) => format!("{id}.{index}.{seq}"),
        None => id,
    }
}

/// The UTC date of `at`, as `YYYY-MM-DD`.
pub(crate) fn date(at: Timestamp) -> String {
    at.strftime("%Y-%m-%d").to_string()
}

/// The manifest key of a member state.
pub(crate) fn manifest_key(prefix: &str, key: &FleetDbKey, generation: &LakeGeneration) -> String {
    format!(
        "{prefix}/manifests/{}/{}.json",
        member_dir(key),
        state(generation)
    )
}

/// The data key of one table of a member state.
pub(crate) fn data_key(
    prefix: &str,
    table: &str,
    key: &FleetDbKey,
    generation: &LakeGeneration,
) -> String {
    let partition = match key {
        FleetDbKey::Tenant { id, .. } => format!("{TENANT_COLUMN}={}", segment(id.as_str())),
        FleetDbKey::Slot(slot) => format!("_autumn_slot={slot:05}"),
    };
    format!(
        "{prefix}/data/{}/{partition}/_autumn_date={}/{}.parquet",
        segment(&table.to_ascii_lowercase()),
        date(generation.effective),
        state(generation)
    )
}

/// The checked prefix, or why it is refused.
pub(crate) fn check_prefix(prefix: &str) -> Result<String, String> {
    let prefix = prefix.trim_end_matches('/');
    validate_key(prefix).map_err(|error| error.to_string())?;
    if prefix.split('/').any(|part| part == "fleet") {
        return Err(format!(
            "lake prefix {prefix:?} has a `fleet` segment; core lists `<base>/fleet/`"
        ));
    }
    if prefix.contains(".tmp-") || has_glob(prefix) {
        return Err(format!(
            "lake prefix {prefix:?} has `.tmp-` or a glob character"
        ));
    }
    Ok(prefix.to_owned())
}

/// Returns `name` as a quoted DuckDB identifier.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Returns `text` as a DuckDB string literal.
pub(crate) fn quote_text(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The `CREATE VIEW` statement of table `name` over `files`: local paths and their columns.
pub(crate) fn view_sql(name: &str, files: &[(String, &[ColumnFile])]) -> String {
    let columns = view_columns(files);
    // Files with one schema share one list. The groups keep the order of first use.
    let mut groups: Vec<(Schema<'_>, Vec<&str>)> = Vec::new();
    for (path, file) in files {
        let schema: Schema<'_> = file
            .iter()
            .map(|column| (column.name.as_str(), column.physical()))
            .collect();
        match groups.iter_mut().find(|(known, _)| *known == schema) {
            Some((_, paths)) => paths.push(path),
            None => groups.push((schema, vec![path])),
        }
    }
    let selects: Vec<String> = groups
        .iter()
        .map(|(schema, paths)| {
            let mut list = vec![quote_ident(TENANT_COLUMN)];
            for column in &columns {
                let source = schema
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case(&column.name))
                    .map_or_else(|| "NULL".to_owned(), |(name, _)| quote_ident(name));
                list.push(format!(
                    "CAST({source} AS {}) AS {}",
                    column.kind.sql(),
                    quote_ident(&column.name)
                ));
            }
            let paths = paths
                .iter()
                .map(|path| quote_text(path))
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "SELECT {} FROM read_parquet([{paths}], hive_partitioning = false)",
                list.join(", ")
            )
        })
        .collect();
    format!(
        "CREATE OR REPLACE VIEW {} AS\n{}",
        quote_ident(name),
        selects.join("\nUNION ALL\n")
    )
}

/// The column names and the file types of one Parquet file.
type Schema<'a> = Vec<(&'a str, LakeType)>;

/// One column of a view.
struct ViewColumn {
    name: String,
    kind: LakeType,
}

/// The columns of a view, in the order of first use. See the module contract.
fn view_columns(files: &[(String, &[ColumnFile])]) -> Vec<ViewColumn> {
    // The first spelling and the first declared type win. The stored types join.
    let mut order: Vec<String> = Vec::new();
    let mut seen: BTreeMap<String, (&ColumnFile, Option<LakeType>)> = BTreeMap::new();
    for column in files.iter().flat_map(|(_, file)| file.iter()) {
        let lower = column.name.to_ascii_lowercase();
        if let Some((_, kind)) = seen.get_mut(&lower) {
            *kind = match (*kind, column.stored) {
                (Some(a), Some(b)) => Some(a.join(b)),
                (a, b) => a.or(b),
            };
        } else {
            order.push(lower.clone());
            seen.insert(lower, (column, column.stored));
        }
    }
    order
        .iter()
        .filter_map(|lower| seen.get(lower))
        .map(|(first, kind)| ViewColumn {
            name: first.name.clone(),
            kind: kind.unwrap_or_else(|| affinity_type(&first.declared)),
        })
        .collect()
}

/// `sql` as a subquery. See the module contract.
pub(crate) fn wrap_query(sql: &str) -> String {
    let body = sql.trim_end_matches(|c: char| c == ';' || c.is_whitespace());
    format!("SELECT * FROM (\n{body}\n)")
}

#[cfg(test)]
mod tests;
