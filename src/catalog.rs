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
//! - [`check_prefix`] removes trailing `/`. It refuses a key that the destination refuses,
//!   and a prefix with a `fleet` segment.
//!
//! Types:
//!
//! - [`LakeType::of_class`] maps a SQLite storage class: `integer` gives `BIGINT`, `real` gives `DOUBLE`,
//!   `text` gives `VARCHAR`, `blob` gives `BLOB`. `null` gives no type.
//! - [`LakeType::join`]: equal types give the type. `BIGINT` and `DOUBLE` give `DOUBLE`.
//!   Each other pair gives `VARCHAR`.
//! - [`file_type`] joins the classes of one column. With no value, it gives no type.
//! - [`affinity_type`] follows the SQLite affinity rules: `INT` gives `BIGINT`. `CHAR`, `CLOB` or `TEXT`
//!   gives `VARCHAR`. `BLOB` or no type gives `BLOB`. `REAL`, `FLOA` or `DOUBLE` gives `DOUBLE`.
//!   Each other declared type gives `DOUBLE`.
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

use autumn_web::db::fleet_lake::LakeGeneration;
use autumn_web::fleet_layout::FleetDbKey;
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
        let _ = class;
        None
    }

    /// The type that holds the values of both types.
    #[must_use]
    pub(crate) const fn join(self, other: Self) -> Self {
        let _ = other;
        self
    }
}

/// The type of one column from its comma-separated SQLite classes.
pub(crate) fn file_type(classes: &str) -> Option<LakeType> {
    let _ = classes;
    None
}

/// The type for a declared SQLite column type, by the SQLite affinity rules.
pub(crate) fn affinity_type(declared: &str) -> LakeType {
    let _ = declared;
    LakeType::Blob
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
    text.to_owned()
}

/// The directory of a member: `tenant/<id>` or `slot/<NNNNN>`.
pub(crate) fn member_dir(key: &FleetDbKey) -> String {
    let _ = key;
    String::new()
}

/// The name of a replica state.
pub(crate) fn state(generation: &LakeGeneration) -> String {
    generation.id.clone()
}

/// The UTC date of `at`, as `YYYY-MM-DD`.
pub(crate) fn date(at: Timestamp) -> String {
    let _ = at;
    String::new()
}

/// The manifest key of a member state.
pub(crate) fn manifest_key(prefix: &str, key: &FleetDbKey, generation: &LakeGeneration) -> String {
    let _ = (prefix, key, generation);
    String::new()
}

/// The data key of one table of a member state.
pub(crate) fn data_key(
    prefix: &str,
    table: &str,
    key: &FleetDbKey,
    generation: &LakeGeneration,
) -> String {
    let _ = (prefix, table, key, generation);
    String::new()
}

/// The checked prefix, or why it is refused.
pub(crate) fn check_prefix(prefix: &str) -> Result<String, String> {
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
    let _ = (name, files, BTreeMap::<String, String>::new());
    String::new()
}

/// `sql` as a subquery. See the module contract.
pub(crate) fn wrap_query(sql: &str) -> String {
    sql.to_owned()
}

#[cfg(test)]
mod tests;
