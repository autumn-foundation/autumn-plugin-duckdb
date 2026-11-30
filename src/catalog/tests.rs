#![allow(clippy::unwrap_used, reason = "a test fails on a bad fixture")]

use autumn_web::fleet_layout::TenantDbId;
use autumn_web::replication::destination::validate_key;
use duckdb::Connection;
use proptest::prelude::*;

use super::*;

fn tenant(id: &str) -> FleetDbKey {
    FleetDbKey::Tenant {
        id: TenantDbId::parse(id).unwrap(),
        slot: 7,
    }
}

fn generation(id: &str, segment: Option<(u32, u64)>) -> LakeGeneration {
    LakeGeneration {
        id: id.to_owned(),
        segment,
        effective: "2026-03-04T23:59:59Z".parse().unwrap(),
    }
}

fn column(name: &str, declared: &str, stored: Option<LakeType>) -> ColumnFile {
    ColumnFile {
        name: name.to_owned(),
        declared: declared.to_owned(),
        stored,
    }
}

// ── Keys ────────────────────────────────────────────────────────────────────

#[test]
fn a_segment_keeps_safe_bytes_and_encodes_the_rest() {
    assert_eq!(segment("acme_1-B"), "acme_1-B");
    assert_eq!(segment("a b"), "a%20b");
    assert_eq!(segment("a/b:c"), "a%2Fb%3Ac");
    assert_eq!(segment(".."), "%2E%2E");
    assert_eq!(segment("%"), "%25");
    assert_eq!(segment("é"), "%C3%A9");
    assert_eq!(segment(""), "%");
}

proptest! {
    #[test]
    fn a_segment_is_a_valid_key_and_never_collides(a in ".*", b in ".*") {
        prop_assert!(validate_key(&segment(&a)).is_ok());
        prop_assert!(!segment(&a).contains('/'));
        if a != b {
            prop_assert_ne!(segment(&a), segment(&b));
        }
    }
}

#[test]
fn a_member_dir_names_the_kind_and_the_member() {
    assert_eq!(member_dir(&tenant("acme")), "tenant/acme");
    assert_eq!(member_dir(&FleetDbKey::slot(42).unwrap()), "slot/00042");
}

#[test]
fn a_key_comes_from_a_member_name() {
    for name in ["tenant:acme", "slot:00042"] {
        assert_eq!(key_of(name).unwrap().name(), name);
    }
    assert_eq!(member_dir(&key_of("tenant:acme").unwrap()), "tenant/acme");
    for bad in [
        "acme",
        "tenant:",
        "tenant:../x",
        "slot:42",
        "slot:9999999",
        "other:x",
    ] {
        assert!(key_of(bad).is_none(), "{bad}");
    }
}

#[test]
fn a_glob_character_is_found() {
    for path in ["/tmp/a*", "/tmp/a?", "/tmp/[a]", "/tmp/{a}"] {
        assert!(has_glob(path), "{path}");
    }
    assert!(!has_glob("/tmp/autumn-parquet-lake-x1/data/a%20b"));
}

#[test]
fn a_state_adds_the_wal_position() {
    assert_eq!(state(&generation("g-1", None)), "g-1");
    assert_eq!(state(&generation("g-1", Some((3, 17)))), "g-1.3.17");
    // A dot in the id is encoded, so no two states collide.
    assert_eq!(state(&generation("g.3.17", None)), "g%2E3%2E17");
}

#[test]
fn the_date_is_the_utc_date_of_the_effective_time() {
    assert_eq!(date("2026-03-04T23:59:59Z".parse().unwrap()), "2026-03-04");
    assert_eq!(
        date("2026-03-04T23:59:59-05:00".parse().unwrap()),
        "2026-03-05"
    );
}

#[test]
fn keys_follow_the_layout() {
    let generation = generation("g1", Some((0, 2)));
    assert_eq!(
        manifest_key("lake/pq", &tenant("acme"), &generation),
        "lake/pq/manifests/tenant/acme/g1.0.2.json"
    );
    assert_eq!(
        data_key("lake/pq", "Fleet Notes", &tenant("acme"), &generation),
        "lake/pq/data/fleet%20notes/_autumn_tenant=acme/_autumn_date=2026-03-04/g1.0.2.parquet"
    );
    assert_eq!(
        data_key(
            "lake/pq",
            "notes",
            &FleetDbKey::slot(3).unwrap(),
            &generation
        ),
        "lake/pq/data/notes/_autumn_slot=00003/_autumn_date=2026-03-04/g1.0.2.parquet"
    );
    for key in [
        manifest_key("p", &tenant("acme"), &generation),
        data_key("p", "a/../b", &tenant("acme"), &generation),
    ] {
        assert!(validate_key(&key).is_ok(), "{key}");
    }
}

#[test]
fn a_prefix_is_checked() {
    assert_eq!(check_prefix("app/prod/lake/").unwrap(), "app/prod/lake");
    assert_eq!(check_prefix("app/fleet-lake").unwrap(), "app/fleet-lake");
    for bad in [
        "",
        "/",
        "/abs",
        "a//b",
        "a/../b",
        "a:b",
        "app/prod/fleet",
        "fleet/x",
        "a.tmp-1/b",
        "a*b",
        "a?b",
        "a[1]",
        "a{b,c}",
    ] {
        assert!(check_prefix(bad).is_err(), "{bad:?} must be refused");
    }
}

// ── Types ───────────────────────────────────────────────────────────────────

#[test]
fn each_class_has_a_type() {
    assert_eq!(LakeType::of_class("integer"), Some(LakeType::BigInt));
    assert_eq!(LakeType::of_class("real"), Some(LakeType::Double));
    assert_eq!(LakeType::of_class("text"), Some(LakeType::Varchar));
    assert_eq!(LakeType::of_class("blob"), Some(LakeType::Blob));
    assert_eq!(LakeType::of_class("null"), None);
    assert_eq!(LakeType::of_class("other"), None);
}

#[test]
fn the_join_widens_numbers_and_gives_text_for_a_mix() {
    use LakeType::{BigInt, Blob, Double, Varchar};
    let all = [BigInt, Double, Varchar, Blob];
    for a in all {
        assert_eq!(a.join(a), a);
        for b in all {
            assert_eq!(a.join(b), b.join(a), "{a:?} {b:?}");
        }
    }
    assert_eq!(BigInt.join(Double), Double);
    assert_eq!(BigInt.join(Varchar), Varchar);
    assert_eq!(Blob.join(Varchar), Varchar);
    assert_eq!(Blob.join(BigInt), Varchar);
    assert_eq!(Double.join(Blob), Varchar);
}

#[test]
fn a_file_type_joins_the_classes() {
    assert_eq!(file_type(""), None);
    assert_eq!(file_type("null"), None);
    assert_eq!(file_type("integer,null"), Some(LakeType::BigInt));
    assert_eq!(file_type("null,real,integer"), Some(LakeType::Double));
    assert_eq!(file_type("text,integer"), Some(LakeType::Varchar));
    assert_eq!(file_type("blob"), Some(LakeType::Blob));
}

#[test]
fn the_affinity_follows_sqlite() {
    for (declared, expected) in [
        ("INTEGER", LakeType::BigInt),
        ("bigint", LakeType::BigInt),
        ("POINT", LakeType::BigInt),
        ("VARCHAR(10)", LakeType::Varchar),
        ("Text", LakeType::Varchar),
        ("CLOB", LakeType::Varchar),
        ("BLOB", LakeType::Blob),
        ("REAL", LakeType::Double),
        ("FLOAT", LakeType::Double),
        ("DOUBLE PRECISION", LakeType::Double),
        // No type and NUMERIC affinity hold any class. Text compares with each class.
        ("", LakeType::Varchar),
        ("NUMERIC", LakeType::Varchar),
        ("BOOLEAN", LakeType::Varchar),
        ("DATETIME", LakeType::Varchar),
        // `INT` wins over `CHAR`, as in SQLite.
        ("CHARINT", LakeType::BigInt),
    ] {
        assert_eq!(affinity_type(declared), expected, "{declared}");
    }
}

#[test]
fn a_column_with_no_value_is_text_in_the_file() {
    assert_eq!(column("a", "INTEGER", None).physical(), LakeType::Varchar);
    assert_eq!(
        column("a", "INTEGER", Some(LakeType::BigInt)).physical(),
        LakeType::BigInt
    );
}

#[test]
fn a_manifest_round_trips() {
    let manifest = Manifest {
        version: MANIFEST_VERSION,
        member: "tenant:acme".to_owned(),
        generation: generation("g1", Some((1, 2))),
        tables: vec![TableFile {
            name: "notes".to_owned(),
            key: "p/data/notes/x.parquet".to_owned(),
            rows: 3,
            columns: vec![column("n", "INTEGER", Some(LakeType::BigInt))],
        }],
    };
    let json = serde_json::to_vec(&manifest).unwrap();
    assert_eq!(serde_json::from_slice::<Manifest>(&json).unwrap(), manifest);
}

// ── Views ───────────────────────────────────────────────────────────────────

#[test]
fn quotes_escape() {
    assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
    assert_eq!(quote_text("it's"), "'it''s'");
}

/// Writes one Parquet file with `_autumn_tenant` and `select`.
fn write(conn: &Connection, path: &str, tenant: &str, select: &str) {
    conn.execute_batch(&format!(
        "COPY (SELECT {} AS _autumn_tenant, {select}) TO {} (FORMAT parquet)",
        quote_text(tenant),
        quote_text(path)
    ))
    .unwrap();
}

fn texts(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    let mut statement = conn.prepare(sql).unwrap();
    let mut rows = statement.query([]).unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        let count = row.as_ref().column_count();
        out.push(
            (0..count)
                .map(|at| {
                    let value: Option<String> = row.get(at).unwrap();
                    value.unwrap_or_else(|| "NULL".to_owned())
                })
                .collect(),
        );
    }
    out
}

/// DuckDB is the oracle: the view runs over real files with other schemas.
#[test]
fn a_view_casts_each_file_to_one_schema() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).display().to_string();
    let conn = Connection::open_in_memory().unwrap();
    // `a`: integers. `B`: text, spelled `b` in the other files.
    write(
        &conn,
        &path("1.parquet"),
        "acme",
        "1::BIGINT AS a, 'x' AS B",
    );
    // `a`: reals. `b` has no value, so it is text in the file. `c` is new.
    write(
        &conn,
        &path("2.parquet"),
        "globex",
        "2.5::DOUBLE AS a, NULL::VARCHAR AS b, 'q'::BLOB AS c",
    );
    // Same schema as file 1: one list.
    write(
        &conn,
        &path("3.parquet"),
        "initech",
        "3::BIGINT AS a, 'z' AS B",
    );
    // `c` holds an integer here: blob and integer join to text.
    write(
        &conn,
        &path("4.parquet"),
        "hooli",
        "NULL::VARCHAR AS a, 7::BIGINT AS c",
    );
    let first = [
        column("a", "INTEGER", Some(LakeType::BigInt)),
        column("B", "TEXT", Some(LakeType::Varchar)),
    ];
    let second = [
        column("a", "INTEGER", Some(LakeType::Double)),
        column("b", "TEXT", None),
        column("c", "", Some(LakeType::Blob)),
    ];
    let fourth = [
        column("a", "INTEGER", None),
        column("c", "", Some(LakeType::BigInt)),
    ];
    let sql = view_sql(
        "Notes",
        &[
            (path("1.parquet"), &first[..]),
            (path("2.parquet"), &second[..]),
            (path("3.parquet"), &first[..]),
            (path("4.parquet"), &fourth[..]),
        ],
    );
    assert_eq!(sql.matches("read_parquet").count(), 3, "{sql}");
    conn.execute_batch(&sql).unwrap();
    let described = texts(
        &conn,
        "SELECT column_name, column_type FROM (DESCRIBE \"Notes\")",
    );
    assert_eq!(
        described,
        [
            ["_autumn_tenant", "VARCHAR"],
            ["a", "DOUBLE"],
            ["B", "VARCHAR"],
            ["c", "VARCHAR"],
        ]
    );
    let rows = texts(
        &conn,
        "SELECT _autumn_tenant, CAST(a AS VARCHAR), b, c FROM notes ORDER BY 1",
    );
    assert_eq!(
        rows,
        [
            ["acme", "1.0", "x", "NULL"],
            ["globex", "2.5", "NULL", "q"],
            ["hooli", "NULL", "NULL", "7"],
            ["initech", "3.0", "z", "NULL"],
        ]
    );
}

#[test]
fn a_view_with_no_value_uses_the_declared_affinity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("1.parquet").display().to_string();
    let conn = Connection::open_in_memory().unwrap();
    write(
        &conn,
        &path,
        "acme",
        "NULL::VARCHAR AS n, NULL::VARCHAR AS d, NULL::VARCHAR AS seen",
    );
    let columns = [
        column("n", "INTEGER", None),
        column("d", "BLOB", None),
        column("seen", "DATETIME", None),
    ];
    conn.execute_batch(&view_sql("t", &[(path, &columns[..])]))
        .unwrap();
    let described = texts(&conn, "SELECT column_name, column_type FROM (DESCRIBE t)");
    assert_eq!(
        described,
        [
            ["_autumn_tenant", "VARCHAR"],
            ["n", "BIGINT"],
            ["d", "BLOB"],
            ["seen", "VARCHAR"]
        ]
    );
    // A date compares with an all-NULL date column.
    let rows = texts(
        &conn,
        "SELECT CAST(count(*) AS VARCHAR) FROM t WHERE seen IS NULL OR seen > '2024-01-01'",
    );
    assert_eq!(rows, [["1"]]);
}

#[test]
fn a_view_quotes_names_and_paths() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("it's.parquet").display().to_string();
    let conn = Connection::open_in_memory().unwrap();
    write(&conn, &path, "acme", "1::BIGINT AS \"a\"\"b\"");
    let columns = [column("a\"b", "INTEGER", Some(LakeType::BigInt))];
    conn.execute_batch(&view_sql("we\"ird", &[(path, &columns[..])]))
        .unwrap();
    assert_eq!(
        texts(
            &conn,
            "SELECT CAST(\"a\"\"b\" AS VARCHAR) FROM \"we\"\"ird\""
        ),
        [["1"]]
    );
}

// ── Queries ─────────────────────────────────────────────────────────────────

#[test]
fn a_query_becomes_a_subquery() {
    assert_eq!(wrap_query("SELECT 1"), "SELECT * FROM (\nSELECT 1\n)");
    assert_eq!(
        wrap_query("SELECT 1 ;\n ;  "),
        "SELECT * FROM (\nSELECT 1\n)"
    );
    // A line comment ends before the closing parenthesis.
    assert_eq!(
        wrap_query("SELECT 1 -- note"),
        "SELECT * FROM (\nSELECT 1 -- note\n)"
    );
}

#[test]
fn a_wrapped_statement_that_is_not_a_query_fails() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("out.parquet").display().to_string();
    let conn = Connection::open_in_memory().unwrap();
    for sql in [
        format!(
            "COPY (SELECT 1) TO {} (FORMAT parquet)",
            quote_text(&target)
        ),
        "CREATE TABLE t (a INT)".to_owned(),
        "ATTACH ':memory:' AS other".to_owned(),
        "SET threads = 1".to_owned(),
    ] {
        assert!(conn.execute_batch(&wrap_query(&sql)).is_err(), "{sql}");
    }
    assert!(!dir.path().join("out.parquet").exists());
    for sql in [
        "SELECT 1",
        "FROM range(3)",
        "WITH t AS (SELECT 1) SELECT * FROM t",
        "VALUES (1)",
    ] {
        assert!(conn.execute_batch(&wrap_query(sql)).is_ok(), "{sql}");
    }
}
