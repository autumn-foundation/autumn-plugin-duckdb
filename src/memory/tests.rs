#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use proptest::prelude::*;

use super::*;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;

#[test]
fn binary_units_are_powers_of_1024() {
    assert_eq!(parse("256MiB"), Some(256 * MIB));
    assert_eq!(parse("1KiB"), Some(KIB));
    assert_eq!(parse("2GiB"), Some(2 * GIB));
    assert_eq!(parse("1TiB"), Some(1024 * GIB));
}

#[test]
fn decimal_units_are_powers_of_1000() {
    assert_eq!(parse("10B"), Some(10));
    assert_eq!(parse("3KB"), Some(3_000));
    assert_eq!(parse("2MB"), Some(2_000_000));
    assert_eq!(parse("4GB"), Some(4_000_000_000));
    assert_eq!(parse("1TB"), Some(1_000_000_000_000));
}

#[test]
fn long_and_short_names_are_units() {
    assert_eq!(parse("5 bytes"), Some(5));
    assert_eq!(parse("1 byte"), Some(1));
    assert_eq!(parse("2 kilobytes"), Some(2_000));
    assert_eq!(parse("1 megabyte"), Some(1_000_000));
    assert_eq!(parse("1g"), Some(1_000_000_000));
    assert_eq!(parse("1 t"), Some(1_000_000_000_000));
    assert_eq!(parse("1k"), Some(1_000));
    assert_eq!(parse("1m"), Some(1_000_000));
}

#[test]
fn case_and_spaces_are_not_important() {
    assert_eq!(parse("  256 mib  "), Some(256 * MIB));
    assert_eq!(parse("1gIb"), Some(GIB));
    assert_eq!(parse("\t2 GB\n"), Some(2_000_000_000));
}

#[test]
fn a_fraction_rounds_down() {
    assert_eq!(parse("1.5KiB"), Some(1536));
    assert_eq!(parse("0.5 GB"), Some(500_000_000));
    assert_eq!(parse("1.0001KB"), Some(1000));
}

#[test]
fn bad_text_gives_none() {
    for text in [
        "",
        " ",
        "MiB",
        "256",
        "256 MiB MiB",
        "-1GB",
        "+1GB",
        "1e3MB",
        "80%",
        "none",
        "null",
        "1.GB",
        ".5GB",
        "1..5GB",
        "1 PB",
        "1 Mi B",
        "twelve MB",
        "1,5GB",
    ] {
        assert_eq!(parse(text), None, "{text:?}");
    }
}

#[test]
fn duckdb_refuses_text_with_no_unit() {
    assert!(!duckdb_accepts("5"));
    assert!(duckdb_accepts("5B"));
}

#[test]
fn a_value_that_does_not_fit_gives_none() {
    assert_eq!(parse("16777215 TiB"), Some(16_777_215 << 40));
    assert_eq!(parse("16777216 TiB"), None);
    assert_eq!(parse("99999999999999 TiB"), None);
    assert_eq!(parse(&format!("{}0 B", u64::MAX)), None);
    // The f64 product of `u64::MAX` rounds up to 2^64.
    assert_eq!(parse(&format!("{} B", u64::MAX)), None);
}

/// Returns `true` if DuckDB accepts `text` as `memory_limit`.
fn duckdb_accepts(text: &str) -> bool {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    conn.execute_batch(&format!("SET memory_limit = '{text}'"))
        .is_ok()
}

/// DuckDB shows `memory_limit` as a number and a binary unit, for example `256.0 MiB`.
///
/// A very small limit fails the read. Use a value of some MiB.
fn duckdb_value(text: &str) -> Option<String> {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    let set = format!("SET memory_limit = '{text}'");
    conn.execute_batch(&set).ok()?;
    conn.query_row("SELECT current_setting('memory_limit')", [], |row| {
        row.get::<_, String>(0)
    })
    .ok()
}

#[test]
fn duckdb_shows_the_same_value() {
    for text in ["256MiB", "1GiB", "2GB", "1.5GiB", "300 MB", "64 kib"] {
        let shown = duckdb_value(text).unwrap();
        let ours = parse(text).unwrap();
        let theirs = parse(&shown).unwrap();
        // DuckDB rounds the shown value to one decimal of its unit.
        let unit = if shown.ends_with("GiB") { GIB } else { MIB };
        assert!(
            ours.abs_diff(theirs) <= unit / 10,
            "{text}: {ours} vs {shown}"
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn duckdb_accepts_each_parsed_text(
        number in 1_u32..100_000,
        unit in prop::sample::select(vec!["B", "KB", "MB", "GB", "KiB", "MiB", "GiB", "kb", "mib"]),
        space in prop::bool::ANY,
    ) {
        let text = format!("{number}{}{unit}", if space { " " } else { "" });
        let ours = parse(&text);
        prop_assert!(ours.is_some(), "{}", text);
        prop_assert!(duckdb_accepts(&text), "{}", text);
    }

    #[test]
    fn the_parse_is_the_number_times_the_unit(number in 0_u64..1_000_000, binary in prop::bool::ANY) {
        let (unit, factor) = if binary { ("MiB", MIB) } else { ("MB", 1_000_000) };
        prop_assert_eq!(parse(&format!("{number}{unit}")), Some(number * factor));
    }

    #[test]
    fn any_text_does_not_panic(text in ".{0,24}") {
        let _ = parse(&text);
    }
}

#[test]
fn counted_is_the_ceiling_with_no_figure() {
    assert_eq!(counted(None, 100), 100);
}

#[test]
fn counted_is_the_figure_under_the_ceiling() {
    assert_eq!(counted(Some(40), 100), 40);
    assert_eq!(counted(Some(0), 100), 0);
}

#[test]
fn counted_never_exceeds_the_ceiling() {
    assert_eq!(counted(Some(100), 100), 100);
    assert_eq!(counted(Some(101), 100), 100);
    assert_eq!(counted(Some(u64::MAX), 100), 100);
}

proptest! {
    #[test]
    fn counted_is_the_smaller_value(figure in any::<u64>(), ceiling in any::<u64>()) {
        prop_assert_eq!(counted(Some(figure), ceiling), figure.min(ceiling));
    }
}
