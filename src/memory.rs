//! Parses DuckDB memory text, for example `256MiB`, into bytes.
//!
//! The fleet counts the memory of each open database. The ceiling comes from `memory_limit`.
//!
//! # Contract
//!
//! - The text is a number, then a unit. Spaces can come before, between and after them.
//! - The number has digits and one optional `.` with digits after it.
//! - The units are `B`, `KB`, `MB`, `GB`, `TB` (powers of 1000) and `KiB`, `MiB`, `GiB`, `TiB` (powers of 1024).
//!   Case is not important. The long names (`megabytes`) and the short names (`m`) of DuckDB are also units.
//! - The result is the number times the unit, rounded down. It is the DuckDB value.
//! - Other text gives `None`: no unit, a sign, an exponent, a percent or `none`.
//! - A product of 2^64 or more gives `None`. The product is an `f64`, as in DuckDB.
//! - [`counted`] gives the smaller of the measured figure and the ceiling. With no figure, it gives the ceiling.

/// Returns the bytes of DuckDB memory text, or `None` if the text is not valid.
pub(crate) fn parse(text: &str) -> Option<u64> {
    let text = text.trim();
    let split = text
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(split);
    let factor = factor(&unit.trim_start().to_ascii_lowercase())?;
    let (whole, fraction) = number.split_once('.').unwrap_or((number, "0"));
    let all_digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    if !all_digits(whole) || !all_digits(fraction) {
        return None;
    }
    let value: f64 = number.parse().ok()?;
    // DuckDB multiplies in `f64` and rounds down. The result must fit in `u64`.
    #[allow(clippy::cast_precision_loss, reason = "DuckDB multiplies in f64 too")]
    let bytes = value * factor as f64;
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "the value is finite, not negative and below 2^64"
    )]
    (bytes.is_finite() && bytes < 18_446_744_073_709_551_616.0).then_some(bytes as u64)
}

/// The bytes of one `unit`, in lowercase.
fn factor(unit: &str) -> Option<u64> {
    const K: u64 = 1000;
    const KI: u64 = 1024;
    Some(match unit {
        "b" | "byte" | "bytes" => 1,
        "k" | "kb" | "kilobyte" | "kilobytes" => K,
        "m" | "mb" | "megabyte" | "megabytes" => K.pow(2),
        "g" | "gb" | "gigabyte" | "gigabytes" => K.pow(3),
        "t" | "tb" | "terabyte" | "terabytes" => K.pow(4),
        "kib" => KI,
        "mib" => KI.pow(2),
        "gib" => KI.pow(3),
        "tib" => KI.pow(4),
        _ => return None,
    })
}

/// The bytes that the fleet counts for one database: the measured figure, at most `ceiling`.
///
/// With no figure, it is `ceiling`.
pub(crate) fn counted(measured: Option<u64>, ceiling: u64) -> u64 {
    measured.map_or(ceiling, |figure| figure.min(ceiling))
}

#[cfg(test)]
mod tests;
