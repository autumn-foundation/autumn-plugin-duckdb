//! Parses DuckDB memory text, for example `256MiB`, into bytes.
//!
//! The fleet counts the memory of each open database. It reads the count from `memory_limit`.
//!
//! # Contract
//!
//! - The text is a number, then a unit. Spaces can come before, between and after them.
//! - The number has digits and one optional `.` with digits after it.
//! - The units are `B`, `KB`, `MB`, `GB`, `TB` (powers of 1000) and `KiB`, `MiB`, `GiB`, `TiB` (powers of 1024).
//!   Case is not important. The long names (`megabytes`) and the short names (`m`) of DuckDB are also units.
//! - The result is the number times the unit, rounded down. It is the DuckDB value.
//! - Other text gives `None`: no unit, a sign, an exponent, a percent, `none` or a value above `u64::MAX`.

/// Returns the bytes of DuckDB memory text, or `None` if the text is not valid.
pub(crate) fn parse(text: &str) -> Option<u64> {
    let _ = text;
    None
}

#[cfg(test)]
mod tests;
