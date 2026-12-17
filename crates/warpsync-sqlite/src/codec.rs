use crate::error::SqliteError;
use crate::schema::ColumnType;
use rusqlite::types::{ToSqlOutput, Value as RusqliteValue, ValueRef};
use rusqlite::ToSql;
use serde_json::Value as JsonValue;

/// Typed SQL parameter value for parameterized queries (`query_rows`, `subscribe`).
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Boolean(bool),
    Blob(Vec<u8>),
}

impl ToSql for SqlValue {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        match self {
            SqlValue::Null => Ok(ToSqlOutput::Owned(RusqliteValue::Null)),
            SqlValue::Integer(i) => Ok(ToSqlOutput::Owned(RusqliteValue::Integer(*i))),
            SqlValue::Real(f) => Ok(ToSqlOutput::Owned(RusqliteValue::Real(*f))),
            SqlValue::Text(s) => Ok(ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes()))),
            SqlValue::Boolean(b) => {
                Ok(ToSqlOutput::Owned(RusqliteValue::Integer(if *b { 1 } else { 0 })))
            }
            SqlValue::Blob(bytes) => Ok(ToSqlOutput::Borrowed(ValueRef::Blob(bytes.as_slice()))),
        }
    }
}

/// Converts a JSON field value into a borrowed-when-possible SQLite `ToSqlOutput` according to
/// the declared `ColumnType`. Avoids heap `String` clones for `ColumnType::Text` values.
pub(crate) fn json_to_sql_output<'a>(
    table: &str,
    column: &str,
    col_type: ColumnType,
    value: &'a JsonValue,
) -> Result<ToSqlOutput<'a>, SqliteError> {
    if value.is_null() {
        return Ok(ToSqlOutput::Owned(RusqliteValue::Null));
    }

    match col_type {
        ColumnType::Text => match value {
            JsonValue::String(s) => Ok(ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes()))),
            other => Err(SqliteError::TypeMismatch {
                table: table.to_string(),
                column: column.to_string(),
                detail: format!("expected string for Text column, got {other}"),
            }),
        },
        ColumnType::Integer => match value {
            JsonValue::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(ToSqlOutput::Owned(RusqliteValue::Integer(i)))
                } else if let Some(u) = n.as_u64() {
                    let i = i64::try_from(u).map_err(|_| SqliteError::TypeMismatch {
                        table: table.to_string(),
                        column: column.to_string(),
                        detail: format!("integer {u} overflows i64"),
                    })?;
                    Ok(ToSqlOutput::Owned(RusqliteValue::Integer(i)))
                } else if let Some(f) = n.as_f64() {
                    // JavaScript / N-API passes integer numbers > i32::MAX (e.g. epoch ms)
                    // as float-backed `serde_json::Number`s like `1769000000000.0`.
                    if f.is_finite()
                        && f.fract() == 0.0
                        && f >= (i64::MIN as f64)
                        && f < 9_223_372_036_854_775_808.0
                    {
                        Ok(ToSqlOutput::Owned(RusqliteValue::Integer(f as i64)))
                    } else {
                        Err(SqliteError::TypeMismatch {
                            table: table.to_string(),
                            column: column.to_string(),
                            detail: format!("expected integer, got non-integer number {n}"),
                        })
                    }
                } else {
                    Err(SqliteError::TypeMismatch {
                        table: table.to_string(),
                        column: column.to_string(),
                        detail: format!("expected integer, got non-integer number {n}"),
                    })
                }
            }
            JsonValue::String(s) => {
                if let Some(ms) = parse_iso8601_epoch_ms(s) {
                    Ok(ToSqlOutput::Owned(RusqliteValue::Integer(ms.round() as i64)))
                } else {
                    Err(SqliteError::TypeMismatch {
                        table: table.to_string(),
                        column: column.to_string(),
                        detail: format!("expected integer, got {value}"),
                    })
                }
            }
            other => Err(SqliteError::TypeMismatch {
                table: table.to_string(),
                column: column.to_string(),
                detail: format!("expected integer, got {other}"),
            }),
        },
        ColumnType::Real => match value {
            JsonValue::Number(n) => {
                let f = n.as_f64().ok_or_else(|| SqliteError::TypeMismatch {
                    table: table.to_string(),
                    column: column.to_string(),
                    detail: format!("number {n} cannot be represented as f64"),
                })?;
                Ok(ToSqlOutput::Owned(RusqliteValue::Real(f)))
            }
            JsonValue::String(s) => {
                if let Some(ms) = parse_iso8601_epoch_ms(s) {
                    Ok(ToSqlOutput::Owned(RusqliteValue::Real(ms)))
                } else {
                    Err(SqliteError::TypeMismatch {
                        table: table.to_string(),
                        column: column.to_string(),
                        detail: format!("expected number for Real column, got {value}"),
                    })
                }
            }
            other => Err(SqliteError::TypeMismatch {
                table: table.to_string(),
                column: column.to_string(),
                detail: format!("expected number for Real column, got {other}"),
            }),
        },
        ColumnType::Boolean => match value {
            JsonValue::Bool(b) => Ok(ToSqlOutput::Owned(RusqliteValue::Integer(if *b {
                1
            } else {
                0
            }))),
            other => Err(SqliteError::TypeMismatch {
                table: table.to_string(),
                column: column.to_string(),
                detail: format!("expected boolean, got {other}"),
            }),
        },
        ColumnType::Json => {
            let encoded = serde_json::to_string(value)?;
            Ok(ToSqlOutput::Owned(RusqliteValue::Text(encoded)))
        }
        ColumnType::Blob => match value {
            JsonValue::String(b64) => {
                let bytes = base64_decode(b64).ok_or_else(|| SqliteError::InvalidBase64 {
                    table: table.to_string(),
                    column: column.to_string(),
                })?;
                Ok(ToSqlOutput::Owned(RusqliteValue::Blob(bytes)))
            }
            JsonValue::Array(items) => {
                let mut bytes = Vec::with_capacity(items.len());
                for item in items {
                    let Some(v) = item.as_u64() else {
                        return Err(SqliteError::TypeMismatch {
                            table: table.to_string(),
                            column: column.to_string(),
                            detail: format!("expected byte (0..=255) in Blob array, got {item}"),
                        });
                    };
                    let b = u8::try_from(v).map_err(|_| SqliteError::TypeMismatch {
                        table: table.to_string(),
                        column: column.to_string(),
                        detail: format!("byte value {v} out of range 0..=255"),
                    })?;
                    bytes.push(b);
                }
                Ok(ToSqlOutput::Owned(RusqliteValue::Blob(bytes)))
            }
            other => Err(SqliteError::TypeMismatch {
                table: table.to_string(),
                column: column.to_string(),
                detail: format!("expected base64 string or byte array for Blob, got {other}"),
            }),
        },
    }
}

/// Converts a JSON field value into a SQLite value according to the declared `ColumnType`.
pub fn json_to_sqlite(
    table: &str,
    column: &str,
    col_type: ColumnType,
    value: &JsonValue,
) -> Result<RusqliteValue, SqliteError> {
    match json_to_sql_output(table, column, col_type, value)? {
        ToSqlOutput::Owned(v) => Ok(v),
        ToSqlOutput::Borrowed(v) => Ok(v.into()),
        _ => unreachable!("json_to_sql_output only produces Owned or Borrowed"),
    }
}

/// Converts a SQLite `ValueRef` back to `serde_json::Value` using the known schema `ColumnType`.
pub fn sqlite_to_json_typed(
    col_type: ColumnType,
    value: ValueRef<'_>,
) -> Result<JsonValue, SqliteError> {
    match value {
        ValueRef::Null => Ok(JsonValue::Null),
        ValueRef::Integer(i) => match col_type {
            ColumnType::Boolean => Ok(JsonValue::Bool(i != 0)),
            ColumnType::Real => Ok(serde_json::Number::from_f64(i as f64)
                .map(JsonValue::Number)
                .unwrap_or(JsonValue::Null)),
            _ => Ok(JsonValue::Number(i.into())),
        },
        ValueRef::Real(f) => Ok(serde_json::Number::from_f64(f)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null)),
        ValueRef::Text(bytes) => match col_type {
            ColumnType::Json => match serde_json::from_slice(bytes) {
                Ok(val) => Ok(val),
                Err(err) => match std::str::from_utf8(bytes) {
                    Ok(_) => Err(err.into()),
                    Err(_) => {
                        let s = String::from_utf8_lossy(bytes);
                        Ok(serde_json::from_str(&s)?)
                    }
                },
            },
            _ => {
                let s = match std::str::from_utf8(bytes) {
                    Ok(s) => s.to_owned(),
                    Err(_) => String::from_utf8_lossy(bytes).into_owned(),
                };
                Ok(JsonValue::String(s))
            }
        },
        ValueRef::Blob(bytes) => Ok(JsonValue::String(base64_encode(bytes))),
    }
}

/// Converts a SQLite `ValueRef` directly into a standard raw SQLite JSON scalar:
/// - `NULL` -> `null`
/// - `INTEGER` -> JSON integer (including booleans stored as `0`/`1`)
/// - `REAL` -> JSON float (non-finite -> `null`)
/// - `TEXT` -> JSON string (including JSON columns stored as raw text)
/// - `BLOB` -> base64-encoded JSON string
pub fn sqlite_to_raw_json(value: ValueRef<'_>) -> JsonValue {
    match value {
        ValueRef::Null => JsonValue::Null,
        ValueRef::Integer(i) => JsonValue::Number(i.into()),
        ValueRef::Real(f) => serde_json::Number::from_f64(f)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        ValueRef::Text(b) => JsonValue::String(
            std::str::from_utf8(b)
                .map(str::to_owned)
                .unwrap_or_else(|_| String::from_utf8_lossy(b).into_owned()),
        ),
        ValueRef::Blob(b) => JsonValue::String(base64_encode(b)),
    }
}

/// Parses an optional SQLite column declared type into a special `ColumnType` override for
/// dynamic `SELECT` decoding without allocating.
pub(crate) fn parse_dynamic_decl_type(decl_type: Option<&str>) -> Option<ColumnType> {
    let dt = decl_type?;
    if dt.eq_ignore_ascii_case("BOOLEAN") {
        Some(ColumnType::Boolean)
    } else if dt.eq_ignore_ascii_case("JSON_TEXT") || dt.eq_ignore_ascii_case("JSON") {
        Some(ColumnType::Json)
    } else if dt.eq_ignore_ascii_case("REAL") {
        Some(ColumnType::Real)
    } else if dt.eq_ignore_ascii_case("BLOB") {
        Some(ColumnType::Blob)
    } else {
        None
    }
}

/// Converts a SQLite `ValueRef` using a pre-parsed optional `ColumnType` override.
pub(crate) fn sqlite_to_json_with_opt_type(
    col_type: Option<ColumnType>,
    value: ValueRef<'_>,
) -> Result<JsonValue, SqliteError> {
    if let Some(ct) = col_type {
        return sqlite_to_json_typed(ct, value);
    }

    Ok(sqlite_to_raw_json(value))
}

/// Converts a SQLite `ValueRef` from an arbitrary `SELECT` statement using its optional declared type.
pub fn sqlite_to_json_dynamic(
    decl_type: Option<&str>,
    value: ValueRef<'_>,
) -> Result<JsonValue, SqliteError> {
    sqlite_to_json_with_opt_type(parse_dynamic_decl_type(decl_type), value)
}

/// Streams a SQLite `ValueRef` directly as a JSON value into `out` without allocating
/// an intermediate `serde_json::Value` or re-parsing `ColumnType::Json` columns.
pub(crate) fn write_sqlite_val_as_json(
    col_type: ColumnType,
    value: ValueRef<'_>,
    out: &mut Vec<u8>,
) -> Result<(), SqliteError> {
    use std::io::Write as _;
    match value {
        ValueRef::Null => {
            out.extend_from_slice(b"null");
            Ok(())
        }
        ValueRef::Integer(i) => match col_type {
            ColumnType::Boolean => {
                out.extend_from_slice(if i != 0 { b"true" } else { b"false" });
                Ok(())
            }
            ColumnType::Real => {
                let f = i as f64;
                if f.is_finite() {
                    serde_json::to_writer(&mut *out, &f)?;
                } else {
                    out.extend_from_slice(b"null");
                }
                Ok(())
            }
            _ => {
                let _ = write!(out, "{i}");
                Ok(())
            }
        },
        ValueRef::Real(f) => {
            if f.is_finite() {
                serde_json::to_writer(&mut *out, &f)?;
            } else {
                out.extend_from_slice(b"null");
            }
            Ok(())
        }
        ValueRef::Text(bytes) => match col_type {
            ColumnType::Json => {
                if bytes.is_empty() {
                    out.extend_from_slice(b"null");
                } else {
                    out.extend_from_slice(bytes);
                }
                Ok(())
            }
            _ => {
                match std::str::from_utf8(bytes) {
                    Ok(s) => serde_json::to_writer(&mut *out, s)?,
                    Err(_) => {
                        let s = String::from_utf8_lossy(bytes);
                        serde_json::to_writer(&mut *out, &*s)?;
                    }
                }
                Ok(())
            }
        },
        ValueRef::Blob(bytes) => {
            let b64 = base64_encode(bytes);
            serde_json::to_writer(&mut *out, &b64)?;
            Ok(())
        }
    }
}

const B64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard RFC 4648 base64 encoding.
pub fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;

        out.push(B64_TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(B64_TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64_TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(B64_TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// Standard RFC 4648 base64 decoding.
pub fn base64_decode(input: &str) -> Option<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.is_empty() {
        return Some(Vec::new());
    }
    if !bytes.len().is_multiple_of(4) {
        return None;
    }

    fn val(c: u8) -> Option<u32> {
        match c {
            b'A'..=b'Z' => Some((c - b'A') as u32),
            b'a'..=b'z' => Some((c - b'a' + 26) as u32),
            b'0'..=b'9' => Some((c - b'0' + 52) as u32),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }

    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for (idx, chunk) in bytes.as_chunks::<4>().0.iter().enumerate() {
        let is_last = idx + 1 == bytes.len() / 4;
        let v0 = val(chunk[0])?;
        let v1 = val(chunk[1])?;
        if chunk[2] == b'=' {
            if !is_last || chunk[3] != b'=' {
                return None;
            }
            let triple = (v0 << 18) | (v1 << 12);
            out.push(((triple >> 16) & 0xff) as u8);
        } else if chunk[3] == b'=' {
            if !is_last {
                return None;
            }
            let v2 = val(chunk[2])?;
            let triple = (v0 << 18) | (v1 << 12) | (v2 << 6);
            out.push(((triple >> 16) & 0xff) as u8);
            out.push(((triple >> 8) & 0xff) as u8);
        } else {
            let v2 = val(chunk[2])?;
            let v3 = val(chunk[3])?;
            let triple = (v0 << 18) | (v1 << 12) | (v2 << 6) | v3;
            out.push(((triple >> 16) & 0xff) as u8);
            out.push(((triple >> 8) & 0xff) as u8);
            out.push((triple & 0xff) as u8);
        }
    }
    Some(out)
}

/// Parses an ISO-8601 / RFC 3339 timestamp string with explicit UTC offset
/// (`YYYY-MM-DD[T| ]HH:MM:SS[.fraction](Z|[+-]HH[:MM])`) into Unix epoch milliseconds.
///
/// Sub-second fractional digits are truncated cleanly to millisecond precision (matching
/// JavaScript `Date.parse` and Postgres `to_jsonb(timestamptz)` round-trips).
pub fn parse_iso8601_epoch_ms(s: &str) -> Option<f64> {
    let bytes = s.as_bytes();
    // Minimum valid format: "YYYY-MM-DDTHH:MM:SSZ" (20 bytes).
    if bytes.len() < 20 {
        return None;
    }

    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't' | b' ')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }

    let year = parse_ascii_u32(&bytes[0..4])? as i64;
    let month = parse_ascii_u32(&bytes[5..7])?;
    let day = parse_ascii_u32(&bytes[8..10])?;
    let hour = parse_ascii_u32(&bytes[11..13])?;
    let minute = parse_ascii_u32(&bytes[14..16])?;
    let second = parse_ascii_u32(&bytes[17..19])?;

    if !(1..=12).contains(&month) {
        return None;
    }
    if day == 0 || day > days_in_month(year, month) {
        return None;
    }
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }

    let mut pos = 19;
    let mut frac_ms: i64 = 0;
    if pos < bytes.len() && bytes[pos] == b'.' {
        pos += 1;
        let frac_start = pos;
        let mut scale = 100i64;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            if scale > 0 {
                frac_ms += ((bytes[pos] - b'0') as i64) * scale;
                scale /= 10;
            }
            pos += 1;
        }
        if pos == frac_start {
            return None;
        }
    }

    let tz = &bytes[pos..];
    let offset_secs: i64 = match tz {
        [b'Z'] | [b'z'] => 0,
        [sign @ (b'+' | b'-'), h1, h2] => {
            let tz_h = parse_ascii_u32(&[*h1, *h2])?;
            if tz_h > 23 {
                return None;
            }
            let mag = (tz_h as i64) * 3600;
            if *sign == b'-' { -mag } else { mag }
        }
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2]
        | [sign @ (b'+' | b'-'), h1, h2, m1, m2] => {
            let tz_h = parse_ascii_u32(&[*h1, *h2])?;
            let tz_m = parse_ascii_u32(&[*m1, *m2])?;
            if tz_h > 23 || tz_m > 59 {
                return None;
            }
            let mag = (tz_h as i64) * 3600 + (tz_m as i64) * 60;
            if *sign == b'-' { -mag } else { mag }
        }
        _ => return None,
    };

    let days = days_from_civil(year, month, day);
    let local_secs = days
        .checked_mul(86_400)?
        .checked_add((hour as i64) * 3600 + (minute as i64) * 60 + (second as i64))?;
    let utc_secs = local_secs.checked_sub(offset_secs)?;
    let total_ms = utc_secs.checked_mul(1000)?.checked_add(frac_ms)?;
    Some(total_ms as f64)
}

#[inline]
fn parse_ascii_u32(bytes: &[u8]) -> Option<u32> {
    let mut val = 0u32;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val * 10 + (b - b'0') as u32;
    }
    Some(val)
}

#[inline]
fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

#[inline]
fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant's exact Gregorian civil-date-to-days-since-Unix-epoch formula.
#[inline]
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_iso8601_epoch_ms_handles_standard_and_postgres_formats() {
        assert_eq!(parse_iso8601_epoch_ms("1970-01-01T00:00:00Z"), Some(0.0));
        assert_eq!(parse_iso8601_epoch_ms("1970-01-01T00:00:00z"), Some(0.0));
        assert_eq!(
            parse_iso8601_epoch_ms("1970-01-01 00:00:00+00"),
            Some(0.0)
        );
        assert_eq!(
            parse_iso8601_epoch_ms("1970-01-01T00:00:00.000+00:00"),
            Some(0.0)
        );
        // 2026-12-16T23:45:00.123456+00:00 -> 1797464700123 ms
        assert_eq!(
            parse_iso8601_epoch_ms("2026-12-16T23:45:00.123456+00:00"),
            Some(1_797_464_700_123.0)
        );
        // Space separator and short +00 offset (Postgres text format)
        assert_eq!(
            parse_iso8601_epoch_ms("2026-12-16 23:45:00+00"),
            Some(1_797_464_700_000.0)
        );
        // 1-digit and 2-digit fractional seconds
        assert_eq!(
            parse_iso8601_epoch_ms("1970-01-01T00:00:00.5Z"),
            Some(500.0)
        );
        assert_eq!(
            parse_iso8601_epoch_ms("1970-01-01T00:00:00.05Z"),
            Some(50.0)
        );
        // Leap day 2024-02-29T12:00:00Z -> 19782 * 86400 + 43200 = 1709208000 s
        assert_eq!(
            parse_iso8601_epoch_ms("2024-02-29T12:00:00Z"),
            Some(1_709_208_000_000.0)
        );
        // Negative offset (-05:00): 1969-12-31T19:00:00-05:00 == 1970-01-01T00:00:00Z
        assert_eq!(
            parse_iso8601_epoch_ms("1969-12-31T19:00:00-05:00"),
            Some(0.0)
        );
        // Positive offset (+05:30): 1970-01-01T05:30:00+05:30 == 1970-01-01T00:00:00Z
        assert_eq!(
            parse_iso8601_epoch_ms("1970-01-01T05:30:00+05:30"),
            Some(0.0)
        );
        // Compact offset (+0530)
        assert_eq!(
            parse_iso8601_epoch_ms("1970-01-01T05:30:00+0530"),
            Some(0.0)
        );
        // Pre-epoch with fractional seconds
        assert_eq!(
            parse_iso8601_epoch_ms("1969-12-31T23:59:59.500Z"),
            Some(-500.0)
        );
    }

    #[test]
    fn parse_iso8601_epoch_ms_rejects_invalid_strings() {
        for bad in [
            "",
            "not-a-timestamp",
            "1234567890",
            "2026-12-16",
            "2026-12-16T23:45:00", // missing timezone
            "2023-02-29T12:00:00Z", // non-leap year Feb 29
            "2024-02-30T12:00:00Z",
            "2024-04-31T12:00:00Z",
            "2024-13-01T00:00:00Z",
            "2024-00-01T00:00:00Z",
            "2024-01-01T24:00:00Z",
            "2024-01-01T00:60:00Z",
            "2024-01-01T00:00:60Z",
            "2024-01-01T00:00:00.Z",
            "2024-01-01T00:00:00.12xZ",
            "2024-01-01T00:00:00+25:00",
            "2024-01-01T00:00:00+00:60",
            "2024-01-01T00:00:00Z trailing",
        ] {
            assert_eq!(
                parse_iso8601_epoch_ms(bad),
                None,
                "expected None for invalid timestamp {bad:?}"
            );
        }
    }

    #[test]
    fn json_to_sqlite_coerces_iso8601_for_real_and_integer_and_rejects_non_timestamps() {
        let ts = json!("2026-12-16T23:45:00.123456+00:00");
        assert_eq!(
            json_to_sqlite("items", "created_at", ColumnType::Real, &ts).unwrap(),
            RusqliteValue::Real(1_797_464_700_123.0)
        );
        assert_eq!(
            json_to_sqlite("items", "created_at", ColumnType::Integer, &ts).unwrap(),
            RusqliteValue::Integer(1_797_464_700_123)
        );

        let non_ts = json!("hello world");
        assert!(matches!(
            json_to_sqlite("items", "created_at", ColumnType::Real, &non_ts),
            Err(SqliteError::TypeMismatch { .. })
        ));
        assert!(matches!(
            json_to_sqlite("items", "created_at", ColumnType::Integer, &non_ts),
            Err(SqliteError::TypeMismatch { .. })
        ));
    }

    #[test]
    fn sqlite_to_raw_json_maps_all_storage_classes_without_coercion() {
        assert_eq!(sqlite_to_raw_json(ValueRef::Null), JsonValue::Null);
        assert_eq!(sqlite_to_raw_json(ValueRef::Integer(0)), json!(0));
        assert_eq!(sqlite_to_raw_json(ValueRef::Integer(1)), json!(1));
        assert_eq!(sqlite_to_raw_json(ValueRef::Integer(-42)), json!(-42));
        assert_eq!(sqlite_to_raw_json(ValueRef::Real(3.5)), json!(3.5));
        assert_eq!(sqlite_to_raw_json(ValueRef::Real(f64::NAN)), JsonValue::Null);
        assert_eq!(
            sqlite_to_raw_json(ValueRef::Text(br#"{"a":1}"#)),
            json!(r#"{"a":1}"#)
        );
        assert_eq!(
            sqlite_to_raw_json(ValueRef::Blob(b"hello")),
            json!("aGVsbG8=")
        );
    }
}
