//! Postgres-backed slice authorization rules (`slice_auth_sql`) for identity-only JWTs.

use crate::error::{validate_filter_sql, validate_identifier, PgSyncError};
use deadpool_postgres::Pool;
use std::collections::BTreeMap;
use tokio_postgres::types::{ToSql, Type};
use warpsync_protocol::SliceId;

#[derive(Debug, Clone, PartialEq, Eq)]
struct CompiledAuthRule {
    wrapped_sql: String,
    max_param: usize,
    param_types: Vec<Type>,
}

impl CompiledAuthRule {
    fn compile(sql: &str) -> Result<Self, PgSyncError> {
        validate_filter_sql(sql)?;
        let max_param = scan_max_param(sql)?;
        let trimmed = sql.trim();
        Ok(Self {
            wrapped_sql: format!("SELECT EXISTS ({trimmed})"),
            max_param,
            param_types: vec![Type::TEXT; max_param],
        })
    }
}

/// Validated, precompiled SQL authorization rules keyed by exact slice, slice prefix, or `"*"`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PostgresSliceAuthRules {
    prefix_rules: BTreeMap<String, CompiledAuthRule>,
    exact_rules: BTreeMap<String, CompiledAuthRule>,
    default_rule: Option<CompiledAuthRule>,
}

impl PostgresSliceAuthRules {
    /// Parses and validates a map of `slice_auth_sql` rules:
    /// - `"*"` sets the fallback default rule.
    /// - Keys containing `':'` register exact-slice rules.
    /// - Other keys must be valid SQL identifiers and register prefix rules (matched against the
    ///   segment before the first `':'`, or the whole slice when it contains no `':'`).
    pub fn from_map(rules: &BTreeMap<String, String>) -> Result<Self, PgSyncError> {
        let mut parsed = Self::default();
        for (key, sql) in rules {
            let compiled = CompiledAuthRule::compile(sql)?;
            if key == "*" {
                parsed.default_rule = Some(compiled);
            } else if key.contains(':') {
                if key.trim().is_empty() || key.contains('\0') {
                    return Err(PgSyncError::InvalidSpec(format!(
                        "invalid exact slice_auth_sql key {key:?}"
                    )));
                }
                parsed.exact_rules.insert(key.clone(), compiled);
            } else {
                validate_identifier(key)?;
                parsed.prefix_rules.insert(key.clone(), compiled);
            }
        }
        Ok(parsed)
    }

    /// Returns `true` if no authorization rules are configured.
    pub fn is_empty(&self) -> bool {
        self.prefix_rules.is_empty() && self.exact_rules.is_empty() && self.default_rule.is_none()
    }

    fn resolve(&self, slice: &SliceId) -> Option<&CompiledAuthRule> {
        if let Some(rule) = self.exact_rules.get(&slice.0) {
            return Some(rule);
        }
        let prefix = slice.0.split_once(':').map(|(p, _)| p).unwrap_or(&slice.0);
        if let Some(rule) = self.prefix_rules.get(prefix) {
            return Some(rule);
        }
        self.default_rule.as_ref()
    }
}

/// Executes parameterized `SELECT EXISTS (...)` slice authorization checks against Postgres.
#[derive(Clone)]
pub struct PostgresSliceAuthorizer {
    pool: Pool,
    rules: PostgresSliceAuthRules,
}

impl PostgresSliceAuthorizer {
    /// Creates a new [`PostgresSliceAuthorizer`] backed by `pool` and validated `rules`.
    pub fn new(pool: Pool, rules: PostgresSliceAuthRules) -> Self {
        Self { pool, rules }
    }

    /// Returns the compiled authorization rules.
    pub fn rules(&self) -> &PostgresSliceAuthRules {
        &self.rules
    }

    /// Evaluates whether `subject` is authorized to access `slice`.
    ///
    /// Fails closed (`Ok(false)`) when no rule matches `slice` or when `slice` does not supply
    /// the expected number of colon-delimited parameter segments.
    pub async fn authorize_slice(
        &self,
        subject: &str,
        slice: &SliceId,
    ) -> Result<bool, PgSyncError> {
        let Some(rule) = self.rules.resolve(slice) else {
            return Ok(false);
        };
        let Some(values) = bind_params(rule.max_param, subject, slice) else {
            return Ok(false);
        };

        let client = self.pool.get().await?;
        let stmt = client
            .prepare_typed_cached(&rule.wrapped_sql, &rule.param_types)
            .await?;
        let params: Vec<&(dyn ToSql + Sync)> =
            values.iter().map(|v| v as &(dyn ToSql + Sync)).collect();
        let row = client.query_one(&stmt, &params).await?;
        Ok(row.get::<_, bool>(0))
    }
}

fn bind_params<'a>(max_param: usize, subject: &'a str, slice: &'a SliceId) -> Option<Vec<&'a str>> {
    match max_param {
        0 => Some(Vec::new()),
        1 => Some(vec![subject]),
        2 => {
            let (_, suffix) = slice.0.split_once(':')?;
            Some(vec![subject, suffix])
        }
        n => {
            let (_, suffix) = slice.0.split_once(':')?;
            let parts: Vec<&str> = suffix.split(':').collect();
            if parts.len() != n - 1 {
                return None;
            }
            let mut vals = Vec::with_capacity(n);
            vals.push(subject);
            vals.extend(parts);
            Some(vals)
        }
    }
}

/// Scans SQL text outside single-quoted string literals, double-quoted identifiers, and
/// dollar-quoted string literals (`$$...$$` / `$tag$...$tag$`) to determine the highest
/// `$N` positional parameter index referenced.
fn scan_max_param(sql: &str) -> Result<usize, PgSyncError> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut max_param = 0usize;

    while i < len {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < len {
                    if bytes[i] == b'\'' {
                        if i + 1 < len && bytes[i + 1] == b'\'' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'"' => {
                i += 1;
                while i < len {
                    if bytes[i] == b'"' {
                        if i + 1 < len && bytes[i + 1] == b'"' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'$' => {
                if i + 1 < len && bytes[i + 1] == b'$' {
                    // Anonymous dollar-quoted string `$$...$$`.
                    i += 2;
                    if let Some(rel) = find_subslice(&bytes[i..], b"$$") {
                        i += rel + 2;
                    } else {
                        i = len;
                    }
                } else if i + 1 < len
                    && (bytes[i + 1].is_ascii_alphabetic() || bytes[i + 1] == b'_')
                {
                    // Tagged dollar-quoted string `$tag$...$tag$`.
                    let mut end = i + 2;
                    while end < len
                        && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_')
                    {
                        end += 1;
                    }
                    if end < len && bytes[end] == b'$' {
                        let delim = &bytes[i..=end];
                        i = end + 1;
                        if let Some(rel) = find_subslice(&bytes[i..], delim) {
                            i += rel + delim.len();
                        } else {
                            i = len;
                        }
                    } else {
                        i += 1;
                    }
                } else if i + 1 < len && bytes[i + 1].is_ascii_digit() {
                    let start = i + 1;
                    let mut end = start;
                    while end < len && bytes[end].is_ascii_digit() {
                        end += 1;
                    }
                    let num_str = &sql[start..end];
                    let idx: usize = num_str.parse().map_err(|_| {
                        PgSyncError::InvalidSpec(format!(
                            "invalid SQL parameter placeholder ${num_str}"
                        ))
                    })?;
                    if idx == 0 {
                        return Err(PgSyncError::InvalidSpec(
                            "SQL parameter placeholder $0 is invalid (Postgres parameters start at $1)"
                                .into(),
                        ));
                    }
                    if idx > max_param {
                        max_param = idx;
                    }
                    i = end;
                } else {
                    i += 1;
                }
            }
            _ => {
                i += 1;
            }
        }
    }

    Ok(max_param)
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_placeholders_and_ignores_quoted_literals() {
        assert_eq!(scan_max_param("SELECT true").unwrap(), 0);
        assert_eq!(
            scan_max_param("SELECT 1 FROM users WHERE id = $1").unwrap(),
            1
        );
        assert_eq!(
            scan_max_param(
                "SELECT 1 FROM memberships WHERE user_id = $1::uuid AND workspace_id = $2::uuid"
            )
            .unwrap(),
            2
        );
        assert_eq!(
            scan_max_param(
                "SELECT 1 FROM thread_months WHERE user_id = $1 AND thread_id = $2 AND month = $3"
            )
            .unwrap(),
            3
        );
        // Ignore single-quoted literals (including escaped quotes), double-quoted identifiers,
        // and dollar-quoted literals.
        assert_eq!(
            scan_max_param(
                "SELECT 1 FROM memberships WHERE user_id = $1 AND note = '$2 ''$9''' AND \"col$5\" = $$not $7$$ AND tag = $tag$also $8$tag$"
            )
            .unwrap(),
            1
        );
        // $0 is invalid in Postgres.
        assert!(scan_max_param("SELECT $0").is_err());
    }

    #[test]
    fn parses_exact_prefix_and_default_rules_and_rejects_unsafe_sql() {
        let mut map = BTreeMap::new();
        map.insert("*".into(), "SELECT 1 FROM users WHERE id = $1".into());
        map.insert(
            "workspace".into(),
            "SELECT 1 FROM memberships WHERE user_id = $1 AND workspace_id = $2".into(),
        );
        map.insert("catalog:public".into(), "SELECT true".into());
        map.insert(
            "turn_month".into(),
            "SELECT 1 FROM turns WHERE user_id = $1 AND thread_id = $2 AND month = $3".into(),
        );

        let rules = PostgresSliceAuthRules::from_map(&map).unwrap();
        assert!(!rules.is_empty());

        // Exact match takes precedence over prefix and default.
        let exact = rules.resolve(&SliceId::new("catalog:public")).unwrap();
        assert_eq!(exact.max_param, 0);
        assert_eq!(exact.wrapped_sql, "SELECT EXISTS (SELECT true)");

        // Prefix match takes precedence over default.
        let ws = rules.resolve(&SliceId::new("workspace:ws1")).unwrap();
        assert_eq!(ws.max_param, 2);

        let tm = rules
            .resolve(&SliceId::new("turn_month:t1:2026-12"))
            .unwrap();
        assert_eq!(tm.max_param, 3);

        // Unmatched prefix falls back to default "*".
        let other = rules.resolve(&SliceId::new("other:abc")).unwrap();
        assert_eq!(other.max_param, 1);

        // Without default rule, unmatched prefix resolves to None (fail closed).
        map.remove("*");
        let strict_rules = PostgresSliceAuthRules::from_map(&map).unwrap();
        assert!(strict_rules.resolve(&SliceId::new("other:abc")).is_none());

        // Unsafe SQL rejected cleanly.
        for bad_sql in [
            "",
            "   ",
            "SELECT 1; DROP TABLE users",
            "SELECT 1 -- comment",
            "SELECT /* block */ 1",
            "SELECT 1\0",
        ] {
            let mut bad = BTreeMap::new();
            bad.insert("workspace".into(), bad_sql.into());
            assert!(
                PostgresSliceAuthRules::from_map(&bad).is_err(),
                "expected rejection for {bad_sql:?}"
            );
        }

        // Invalid prefix key rejected cleanly.
        let mut bad_key = BTreeMap::new();
        bad_key.insert("bad-prefix".into(), "SELECT true".into());
        assert!(PostgresSliceAuthRules::from_map(&bad_key).is_err());
    }

    #[test]
    fn bind_params_fails_closed_on_missing_or_mismatched_slice_segments() {
        let ws = SliceId::new("workspace:ws1");
        let bare = SliceId::new("global");
        let composite = SliceId::new("turn_month:t1:2026-12");
        let composite_with_extra = SliceId::new("turn_month:t1:2026-12:extra");

        assert_eq!(bind_params(0, "alice", &bare), Some(vec![]));
        assert_eq!(bind_params(1, "alice", &bare), Some(vec!["alice"]));
        assert_eq!(bind_params(2, "alice", &ws), Some(vec!["alice", "ws1"]));
        assert_eq!(bind_params(2, "alice", &bare), None);
        // For max_param == 2, suffix after first ':' is kept whole even if it contains ':'.
        assert_eq!(
            bind_params(2, "alice", &composite),
            Some(vec!["alice", "t1:2026-12"])
        );
        // For max_param == 3, suffix must split into exactly 2 colon-separated parts.
        assert_eq!(
            bind_params(3, "alice", &composite),
            Some(vec!["alice", "t1", "2026-12"])
        );
        assert_eq!(bind_params(3, "alice", &ws), None);
        assert_eq!(bind_params(3, "alice", &bare), None);
        assert_eq!(bind_params(3, "alice", &composite_with_extra), None);
    }
}
