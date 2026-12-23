use crate::hub::HubConfig;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
use thiserror::Error;
#[cfg(feature = "channels")]
use warpsync_channels::{ChannelHubConfig, EphemeralConfig};
use warpsync_postgres::{
    PgSyncError, PostgresSliceAuthRules, SnapshotSchema, TableSnapshotSpec,
};
use warpsync_protocol::SliceId;
#[cfg(feature = "yjs")]
use warpsync_yjs::YjsConfig;

/// Errors returned while loading or validating [`AppConfig`].
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config file {path}: {source}")]
    ReadFile {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse JSON config: {0}")]
    ParseJson(#[from] serde_json::Error),
    #[error("invalid environment variable {name}={value:?}: {reason}")]
    InvalidEnv {
        name: &'static str,
        value: String,
        reason: &'static str,
    },
    #[error("missing required database_url (set in config JSON or DATABASE_URL)")]
    MissingDatabaseUrl,
    #[error(
        "missing JWT auth configuration: set either jwt_secret (WARPSYNC_JWT_SECRET) or jwt_public_key_pem (WARPSYNC_JWT_PUBLIC_KEY_PEM)"
    )]
    MissingJwtAuth,
    #[error("invalid retention setting {field}: must be non-negative, got {value}")]
    InvalidRetention { field: &'static str, value: i64 },
    #[error("invalid snapshot schema configuration: {0}")]
    InvalidSchema(#[from] PgSyncError),
}

/// Optional multiplexed binary channel & ephemeral room settings in `warpsync.config.json`.
#[cfg(feature = "channels")]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChannelsAppConfig {
    /// Master switch for binary channels and ephemeral rooms (default `false`).
    #[serde(default)]
    pub enabled: bool,
    /// Maximum binary frame length in bytes (default 4 MiB).
    #[serde(default = "default_channels_max_frame_bytes")]
    pub max_frame_bytes: usize,
    /// Prefixes handled as stateless ephemeral pub/sub rooms (e.g. `["table", "thread-presence"]`).
    #[serde(default)]
    pub ephemeral_prefixes: Vec<String>,
    /// Maps channel prefixes to `slice_auth_sql` rule prefixes (e.g. `"doc" -> "item"`).
    #[serde(default)]
    pub auth_aliases: BTreeMap<String, String>,
    /// Optional webhook receiving inbound ephemeral messages from clients.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbound_webhook_url: Option<String>,
    /// Optional bearer secret sent to `inbound_webhook_url`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_secret: Option<String>,
    /// Timeout for ephemeral webhooks in milliseconds (default 5000).
    #[serde(default = "default_ephemeral_webhook_timeout_ms")]
    pub webhook_timeout_ms: u64,
}

#[cfg(feature = "channels")]
fn default_channels_max_frame_bytes() -> usize {
    warpsync_channels::hub::DEFAULT_MAX_FRAME_BYTES
}

#[cfg(feature = "channels")]
fn default_ephemeral_webhook_timeout_ms() -> u64 {
    5000
}

#[cfg(feature = "channels")]
impl Default for ChannelsAppConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_frame_bytes: default_channels_max_frame_bytes(),
            ephemeral_prefixes: Vec::new(),
            auth_aliases: BTreeMap::new(),
            inbound_webhook_url: None,
            webhook_secret: None,
            webhook_timeout_ms: default_ephemeral_webhook_timeout_ms(),
        }
    }
}

#[cfg(feature = "channels")]
impl ChannelsAppConfig {
    pub fn to_hub_config(&self) -> ChannelHubConfig {
        ChannelHubConfig {
            max_frame_bytes: self.max_frame_bytes,
            auth_aliases: self.auth_aliases.clone(),
        }
    }

    pub fn to_ephemeral_config(&self) -> EphemeralConfig {
        EphemeralConfig {
            prefixes: self.ephemeral_prefixes.clone(),
            inbound_webhook_url: self.inbound_webhook_url.clone(),
            webhook_secret: self.webhook_secret.clone(),
            webhook_timeout_ms: self.webhook_timeout_ms,
        }
    }
}

/// Optional Yjs (`yrs`) module settings in `warpsync.config.json`.
#[cfg(feature = "yjs")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct YjsAppConfig {
    /// Master switch for the `warpsync-yjs` module (default `false`).
    #[serde(default)]
    pub enabled: bool,
    #[serde(flatten)]
    pub config: YjsConfig,
}

/// Declarative specification of one Postgres table included in a synced slice snapshot.
///
/// Supports both legacy single-column fields (`id_column`, `slice_column`) and expressive
/// composite/global/filtered fields (`id_columns`, `slice_columns`, `filter_sql`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableConfig {
    pub table: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id_column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id_columns: Option<Vec<String>>,
    pub columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_columns: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_sql: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub static_slice_value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_table: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub column_expressions: BTreeMap<String, String>,
}

impl TableConfig {
    /// Converts this configuration entry into a validated [`TableSnapshotSpec`].
    pub fn to_snapshot_spec(&self) -> Result<TableSnapshotSpec, PgSyncError> {
        let id_columns = match (&self.id_column, &self.id_columns) {
            (Some(col), Some(cols)) => {
                if cols.len() == 1 && &cols[0] == col {
                    cols.clone()
                } else {
                    return Err(PgSyncError::InvalidSpec(format!(
                        "table {:?} specifies conflicting id_column and id_columns",
                        self.table
                    )));
                }
            }
            (None, Some(cols)) => cols.clone(),
            (Some(col), None) => vec![col.clone()],
            (None, None) => {
                return Err(PgSyncError::InvalidSpec(format!(
                    "table {:?} must specify id_column or id_columns",
                    self.table
                )));
            }
        };

        let slice_columns = match (&self.slice_column, &self.slice_columns) {
            (Some(col), Some(cols)) => {
                if (col.is_empty() && cols.is_empty()) || (cols.len() == 1 && &cols[0] == col) {
                    cols.clone()
                } else {
                    return Err(PgSyncError::InvalidSpec(format!(
                        "table {:?} specifies conflicting slice_column and slice_columns",
                        self.table
                    )));
                }
            }
            (None, Some(cols)) => cols.clone(),
            (Some(col), None) => {
                if col.is_empty() {
                    Vec::new()
                } else {
                    vec![col.clone()]
                }
            }
            (None, None) => Vec::new(),
        };

        let mut spec = TableSnapshotSpec::new_composite(
            self.table.clone(),
            id_columns,
            self.columns.clone(),
            slice_columns,
        )?;
        if let Some(ref filter) = self.filter_sql {
            spec = spec.with_filter_sql(filter.clone())?;
        }
        if let Some(ref val) = self.static_slice_value {
            spec = spec.with_static_slice_value(val.clone())?;
        }
        if let Some(ref target_table) = self.target_table {
            spec = spec.with_target_table(target_table.clone())?;
        }
        for (col, expr) in &self.column_expressions {
            spec = spec.with_column_expression(col.clone(), expr.clone())?;
        }
        Ok(spec)
    }
}

/// Declarative configuration for the standalone WarpSync server binary and runner.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AppConfig {
    #[serde(default = "default_bind_addr")]
    pub bind_addr: String,
    #[serde(default)]
    pub database_url: String,
    #[serde(default)]
    pub jwt_secret: Option<String>,
    #[serde(default)]
    pub jwt_public_key_pem: Option<String>,
    #[serde(default)]
    pub internal_secret: Option<String>,
    #[serde(default = "default_auto_migrate")]
    pub auto_migrate: bool,
    #[serde(default)]
    pub auto_manage_triggers: bool,
    #[serde(default)]
    pub verify_triggers: bool,
    #[serde(default = "default_listen_notify")]
    pub listen_notify: bool,
    #[serde(default = "default_notify_on_write")]
    pub notify_on_write: bool,
    /// Enables multi-node HA coordination (single-leader outbox publishing via Postgres advisory
    /// lock, lock-free read-only follower tailing and snapshots, cluster-wide `sync_revocations`,
    /// and advisory-locked startup DDL / pruning).
    ///
    /// Defaults to `false` so single-node deployments incur zero HA coordination overhead.
    #[serde(default)]
    pub ha_mode: bool,
    /// Graceful shutdown drain window in milliseconds. On SIGTERM/SIGINT, `/readyz` returns `503`
    /// immediately and connected clients are disconnected in staggered waves over this window.
    /// Defaults to `0` (immediate disconnect).
    #[serde(default)]
    pub shutdown_drain_ms: u64,
    /// Interval in milliseconds at which an HA follower retries acquiring the Postgres publisher
    /// leader advisory lock (`ha_mode = true` only, default `1000`).
    #[serde(default = "default_leader_retry_ms")]
    pub leader_retry_ms: u64,
    #[serde(default = "default_ring_capacity")]
    pub ring_capacity: usize,
    #[serde(default = "default_ring_max_bytes")]
    pub ring_max_bytes: usize,
    #[serde(default = "default_snapshot_chunk_size")]
    pub snapshot_chunk_size: usize,
    /// Size in bytes of the parts a large slice's snapshot is read in. A client that loses its
    /// connection continues after the last part it stored.
    #[serde(default = "default_snapshot_part_bytes")]
    pub snapshot_part_bytes: usize,
    #[serde(default = "default_client_queue_capacity")]
    pub client_queue_capacity: usize,
    #[serde(default = "default_fallback_poll_ms")]
    pub fallback_poll_ms: u64,
    #[serde(default = "default_tail_batch_limit")]
    pub tail_batch_limit: usize,
    #[serde(default)]
    pub outbox_retention_secs: Option<i64>,
    #[serde(default)]
    pub settled_request_retention_secs: Option<i64>,
    #[serde(default = "default_prune_interval_secs")]
    pub prune_interval_secs: u64,
    #[serde(default = "default_auth_cache_ttl_secs")]
    pub auth_cache_ttl_secs: u64,
    #[serde(default = "default_auth_cache_max_entries")]
    pub auth_cache_max_entries: usize,
    #[serde(default)]
    pub prefix_slices: BTreeMap<String, Vec<TableConfig>>,
    #[serde(default)]
    pub exact_slices: BTreeMap<String, Vec<TableConfig>>,
    #[serde(default)]
    pub slice_auth_sql: BTreeMap<String, String>,
    #[cfg(feature = "channels")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channels: Option<ChannelsAppConfig>,
    #[cfg(feature = "yjs")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yjs: Option<YjsAppConfig>,
}

fn default_bind_addr() -> String {
    "127.0.0.1:4040".to_string()
}

fn default_auto_migrate() -> bool {
    true
}

fn default_listen_notify() -> bool {
    true
}

fn default_notify_on_write() -> bool {
    true
}

fn default_leader_retry_ms() -> u64 {
    1000
}

fn default_ring_capacity() -> usize {
    1024
}

fn default_ring_max_bytes() -> usize {
    32 * 1024 * 1024
}

fn default_snapshot_chunk_size() -> usize {
    500
}

fn default_snapshot_part_bytes() -> usize {
    warpsync_postgres::DEFAULT_SNAPSHOT_PART_BYTES
}

fn default_client_queue_capacity() -> usize {
    256
}

fn default_fallback_poll_ms() -> u64 {
    2000
}

fn default_tail_batch_limit() -> usize {
    1000
}

fn default_prune_interval_secs() -> u64 {
    60
}

fn default_auth_cache_ttl_secs() -> u64 {
    30
}

fn default_auth_cache_max_entries() -> usize {
    100_000
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            bind_addr: default_bind_addr(),
            database_url: String::new(),
            jwt_secret: None,
            jwt_public_key_pem: None,
            internal_secret: None,
            auto_migrate: default_auto_migrate(),
            auto_manage_triggers: false,
            verify_triggers: false,
            listen_notify: default_listen_notify(),
            notify_on_write: default_notify_on_write(),
            ha_mode: false,
            shutdown_drain_ms: 0,
            leader_retry_ms: default_leader_retry_ms(),
            ring_capacity: default_ring_capacity(),
            ring_max_bytes: default_ring_max_bytes(),
            snapshot_chunk_size: default_snapshot_chunk_size(),
            snapshot_part_bytes: default_snapshot_part_bytes(),
            client_queue_capacity: default_client_queue_capacity(),
            fallback_poll_ms: default_fallback_poll_ms(),
            tail_batch_limit: default_tail_batch_limit(),
            outbox_retention_secs: None,
            settled_request_retention_secs: None,
            prune_interval_secs: default_prune_interval_secs(),
            auth_cache_ttl_secs: default_auth_cache_ttl_secs(),
            auth_cache_max_entries: default_auth_cache_max_entries(),
            prefix_slices: BTreeMap::new(),
            exact_slices: BTreeMap::new(),
            slice_auth_sql: BTreeMap::new(),
            #[cfg(feature = "channels")]
            channels: None,
            #[cfg(feature = "yjs")]
            yjs: None,
        }
    }
}

impl AppConfig {
    /// Parses an [`AppConfig`] from a JSON string.
    pub fn from_json_str(raw: &str) -> Result<Self, ConfigError> {
        Ok(serde_json::from_str(raw)?)
    }

    /// Reads and parses an [`AppConfig`] from a JSON file path.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let raw = std::fs::read_to_string(path).map_err(|source| ConfigError::ReadFile {
            path: path.to_path_buf(),
            source,
        })?;
        Self::from_json_str(&raw)
    }

    /// Loads configuration from an optional file path (falling back to `WARPSYNC_CONFIG` when
    /// `config_path` is `None`) and applies standard environment variable overrides.
    pub fn load(config_path: Option<&Path>) -> Result<Self, ConfigError> {
        let resolved_path: Option<PathBuf> = match config_path {
            Some(p) => Some(p.to_path_buf()),
            None => std::env::var_os("WARPSYNC_CONFIG")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
        };

        let mut cfg = match resolved_path {
            Some(p) => Self::from_file(p)?,
            None => Self::default(),
        };
        cfg.apply_env_overrides()?;
        Ok(cfg)
    }

    /// Applies environment variable overrides from the current process environment:
    /// - `DATABASE_URL`
    /// - `WARPSYNC_BIND`
    /// - `WARPSYNC_JWT_SECRET`
    /// - `WARPSYNC_JWT_PUBLIC_KEY_PEM`
    /// - `WARPSYNC_INTERNAL_SECRET`
    /// - `WARPSYNC_AUTO_MIGRATE`
    pub fn apply_env_overrides(&mut self) -> Result<(), ConfigError> {
        self.apply_env_overrides_with(|key| std::env::var(key).ok())
    }

    fn apply_env_overrides_with<F>(&mut self, get_env: F) -> Result<(), ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(val) = get_env("DATABASE_URL") {
            if !val.is_empty() {
                self.database_url = val;
            }
        }
        if let Some(val) = get_env("WARPSYNC_DATABASE_URL") {
            if !val.is_empty() {
                self.database_url = val;
            }
        }
        if let Some(val) = get_env("WARPSYNC_BIND") {
            if !val.is_empty() {
                self.bind_addr = val;
            }
        }
        if let Some(val) = get_env("WARPSYNC_JWT_SECRET") {
            if !val.is_empty() {
                self.jwt_secret = Some(val);
            }
        }
        if let Some(val) = get_env("WARPSYNC_JWT_PUBLIC_KEY_PEM") {
            if !val.is_empty() {
                let normalized = if !val.contains('\n') && val.contains("\\n") {
                    val.replace("\\n", "\n")
                } else {
                    val
                };
                self.jwt_public_key_pem = Some(normalized);
            }
        }
        if let Some(val) = get_env("WARPSYNC_INTERNAL_SECRET") {
            if !val.is_empty() {
                self.internal_secret = Some(val);
            }
        }
        if let Some(val) = get_env("WARPSYNC_AUTO_MIGRATE") {
            self.auto_migrate = parse_env_bool("WARPSYNC_AUTO_MIGRATE", &val)?;
        }
        if let Some(val) = get_env("WARPSYNC_AUTO_MANAGE_TRIGGERS") {
            self.auto_manage_triggers = parse_env_bool("WARPSYNC_AUTO_MANAGE_TRIGGERS", &val)?;
        }
        if let Some(val) = get_env("WARPSYNC_VERIFY_TRIGGERS") {
            self.verify_triggers = parse_env_bool("WARPSYNC_VERIFY_TRIGGERS", &val)?;
        }
        if let Some(val) = get_env("WARPSYNC_LISTEN_NOTIFY") {
            self.listen_notify = parse_env_bool("WARPSYNC_LISTEN_NOTIFY", &val)?;
        }
        if let Some(val) = get_env("WARPSYNC_NOTIFY_ON_WRITE") {
            self.notify_on_write = parse_env_bool("WARPSYNC_NOTIFY_ON_WRITE", &val)?;
        }
        if let Some(val) = get_env("WARPSYNC_HA_MODE") {
            self.ha_mode = parse_env_bool("WARPSYNC_HA_MODE", &val)?;
        }
        if let Some(val) = get_env("WARPSYNC_SHUTDOWN_DRAIN_MS") {
            self.shutdown_drain_ms = val.trim().parse::<u64>().map_err(|_| ConfigError::InvalidEnv {
                name: "WARPSYNC_SHUTDOWN_DRAIN_MS",
                value: val.clone(),
                reason: "expected non-negative integer",
            })?;
        }
        if let Some(val) = get_env("WARPSYNC_LEADER_RETRY_MS") {
            self.leader_retry_ms = val.trim().parse::<u64>().map_err(|_| ConfigError::InvalidEnv {
                name: "WARPSYNC_LEADER_RETRY_MS",
                value: val.clone(),
                reason: "expected non-negative integer",
            })?;
        }
        if let Some(val) = get_env("WARPSYNC_AUTH_CACHE_TTL_SECS") {
            self.auth_cache_ttl_secs = val.trim().parse::<u64>().map_err(|_| ConfigError::InvalidEnv {
                name: "WARPSYNC_AUTH_CACHE_TTL_SECS",
                value: val.clone(),
                reason: "expected non-negative integer",
            })?;
        }
        if let Some(val) = get_env("WARPSYNC_AUTH_CACHE_MAX_ENTRIES") {
            self.auth_cache_max_entries =
                val.trim().parse::<usize>().map_err(|_| ConfigError::InvalidEnv {
                    name: "WARPSYNC_AUTH_CACHE_MAX_ENTRIES",
                    value: val.clone(),
                    reason: "expected non-negative integer",
                })?;
        }
        #[cfg(feature = "channels")]
        {
            if let Some(val) = get_env("WARPSYNC_CHANNELS_ENABLED") {
                let enabled = parse_env_bool("WARPSYNC_CHANNELS_ENABLED", &val)?;
                self.channels
                    .get_or_insert_with(ChannelsAppConfig::default)
                    .enabled = enabled;
            }
            if let Some(val) = get_env("WARPSYNC_CHANNELS_INBOUND_URL") {
                if !val.is_empty() {
                    self.channels
                        .get_or_insert_with(ChannelsAppConfig::default)
                        .inbound_webhook_url = Some(val);
                }
            }
        }
        #[cfg(feature = "yjs")]
        {
            if let Some(val) = get_env("WARPSYNC_YJS_ENABLED") {
                let enabled = parse_env_bool("WARPSYNC_YJS_ENABLED", &val)?;
                self.yjs
                    .get_or_insert_with(YjsAppConfig::default)
                    .enabled = enabled;
            }
            if let Some(val) = get_env("WARPSYNC_YJS_SEED_URL") {
                if !val.is_empty() {
                    self.yjs
                        .get_or_insert_with(YjsAppConfig::default)
                        .config
                        .seed_webhook_url = Some(val);
                }
            }
            if let Some(val) = get_env("WARPSYNC_YJS_MIRROR_URL") {
                if !val.is_empty() {
                    self.yjs
                        .get_or_insert_with(YjsAppConfig::default)
                        .config
                        .mirror_webhook_url = Some(val);
                }
            }
            if let Some(val) = get_env("WARPSYNC_YJS_WEBHOOK_SECRET") {
                if !val.is_empty() {
                    self.yjs
                        .get_or_insert_with(YjsAppConfig::default)
                        .config
                        .webhook_secret = Some(val);
                }
            }
        }
        Ok(())
    }

    /// Validates required startup settings and declarative table specs.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.database_url.trim().is_empty() {
            return Err(ConfigError::MissingDatabaseUrl);
        }
        let has_hs256 = self
            .jwt_secret
            .as_deref()
            .map(|s| !s.is_empty())
            .unwrap_or(false);
        let has_rs256 = self
            .jwt_public_key_pem
            .as_deref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false);
        if !has_hs256 && !has_rs256 {
            return Err(ConfigError::MissingJwtAuth);
        }
        if let Some(secs) = self.outbox_retention_secs {
            if secs < 0 {
                return Err(ConfigError::InvalidRetention {
                    field: "outbox_retention_secs",
                    value: secs,
                });
            }
        }
        if let Some(secs) = self.settled_request_retention_secs {
            if secs < 0 {
                return Err(ConfigError::InvalidRetention {
                    field: "settled_request_retention_secs",
                    value: secs,
                });
            }
        }
        let _ = self.to_snapshot_schema()?;
        let _ = self.to_slice_auth_rules()?;
        Ok(())
    }

    /// Converts `slice_auth_sql` into validated [`PostgresSliceAuthRules`].
    pub fn to_slice_auth_rules(&self) -> Result<PostgresSliceAuthRules, PgSyncError> {
        PostgresSliceAuthRules::from_map(&self.slice_auth_sql)
    }

    /// Converts `prefix_slices` and `exact_slices` into a validated [`SnapshotSchema`].
    pub fn to_snapshot_schema(&self) -> Result<SnapshotSchema, PgSyncError> {
        let mut schema = SnapshotSchema::new();
        for (prefix, tables) in &self.prefix_slices {
            let specs: Vec<TableSnapshotSpec> = tables
                .iter()
                .map(TableConfig::to_snapshot_spec)
                .collect::<Result<_, _>>()?;
            schema.register_prefix(prefix.clone(), specs)?;
        }
        for (slice, tables) in &self.exact_slices {
            let specs: Vec<TableSnapshotSpec> = tables
                .iter()
                .map(TableConfig::to_snapshot_spec)
                .collect::<Result<_, _>>()?;
            schema.register_exact(SliceId::new(slice.clone()), specs)?;
        }
        Ok(schema)
    }

    /// Builds the [`HubConfig`] corresponding to this [`AppConfig`].
    pub fn to_hub_config(&self) -> HubConfig {
        HubConfig {
            ring_capacity: self.ring_capacity,
            ring_max_bytes: self.ring_max_bytes,
            snapshot_chunk_size: self.snapshot_chunk_size,
            client_queue_capacity: self.client_queue_capacity,
            fallback_poll_interval: Duration::from_millis(self.fallback_poll_ms),
            tail_batch_limit: self.tail_batch_limit,
        }
    }
}

fn parse_env_bool(name: &'static str, raw: &str) -> Result<bool, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        _ => Err(ConfigError::InvalidEnv {
            name,
            value: raw.to_string(),
            reason: "expected true/false/1/0/yes/no",
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn json_defaults_and_schema_conversion() {
        let raw = r#"{
            "database_url": "postgres://postgres@127.0.0.1:5432/postgres",
            "jwt_secret": "dev-secret",
            "prefix_slices": {
                "workspace": [
                    {
                        "table": "tasks",
                        "id_column": "id",
                        "columns": ["id", "workspace_id", "title"],
                        "slice_column": "workspace_id"
                    }
                ]
            },
            "exact_slices": {
                "global": [
                    {
                        "table": "settings",
                        "id_column": "id",
                        "columns": ["id", "slice_key", "val"],
                        "slice_column": "slice_key"
                    }
                ]
            }
        }"#;

        let cfg = AppConfig::from_json_str(raw).unwrap();
        assert_eq!(cfg.bind_addr, "127.0.0.1:4040");
        assert!(cfg.auto_migrate);
        assert!(!cfg.auto_manage_triggers);
        assert!(!cfg.verify_triggers);
        assert!(cfg.listen_notify);
        assert_eq!(cfg.ring_capacity, 1024);
        assert_eq!(cfg.ring_max_bytes, 32 * 1024 * 1024);
        assert_eq!(cfg.snapshot_chunk_size, 500);
        assert_eq!(cfg.client_queue_capacity, 256);
        assert_eq!(cfg.fallback_poll_ms, 2000);
        assert_eq!(cfg.tail_batch_limit, 1000);
        assert_eq!(cfg.prune_interval_secs, 60);
        assert_eq!(cfg.auth_cache_ttl_secs, 30);
        assert_eq!(cfg.auth_cache_max_entries, 100_000);
        assert!(cfg.validate().is_ok());

        let schema = cfg.to_snapshot_schema().unwrap();
        let ws_slice = SliceId::new("workspace:w1");
        let (ws_entity, ws_specs) = schema.resolve(&ws_slice).unwrap();
        assert_eq!(ws_entity, "w1");
        assert_eq!(ws_specs[0].table, "tasks");

        let global_slice = SliceId::new("global");
        let (g_entity, g_specs) = schema.resolve(&global_slice).unwrap();
        assert_eq!(g_entity, "global");
        assert_eq!(g_specs[0].table, "settings");
    }

    #[test]
    fn env_overrides_and_validation_errors() {
        let mut cfg = AppConfig::default();
        assert!(matches!(cfg.validate(), Err(ConfigError::MissingDatabaseUrl)));

        let env_map: HashMap<&str, &str> = HashMap::from([
            ("DATABASE_URL", "postgres://postgres@127.0.0.1:5432/app"),
            ("WARPSYNC_BIND", "0.0.0.0:8080"),
            ("WARPSYNC_JWT_SECRET", "override-secret"),
            ("WARPSYNC_INTERNAL_SECRET", "int-secret"),
            ("WARPSYNC_AUTO_MIGRATE", "false"),
            ("WARPSYNC_AUTH_CACHE_TTL_SECS", "45"),
            ("WARPSYNC_AUTH_CACHE_MAX_ENTRIES", "5000"),
        ]);
        cfg.apply_env_overrides_with(|k| env_map.get(k).map(|v| (*v).to_string()))
            .unwrap();

        assert_eq!(cfg.database_url, "postgres://postgres@127.0.0.1:5432/app");
        assert_eq!(cfg.bind_addr, "0.0.0.0:8080");
        assert_eq!(cfg.jwt_secret.as_deref(), Some("override-secret"));
        assert_eq!(cfg.internal_secret.as_deref(), Some("int-secret"));
        assert!(!cfg.auto_migrate);
        assert_eq!(cfg.auth_cache_ttl_secs, 45);
        assert_eq!(cfg.auth_cache_max_entries, 5000);
        assert!(cfg.validate().is_ok());

        // Missing both jwt_secret and jwt_public_key_pem rejected cleanly.
        cfg.jwt_secret = None;
        cfg.jwt_public_key_pem = None;
        assert!(matches!(cfg.validate(), Err(ConfigError::MissingJwtAuth)));
    }

    #[test]
    fn json_expressive_table_configs_and_trigger_flags() {
        let raw = r#"{
            "database_url": "postgres://postgres@127.0.0.1:5432/postgres",
            "jwt_secret": "dev-secret",
            "auto_manage_triggers": true,
            "verify_triggers": true,
            "listen_notify": false,
            "prefix_slices": {
                "space": [
                    {
                        "table": "tasks",
                        "id_column": "id",
                        "columns": ["id", "space_id", "title"],
                        "slice_column": "space_id",
                        "filter_sql": "deleted_at IS NULL"
                    }
                ],
                "thread_month": [
                    {
                        "table": "thread_reads",
                        "id_columns": ["thread_id", "user_id"],
                        "columns": ["thread_id", "user_id", "month", "read_at"],
                        "slice_columns": ["thread_id", "month"]
                    }
                ],
                "catalog": [
                    {
                        "table": "catalog_items",
                        "id_column": "id",
                        "columns": ["id", "name"],
                        "slice_columns": []
                    }
                ]
            },
            "exact_slices": {
                "releases:all": [
                    {
                        "table": "releases",
                        "id_column": "id",
                        "columns": ["id", "version"]
                    }
                ]
            }
        }"#;

        let cfg = AppConfig::from_json_str(raw).unwrap();
        assert!(cfg.auto_manage_triggers);
        assert!(cfg.verify_triggers);
        assert!(!cfg.listen_notify);
        assert!(cfg.validate().is_ok());

        let schema = cfg.to_snapshot_schema().unwrap();
        let space_slice = SliceId::new("space:s1");
        let (_, space_specs) = schema.resolve(&space_slice).unwrap();
        assert_eq!(space_specs[0].filter_sql.as_deref(), Some("deleted_at IS NULL"));

        let tm_slice = SliceId::new("thread_month:t1:2026-01");
        let (tm_val, tm_specs) = schema.resolve(&tm_slice).unwrap();
        assert_eq!(tm_val, "t1:2026-01");
        assert_eq!(tm_specs[0].effective_id_columns(), vec!["thread_id", "user_id"]);
        assert_eq!(tm_specs[0].effective_slice_columns(), vec!["thread_id", "month"]);

        let cat_slice = SliceId::new("catalog:global");
        let (_, cat_specs) = schema.resolve(&cat_slice).unwrap();
        assert!(cat_specs[0].effective_slice_columns().is_empty());

        let rel_slice = SliceId::new("releases:all");
        let (_, rel_specs) = schema.resolve(&rel_slice).unwrap();
        assert!(rel_specs[0].effective_slice_columns().is_empty());
    }

    #[test]
    fn json_target_table_and_column_expressions_config() {
        let raw = r#"{
            "database_url": "postgres://postgres@127.0.0.1:5432/postgres",
            "jwt_secret": "dev-secret",
            "prefix_slices": {
                "workspace": [
                    {
                        "table": "items",
                        "id_column": "id",
                        "columns": ["id", "workspace_id", "title"],
                        "slice_column": "workspace_id"
                    },
                    {
                        "table": "items",
                        "target_table": "item_contents",
                        "id_column": "id",
                        "columns": ["id", "workspace_id", "body"],
                        "slice_column": "workspace_id",
                        "column_expressions": {
                            "body": "substring(\"body\", 1, 500)"
                        }
                    }
                ]
            }
        }"#;

        let cfg = AppConfig::from_json_str(raw).unwrap();
        assert!(cfg.validate().is_ok());

        let schema = cfg.to_snapshot_schema().unwrap();
        let ws_slice = SliceId::new("workspace:w1");
        let (_, specs) = schema.resolve(&ws_slice).unwrap();
        assert_eq!(specs.len(), 2);
        assert_eq!(specs[0].table, "items");
        assert_eq!(specs[0].effective_target_table(), "items");
        assert!(specs[0].column_expressions.is_empty());
        assert_eq!(specs[1].table, "items");
        assert_eq!(specs[1].effective_target_table(), "item_contents");
        assert_eq!(
            specs[1].column_expressions.get("body").map(String::as_str),
            Some(r#"substring("body", 1, 500)"#)
        );
    }

    #[cfg(all(feature = "channels", feature = "yjs"))]
    #[test]
    fn json_and_env_overrides_for_channels_and_yjs_modules() {
        let raw = r#"{
            "database_url": "postgres://postgres@127.0.0.1:5432/postgres",
            "jwt_secret": "dev-secret",
            "channels": {
                "enabled": true,
                "ephemeral_prefixes": ["table", "thread-presence"],
                "auth_aliases": { "doc": "item", "thread-presence": "thread" }
            },
            "yjs": {
                "enabled": true,
                "prefixes": ["doc", "canvas", "deck"],
                "flush_interval_ms": 250,
                "compact_after_updates": 32
            }
        }"#;

        let mut cfg = AppConfig::from_json_str(raw).unwrap();
        assert!(cfg.validate().is_ok());
        assert!(cfg.channels.as_ref().unwrap().enabled);
        assert_eq!(
            cfg.channels.as_ref().unwrap().ephemeral_prefixes,
            vec!["table", "thread-presence"]
        );
        assert!(cfg.yjs.as_ref().unwrap().enabled);
        assert_eq!(cfg.yjs.as_ref().unwrap().config.flush_interval_ms, 250);

        // Env overrides apply cleanly on top of JSON config.
        let mut env = HashMap::new();
        env.insert("WARPSYNC_YJS_SEED_URL", "http://app:3001/seed".to_string());
        env.insert("WARPSYNC_YJS_MIRROR_URL", "http://app:3001/mirror".to_string());
        cfg.apply_env_overrides_with(|k| env.get(k).cloned())
            .unwrap();
        assert_eq!(
            cfg.yjs.as_ref().unwrap().config.seed_webhook_url.as_deref(),
            Some("http://app:3001/seed")
        );
        assert_eq!(
            cfg.yjs.as_ref().unwrap().config.mirror_webhook_url.as_deref(),
            Some("http://app:3001/mirror")
        );
    }

    #[test]
    fn ha_mode_defaults_disabled_and_supports_env_overrides() {
        let mut cfg = AppConfig::from_json_str(
            r#"{
                "database_url": "postgres://postgres@127.0.0.1:5432/postgres",
                "jwt_secret": "dev-secret"
            }"#,
        )
        .unwrap();
        assert!(!cfg.ha_mode);
        assert_eq!(cfg.shutdown_drain_ms, 0);
        assert_eq!(cfg.leader_retry_ms, 1000);

        let env_map: HashMap<&str, &str> = HashMap::from([
            ("WARPSYNC_HA_MODE", "true"),
            ("WARPSYNC_SHUTDOWN_DRAIN_MS", "15000"),
            ("WARPSYNC_LEADER_RETRY_MS", "250"),
        ]);
        cfg.apply_env_overrides_with(|k| env_map.get(k).map(|v| (*v).to_string()))
            .unwrap();
        assert!(cfg.ha_mode);
        assert_eq!(cfg.shutdown_drain_ms, 15_000);
        assert_eq!(cfg.leader_retry_ms, 250);
    }
}
