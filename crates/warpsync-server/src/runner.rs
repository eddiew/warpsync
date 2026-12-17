use crate::auth::{
    AuthError, CachedSliceAuthorizer, Hs256JwtAuth, Rs256JwtAuth, SliceAuthorizer, TokenVerifier,
};
use crate::config::{AppConfig, ConfigError};
use crate::http::{ReadinessCheck, ServerBuilder, ServerConfig};
use crate::hub::AsyncSyncHub;
use deadpool_postgres::{Manager, Pool, Runtime};
use futures_util::future::poll_fn;
use rustls::ClientConfig;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio_postgres::config::SslMode;
use tokio_postgres::AsyncMessage;
use tokio_postgres_rustls::MakeRustlsConnect;
#[cfg(feature = "channels")]
use warpsync_channels::{ChannelHub, EphemeralModule};
use warpsync_postgres::{
    apply_capture_triggers_with_options, migrate_pool, verify_capture_triggers_with_options,
    PgSyncError, PostgresChangeSource, PostgresSliceAuthorizer, TriggerOptions, WAKEUP_CHANNEL,
};
use warpsync_protocol::SliceId;
#[cfg(feature = "yjs")]
use warpsync_yjs::{PostgresYjsStore, YjsModule};

struct PgSliceAuthorizerAdapter(PostgresSliceAuthorizer);

impl SliceAuthorizer for PgSliceAuthorizerAdapter {
    fn authorize<'a>(
        &'a self,
        subject: &'a str,
        slice: &'a SliceId,
    ) -> warpsync_protocol::BoxFuture<'a, Result<bool, AuthError>> {
        Box::pin(async move {
            self.0
                .authorize_slice(subject, slice)
                .await
                .map_err(|err| AuthError::AuthorizerFailed(err.to_string()))
        })
    }
}

/// Errors produced while starting or running the standalone WarpSync server.
#[derive(Debug, Error)]
pub enum ServerError {
    #[error("configuration error: {0}")]
    Config(#[from] ConfigError),
    #[error("authentication setup error: {0}")]
    Auth(#[from] AuthError),
    #[error("invalid database_url: {0}")]
    DatabaseUrl(String),
    #[error("failed to create postgres connection pool: {0}")]
    PoolBuild(String),
    #[error("postgres error: {0}")]
    Postgres(#[from] PgSyncError),
    #[error("module initialization error: {0}")]
    Module(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Validates `config`, binds `config.bind_addr`, and runs the WarpSync server until `shutdown`
/// becomes `true` (or its sender is dropped).
pub async fn run_server(
    config: AppConfig,
    shutdown: watch::Receiver<bool>,
) -> Result<(), ServerError> {
    config.validate()?;
    let listener = TcpListener::bind(&config.bind_addr).await?;
    run_server_on_listener(config, listener, shutdown).await
}

/// Runs the WarpSync server on an already-bound [`TcpListener`] until `shutdown` becomes `true`
/// (or its sender is dropped), then cleanly shuts down the background tailer and pruner tasks.
pub async fn run_server_on_listener(
    config: AppConfig,
    listener: TcpListener,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), ServerError> {
    config.validate()?;

    let auth = build_verifier(&config)?;
    let schema = config
        .to_snapshot_schema()
        .map_err(ConfigError::InvalidSchema)?;
    let auth_rules = config
        .to_slice_auth_rules()
        .map_err(ConfigError::InvalidSchema)?;

    let (pg_config, tls) = parse_pg_config_and_tls(&config.database_url)?;
    let manager = Manager::new(pg_config, tls);
    let pool = Pool::builder(manager)
        .runtime(Runtime::Tokio1)
        .build()
        .map_err(|e| ServerError::PoolBuild(e.to_string()))?;

    if config.auto_migrate {
        migrate_pool(&pool).await?;
    }

    let trigger_opts = TriggerOptions {
        notify_on_write: config.notify_on_write,
    };
    if config.auto_manage_triggers {
        let client = pool.get().await.map_err(PgSyncError::from)?;
        let report = apply_capture_triggers_with_options(&client, &schema, trigger_opts).await?;
        tracing::info!(
            applied = report.applied,
            hash = %report.hash,
            notify_on_write = config.notify_on_write,
            tables = ?report.tables_configured,
            triggers_dropped = ?report.triggers_dropped,
            "configured warpsync postgres capture triggers"
        );
    }

    if config.verify_triggers {
        let client = pool.get().await.map_err(PgSyncError::from)?;
        verify_capture_triggers_with_options(&client, &schema, trigger_opts).await?;
        tracing::info!("verified warpsync postgres capture triggers");
    }

    let slice_authorizer: Option<Arc<dyn SliceAuthorizer>> = if !config.slice_auth_sql.is_empty() {
        let pg_authorizer: Arc<dyn SliceAuthorizer> = Arc::new(PgSliceAuthorizerAdapter(
            PostgresSliceAuthorizer::new(pool.clone(), auth_rules),
        ));
        if config.auth_cache_ttl_secs > 0 && config.auth_cache_max_entries > 0 {
            Some(Arc::new(CachedSliceAuthorizer::new(
                pg_authorizer,
                Duration::from_secs(config.auth_cache_ttl_secs),
                config.auth_cache_max_entries,
            )))
        } else {
            Some(pg_authorizer)
        }
    } else {
        None
    };

    #[cfg(feature = "channels")]
    let channel_hub: Option<Arc<ChannelHub>> = {
        let channels_enabled = config
            .channels
            .as_ref()
            .map(|c| c.enabled)
            .unwrap_or(false);
        #[cfg(feature = "yjs")]
        let yjs_enabled = config.yjs.as_ref().map(|y| y.enabled).unwrap_or(false);
        #[cfg(not(feature = "yjs"))]
        let yjs_enabled = false;

        if channels_enabled || yjs_enabled {
            let hub_cfg = config
                .channels
                .as_ref()
                .map(|c| c.to_hub_config())
                .unwrap_or_default();
            let mut ch = ChannelHub::new(hub_cfg);

            if let Some(ref ch_cfg) = config.channels {
                if ch_cfg.enabled && !ch_cfg.ephemeral_prefixes.is_empty() {
                    ch.register_module(Arc::new(EphemeralModule::new(
                        ch_cfg.to_ephemeral_config(),
                    )))
                    .map_err(|e| ServerError::Module(e.to_string()))?;
                }
            }

            #[cfg(feature = "yjs")]
            if let Some(ref yjs_cfg) = config.yjs {
                if yjs_cfg.enabled {
                    let store = PostgresYjsStore::new(
                        pool.clone(),
                        yjs_cfg.config.table_schema.clone(),
                        yjs_cfg.config.documents_table.clone(),
                        yjs_cfg.config.updates_table.clone(),
                    )
                    .map_err(|e| ServerError::Module(e.to_string()))?;
                    let yjs_module = Arc::new(YjsModule::new(
                        yjs_cfg.config.clone(),
                        Arc::new(store),
                    ));
                    if config.auto_migrate && yjs_cfg.config.auto_migrate {
                        yjs_module
                            .migrate_if_configured()
                            .await
                            .map_err(|e| ServerError::Module(e.to_string()))?;
                    }
                    ch.register_module(yjs_module)
                        .map_err(|e| ServerError::Module(e.to_string()))?;
                }
            }

            Some(Arc::new(ch))
        } else {
            None
        }
    };

    let pg_source = Arc::new(PostgresChangeSource::new(pool, schema));
    let hub = Arc::new(AsyncSyncHub::new(pg_source.clone(), config.to_hub_config()));

    let ping_source = Arc::clone(&pg_source);
    let readiness: ReadinessCheck = Arc::new(move || {
        let src = Arc::clone(&ping_source);
        Box::pin(async move { src.ping().await.map_err(|e| e.to_string()) })
    });

    let builder = ServerBuilder::new(
        Arc::clone(&hub),
        auth,
        ServerConfig {
            internal_secret: config.internal_secret.clone(),
        },
    )
    .with_readiness(Some(readiness))
    .with_slice_authorizer(slice_authorizer);

    #[cfg(feature = "channels")]
    let builder = builder.with_channels(channel_hub.clone());

    let router = builder.build();

    // Internal stop channel guarantees background tasks always exit cleanly even if `axum::serve`
    // terminates early due to an I/O error.
    let (bg_stop_tx, bg_stop_rx) = watch::channel(false);
    let tailer_handle = Arc::clone(&hub).spawn_tailer(bg_stop_rx.clone());

    let notify_handle = if config.listen_notify {
        Some(spawn_pg_notify_listener(
            config.database_url.clone(),
            Arc::clone(&hub),
            bg_stop_rx.clone(),
        ))
    } else {
        None
    };

    let pruner_handle = spawn_retention_pruner(
        Arc::clone(&pg_source),
        config.outbox_retention_secs,
        config.settled_request_retention_secs,
        config.prune_interval_secs,
        bg_stop_rx,
    );

    let local_addr = listener.local_addr().ok();
    tracing::info!(
        bind_addr = ?local_addr,
        auto_migrate = config.auto_migrate,
        auto_manage_triggers = config.auto_manage_triggers,
        verify_triggers = config.verify_triggers,
        listen_notify = config.listen_notify,
        outbox_retention_secs = ?config.outbox_retention_secs,
        settled_request_retention_secs = ?config.settled_request_retention_secs,
        "warpsync server listening"
    );

    let shutdown_hub = Arc::clone(&hub);
    let shutdown_bg = bg_stop_tx.clone();
    let graceful = async move {
        if !*shutdown.borrow() {
            while shutdown.changed().await.is_ok() {
                if *shutdown.borrow() {
                    break;
                }
            }
        }
        tracing::info!("shutdown signal received; draining warpsync server");
        let _ = shutdown_bg.send(true);
        shutdown_hub.disconnect_all();
    };

    let serve_res = axum::serve(listener, router)
        .with_graceful_shutdown(graceful)
        .await;

    let _ = bg_stop_tx.send(true);
    let _ = tailer_handle.await;
    if let Some(handle) = notify_handle {
        let _ = handle.await;
    }
    if let Some(handle) = pruner_handle {
        let _ = handle.await;
    }
    #[cfg(feature = "channels")]
    if let Some(ref ch) = channel_hub {
        ch.shutdown().await;
    }

    serve_res.map_err(ServerError::Io)
}

/// Spawns a resilient background task maintaining a dedicated Postgres `LISTEN warpsync_wakeup`
/// connection and calling `hub.notify_wakeup()` on every notification.
///
/// Automatically reconnects with exponential backoff on connection failure or drop, and exits
/// cleanly when `shutdown` becomes `true` or is closed.
pub fn spawn_pg_notify_listener(
    database_url: String,
    hub: Arc<AsyncSyncHub>,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
    const MAX_BACKOFF: Duration = Duration::from_secs(10);

    tokio::spawn(async move {
        let mut backoff = INITIAL_BACKOFF;
        let listen_sql = format!("LISTEN {WAKEUP_CHANNEL}");

        loop {
            if *shutdown.borrow() {
                break;
            }

            let (pg_config, tls) = match parse_pg_config_and_tls(&database_url) {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::error!(
                        error = %err,
                        "invalid database_url for postgres LISTEN/NOTIFY"
                    );
                    break;
                }
            };

            let connect_res = tokio::select! {
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
                conn = pg_config.connect(tls) => conn,
            };

            let (client, mut connection) = match connect_res {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        backoff_ms = backoff.as_millis() as u64,
                        "postgres LISTEN/NOTIFY connect failed; retrying"
                    );
                    if sleep_or_shutdown(backoff, &mut shutdown).await {
                        break;
                    }
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                    continue;
                }
            };

            // Drive `connection.poll_message` concurrently so `client.batch_execute(LISTEN ...)`
            // makes forward progress and incoming `NOTIFY` frames wake the hub immediately.
            let driver_hub = Arc::clone(&hub);
            let (conn_done_tx, mut conn_done_rx) =
                oneshot::channel::<Result<(), tokio_postgres::Error>>();
            let driver_handle = tokio::spawn(async move {
                loop {
                    match poll_fn(|cx| connection.poll_message(cx)).await {
                        Some(Ok(AsyncMessage::Notification(notif))) => {
                            if notif.channel() == WAKEUP_CHANNEL {
                                driver_hub.notify_wakeup();
                            }
                        }
                        Some(Ok(_)) => {}
                        Some(Err(err)) => {
                            let _ = conn_done_tx.send(Err(err));
                            break;
                        }
                        None => {
                            let _ = conn_done_tx.send(Ok(()));
                            break;
                        }
                    }
                }
            });

            let listen_res = tokio::select! {
                res = shutdown.changed() => {
                    drop(client);
                    driver_handle.abort();
                    let _ = driver_handle.await;
                    if res.is_err() || *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
                res = client.batch_execute(&listen_sql) => res,
            };

            if let Err(err) = listen_res {
                drop(client);
                driver_handle.abort();
                let _ = driver_handle.await;
                tracing::warn!(
                    error = %err,
                    backoff_ms = backoff.as_millis() as u64,
                    "postgres LISTEN command failed; retrying"
                );
                if sleep_or_shutdown(backoff, &mut shutdown).await {
                    break;
                }
                backoff = (backoff * 2).min(MAX_BACKOFF);
                continue;
            }

            // Connected and listening: reset backoff and trigger one immediate wakeup so any
            // transactions committed while disconnected are pumped without waiting for poll.
            backoff = INITIAL_BACKOFF;
            hub.notify_wakeup();
            tracing::debug!(channel = WAKEUP_CHANNEL, "postgres LISTEN/NOTIFY active");

            tokio::select! {
                res = shutdown.changed() => {
                    drop(client);
                    driver_handle.abort();
                    let _ = driver_handle.await;
                    if res.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                done = &mut conn_done_rx => {
                    drop(client);
                    let _ = driver_handle.await;
                    match done {
                        Ok(Err(err)) => {
                            tracing::warn!(
                                error = %err,
                                backoff_ms = backoff.as_millis() as u64,
                                "postgres LISTEN/NOTIFY connection error; reconnecting"
                            );
                        }
                        Ok(Ok(())) | Err(_) => {
                            tracing::warn!(
                                backoff_ms = backoff.as_millis() as u64,
                                "postgres LISTEN/NOTIFY connection closed; reconnecting"
                            );
                        }
                    }
                    if sleep_or_shutdown(backoff, &mut shutdown).await {
                        break;
                    }
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    })
}

async fn sleep_or_shutdown(duration: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return true;
    }
    tokio::select! {
        res = shutdown.changed() => res.is_err() || *shutdown.borrow(),
        _ = tokio::time::sleep(duration) => *shutdown.borrow(),
    }
}

fn normalize_pg_url_sslmode(database_url: &str) -> String {
    // tokio-postgres 0.7 supports `disable`, `prefer`, and `require` in its URL parser and
    // rejects `verify-ca` / `verify-full`. Map both to `require` because `MakeRustlsConnect`
    // always performs full WebPKI certificate and hostname verification.
    let mut normalized = database_url.to_string();
    for mode in ["verify-full", "verify-ca"] {
        let needle = format!("sslmode={mode}");
        if normalized.contains(&needle) {
            normalized = normalized.replace(&needle, "sslmode=require");
        }
    }
    normalized
}

fn parse_pg_config_and_tls(
    database_url: &str,
) -> Result<(tokio_postgres::Config, MakeRustlsConnect), ServerError> {
    let normalized = normalize_pg_url_sslmode(database_url);
    let mut pg_config = tokio_postgres::Config::from_str(&normalized)
        .map_err(|e| ServerError::DatabaseUrl(e.to_string()))?;

    let explicit_sslmode = database_url.contains("sslmode=");
    if !explicit_sslmode
        && std::env::var("DATABASE_SSL")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false)
    {
        pg_config.ssl_mode(SslMode::Require);
    }

    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    #[allow(deprecated)]
    let crypto_provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_config = ClientConfig::builder_with_provider(crypto_provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| ServerError::PoolBuild(format!("rustls protocol version init failed: {e}")))?
        .with_root_certificates(root_store)
        .with_no_client_auth();

    Ok((pg_config, MakeRustlsConnect::new(tls_config)))
}

fn build_verifier(config: &AppConfig) -> Result<Arc<dyn TokenVerifier>, ServerError> {
    if let Some(pem) = config
        .jwt_public_key_pem
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        let auth = Rs256JwtAuth::from_public_key_pem(pem.as_bytes())?;
        return Ok(Arc::new(auth));
    }
    if let Some(secret) = config.jwt_secret.as_deref().filter(|s| !s.is_empty()) {
        return Ok(Arc::new(Hs256JwtAuth::new(secret)));
    }
    Err(ServerError::Config(ConfigError::MissingJwtAuth))
}

fn spawn_retention_pruner(
    pg_source: Arc<PostgresChangeSource>,
    outbox_retention_secs: Option<i64>,
    settled_request_retention_secs: Option<i64>,
    prune_interval_secs: u64,
    mut shutdown: watch::Receiver<bool>,
) -> Option<tokio::task::JoinHandle<()>> {
    if outbox_retention_secs.is_none() && settled_request_retention_secs.is_none() {
        return None;
    }

    let interval = Duration::from_secs(prune_interval_secs.max(1));
    Some(tokio::spawn(async move {
        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep(interval) => {}
            }
            if *shutdown.borrow() {
                break;
            }

            if let Some(secs) = outbox_retention_secs {
                match pg_source.prune_older_than(secs).await {
                    Ok(Some(floor)) => {
                        tracing::debug!(retention_floor = floor, "pruned sync_outbox");
                    }
                    Ok(None) => {}
                    Err(err) => {
                        tracing::warn!(error = %err, "sync_outbox retention prune failed");
                    }
                }
            }

            if let Some(secs) = settled_request_retention_secs {
                match pg_source.prune_settled_requests_older_than(secs).await {
                    Ok(deleted) if deleted > 0 => {
                        tracing::debug!(deleted, "pruned sync_settled_requests");
                    }
                    Ok(_) => {}
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            "sync_settled_requests retention prune failed"
                        );
                    }
                }
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_pg_config_accepts_verify_full_and_verify_ca() {
        let (cfg_full, _) = parse_pg_config_and_tls(
            "postgresql://user:pass@gcp-us-east4-1.pg.psdb.cloud:5432/postgres?sslmode=verify-full",
        )
        .expect("verify-full should parse");
        assert_eq!(cfg_full.get_ssl_mode(), SslMode::Require);

        let (cfg_ca, _) = parse_pg_config_and_tls(
            "postgresql://user:pass@db.example.com:5432/app?sslmode=verify-ca",
        )
        .expect("verify-ca should parse");
        assert_eq!(cfg_ca.get_ssl_mode(), SslMode::Require);

        let (cfg_disable, _) = parse_pg_config_and_tls(
            "postgresql://postgres:postgres@127.0.0.1:5432/app?sslmode=disable",
        )
        .expect("disable should parse");
        assert_eq!(cfg_disable.get_ssl_mode(), SslMode::Disable);
    }
}
