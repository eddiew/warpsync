use crate::auth::{
    AuthError, CachedSliceAuthorizer, Hs256JwtAuth, Rs256JwtAuth, SliceAuthorizer, TokenVerifier,
};
use crate::config::{AppConfig, ConfigError};
use crate::http::{
    apply_local_revocation_target, ClusterRevocationHook, ClusterWakeupHook, ReadinessCheck,
    RevocationTarget, ServerBuilder, ServerConfig,
};
use crate::hub::AsyncSyncHub;
use axum::serve::ListenerExt;
use deadpool_postgres::{Manager, Pool, Runtime};
use futures_util::future::poll_fn;
use rustls::ClientConfig;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch, Notify};
use tokio_postgres::config::SslMode;
use tokio_postgres::AsyncMessage;
use tokio_postgres_rustls::MakeRustlsConnect;
#[cfg(feature = "channels")]
use warpsync_channels::{ChannelHub, EphemeralModule};
use warpsync_postgres::{
    apply_capture_triggers_with_options, apply_capture_triggers_with_options_locked, migrate_pool,
    migrate_pool_locked, verify_capture_triggers_with_options, PgSyncError, PostgresChangeSource,
    PostgresSliceAuthorizer, TailMode, TriggerOptions, ADVISORY_LOCK_PUBLISHER, CONTROL_CHANNEL,
    PUBLISHED_CHANNEL, WAKEUP_CHANNEL,
};
use warpsync_protocol::SliceId;
#[cfg(feature = "yjs")]
use warpsync_yjs::{PostgresYjsStore, YjsModule};

static NEXT_NODE_SEQ: AtomicU64 = AtomicU64::new(1);

fn generate_node_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let seq = NEXT_NODE_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("node-{}-{nanos}-{seq}", std::process::id())
}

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
        if config.ha_mode {
            migrate_pool_locked(&pool).await?;
        } else {
            migrate_pool(&pool).await?;
        }
    }

    let trigger_opts = TriggerOptions {
        notify_on_write: config.notify_on_write,
    };
    if config.auto_manage_triggers {
        let client = pool.get().await.map_err(PgSyncError::from)?;
        let report = if config.ha_mode {
            apply_capture_triggers_with_options_locked(&client, &schema, trigger_opts).await?
        } else {
            apply_capture_triggers_with_options(&client, &schema, trigger_opts).await?
        };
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

    #[cfg(feature = "yjs")]
    let mut yjs_module_opt: Option<Arc<YjsModule>> = None;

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
                    let store = PostgresYjsStore::new(pool.clone());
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
                    yjs_module_opt = Some(Arc::clone(&yjs_module));
                    ch.register_module(yjs_module)
                        .map_err(|e| ServerError::Module(e.to_string()))?;
                }
            }

            Some(Arc::new(ch))
        } else {
            None
        }
    };

    let pg_source = Arc::new(
        PostgresChangeSource::new(pool, schema).with_snapshot_part_bytes(config.snapshot_part_bytes),
    );
    if config.ha_mode {
        // Start in lock-free Follower mode until the HA coordinator wins the Postgres publisher
        // advisory lock, guaranteeing zero multi-node `FOR UPDATE` contention on startup.
        pg_source.set_tail_mode(TailMode::Follower);
    }
    let hub = Arc::new(AsyncSyncHub::new(pg_source.clone(), config.to_hub_config()));

    // Seed the starting watermark from `sync_outbox_meta.last_published_seq` so freshly booted
    // nodes skip replaying hours of historical outbox rows into RAM before going live.
    match pg_source.latest_published_seq().await {
        Ok(latest_wm) if latest_wm > 0 => {
            hub.set_initial_watermark(latest_wm);
            tracing::debug!(watermark = latest_wm, "seeded warpsync starting watermark");
        }
        Ok(_) => {}
        Err(err) => {
            tracing::debug!(error = %err, "skipped starting watermark seed");
        }
    }

    let draining = Arc::new(AtomicBool::new(false));
    let ping_source = Arc::clone(&pg_source);
    let ping_draining = Arc::clone(&draining);
    let readiness: ReadinessCheck = Arc::new(move || {
        let src = Arc::clone(&ping_source);
        let is_draining = Arc::clone(&ping_draining);
        Box::pin(async move {
            if is_draining.load(Ordering::Acquire) {
                return Err("draining".into());
            }
            src.ping().await.map_err(|e| e.to_string())
        })
    });

    let node_id = if config.ha_mode {
        Some(Arc::new(generate_node_id()))
    } else {
        None
    };

    let cluster_revoke: Option<ClusterRevocationHook> = if let Some(ref nid) = node_id {
        let src = Arc::clone(&pg_source);
        let origin = Arc::clone(nid);
        Some(Arc::new(move |target: RevocationTarget| {
            let src = Arc::clone(&src);
            let origin = Arc::clone(&origin);
            Box::pin(async move {
                let (slice, client_id, subject) = match &target {
                    RevocationTarget::SliceAll(s) => (Some(s), None, None),
                    RevocationTarget::SliceClient { slice, client_id } => {
                        (Some(slice), Some(client_id.as_str()), None)
                    }
                    RevocationTarget::SliceSubject { slice, subject } => {
                        (Some(slice), None, Some(subject.as_str()))
                    }
                    RevocationTarget::Subject(subject) => (None, None, Some(subject.as_str())),
                    RevocationTarget::Client(client_id) => (None, Some(client_id.as_str()), None),
                };
                src.record_revocation_event(slice, client_id, subject, Some(origin.as_str()))
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            })
        }))
    } else {
        None
    };

    let cluster_wakeup: Option<ClusterWakeupHook> = if config.ha_mode {
        let src = Arc::clone(&pg_source);
        Some(Arc::new(move || {
            let src = Arc::clone(&src);
            Box::pin(async move {
                if src.tail_mode() == TailMode::Follower {
                    src.notify_wakeup_channel()
                        .await
                        .map_err(|e| e.to_string())?;
                }
                Ok(())
            })
        }))
    } else {
        None
    };

    let builder = ServerBuilder::new(
        Arc::clone(&hub),
        auth,
        ServerConfig {
            internal_secret: config.internal_secret.clone(),
        },
    )
    .with_readiness(Some(readiness))
    .with_slice_authorizer(slice_authorizer.clone())
    .with_cluster_revocation(cluster_revoke)
    .with_cluster_wakeup(cluster_wakeup);

    #[cfg(feature = "channels")]
    let builder = builder.with_channels(channel_hub.clone());
    #[cfg(feature = "yjs")]
    let builder = builder.with_yjs(yjs_module_opt);

    let router = builder.build();

    // Internal stop channel guarantees background tasks always exit cleanly even if `axum::serve`
    // terminates early due to an I/O error.
    let (bg_stop_tx, bg_stop_rx) = watch::channel(false);
    let (leader_release_tx, leader_release_rx) = watch::channel(false);
    let tailer_handle = Arc::clone(&hub).spawn_tailer(bg_stop_rx.clone());

    let (notify_handle, revocation_handle) = if config.ha_mode {
        let initial_rev_seq = pg_source.latest_revocation_seq().await.unwrap_or(0);
        let control_wakeup = Arc::new(Notify::new());
        let rev_handle = spawn_ha_revocation_applier(
            Arc::clone(&pg_source),
            Arc::clone(&hub),
            slice_authorizer.clone(),
            #[cfg(feature = "channels")]
            channel_hub.clone(),
            Arc::clone(node_id.as_ref().expect("node_id present in ha_mode")),
            initial_rev_seq,
            Arc::clone(&control_wakeup),
            Duration::from_millis(config.fallback_poll_ms.max(100)),
            bg_stop_rx.clone(),
        );
        let coord_handle = spawn_ha_coordinator(
            config.database_url.clone(),
            Arc::clone(&pg_source),
            Arc::clone(&hub),
            control_wakeup,
            config.listen_notify,
            Duration::from_millis(config.leader_retry_ms.max(50)),
            leader_release_rx,
            bg_stop_rx.clone(),
        );
        (Some(coord_handle), Some(rev_handle))
    } else if config.listen_notify {
        (
            Some(spawn_pg_notify_listener(
                config.database_url.clone(),
                Arc::clone(&hub),
                bg_stop_rx.clone(),
            )),
            None,
        )
    } else {
        (None, None)
    };

    let pruner_handle = spawn_retention_pruner(
        Arc::clone(&pg_source),
        config.outbox_retention_secs,
        config.settled_request_retention_secs,
        config.prune_interval_secs,
        config.ha_mode,
        bg_stop_rx,
    );

    let local_addr = listener.local_addr().ok();
    tracing::info!(
        bind_addr = ?local_addr,
        ha_mode = config.ha_mode,
        shutdown_drain_ms = config.shutdown_drain_ms,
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
    let shutdown_draining = Arc::clone(&draining);
    let shutdown_drain_duration = Duration::from_millis(config.shutdown_drain_ms);
    let graceful = async move {
        if !*shutdown.borrow() {
            while shutdown.changed().await.is_ok() {
                if *shutdown.borrow() {
                    break;
                }
            }
        }
        tracing::info!(
            drain_ms = shutdown_drain_duration.as_millis() as u64,
            "shutdown signal received; draining warpsync server"
        );
        // 1. Mark `/readyz` as draining immediately so load balancers stop routing new sockets.
        shutdown_draining.store(true, Ordering::Release);
        // 2. Release HA publisher leadership right away so a surviving node promotes while we drain.
        let _ = leader_release_tx.send(true);
        // 3. Drain connected clients smoothly (instant `disconnect_all` when `shutdown_drain_ms == 0`).
        shutdown_hub.drain_clients(shutdown_drain_duration).await;
        // 4. Stop background tailer, coordinator, and pruner tasks.
        let _ = shutdown_bg.send(true);
    };

    // Changes are small and arrive in bursts. With Nagle's algorithm on, the second frame of a burst
    // waits for the client to acknowledge the first, which can take 40 ms.
    let listener = listener.tap_io(|socket| {
        if let Err(err) = socket.set_nodelay(true) {
            tracing::warn!(error = %err, "could not set TCP_NODELAY");
        }
    });
    let serve_res = axum::serve(listener, router)
        .with_graceful_shutdown(graceful)
        .await;

    let _ = bg_stop_tx.send(true);
    let _ = tailer_handle.await;
    if let Some(handle) = notify_handle {
        let _ = handle.await;
    }
    if let Some(handle) = revocation_handle {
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

/// Spawns the HA cluster coordinator maintaining a single dedicated Postgres session connection
/// for:
/// 1. Single-leader publisher election (`pg_try_advisory_lock(ADVISORY_LOCK_PUBLISHER)`)
/// 2. Role-specific `LISTEN` (`warpsync_wakeup` on leader, `warpsync_published` on followers)
/// 3. Cluster-wide control notifications (`LISTEN warpsync_control` for revocations)
///
/// Automatically demotes to [`TailMode::Follower`] on disconnect or graceful shutdown release so
/// surviving nodes take over publishing immediately with zero lock contention.
#[allow(clippy::too_many_arguments)]
fn spawn_ha_coordinator(
    database_url: String,
    pg_source: Arc<PostgresChangeSource>,
    hub: Arc<AsyncSyncHub>,
    control_wakeup: Arc<Notify>,
    listen_notify: bool,
    leader_retry_interval: Duration,
    mut leader_release: watch::Receiver<bool>,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
    const MAX_BACKOFF: Duration = Duration::from_secs(10);

    tokio::spawn(async move {
        let mut backoff = INITIAL_BACKOFF;

        loop {
            pg_source.set_tail_mode(TailMode::Follower);
            if *shutdown.borrow() {
                break;
            }

            let (pg_config, tls) = match parse_pg_config_and_tls(&database_url) {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::error!(error = %err, "invalid database_url for HA coordinator");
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
                        "postgres HA coordinator connect failed; retrying"
                    );
                    if sleep_or_shutdown(backoff, &mut shutdown).await {
                        break;
                    }
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                    continue;
                }
            };

            let driver_hub = Arc::clone(&hub);
            let driver_control = Arc::clone(&control_wakeup);
            let (conn_done_tx, mut conn_done_rx) =
                oneshot::channel::<Result<(), tokio_postgres::Error>>();
            let driver_handle = tokio::spawn(async move {
                loop {
                    match poll_fn(|cx| connection.poll_message(cx)).await {
                        Some(Ok(AsyncMessage::Notification(notif))) => {
                            let ch = notif.channel();
                            if ch == WAKEUP_CHANNEL || ch == PUBLISHED_CHANNEL {
                                driver_hub.notify_wakeup();
                            } else if ch == CONTROL_CHANNEL {
                                driver_control.notify_one();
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

            // Subscribe to cluster control notifications immediately and catch up any missed
            // revocations on reconnect.
            let setup_res: Result<bool, tokio_postgres::Error> = async {
                client
                    .batch_execute(&format!("LISTEN {CONTROL_CHANNEL}"))
                    .await?;
                let won = if *leader_release.borrow() {
                    false
                } else {
                    client
                        .query_one(
                            "SELECT pg_try_advisory_lock($1)",
                            &[&ADVISORY_LOCK_PUBLISHER],
                        )
                        .await?
                        .get::<_, bool>(0)
                };
                if listen_notify {
                    if won {
                        client
                            .batch_execute(&format!("LISTEN {WAKEUP_CHANNEL}"))
                            .await?;
                    } else {
                        client
                            .batch_execute(&format!("LISTEN {PUBLISHED_CHANNEL}"))
                            .await?;
                    }
                }
                Ok(won)
            }
            .await;

            let mut is_leader = match setup_res {
                Ok(won) => {
                    pg_source.set_tail_mode(if won {
                        TailMode::Leader
                    } else {
                        TailMode::Follower
                    });
                    backoff = INITIAL_BACKOFF;
                    hub.notify_wakeup();
                    control_wakeup.notify_one();
                    tracing::info!(
                        role = if won { "leader" } else { "follower" },
                        "warpsync HA coordinator connected"
                    );
                    won
                }
                Err(err) => {
                    drop(client);
                    driver_handle.abort();
                    let _ = driver_handle.await;
                    tracing::warn!(
                        error = %err,
                        backoff_ms = backoff.as_millis() as u64,
                        "postgres HA coordinator setup failed; retrying"
                    );
                    if sleep_or_shutdown(backoff, &mut shutdown).await {
                        break;
                    }
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                    continue;
                }
            };

            let mut conn_broken = false;
            loop {
                if *shutdown.borrow() {
                    break;
                }

                if is_leader {
                    tokio::select! {
                        res = shutdown.changed() => {
                            if res.is_err() || *shutdown.borrow() {
                                break;
                            }
                        }
                        res = leader_release.changed() => {
                            if res.is_ok() && *leader_release.borrow() {
                                pg_source.set_tail_mode(TailMode::Follower);
                                is_leader = false;
                                if listen_notify {
                                    let _ = client
                                        .batch_execute(&format!(
                                            "UNLISTEN {WAKEUP_CHANNEL}; LISTEN {PUBLISHED_CHANNEL};"
                                        ))
                                        .await;
                                }
                                let _ = client
                                    .execute(
                                        "SELECT pg_advisory_unlock($1)",
                                        &[&ADVISORY_LOCK_PUBLISHER],
                                    )
                                    .await;
                                tracing::info!("released warpsync HA publisher leadership for drain");
                            }
                        }
                        done = &mut conn_done_rx => {
                            conn_broken = true;
                            if let Ok(Err(err)) = done {
                                tracing::warn!(error = %err, "HA coordinator leader connection error");
                            } else {
                                tracing::warn!("HA coordinator leader connection closed");
                            }
                            break;
                        }
                    }
                } else {
                    tokio::select! {
                        res = shutdown.changed() => {
                            if res.is_err() || *shutdown.borrow() {
                                break;
                            }
                        }
                        done = &mut conn_done_rx => {
                            conn_broken = true;
                            if let Ok(Err(err)) = done {
                                tracing::warn!(error = %err, "HA coordinator follower connection error");
                            } else {
                                tracing::warn!("HA coordinator follower connection closed");
                            }
                            break;
                        }
                        _ = tokio::time::sleep(leader_retry_interval) => {
                            if *leader_release.borrow() || *shutdown.borrow() {
                                continue;
                            }
                            match client
                                .query_one(
                                    "SELECT pg_try_advisory_lock($1)",
                                    &[&ADVISORY_LOCK_PUBLISHER],
                                )
                                .await
                            {
                                Ok(row) if row.get::<_, bool>(0) => {
                                    if listen_notify {
                                        if let Err(err) = client
                                            .batch_execute(&format!(
                                                "UNLISTEN {PUBLISHED_CHANNEL}; LISTEN {WAKEUP_CHANNEL};"
                                            ))
                                            .await
                                        {
                                            tracing::warn!(
                                                error = %err,
                                                "failed to switch LISTEN channels on leader promotion"
                                            );
                                            conn_broken = true;
                                            break;
                                        }
                                    }
                                    is_leader = true;
                                    pg_source.set_tail_mode(TailMode::Leader);
                                    hub.notify_wakeup();
                                    tracing::info!("promoted to warpsync HA publisher leader");
                                }
                                Ok(_) => {}
                                Err(err) => {
                                    tracing::warn!(error = %err, "leader election check failed; reconnecting");
                                    conn_broken = true;
                                    break;
                                }
                            }
                        }
                    }
                }
            }

            pg_source.set_tail_mode(TailMode::Follower);
            drop(client);
            driver_handle.abort();
            let _ = driver_handle.await;

            if *shutdown.borrow() {
                break;
            }
            if conn_broken {
                if sleep_or_shutdown(backoff, &mut shutdown).await {
                    break;
                }
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
        }
    })
}

#[allow(clippy::too_many_arguments)]
fn spawn_ha_revocation_applier(
    pg_source: Arc<PostgresChangeSource>,
    hub: Arc<AsyncSyncHub>,
    slice_authorizer: Option<Arc<dyn SliceAuthorizer>>,
    #[cfg(feature = "channels")] channels: Option<Arc<ChannelHub>>,
    node_id: Arc<String>,
    initial_seq: u64,
    control_wakeup: Arc<Notify>,
    fallback_interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    const BATCH_LIMIT: usize = 256;

    tokio::spawn(async move {
        let mut last_seq = initial_seq;
        loop {
            if *shutdown.borrow() {
                break;
            }

            let notified = control_wakeup.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            loop {
                match pg_source.read_revocations_after(last_seq, BATCH_LIMIT).await {
                    Ok(events) => {
                        let count = events.len();
                        for ev in events {
                            last_seq = last_seq.max(ev.seq);
                            if ev.origin_node.as_deref() == Some(node_id.as_str()) {
                                continue;
                            }
                            let target = match (ev.slice, ev.client_id, ev.subject) {
                                (Some(slice), Some(client_id), None) => {
                                    RevocationTarget::SliceClient { slice, client_id }
                                }
                                (Some(slice), None, Some(subject)) => {
                                    RevocationTarget::SliceSubject { slice, subject }
                                }
                                (Some(slice), None, None) => RevocationTarget::SliceAll(slice),
                                (None, None, Some(subject)) => RevocationTarget::Subject(subject),
                                (None, Some(client_id), None) => {
                                    RevocationTarget::Client(client_id)
                                }
                                (slice, client_id, subject) => {
                                    tracing::warn!(
                                        seq = ev.seq,
                                        slice = ?slice,
                                        client_id = ?client_id,
                                        subject = ?subject,
                                        "ignoring malformed cluster revocation row"
                                    );
                                    continue;
                                }
                            };
                            apply_local_revocation_target(
                                &hub,
                                slice_authorizer.as_ref(),
                                #[cfg(feature = "channels")]
                                channels.as_ref(),
                                &target,
                            );
                        }
                        if count < BATCH_LIMIT {
                            break;
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "failed to read cluster revocations");
                        break;
                    }
                }
            }

            tokio::select! {
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                _ = notified => {}
                _ = tokio::time::sleep(fallback_interval) => {}
            }
        }
    })
}

fn spawn_retention_pruner(
    pg_source: Arc<PostgresChangeSource>,
    outbox_retention_secs: Option<i64>,
    settled_request_retention_secs: Option<i64>,
    prune_interval_secs: u64,
    ha_mode: bool,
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

            if ha_mode {
                match pg_source
                    .try_prune_cycle_locked(outbox_retention_secs, settled_request_retention_secs)
                    .await
                {
                    Ok(Some((floor, settled, revocations))) => {
                        if floor.is_some() || settled > 0 || revocations > 0 {
                            tracing::debug!(
                                retention_floor = ?floor,
                                settled_deleted = settled,
                                revocations_deleted = revocations,
                                "completed HA retention prune cycle"
                            );
                        }
                    }
                    Ok(None) => {
                        // Another HA node already holds the prune advisory lock.
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "HA retention prune cycle failed");
                    }
                }
                continue;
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
