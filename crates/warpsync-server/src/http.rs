use crate::auth::{AuthError, SliceAuthorizer, TokenVerifier};
use crate::hub::{AsyncSyncHub, OutboundFrame};
use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
#[cfg(feature = "channels")]
use axum::extract::Request;
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
#[cfg(feature = "channels")]
use axum::middleware::{self, Next};
use axum::response::IntoResponse;
#[cfg(feature = "channels")]
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use futures_util::future::join_all;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
#[cfg(feature = "channels")]
use tokio::sync::mpsc;
#[cfg(feature = "channels")]
use warpsync_channels::{ChannelHub, PeerSink};
use warpsync_protocol::{ClientFrame, ServerFrame, SliceId, MIN_PROTOCOL_VERSION, PROTOCOL_VERSION};

const WS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
const WS_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
/// Frames written before the socket is flushed. The write timeout covers one batch and a pong waits
/// for it to end, so a batch of large frames has to stay short on a slow connection.
const WRITE_BATCH_FRAMES: usize = 32;
const WRITE_BATCH_BYTES: usize = 64 * 1024;
/// Frames read ahead of the one being handled before the socket applies backpressure.
const INBOUND_QUEUE_FRAMES: usize = 64;
/// Every open socket holds a read buffer this large. Clients send small frames, so the library's
/// default of 128 KiB is mostly waste.
const WS_READ_BUFFER_BYTES: usize = 16 * 1024;
const MAX_EXPIRY_SLEEP_CHUNK_MS: u64 = 86_400_000; // 24h

/// Asynchronous readiness probe callback invoked by `GET /readyz`.
pub type ReadinessCheck =
    Arc<dyn Fn() -> warpsync_protocol::BoxFuture<'static, Result<(), String>> + Send + Sync>;

/// Target of a local or cluster-wide revocation triggered by `POST /internal/revoke`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevocationTarget {
    /// Revoke `slice` for every connected client and invalidate all auth cache entries for `slice`.
    SliceAll(SliceId),
    /// Revoke `slice` for a single `client_id` and invalidate auth cache entries for `slice`.
    SliceClient { slice: SliceId, client_id: String },
    /// Revoke `slice` only for connections authenticated as `subject` and invalidate only the
    /// `(slice, subject)` auth cache entry.
    SliceSubject { slice: SliceId, subject: String },
    /// Invalidate all auth cache entries for `subject`, detach all channels, revoke all subscribed
    /// slices, send a terminal `session_revoked` error, and close every live socket for `subject`.
    Subject(String),
    /// Detach all channels, revoke all subscribed slices, send a terminal `session_revoked` error,
    /// and close the live socket for `client_id`.
    Client(String),
}

/// Optional async hook invoked by `POST /internal/revoke` in HA mode to propagate a slice
/// revocation to all other nodes in the cluster.
pub type ClusterRevokeHook = Arc<
    dyn Fn(SliceId, Option<String>) -> warpsync_protocol::BoxFuture<'static, Result<(), String>>
        + Send
        + Sync,
>;

/// Optional async hook invoked by `POST /internal/revoke` in HA mode to propagate any
/// [`RevocationTarget`] (slice, per-subject slice, full subject, or client disconnect) across the
/// cluster.
pub type ClusterRevocationHook = Arc<
    dyn Fn(RevocationTarget) -> warpsync_protocol::BoxFuture<'static, Result<(), String>>
        + Send
        + Sync,
>;

/// Optional async hook invoked by `POST /internal/wakeup` in HA mode to forward a wakeup from a
/// follower node to the active publisher leader.
pub type ClusterWakeupHook =
    Arc<dyn Fn() -> warpsync_protocol::BoxFuture<'static, Result<(), String>> + Send + Sync>;

/// Configuration for the Axum HTTP + WebSocket sync server.
#[derive(Debug, Clone, Default)]
pub struct ServerConfig {
    /// Optional shared bearer secret required by `/internal/wakeup` and `/internal/revoke`.
    pub internal_secret: Option<String>,
}

#[derive(Clone)]
struct AppState {
    hub: Arc<AsyncSyncHub>,
    auth: Arc<dyn TokenVerifier>,
    config: Arc<ServerConfig>,
    readiness: Option<ReadinessCheck>,
    slice_authorizer: Option<Arc<dyn SliceAuthorizer>>,
    cluster_revoke: Option<ClusterRevocationHook>,
    cluster_wakeup: Option<ClusterWakeupHook>,
    #[cfg(feature = "channels")]
    channels: Option<Arc<ChannelHub>>,
}

#[cfg(feature = "channels")]
struct WsPeerSink {
    tx: mpsc::WeakSender<OutboundFrame>,
    hub: Arc<AsyncSyncHub>,
    client_id: String,
    connection_id: u64,
}

#[cfg(feature = "channels")]
impl PeerSink for WsPeerSink {
    fn try_send_binary(&self, frame: Bytes) -> bool {
        self.tx
            .upgrade()
            .is_some_and(|tx| tx.try_send(OutboundFrame::Binary(frame)).is_ok())
    }

    fn try_send_frame(&self, frame: ServerFrame) -> bool {
        self.tx
            .upgrade()
            .is_some_and(|tx| tx.try_send(OutboundFrame::Frame(frame)).is_ok())
    }

    fn disconnect(&self) {
        self.hub
            .evict_slow_client_connection(&self.client_id, self.connection_id);
    }
}

/// Composable builder for constructing a WarpSync Axum [`Router`] as a Rust library.
///
/// Supports registering optional [`ReadinessCheck`], dynamic [`SliceAuthorizer`], and modular
/// binary [`ChannelHub`] extensions (such as `EphemeralModule` and `YjsModule`).
pub struct ServerBuilder {
    hub: Arc<AsyncSyncHub>,
    auth: Arc<dyn TokenVerifier>,
    config: ServerConfig,
    readiness: Option<ReadinessCheck>,
    slice_authorizer: Option<Arc<dyn SliceAuthorizer>>,
    cluster_revoke: Option<ClusterRevocationHook>,
    cluster_wakeup: Option<ClusterWakeupHook>,
    #[cfg(feature = "channels")]
    channels: Option<Arc<ChannelHub>>,
}

impl ServerBuilder {
    pub fn new(
        hub: Arc<AsyncSyncHub>,
        auth: Arc<dyn TokenVerifier>,
        config: ServerConfig,
    ) -> Self {
        Self {
            hub,
            auth,
            config,
            readiness: None,
            slice_authorizer: None,
            cluster_revoke: None,
            cluster_wakeup: None,
            #[cfg(feature = "channels")]
            channels: None,
        }
    }

    pub fn with_readiness(mut self, readiness: Option<ReadinessCheck>) -> Self {
        self.readiness = readiness;
        self
    }

    pub fn with_slice_authorizer(
        mut self,
        slice_authorizer: Option<Arc<dyn SliceAuthorizer>>,
    ) -> Self {
        self.slice_authorizer = slice_authorizer;
        self
    }

    pub fn with_cluster_revoke(mut self, cluster_revoke: Option<ClusterRevokeHook>) -> Self {
        self.cluster_revoke = cluster_revoke.map(|hook| {
            let adapted: ClusterRevocationHook = Arc::new(move |target| match target {
                RevocationTarget::SliceAll(slice) => hook(slice, None),
                RevocationTarget::SliceClient { slice, client_id } => hook(slice, Some(client_id)),
                RevocationTarget::SliceSubject { slice, .. } => hook(slice, None),
                RevocationTarget::Subject(_) | RevocationTarget::Client(_) => {
                    Box::pin(std::future::ready(Err(
                        "cluster_revoke hook only supports slice revocations; \
                         use with_cluster_revocation for subject/client revocations"
                            .to_string(),
                    )))
                }
            });
            adapted
        });
        self
    }

    pub fn with_cluster_revocation(
        mut self,
        cluster_revoke: Option<ClusterRevocationHook>,
    ) -> Self {
        self.cluster_revoke = cluster_revoke;
        self
    }

    pub fn with_cluster_wakeup(mut self, cluster_wakeup: Option<ClusterWakeupHook>) -> Self {
        self.cluster_wakeup = cluster_wakeup;
        self
    }

    #[cfg(feature = "channels")]
    pub fn with_channels(mut self, channels: Option<Arc<ChannelHub>>) -> Self {
        self.channels = channels;
        self
    }

    pub fn build(self) -> Router {
        #[cfg(feature = "channels")]
        let internal_secret = self.config.internal_secret.clone();

        #[cfg(feature = "channels")]
        let module_internal_router = {
            let mut merged: Option<Router> = None;
            if let Some(ref hub) = self.channels {
                for module in hub.modules() {
                    if let Some(sub) = module.internal_routes() {
                        merged = Some(match merged {
                            Some(acc) => acc.merge(sub),
                            None => sub,
                        });
                    }
                }
            }
            merged.map(|r| {
                r.layer(middleware::from_fn_with_state(
                    Arc::new(internal_secret),
                    require_internal_secret,
                ))
            })
        };

        let state = AppState {
            hub: self.hub,
            auth: self.auth,
            config: Arc::new(self.config),
            readiness: self.readiness,
            slice_authorizer: self.slice_authorizer,
            cluster_revoke: self.cluster_revoke,
            cluster_wakeup: self.cluster_wakeup,
            #[cfg(feature = "channels")]
            channels: self.channels,
        };

        #[allow(unused_mut)]
        let mut router = Router::new()
            .route("/sync/ws", get(ws_handler))
            .route("/internal/wakeup", post(wakeup_handler))
            .route("/internal/revoke", post(revoke_handler))
            .route("/healthz", get(healthz_handler))
            .route("/readyz", get(readyz_handler))
            .route("/metrics", get(metrics_handler));

        #[cfg(feature = "channels")]
        {
            router = router.route("/metrics/channels", get(channel_metrics_handler));
        }

        #[allow(unused_mut)]
        let mut router = router.with_state(state);

        #[cfg(feature = "channels")]
        if let Some(internal_mods) = module_internal_router {
            router = router.nest("/internal", internal_mods);
        }

        router
    }
}

#[cfg(feature = "channels")]
async fn require_internal_secret(
    State(expected): State<Arc<Option<String>>>,
    req: Request,
    next: Next,
) -> Response {
    if !check_internal_auth(req.headers(), expected.as_deref()) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::to_value(ErrorResponse { error: "unauthorized" }).unwrap()),
        )
            .into_response();
    }
    next.run(req).await
}

#[derive(Debug, Deserialize)]
struct RevokeRequest {
    #[serde(default)]
    slice: Option<String>,
    #[serde(default)]
    client_id: Option<String>,
    #[serde(default)]
    subject: Option<String>,
}

impl RevokeRequest {
    fn into_target(self) -> Result<RevocationTarget, &'static str> {
        if self.slice.as_deref().is_some_and(|s| s.trim().is_empty()) {
            return Err("slice must be a non-empty string");
        }
        if self
            .client_id
            .as_deref()
            .is_some_and(|s| s.trim().is_empty())
        {
            return Err("client_id must be a non-empty string");
        }
        if self
            .subject
            .as_deref()
            .is_some_and(|s| s.trim().is_empty())
        {
            return Err("subject must be a non-empty string");
        }
        match (self.slice, self.client_id, self.subject) {
            (_, Some(_), Some(_)) => Err("client_id and subject cannot both be set"),
            (None, None, None) => {
                Err("at least one of slice, subject, or client_id is required")
            }
            (Some(slice), Some(client_id), None) => Ok(RevocationTarget::SliceClient {
                slice: SliceId::new(slice),
                client_id,
            }),
            (Some(slice), None, Some(subject)) => Ok(RevocationTarget::SliceSubject {
                slice: SliceId::new(slice),
                subject,
            }),
            (Some(slice), None, None) => Ok(RevocationTarget::SliceAll(SliceId::new(slice))),
            (None, None, Some(subject)) => Ok(RevocationTarget::Subject(subject)),
            (None, Some(client_id), None) => Ok(RevocationTarget::Client(client_id)),
        }
    }
}

#[derive(Debug, Serialize)]
struct OkResponse {
    ok: bool,
}

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
}

#[derive(Debug, Serialize)]
struct ReadyErrorResponse {
    status: &'static str,
    error: String,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: &'static str,
}

/// Builds the Axum [`Router`] serving:
/// - `GET /sync/ws` — WarpSync WebSocket endpoint
/// - `POST /internal/wakeup` — Post-commit tailer nudge
/// - `POST /internal/revoke` — Immediate slice revocation
/// - `GET /healthz` — Liveness probe
/// - `GET /readyz` — Readiness probe (returns `200 OK` when no readiness check is configured)
/// - `GET /metrics` — JSON snapshot of hub gauges and counters (no user data)
pub fn build_router(
    hub: Arc<AsyncSyncHub>,
    auth: Arc<dyn TokenVerifier>,
    config: ServerConfig,
) -> Router {
    build_router_with_readiness(hub, auth, config, None)
}

/// Builds the Axum [`Router`] with an optional asynchronous [`ReadinessCheck`] for `GET /readyz`.
///
/// Serves:
/// - `GET /sync/ws` — WarpSync WebSocket endpoint
/// - `POST /internal/wakeup` — Post-commit tailer nudge (bearer-protected when `internal_secret` is set)
/// - `POST /internal/revoke` — Immediate slice revocation (bearer-protected when `internal_secret` is set)
/// - `GET /healthz` — Liveness probe
/// - `GET /readyz` — Readiness probe invoking `readiness` when provided
/// - `GET /metrics` — Unauthenticated numeric hub gauges/counters (zero user data)
pub fn build_router_with_readiness(
    hub: Arc<AsyncSyncHub>,
    auth: Arc<dyn TokenVerifier>,
    config: ServerConfig,
    readiness: Option<ReadinessCheck>,
) -> Router {
    build_router_with_authorizer(hub, auth, config, readiness, None)
}

/// Builds the Axum [`Router`] with an optional [`ReadinessCheck`] and an optional dynamic
/// [`SliceAuthorizer`] (used to authorize slices for identity-only JWTs on `Subscribe`).
pub fn build_router_with_authorizer(
    hub: Arc<AsyncSyncHub>,
    auth: Arc<dyn TokenVerifier>,
    config: ServerConfig,
    readiness: Option<ReadinessCheck>,
    slice_authorizer: Option<Arc<dyn SliceAuthorizer>>,
) -> Router {
    ServerBuilder::new(hub, auth, config)
        .with_readiness(readiness)
        .with_slice_authorizer(slice_authorizer)
        .build()
}

async fn healthz_handler() -> impl IntoResponse {
    (StatusCode::OK, Json(HealthResponse { status: "ok" }))
}

async fn readyz_handler(State(state): State<AppState>) -> impl IntoResponse {
    if let Some(check) = &state.readiness {
        if let Err(err) = check().await {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(
                    serde_json::to_value(ReadyErrorResponse {
                        status: "not_ready",
                        error: err,
                    })
                    .unwrap(),
                ),
            );
        }
    }
    (
        StatusCode::OK,
        Json(serde_json::to_value(HealthResponse { status: "ready" }).unwrap()),
    )
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    (StatusCode::OK, Json(state.hub.metrics()))
}

#[cfg(feature = "channels")]
async fn channel_metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    match &state.channels {
        Some(hub) => (StatusCode::OK, Json(serde_json::to_value(hub.metrics()).unwrap())),
        None => (
            StatusCode::OK,
            Json(serde_json::json!({ "enabled": false })),
        ),
    }
}

async fn wakeup_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_internal_auth(&headers, state.config.internal_secret.as_deref()) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::to_value(ErrorResponse { error: "unauthorized" }).unwrap()),
        );
    }
    state.hub.notify_wakeup();
    if let Some(ref hook) = state.cluster_wakeup {
        if let Err(err) = hook().await {
            tracing::warn!(error = %err, "cluster wakeup propagation failed");
        }
    }
    (
        StatusCode::OK,
        Json(serde_json::to_value(OkResponse { ok: true }).unwrap()),
    )
}

/// Applies a slice revocation locally to the auth cache, optional channel hub, and sync hub.
pub fn apply_local_revocation(
    hub: &AsyncSyncHub,
    slice_authorizer: Option<&Arc<dyn SliceAuthorizer>>,
    #[cfg(feature = "channels")] channels: Option<&Arc<ChannelHub>>,
    slice: &SliceId,
    client_id: Option<&str>,
) {
    let target = match client_id {
        Some(cid) => RevocationTarget::SliceClient {
            slice: slice.clone(),
            client_id: cid.to_string(),
        },
        None => RevocationTarget::SliceAll(slice.clone()),
    };
    apply_local_revocation_target(
        hub,
        slice_authorizer,
        #[cfg(feature = "channels")]
        channels,
        &target,
    );
}

/// Applies any [`RevocationTarget`] locally to the auth cache, optional channel hub, and sync hub.
pub fn apply_local_revocation_target(
    hub: &AsyncSyncHub,
    slice_authorizer: Option<&Arc<dyn SliceAuthorizer>>,
    #[cfg(feature = "channels")] channels: Option<&Arc<ChannelHub>>,
    target: &RevocationTarget,
) {
    match target {
        RevocationTarget::SliceAll(slice) => {
            if let Some(authorizer) = slice_authorizer {
                authorizer.invalidate_slice(slice);
            }
            #[cfg(feature = "channels")]
            if let Some(channels) = channels {
                channels.revoke_slice(slice, None);
            }
            hub.revoke_slice_all(slice);
        }
        RevocationTarget::SliceClient { slice, client_id } => {
            if let Some(authorizer) = slice_authorizer {
                authorizer.invalidate_slice(slice);
            }
            #[cfg(feature = "channels")]
            if let Some(channels) = channels {
                channels.revoke_slice(slice, Some(client_id));
            }
            hub.revoke_slice(client_id, slice);
        }
        RevocationTarget::SliceSubject { slice, subject } => {
            if let Some(authorizer) = slice_authorizer {
                authorizer.invalidate_slice_for_subject(slice, subject);
            }
            #[cfg(feature = "channels")]
            if let Some(channels) = channels {
                channels.revoke_slice_for_subject(slice, subject);
            }
            hub.revoke_slice_for_subject(subject, slice);
        }
        RevocationTarget::Subject(subject) => {
            if let Some(authorizer) = slice_authorizer {
                authorizer.invalidate_subject(subject);
            }
            #[cfg(feature = "channels")]
            if let Some(channels) = channels {
                channels.revoke_subject(subject);
            }
            hub.revoke_subject(subject);
        }
        RevocationTarget::Client(client_id) => {
            #[cfg(feature = "channels")]
            if let Some(channels) = channels {
                channels.revoke_client(client_id);
            }
            hub.revoke_client(client_id);
        }
    }
}

async fn revoke_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<RevokeRequest>,
) -> impl IntoResponse {
    if !check_internal_auth(&headers, state.config.internal_secret.as_deref()) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::to_value(ErrorResponse { error: "unauthorized" }).unwrap()),
        );
    }
    let target = match body.into_target() {
        Ok(target) => target,
        Err(msg) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::to_value(ErrorResponse { error: msg }).unwrap()),
            );
        }
    };
    apply_local_revocation_target(
        &state.hub,
        state.slice_authorizer.as_ref(),
        #[cfg(feature = "channels")]
        state.channels.as_ref(),
        &target,
    );
    if let Some(ref hook) = state.cluster_revoke {
        if let Err(err) = hook(target).await {
            tracing::error!(error = %err, "failed to persist cluster-wide revocation");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::to_value(ErrorResponse { error: "cluster_revoke_failed" }).unwrap()),
            );
        }
    }
    (
        StatusCode::OK,
        Json(serde_json::to_value(OkResponse { ok: true }).unwrap()),
    )
}

const MAX_AUTH_REVOKE_RETRIES: usize = 4;

/// Explicit authorization decision produced by [`authorize_and_grant_guarded`].
enum SliceAuthOutcome {
    Granted,
    Denied,
    Error(AuthError),
}

/// Authorizes `slices` concurrently for `(subject, client_id)` and atomically grants accepted
/// slices on `hub` guarded by `hub.revocation_epoch()`, retrying if `/internal/revoke` raced
/// with the async authorizer round-trip.
async fn authorize_and_grant_guarded(
    hub: &AsyncSyncHub,
    authorizer: &Arc<dyn SliceAuthorizer>,
    subject: &str,
    client_id: &str,
    expires_at_ms: u64,
    mut to_check: Vec<SliceId>,
) -> HashMap<SliceId, SliceAuthOutcome> {
    let mut outcomes = HashMap::with_capacity(to_check.len());
    for attempt in 0..MAX_AUTH_REVOKE_RETRIES {
        let epoch_before = hub.revocation_epoch();
        let results = join_all(
            to_check
                .iter()
                .map(|slice| authorizer.authorize(subject, slice)),
        )
        .await;

        let mut accepted = Vec::new();
        for (slice, res) in to_check.into_iter().zip(results) {
            match res {
                Ok(true) => accepted.push(slice),
                Ok(false) => {
                    outcomes.insert(slice, SliceAuthOutcome::Denied);
                }
                Err(err) => {
                    outcomes.insert(slice, SliceAuthOutcome::Error(err));
                }
            }
        }
        if accepted.is_empty() {
            break;
        }
        match hub.grant_slices_if_epoch(client_id, &accepted, expires_at_ms, epoch_before) {
            Some(_) => {
                for slice in accepted {
                    outcomes.insert(slice, SliceAuthOutcome::Granted);
                }
                break;
            }
            None if attempt + 1 < MAX_AUTH_REVOKE_RETRIES => {
                to_check = accepted;
            }
            None => {
                for slice in accepted {
                    outcomes.insert(
                        slice,
                        SliceAuthOutcome::Error(AuthError::AuthorizerFailed(
                            "concurrent revocation during authorization".into(),
                        )),
                    );
                }
                break;
            }
        }
    }
    outcomes
}

fn check_internal_auth(headers: &HeaderMap, expected_secret: Option<&str>) -> bool {
    let Some(expected) = expected_secret else {
        return true;
    };
    let Some(raw) = headers.get(header::AUTHORIZATION) else {
        return false;
    };
    let Ok(value) = raw.to_str() else {
        return false;
    };
    let Some(token) = value.strip_prefix("Bearer ") else {
        return false;
    };
    constant_time_eq(token.as_bytes(), expected.as_bytes())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.read_buffer_size(WS_READ_BUFFER_BYTES)
        .on_upgrade(move |socket| handle_socket(socket, state))
}

/// A frame that needs handling, as opposed to a ping, pong or close.
enum InboundFrame {
    Text(Utf8Bytes),
    Binary(Bytes),
}

struct DisconnectGuard {
    hub: Arc<AsyncSyncHub>,
    client_id: String,
    connection_id: u64,
}

impl Drop for DisconnectGuard {
    fn drop(&mut self) {
        self.hub
            .disconnect_client_connection(&self.client_id, self.connection_id);
    }
}

async fn handle_socket(socket: WebSocket, state: AppState) {
    let (mut ws_tx, mut ws_rx) = socket.split();

    // 1. Handshake: wait for ClientFrame::Hello.
    let hello = match read_hello(&mut ws_rx, &mut ws_tx).await {
        Some(hello) => hello,
        None => return,
    };

    let (token, client_id, protocol_version) = hello;

    if !(MIN_PROTOCOL_VERSION..=PROTOCOL_VERSION).contains(&protocol_version) {
        let _ = send_ws_frame(
            &mut ws_tx,
            &ServerFrame::Error {
                code: "unsupported_protocol".into(),
                message: format!(
                    "unsupported protocol version {protocol_version}; expected \
                     {MIN_PROTOCOL_VERSION} to {PROTOCOL_VERSION}"
                ),
            },
        )
        .await;
        let _ = ws_tx.send(Message::Close(None)).await;
        return;
    }

    if client_id.is_empty() {
        let _ = send_ws_frame(
            &mut ws_tx,
            &ServerFrame::Error {
                code: "invalid_client_id".into(),
                message: "client_id must be non-empty".into(),
            },
        )
        .await;
        let _ = ws_tx.send(Message::Close(None)).await;
        return;
    }

    let claims = match state.auth.verify(&token) {
        Ok(claims) => claims,
        Err(AuthError::Expired) => {
            let _ = send_ws_frame(
                &mut ws_tx,
                &ServerFrame::Error {
                    code: "token_expired".into(),
                    message: "authentication token expired".into(),
                },
            )
            .await;
            let _ = ws_tx.send(Message::Close(None)).await;
            return;
        }
        Err(err) => {
            let _ = send_ws_frame(
                &mut ws_tx,
                &ServerFrame::Error {
                    code: "unauthorized".into(),
                    message: err.to_string(),
                },
            )
            .await;
            let _ = ws_tx.send(Message::Close(None)).await;
            return;
        }
    };

    if now_epoch_ms() >= claims.expires_at_ms {
        let _ = send_ws_frame(
            &mut ws_tx,
            &ServerFrame::Error {
                code: "token_expired".into(),
                message: "authentication token expired".into(),
            },
        )
        .await;
        let _ = ws_tx.send(Message::Close(None)).await;
        return;
    }

    // 2. Register client with hub (queues ServerFrame::Ready) and guard cleanup on exit/drop.
    let conn = state.hub.connect_client_raw_with_subject(
        client_id.clone(),
        claims.subject.clone(),
        claims.slices,
        claims.expires_at_ms,
        protocol_version,
    );
    let _disconnect_guard = DisconnectGuard {
        hub: Arc::clone(&state.hub),
        client_id: client_id.clone(),
        connection_id: conn.connection_id,
    };

    #[cfg(feature = "channels")]
    let mut conn_channels = state.channels.as_ref().map(|ch| {
        let peer: Arc<dyn PeerSink> = Arc::new(WsPeerSink {
            tx: conn.tx.clone(),
            hub: Arc::clone(&state.hub),
            client_id: client_id.clone(),
            connection_id: conn.connection_id,
        });
        ch.new_connection(
            client_id.clone(),
            conn.connection_id,
            claims.subject.clone(),
            peer,
        )
    });

    // 3. Run the outbound writer concurrently with inbound frame handling so snapshots larger
    //    than `client_queue_capacity` stream smoothly with backpressure instead of blocking
    //    their own reader loop.
    let (ctrl_tx, mut ctrl_rx) = tokio::sync::mpsc::channel::<Message>(16);
    let mut outbound_rx = conn.rx;
    let expires_at_ms = claims.expires_at_ms;

    let writer_fut = async move {
        let expiry_sleep = tokio::time::sleep(next_expiry_sleep(expires_at_ms));
        tokio::pin!(expiry_sleep);

        loop {
            tokio::select! {
                biased;
                _ = &mut expiry_sleep => {
                    if now_epoch_ms() >= expires_at_ms {
                        let _ = send_ws_frame(
                            &mut ws_tx,
                            &ServerFrame::Error {
                                code: "token_expired".into(),
                                message: "authentication token expired".into(),
                            },
                        )
                        .await;
                        let _ = ws_tx.send(Message::Close(None)).await;
                        break;
                    }
                    expiry_sleep
                        .as_mut()
                        .reset(tokio::time::Instant::now() + next_expiry_sleep(expires_at_ms));
                }
                maybe_ctrl = ctrl_rx.recv() => {
                    match maybe_ctrl {
                        Some(msg) => {
                            let sent = tokio::time::timeout(WS_WRITE_TIMEOUT, ws_tx.send(msg)).await;
                            if !matches!(sent, Ok(Ok(()))) {
                                break;
                            }
                        }
                        None => {
                            let _ = ws_tx.send(Message::Close(None)).await;
                            break;
                        }
                    }
                }
                maybe_frame = outbound_rx.recv() => {
                    match maybe_frame {
                        Some(first) => {
                            let Some(first_msg) = outbound_to_ws_message(first) else {
                                break;
                            };
                            let sent = tokio::time::timeout(WS_WRITE_TIMEOUT, async {
                                let mut batched = 1usize;
                                let mut batched_bytes = message_bytes(&first_msg);
                                ws_tx.feed(first_msg).await?;
                                while batched < WRITE_BATCH_FRAMES
                                    && batched_bytes < WRITE_BATCH_BYTES
                                {
                                    match outbound_rx.try_recv() {
                                        Ok(next) => {
                                            if let Some(msg) = outbound_to_ws_message(next) {
                                                batched += 1;
                                                batched_bytes += message_bytes(&msg);
                                                ws_tx.feed(msg).await?;
                                            }
                                        }
                                        Err(_) => break,
                                    }
                                }
                                ws_tx.flush().await
                            })
                            .await;
                            if !matches!(sent, Ok(Ok(()))) {
                                break;
                            }
                        }
                        None => {
                            let _ = ws_tx.send(Message::Close(None)).await;
                            break;
                        }
                    }
                }
            }
        }
    };

    // Read the socket apart from handling its frames, so a ping is answered while a long
    // subscribe is still running. Otherwise the client would time out and start the subscribe
    // again.
    let (inbound_tx, mut inbound_rx) = tokio::sync::mpsc::channel(INBOUND_QUEUE_FRAMES);
    let pong_tx = ctrl_tx.clone();
    let socket_reader_fut = async move {
        while let Some(Ok(msg)) = ws_rx.next().await {
            let forwarded = match msg {
                Message::Ping(payload) => pong_tx.send(Message::Pong(payload)).await.is_ok(),
                Message::Pong(_) => true,
                Message::Close(_) => false,
                Message::Text(text) => inbound_tx.send(InboundFrame::Text(text)).await.is_ok(),
                Message::Binary(raw) => inbound_tx.send(InboundFrame::Binary(raw)).await.is_ok(),
            };
            if !forwarded {
                break;
            }
        }
        // Dropping `inbound_tx` lets the handler finish the frames already received, then stop.
    };

    let handler_fut = async {
        while let Some(frame) = inbound_rx.recv().await {
            match frame {
                InboundFrame::Text(text) => {
                    match serde_json::from_str::<ClientFrame>(text.as_str()) {
                        Ok(ClientFrame::Subscribe { slices }) => {
                            if slices.is_empty() {
                                continue;
                            }
                            let Some(ref authorizer) = state.slice_authorizer else {
                                state.hub.subscribe(&client_id, slices).await;
                                continue;
                            };
                            let Some(already_granted_mask) =
                                state.hub.all_slices_granted(&client_id, &slices)
                            else {
                                state.hub.subscribe(&client_id, slices).await;
                                continue;
                            };

                            let mut unique_to_check: Vec<SliceId> = Vec::new();
                            let mut seen_to_check: HashSet<&SliceId> = HashSet::new();
                            for (sub, &granted) in slices.iter().zip(&already_granted_mask) {
                                if !granted && seen_to_check.insert(&sub.slice) {
                                    unique_to_check.push(sub.slice.clone());
                                }
                            }
                            drop(seen_to_check);

                            let auth_map = authorize_and_grant_guarded(
                                &state.hub,
                                authorizer,
                                &claims.subject,
                                &client_id,
                                expires_at_ms,
                                unique_to_check,
                            )
                            .await;

                            let mut allowed_subs = Vec::with_capacity(slices.len());
                            let mut direct_frames: Vec<ServerFrame> = Vec::new();

                            for (sub, already_granted) in
                                slices.into_iter().zip(already_granted_mask)
                            {
                                if already_granted {
                                    allowed_subs.push(sub);
                                    continue;
                                }
                                match auth_map.get(&sub.slice) {
                                    Some(SliceAuthOutcome::Granted) | None => {
                                        allowed_subs.push(sub);
                                    }
                                    Some(SliceAuthOutcome::Denied) => {
                                        if sub.resumes() {
                                            direct_frames.push(ServerFrame::SliceRevoked {
                                                slice: sub.slice,
                                            });
                                        } else {
                                            allowed_subs.push(sub);
                                        }
                                    }
                                    Some(SliceAuthOutcome::Error(err)) => {
                                        direct_frames.push(ServerFrame::Error {
                                            code: "auth_error".into(),
                                            message: format!(
                                                "authorization failed for slice {:?}: {err}",
                                                sub.slice
                                            ),
                                        });
                                    }
                                }
                            }

                            for frame in direct_frames {
                                state.hub.send_frame(&client_id, frame);
                            }

                            if !allowed_subs.is_empty() {
                                state.hub.subscribe(&client_id, allowed_subs).await;
                            }
                        }
                        Ok(ClientFrame::Unsubscribe { slices }) => {
                            state.hub.unsubscribe(&client_id, &slices);
                        }
                        Ok(ClientFrame::ChannelJoin { channel, meta }) => {
                            #[cfg(feature = "channels")]
                            {
                                if let (Some(ref channels_hub), Some(ref mut cc)) =
                                    (&state.channels, &mut conn_channels)
                                {
                                    let auth_slice = channels_hub.auth_slice_for(&channel);
                                    let channel_slice = SliceId::new(channel.clone());
                                    let already_granted =
                                        state.hub.is_slice_granted(&client_id, &auth_slice)
                                            || state.hub.is_slice_granted(&client_id, &channel_slice);
                                    let outcome = if already_granted {
                                        SliceAuthOutcome::Granted
                                    } else if let Some(ref authorizer) = state.slice_authorizer {
                                        authorize_and_grant_guarded(
                                            &state.hub,
                                            authorizer,
                                            &claims.subject,
                                            &client_id,
                                            expires_at_ms,
                                            vec![auth_slice.clone()],
                                        )
                                        .await
                                        .remove(&auth_slice)
                                        .unwrap_or(SliceAuthOutcome::Denied)
                                    } else {
                                        SliceAuthOutcome::Denied
                                    };
                                    match outcome {
                                        SliceAuthOutcome::Granted => {
                                            if let Err(err) = cc.join(channel.clone(), meta).await {
                                                state.hub.send_frame(
                                                    &client_id,
                                                    ServerFrame::ChannelError {
                                                        channel: Some(channel),
                                                        channel_id: None,
                                                        code: err.code().to_string(),
                                                        message: err.to_string(),
                                                        meta: err.meta(),
                                                    },
                                                );
                                            } else if !state
                                                .hub
                                                .is_slice_granted(&client_id, &auth_slice)
                                                && !state
                                                    .hub
                                                    .is_slice_granted(&client_id, &channel_slice)
                                            {
                                                // A revocation landed while `cc.join()` was awaiting.
                                                channels_hub
                                                    .revoke_slice(&auth_slice, Some(&client_id));
                                            }
                                        }
                                        SliceAuthOutcome::Denied => {
                                            state.hub.send_frame(
                                                &client_id,
                                                ServerFrame::ChannelError {
                                                    channel: Some(channel),
                                                    channel_id: None,
                                                    code: "forbidden".into(),
                                                    message: "channel access denied".into(),
                                                    meta: None,
                                                },
                                            );
                                        }
                                        SliceAuthOutcome::Error(err) => {
                                            state.hub.send_frame(
                                                &client_id,
                                                ServerFrame::ChannelError {
                                                    channel: Some(channel),
                                                    channel_id: None,
                                                    code: "auth_error".into(),
                                                    message: err.to_string(),
                                                    meta: None,
                                                },
                                            );
                                        }
                                    }
                                } else {
                                    state.hub.send_frame(
                                        &client_id,
                                        ServerFrame::ChannelError {
                                            channel: Some(channel),
                                            channel_id: None,
                                            code: "channels_disabled".into(),
                                            message: "channels are not enabled on this server"
                                                .into(),
                                            meta: None,
                                        },
                                    );
                                }
                            }
                            #[cfg(not(feature = "channels"))]
                            {
                                let _ = meta;
                                state.hub.send_frame(
                                    &client_id,
                                    ServerFrame::ChannelError {
                                        channel: Some(channel),
                                        channel_id: None,
                                        code: "channels_disabled".into(),
                                        message: "channels feature is not compiled into this server"
                                            .into(),
                                        meta: None,
                                    },
                                );
                            }
                        }
                        Ok(ClientFrame::ChannelLeave { channel_id }) => {
                            #[cfg(feature = "channels")]
                            if let Some(ref mut cc) = conn_channels {
                                cc.leave(channel_id);
                            }
                            #[cfg(not(feature = "channels"))]
                            {
                                let _ = channel_id;
                            }
                        }
                        Ok(ClientFrame::Hello { .. }) => {
                            if send_ctrl_frame(
                                &ctrl_tx,
                                &ServerFrame::Error {
                                    code: "unexpected_hello".into(),
                                    message: "client already authenticated".into(),
                                },
                            )
                            .await
                            .is_err()
                            {
                                break;
                            }
                        }
                        Err(err) => {
                            if send_ctrl_frame(
                                &ctrl_tx,
                                &ServerFrame::Error {
                                    code: "invalid_frame".into(),
                                    message: err.to_string(),
                                },
                            )
                            .await
                            .is_err()
                            {
                                break;
                            }
                        }
                    }
                }
                InboundFrame::Binary(payload) => {
                    #[cfg(feature = "channels")]
                    if let Some(ref mut cc) = conn_channels {
                        if let Err((channel_id, err)) = cc.handle_binary(payload) {
                            state.hub.send_frame(
                                &client_id,
                                ServerFrame::ChannelError {
                                    channel: None,
                                    channel_id,
                                    code: err.code().to_string(),
                                    message: err.to_string(),
                                    meta: err.meta(),
                                },
                            );
                        }
                        continue;
                    }
                    #[cfg(not(feature = "channels"))]
                    let _ = payload;
                    if send_ctrl_frame(
                        &ctrl_tx,
                        &ServerFrame::Error {
                            code: "invalid_frame".into(),
                            message: "expected JSON text frame".into(),
                        },
                    )
                    .await
                    .is_err()
                    {
                        break;
                    }
                }
            }
        }
    };

    tokio::select! {
        _ = writer_fut => {}
        _ = async { tokio::join!(socket_reader_fut, handler_fut) } => {}
    }
}

async fn send_ctrl_frame(
    ctrl_tx: &tokio::sync::mpsc::Sender<Message>,
    frame: &ServerFrame,
) -> Result<(), ()> {
    let text = serde_json::to_string(frame).map_err(|_| ())?;
    ctrl_tx
        .send(Message::Text(text.into()))
        .await
        .map_err(|_| ())
}

async fn read_hello(
    ws_rx: &mut futures_util::stream::SplitStream<WebSocket>,
    ws_tx: &mut futures_util::stream::SplitSink<WebSocket, Message>,
) -> Option<(String, String, u32)> {
    let deadline = tokio::time::Instant::now() + WS_HANDSHAKE_TIMEOUT;
    loop {
        let next = tokio::time::timeout_at(deadline, ws_rx.next()).await;
        match next {
            Err(_) => {
                let _ = send_ws_frame(
                    ws_tx,
                    &ServerFrame::Error {
                        code: "handshake_timeout".into(),
                        message: "timed out waiting for hello frame".into(),
                    },
                )
                .await;
                let _ = ws_tx.send(Message::Close(None)).await;
                return None;
            }
            Ok(Some(Ok(Message::Ping(payload)))) => {
                if ws_tx.send(Message::Pong(payload)).await.is_err() {
                    return None;
                }
            }
            Ok(Some(Ok(Message::Pong(_)))) => {}
            Ok(Some(Ok(Message::Text(text)))) => match serde_json::from_str::<ClientFrame>(text.as_str()) {
                Ok(ClientFrame::Hello {
                    token,
                    client_id,
                    protocol_version,
                }) => return Some((token, client_id, protocol_version)),
                Ok(_) => {
                    let _ = send_ws_frame(
                        ws_tx,
                        &ServerFrame::Error {
                            code: "expected_hello".into(),
                            message: "first frame must be hello".into(),
                        },
                    )
                    .await;
                    let _ = ws_tx.send(Message::Close(None)).await;
                    return None;
                }
                Err(err) => {
                    let _ = send_ws_frame(
                        ws_tx,
                        &ServerFrame::Error {
                            code: "invalid_frame".into(),
                            message: err.to_string(),
                        },
                    )
                    .await;
                    let _ = ws_tx.send(Message::Close(None)).await;
                    return None;
                }
            },
            Ok(Some(Ok(Message::Binary(_)))) => {
                let _ = send_ws_frame(
                    ws_tx,
                    &ServerFrame::Error {
                        code: "invalid_frame".into(),
                        message: "expected JSON text hello frame".into(),
                    },
                )
                .await;
                let _ = ws_tx.send(Message::Close(None)).await;
                return None;
            }
            Ok(Some(Ok(Message::Close(_)))) | Ok(Some(Err(_))) | Ok(None) => return None,
        }
    }
}

fn outbound_to_ws_message(frame: OutboundFrame) -> Option<Message> {
    match frame {
        OutboundFrame::RawJson(raw) | OutboundFrame::Snapshot(raw, _) => Some(Message::Text(raw)),
        OutboundFrame::Frame(f) => serde_json::to_string(&f).ok().map(|s| Message::Text(s.into())),
        OutboundFrame::Binary(bin) => Some(Message::Binary(bin)),
    }
}

fn message_bytes(message: &Message) -> usize {
    match message {
        Message::Text(text) => text.len(),
        Message::Binary(bytes) | Message::Ping(bytes) | Message::Pong(bytes) => bytes.len(),
        Message::Close(_) => 0,
    }
}

async fn send_ws_frame(
    ws_tx: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    frame: &ServerFrame,
) -> Result<(), ()> {
    let text = serde_json::to_string(frame).map_err(|_| ())?;
    tokio::time::timeout(WS_WRITE_TIMEOUT, ws_tx.send(Message::Text(text.into())))
        .await
        .map_err(|_| ())?
        .map_err(|_| ())
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn next_expiry_sleep(expires_at_ms: u64) -> Duration {
    let remaining = expires_at_ms.saturating_sub(now_epoch_ms());
    Duration::from_millis(remaining.min(MAX_EXPIRY_SLEEP_CHUNK_MS))
}
