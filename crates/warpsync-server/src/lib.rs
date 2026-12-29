//! WarpSync WebSocket sync server, JWT slice auth, observability, and standalone runner.

pub mod adapter;
pub mod auth;
pub mod config;
pub mod http;
pub mod hub;
pub mod runner;

mod history;

pub use adapter::{InMemorySourceAdapter, SyncSourceAdapter};
pub use auth::{
    AuthError, CachedSliceAuthorizer, Hs256JwtAuth, Rs256JwtAuth, SliceAuthorizer, TokenVerifier,
    VerifiedClaims,
};
pub use config::{AppConfig, ConfigError, TableConfig};
#[cfg(feature = "channels")]
pub use config::ChannelsAppConfig;
#[cfg(feature = "yjs")]
pub use config::YjsAppConfig;
pub use http::{
    apply_local_revocation, apply_local_revocation_target, build_router,
    build_router_with_authorizer, build_router_with_readiness, ClusterRevocationHook,
    ClusterRevokeHook, ClusterWakeupHook, ReadinessCheck, RevocationTarget, ServerBuilder,
    ServerConfig,
};
pub use hub::{
    AsyncSyncHub, ClientConnection, HubConfig, HubMetricsSnapshot, OutboundFrame,
    RawClientConnection,
};
pub use runner::{run_server, run_server_on_listener, spawn_pg_notify_listener, ServerError};

#[cfg(feature = "channels")]
pub use warpsync_channels;
#[cfg(feature = "yjs")]
pub use warpsync_yjs;
