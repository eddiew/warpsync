//! WarpSync WebSocket sync server, JWT slice auth, observability, and standalone runner.

pub mod adapter;
pub mod auth;
pub mod config;
pub mod http;
pub mod hub;
pub mod runner;

pub use adapter::{InMemorySourceAdapter, SyncSourceAdapter};
pub use auth::{
    AuthError, CachedSliceAuthorizer, Hs256JwtAuth, Rs256JwtAuth, SliceAuthorizer, TokenVerifier,
    VerifiedClaims,
};
pub use config::{AppConfig, ConfigError, TableConfig};
pub use http::{
    build_router, build_router_with_authorizer, build_router_with_readiness, ReadinessCheck,
    ServerConfig,
};
pub use hub::{
    AsyncSyncHub, ClientConnection, HubConfig, HubMetricsSnapshot, OutboundFrame,
    RawClientConnection,
};
pub use runner::{run_server, run_server_on_listener, spawn_pg_notify_listener, ServerError};
