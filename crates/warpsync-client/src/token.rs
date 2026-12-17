use crate::error::ClientError;
use std::future::Future;
use std::sync::RwLock;
use warpsync_protocol::{BoxFuture, SliceId};

/// Authentication session returned by a [`TokenProvider`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthSession {
    pub token: String,
    pub slices: Vec<SliceId>,
}

impl AuthSession {
    pub fn new(token: impl Into<String>, slices: Vec<SliceId>) -> Self {
        Self {
            token: token.into(),
            slices,
        }
    }
}

/// Supplies fresh authentication tokens (and default desired slices) for each WebSocket session.
pub trait TokenProvider: Send + Sync {
    fn fetch_token(&self) -> BoxFuture<'_, Result<AuthSession, ClientError>>;
}

/// In-memory token provider backed by an `RwLock`, supporting live token/slice updates.
#[derive(Debug)]
pub struct StaticTokenProvider {
    session: RwLock<AuthSession>,
}

impl StaticTokenProvider {
    pub fn new(token: impl Into<String>, slices: Vec<SliceId>) -> Self {
        Self {
            session: RwLock::new(AuthSession {
                token: token.into(),
                slices,
            }),
        }
    }

    /// Replaces the stored token and default slices used on subsequent connections/refreshes.
    pub fn update(&self, token: impl Into<String>, slices: Vec<SliceId>) {
        let mut guard = self
            .session
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.token = token.into();
        guard.slices = slices;
    }
}

impl TokenProvider for StaticTokenProvider {
    fn fetch_token(&self) -> BoxFuture<'_, Result<AuthSession, ClientError>> {
        let session = self
            .session
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        Box::pin(async move { Ok(session) })
    }
}

/// [`TokenProvider`] wrapping an async closure returning `Result<AuthSession, ClientError>`.
pub struct FnTokenProvider<F> {
    f: F,
}

impl<F, Fut> FnTokenProvider<F>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<AuthSession, ClientError>> + Send + 'static,
{
    pub fn new(closure: F) -> Self {
        Self { f: closure }
    }
}

impl<F, Fut> TokenProvider for FnTokenProvider<F>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<AuthSession, ClientError>> + Send + 'static,
{
    fn fetch_token(&self) -> BoxFuture<'_, Result<AuthSession, ClientError>> {
        Box::pin((self.f)())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[tokio::test]
    async fn static_token_provider_supports_dynamic_updates() {
        let provider =
            StaticTokenProvider::new("tok-1", vec![SliceId::new("slice:a")]);
        let s1 = provider.fetch_token().await.unwrap();
        assert_eq!(s1.token, "tok-1");
        assert_eq!(s1.slices, vec![SliceId::new("slice:a")]);

        provider.update("tok-2", vec![SliceId::new("slice:b")]);
        let s2 = provider.fetch_token().await.unwrap();
        assert_eq!(s2.token, "tok-2");
        assert_eq!(s2.slices, vec![SliceId::new("slice:b")]);
    }

    #[tokio::test]
    async fn fn_token_provider_invokes_async_closure() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let provider = FnTokenProvider::new(move || {
            let counter = Arc::clone(&counter);
            async move {
                let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(AuthSession::new(
                    format!("tok-{n}"),
                    vec![SliceId::new("slice:fn")],
                ))
            }
        });

        assert_eq!(provider.fetch_token().await.unwrap().token, "tok-1");
        assert_eq!(provider.fetch_token().await.unwrap().token, "tok-2");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
