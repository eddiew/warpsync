use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use warpsync_core::InMemoryOutbox;
use warpsync_protocol::{
    AsyncChangeSource, BoxFuture, ChangeSource, CommittedTx, Cursor, RawSnapshotPart, SliceId, SliceSnapshot,
    SourceError,
};

/// Convenience alias for an async-adapted [`InMemoryOutbox`].
pub type InMemorySourceAdapter = SyncSourceAdapter<InMemoryOutbox>;

/// Adapts any synchronous [`ChangeSource`] (such as `warpsync_core::InMemoryOutbox`) behind an
/// `Arc<RwLock<S>>` so it can back [`crate::AsyncSyncHub`] and the Axum WebSocket server.
#[derive(Debug)]
pub struct SyncSourceAdapter<S> {
    inner: Arc<RwLock<S>>,
}

impl<S> Clone for SyncSourceAdapter<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<S> SyncSourceAdapter<S> {
    /// Wraps a `ChangeSource` value in a new shared `RwLock`.
    pub fn new(source: S) -> Self {
        Self {
            inner: Arc::new(RwLock::new(source)),
        }
    }

    /// Wraps an existing `Arc<RwLock<S>>`.
    pub fn from_arc(inner: Arc<RwLock<S>>) -> Self {
        Self { inner }
    }

    /// Returns a reference to the shared `Arc<RwLock<S>>`.
    pub fn inner(&self) -> &Arc<RwLock<S>> {
        &self.inner
    }

    /// Acquires a shared read guard on the underlying source.
    pub fn read(&self) -> RwLockReadGuard<'_, S> {
        self.inner.read().expect("sync source lock poisoned")
    }

    /// Acquires an exclusive write guard on the underlying source.
    pub fn write(&self) -> RwLockWriteGuard<'_, S> {
        self.inner.write().expect("sync source lock poisoned")
    }
}

impl SyncSourceAdapter<InMemoryOutbox> {
    /// Creates a new `SyncSourceAdapter` backed by an empty [`InMemoryOutbox`].
    pub fn in_memory() -> Self {
        Self::new(InMemoryOutbox::new())
    }
}

impl<S> AsyncChangeSource for SyncSourceAdapter<S>
where
    S: ChangeSource + Send + Sync + 'static,
{
    fn read_changes<'a>(
        &'a self,
        slice: &'a SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<CommittedTx>, SourceError>> {
        let res = self
            .inner
            .read()
            .map_err(|_| SourceError::Storage("sync source lock poisoned".into()))
            .and_then(|guard| guard.read_changes(slice, after_cursor, limit));
        Box::pin(async move { res })
    }

    fn read_snapshot<'a>(
        &'a self,
        slice: &'a SliceId,
    ) -> BoxFuture<'a, Result<SliceSnapshot, SourceError>> {
        let res = self
            .inner
            .read()
            .map_err(|_| SourceError::Storage("sync source lock poisoned".into()))
            .and_then(|guard| guard.read_snapshot(slice));
        Box::pin(async move { res })
    }

    fn read_snapshot_part<'a>(
        &'a self,
        slice: &'a SliceId,
        position: Option<&'a str>,
    ) -> BoxFuture<'a, Result<RawSnapshotPart, SourceError>> {
        let res = self
            .inner
            .read()
            .map_err(|_| SourceError::Storage("sync source lock poisoned".into()))
            .and_then(|guard| guard.read_snapshot_part(slice, position));
        Box::pin(async move { res })
    }

    fn tail_committed<'a>(
        &'a self,
        after_watermark: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<(Cursor, Vec<CommittedTx>), SourceError>> {
        let res = self
            .inner
            .read()
            .map_err(|_| SourceError::Storage("sync source lock poisoned".into()))
            .and_then(|guard| guard.tail_committed(after_watermark, limit));
        Box::pin(async move { res })
    }
}
