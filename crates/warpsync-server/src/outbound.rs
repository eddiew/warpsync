//! One connection's outbound queue.
//!
//! A connection has two bounded lanes. The bulk lane carries table sync, where order matters:
//! `Ready`, snapshots, transactions and revocations of slices. The channel lane carries channel
//! replies and messages, which don't depend on table sync and which someone is usually waiting for,
//! so they go first. Each lane keeps its own order.

use axum::extract::ws::Utf8Bytes;
use bytes::Bytes;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{mpsc, Notify, OwnedSemaphorePermit, Semaphore};
use warpsync_protocol::ServerFrame;

/// Channel frames sent in a row while bulk frames wait. Then one bulk frame goes out, so busy
/// channels slow table sync down but never stop it.
const CHANNEL_BURST_FRAMES: usize = 16;
/// The channel lane holds at least this many frames, however small the configured queue, because
/// one join is answered with several.
const MIN_CHANNEL_QUEUE_FRAMES: usize = 16;

/// Outbound frame delivered to raw WebSocket connections.
///
/// Broadcast frames (`ServerFrame::Tx`, `ServerFrame::SliceRevoked`) are serialized once into a
/// shared [`Utf8Bytes`] and fanned out zero-copy across all subscribed clients. Binary channel frames
/// (`OutboundFrame::Binary`) are likewise shared zero-copy via `bytes::Bytes`.
#[derive(Debug, Clone)]
pub enum OutboundFrame {
    Frame(ServerFrame),
    RawJson(Utf8Bytes),
    /// Part of a snapshot or backlog, which is streamed at the pace the client reads. It holds its
    /// place in the stream's window until it is written.
    Streamed(Utf8Bytes, Arc<StreamPlace>),
    Binary(Bytes),
}

/// A streamed frame's share of the space streams may use in the queue.
#[derive(Debug)]
pub struct StreamPlace {
    _in_queue: OwnedSemaphorePermit,
    _in_snapshot: Option<OwnedSemaphorePermit>,
}

/// Why a frame could not be queued for a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SendFailure {
    /// The client reads too slowly and its queue is full.
    Full,
    /// The connection is gone.
    Closed,
}

impl<T> From<mpsc::error::TrySendError<T>> for SendFailure {
    fn from(err: mpsc::error::TrySendError<T>) -> Self {
        match err {
            mpsc::error::TrySendError::Full(_) => SendFailure::Full,
            mpsc::error::TrySendError::Closed(_) => SendFailure::Closed,
        }
    }
}

/// A `Ready` whose content can still change, because it hasn't been written yet.
pub(crate) type UnsentReady = Arc<Mutex<Option<ServerFrame>>>;

#[derive(Debug)]
enum BulkItem {
    Frame(OutboundFrame),
    Ready(UnsentReady),
}

/// Replaces the content of a queued `Ready`. Returns the frame if it was already written.
pub(crate) fn replace_unsent_ready(
    ready: &UnsentReady,
    frame: ServerFrame,
) -> Result<(), ServerFrame> {
    let mut unsent = ready.lock().unwrap_or_else(PoisonError::into_inner);
    if unsent.is_none() {
        return Err(frame);
    }
    *unsent = Some(frame);
    Ok(())
}

/// Creates a connection's queue. Each lane holds `capacity` frames.
pub(crate) fn outbound_queue(capacity: usize) -> (OutboundSender, OutboundReceiver) {
    let (bulk_tx, bulk_rx) = mpsc::channel(capacity);
    let (channel_tx, channel_rx) = mpsc::channel(capacity.max(MIN_CHANNEL_QUEUE_FRAMES));
    let channel_drained = Arc::new(Notify::new());
    let sender = OutboundSender {
        bulk: bulk_tx,
        channel: channel_tx,
        stream_window: Arc::new(Semaphore::new(capacity - live_reserve(capacity))),
        channel_drained: Arc::clone(&channel_drained),
    };
    let receiver = OutboundReceiver {
        bulk: bulk_rx,
        channel: channel_rx,
        channel_drained,
        // The first `Ready` is already queued by the time anyone reads, and goes before all else.
        channel_streak: CHANNEL_BURST_FRAMES,
    };
    (sender, receiver)
}

/// Bulk slots that streams leave free for live transactions and grants. Without them, any frame
/// that can't wait would find the queue full during a long catch-up and disconnect the client.
fn live_reserve(capacity: usize) -> usize {
    capacity / 4
}

#[derive(Clone)]
pub(crate) struct OutboundSender {
    bulk: mpsc::Sender<BulkItem>,
    channel: mpsc::Sender<OutboundFrame>,
    /// Places in the bulk lane that streams may take. Closed when the client is removed.
    stream_window: Arc<Semaphore>,
    channel_drained: Arc<Notify>,
}

impl OutboundSender {
    pub(crate) fn try_send(&self, frame: OutboundFrame) -> Result<(), SendFailure> {
        if is_channel_frame(&frame) {
            self.channel.try_send(frame)?;
        } else {
            self.bulk.try_send(BulkItem::Frame(frame))?;
        }
        Ok(())
    }

    /// Queues a `Ready` that later grants may still update.
    pub(crate) fn try_send_ready(&self, frame: ServerFrame) -> Result<UnsentReady, SendFailure> {
        let ready = Arc::new(Mutex::new(Some(frame)));
        self.bulk.try_send(BulkItem::Ready(Arc::clone(&ready)))?;
        Ok(ready)
    }

    /// Waits for room in the bulk lane.
    pub(crate) async fn send_bulk(&self, frame: OutboundFrame) -> Result<(), SendFailure> {
        self.bulk
            .send(BulkItem::Frame(frame))
            .await
            .map_err(|_| SendFailure::Closed)
    }

    /// Sends a frame of a snapshot or backlog once the client has read enough of the ones before.
    pub(crate) async fn send_streamed(
        &self,
        json: Utf8Bytes,
        snapshot_window: Option<&Arc<Semaphore>>,
    ) -> Result<(), SendFailure> {
        let places = async {
            let in_snapshot = match snapshot_window {
                Some(window) => Some(Arc::clone(window).acquire_owned().await?),
                None => None,
            };
            let in_queue = Arc::clone(&self.stream_window).acquire_owned().await?;
            Ok::<_, tokio::sync::AcquireError>(StreamPlace {
                _in_queue: in_queue,
                _in_snapshot: in_snapshot,
            })
        };
        // The client may leave while its queue is full.
        let place = tokio::select! {
            place = places => place.map_err(|_| SendFailure::Closed)?,
            () = self.bulk.closed() => return Err(SendFailure::Closed),
        };
        self.send_bulk(OutboundFrame::Streamed(json, Arc::new(place)))
            .await
    }

    /// [`Self::send_streamed`] without waiting.
    pub(crate) fn try_send_streamed(&self, json: Utf8Bytes) -> Result<(), SendFailure> {
        let in_queue = Arc::clone(&self.stream_window)
            .try_acquire_owned()
            .map_err(|_| SendFailure::Full)?;
        let place = StreamPlace {
            _in_queue: in_queue,
            _in_snapshot: None,
        };
        self.try_send(OutboundFrame::Streamed(json, Arc::new(place)))
    }

    /// Whether `backlog` streamed frames and one more can be queued without waiting.
    pub(crate) fn has_room_for(&self, backlog: usize) -> bool {
        backlog < self.bulk.capacity() && backlog <= self.stream_window.available_permits()
    }

    /// Ends a stream in progress. It holds a sender, which would keep the connection open until it
    /// finished.
    pub(crate) fn stop_streams(&self) {
        self.stream_window.close();
    }

    pub(crate) async fn wait_for_free_slot(&self) -> Result<(), SendFailure> {
        self.bulk
            .reserve()
            .await
            .map(|_| ())
            .map_err(|_| SendFailure::Closed)
    }

    pub(crate) fn channel_sender(&self) -> ChannelSender {
        ChannelSender {
            tx: self.channel.downgrade(),
            drained: Arc::clone(&self.channel_drained),
        }
    }
}

/// Whether `frame` goes in the channel lane.
fn is_channel_frame(frame: &OutboundFrame) -> bool {
    match frame {
        OutboundFrame::Binary(_) => true,
        OutboundFrame::Frame(frame) => matches!(
            frame,
            ServerFrame::ChannelJoined { .. }
                | ServerFrame::ChannelRevoked { .. }
                | ServerFrame::ChannelError { .. }
                | ServerFrame::ChannelSyncDigests { .. }
        ),
        OutboundFrame::RawJson(_) | OutboundFrame::Streamed(..) => false,
    }
}

/// Queues frames in a connection's channel lane without keeping the connection open.
#[derive(Clone)]
pub struct ChannelSender {
    tx: mpsc::WeakSender<OutboundFrame>,
    drained: Arc<Notify>,
}

#[cfg_attr(not(feature = "channels"), allow(dead_code))]
impl ChannelSender {
    pub(crate) fn try_send(&self, frame: OutboundFrame) -> Result<(), SendFailure> {
        let tx = self.tx.upgrade().ok_or(SendFailure::Closed)?;
        Ok(tx.try_send(frame)?)
    }

    /// Waits until the lane has room to answer a request from the client, so one that asks faster
    /// than it reads is slowed down rather than disconnected. Returns `false` if the client is gone.
    ///
    /// Only the connection's own handler may wait here: `drained` wakes a single waiter.
    pub(crate) async fn wait_for_room(&self) -> bool {
        loop {
            {
                let Some(tx) = self.tx.upgrade() else {
                    return false;
                };
                // The rest is for messages from other peers, which can't wait.
                if tx.capacity() > tx.max_capacity() / 4 {
                    return true;
                }
            }
            self.drained.notified().await;
        }
    }
}

/// The reading end of a connection's queue.
pub struct OutboundReceiver {
    bulk: mpsc::Receiver<BulkItem>,
    channel: mpsc::Receiver<OutboundFrame>,
    channel_drained: Arc<Notify>,
    /// Channel frames taken since the last bulk frame.
    channel_streak: usize,
}

impl OutboundReceiver {
    /// Returns the next frame to write, or `None` once the client was removed and everything
    /// queued for it has been returned. Cancel safe.
    pub async fn recv(&mut self) -> Option<OutboundFrame> {
        if self.bulk_is_due() {
            tokio::select! {
                biased;
                Some(item) = self.bulk.recv() => Some(self.took_bulk(item)),
                Some(frame) = self.channel.recv() => Some(self.took_channel(frame)),
                else => None,
            }
        } else {
            tokio::select! {
                biased;
                Some(frame) = self.channel.recv() => Some(self.took_channel(frame)),
                Some(item) = self.bulk.recv() => Some(self.took_bulk(item)),
                else => None,
            }
        }
    }

    /// Returns the next frame if one is queued.
    pub fn try_recv(&mut self) -> Result<OutboundFrame, TryRecvError> {
        if self.bulk_is_due() {
            if let Ok(item) = self.bulk.try_recv() {
                return Ok(self.took_bulk(item));
            }
        }
        if let Ok(frame) = self.channel.try_recv() {
            return Ok(self.took_channel(frame));
        }
        self.bulk.try_recv().map(|item| self.took_bulk(item))
    }

    /// Number of frames queued.
    pub fn len(&self) -> usize {
        self.bulk.len() + self.channel.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn bulk_is_due(&self) -> bool {
        self.channel_streak >= CHANNEL_BURST_FRAMES
    }

    fn took_channel(&mut self, frame: OutboundFrame) -> OutboundFrame {
        self.channel_streak = self.channel_streak.saturating_add(1);
        self.channel_drained.notify_one();
        frame
    }

    fn took_bulk(&mut self, item: BulkItem) -> OutboundFrame {
        self.channel_streak = 0;
        match item {
            BulkItem::Frame(frame) => frame,
            BulkItem::Ready(ready) => OutboundFrame::Frame(
                ready
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                    .expect("a queued Ready is taken once"),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn bulk(n: usize) -> OutboundFrame {
        OutboundFrame::RawJson(format!("{n}").into())
    }

    fn channel(n: usize) -> OutboundFrame {
        OutboundFrame::Binary(Bytes::from(vec![n as u8]))
    }

    fn describe(frame: OutboundFrame) -> String {
        match frame {
            OutboundFrame::RawJson(json) | OutboundFrame::Streamed(json, _) => format!("b{json}"),
            OutboundFrame::Binary(bytes) => format!("c{}", bytes[0]),
            OutboundFrame::Frame(frame) => panic!("unexpected {frame:?}"),
        }
    }

    #[tokio::test]
    async fn channel_frames_go_first_without_starving_bulk() {
        let (tx, mut rx) = outbound_queue(64);
        for n in 0..4 {
            tx.try_send(bulk(n)).unwrap();
        }
        for n in 0..40 {
            tx.try_send(channel(n)).unwrap();
        }
        drop(tx);

        let mut order = Vec::new();
        // `recv` and `try_recv` follow the same order.
        while let Some(frame) = rx.recv().await {
            order.push(describe(frame));
            if let Ok(frame) = rx.try_recv() {
                order.push(describe(frame));
            }
        }
        let mut expected = vec!["b0".to_string()];
        expected.extend((0..16).map(|n| format!("c{n}")));
        expected.push("b1".into());
        expected.extend((16..32).map(|n| format!("c{n}")));
        expected.push("b2".into());
        expected.extend((32..40).map(|n| format!("c{n}")));
        expected.push("b3".into());
        assert_eq!(order, expected);
    }

    #[tokio::test]
    async fn streams_leave_room_and_end_when_the_client_is_removed() {
        let (tx, mut rx) = outbound_queue(8);
        let streaming = tokio::spawn({
            let tx = tx.clone();
            async move {
                loop {
                    if let Err(failure) = tx.send_streamed("s".into(), None).await {
                        return failure;
                    }
                }
            }
        });
        while rx.len() < 6 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(rx.len(), 6);
        assert!(tx.has_room_for(0) && !tx.has_room_for(1));
        tx.try_send(bulk(1)).unwrap();
        tx.try_send(bulk(2)).unwrap();
        assert_eq!(tx.try_send(bulk(3)), Err(SendFailure::Full));

        tx.stop_streams();
        drop(tx);
        assert_eq!(streaming.await.unwrap(), SendFailure::Closed);
        let mut left = 0;
        while rx.recv().await.is_some() {
            left += 1;
        }
        assert_eq!(left, 8);
    }

    #[tokio::test]
    async fn waiting_for_room_ends_when_frames_are_read_or_the_client_is_gone() {
        let (tx, mut rx) = outbound_queue(16);
        let sender = tx.channel_sender();
        for n in 0..16 {
            sender.try_send(channel(n)).unwrap();
        }
        assert_eq!(sender.try_send(channel(16)), Err(SendFailure::Full));
        let waiting = tokio::spawn({
            let sender = sender.clone();
            async move { sender.wait_for_room().await }
        });
        for _ in 0..4 {
            rx.recv().await.unwrap();
            tokio::task::yield_now().await;
            assert!(!waiting.is_finished());
        }
        rx.recv().await.unwrap();
        assert!(waiting.await.unwrap());

        for n in 0..5 {
            sender.try_send(channel(n)).unwrap();
        }
        let waiting = tokio::spawn(async move { sender.wait_for_room().await });
        tokio::task::yield_now().await;
        drop(tx);
        while rx.recv().await.is_some() {}
        assert!(!waiting.await.unwrap());
    }
}
