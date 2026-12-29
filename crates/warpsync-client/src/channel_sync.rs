//! Client-driven background Yjs channel sync queues and `yrs` CRDT merge helpers.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;
use tokio::time::Instant;
use warpsync_protocol::{ChannelSyncBinaryFrame, SliceId};
use warpsync_sqlite::ChannelCacheRecord;
use yrs::updates::decoder::Decode;
use yrs::{Doc, ReadTxn, StateVector, Transact, Update};

/// Default maximum byte size of a single background-synced channel payload (2 MiB).
pub const DEFAULT_MAX_SYNCED_CHANNEL_BYTES: u64 = 2 * 1024 * 1024;

/// Maximum number of channels sent in a single `ClientFrame::ChannelSyncCheck` batch.
pub const MAX_CHANNEL_SYNC_CHECK_BATCH: usize = 64;

/// Maximum number of deduplicated `(slice, channel)` entries buffered across the client-lifetime
/// [`PendingChannelSyncQueue`].
pub const MAX_PENDING_CHANNEL_SYNC_QUEUE: usize = 8_192;

/// Maximum number of deduplicated `(slice, channel)` entries queued for background pull at once.
pub const MAX_PENDING_CHANNEL_SYNC_PULLS: usize = 256;

/// Maximum automatic retry attempts for transient `rate_limited` / `internal_error` replies
/// before giving up on a check batch or pull.
pub const MAX_CHANNEL_SYNC_RETRIES: u32 = 4;

const RETRY_BASE_DELAY_MS: u64 = 250;
const RETRY_MAX_DELAY_MS: u64 = 2_000;

pub(crate) fn channel_sync_retry_delay(attempt: u32, salt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(4);
    let base_ms = (RETRY_BASE_DELAY_MS.saturating_mul(1u64 << shift)).min(RETRY_MAX_DELAY_MS);
    let jitter_span = (base_ms / 4).max(1);
    let hash = salt.wrapping_mul(2_654_435_761) ^ attempt.wrapping_mul(2_246_822_519);
    let jitter_ms = (hash as u64) % jitter_span;
    Duration::from_millis(base_ms + jitter_ms)
}

/// Maximum time a single in-flight `ChannelSyncCheck` may occupy the check slot before timing out
/// so a stalled server response can never wedge subsequent checks.
pub const CHANNEL_SYNC_CHECK_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum time a single in-flight `ChannelSyncPull` may occupy the pull slot before timing out
/// so a stalled server response can never wedge subsequent pulls.
pub const CHANNEL_SYNC_PULL_TIMEOUT: Duration = Duration::from_secs(30);

/// Minimum cache budget required before applying the `channel_cache_max_bytes / 4` per-doc cap.
const QUARTER_BUDGET_FLOOR_BYTES: u64 = 4 * 64 * 1024;

/// Computes the effective per-document byte cap for background channel sync.
///
/// - Returns `0` (disabled) if either `channel_cache_max_bytes` or `max_synced_channel_bytes` is `0`.
/// - When `channel_cache_max_bytes >= 256 KiB`, caps each synced document to
///   `min(max_synced_channel_bytes, channel_cache_max_bytes / 4)` so a single large background doc
///   cannot evict more than a quarter of the disk cache.
/// - For smaller budgets (`< 256 KiB`), caps to `min(max_synced_channel_bytes, channel_cache_max_bytes)`.
pub fn effective_max_synced_channel_bytes(
    max_synced_channel_bytes: u64,
    channel_cache_max_bytes: u64,
) -> u64 {
    if channel_cache_max_bytes == 0 || max_synced_channel_bytes == 0 {
        return 0;
    }
    let budget_cap = if channel_cache_max_bytes >= QUARTER_BUDGET_FLOOR_BYTES {
        channel_cache_max_bytes / 4
    } else {
        channel_cache_max_bytes
    };
    max_synced_channel_bytes.min(budget_cap)
}

/// Client-lifetime pending queue of `sync_channels(channels, slice)` requests, surviving across
/// offline boot, disconnects, and reconnects.
///
/// Coalesces and deduplicates channel names per `Option<SliceId>` and chunks batches to at most
/// `max_batch` (64) channels when popped.
#[derive(Default)]
pub(crate) struct PendingChannelSyncQueue {
    slice_order: VecDeque<Option<SliceId>>,
    by_slice: HashMap<Option<SliceId>, VecDeque<String>>,
    seen: HashMap<Option<SliceId>, HashSet<String>>,
    total_entries: usize,
}

impl PendingChannelSyncQueue {
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.total_entries
    }

    pub(crate) fn enqueue(&mut self, slice: Option<SliceId>, channels: Vec<String>) {
        if channels.is_empty() {
            return;
        }
        let was_present = self.by_slice.contains_key(&slice);
        let queue = self.by_slice.entry(slice.clone()).or_default();
        let seen = self.seen.entry(slice.clone()).or_default();
        let mut added = false;
        let mut dropped = 0usize;
        for ch in channels {
            if ch.is_empty() {
                continue;
            }
            if seen.contains(&ch) {
                continue;
            }
            if self.total_entries >= MAX_PENDING_CHANNEL_SYNC_QUEUE {
                dropped += 1;
                continue;
            }
            seen.insert(ch.clone());
            queue.push_back(ch);
            self.total_entries += 1;
            added = true;
        }
        if dropped > 0 {
            tracing::warn!(
                dropped,
                cap = MAX_PENDING_CHANNEL_SYNC_QUEUE,
                slice = ?slice.as_ref().map(|s| s.0.as_str()),
                "pending channel sync queue reached capacity; dropping overflow channels"
            );
        }
        if added && !was_present {
            self.slice_order.push_back(slice);
        } else if !added && !was_present {
            self.by_slice.remove(&slice);
            self.seen.remove(&slice);
        }
    }

    /// Re-queues channels at the front of `slice`'s bucket (e.g. when a WebSocket drops while a
    /// check or pull was still in flight so boot-time calls are never lost).
    pub(crate) fn requeue_front(&mut self, slice: Option<SliceId>, channels: Vec<String>) {
        if channels.is_empty() {
            return;
        }
        let was_present = self.by_slice.contains_key(&slice);
        let queue = self.by_slice.entry(slice.clone()).or_default();
        let seen = self.seen.entry(slice.clone()).or_default();
        let mut added = false;
        for ch in channels.into_iter().rev() {
            if ch.is_empty() || seen.contains(&ch) {
                continue;
            }
            if self.total_entries >= MAX_PENDING_CHANNEL_SYNC_QUEUE {
                break;
            }
            seen.insert(ch.clone());
            queue.push_front(ch);
            self.total_entries += 1;
            added = true;
        }
        if added && !was_present {
            self.slice_order.push_front(slice);
        } else if !added && !was_present {
            self.by_slice.remove(&slice);
            self.seen.remove(&slice);
        }
    }

    pub(crate) fn pop_next_batch(&mut self, max_batch: usize) -> Option<(Option<SliceId>, Vec<String>)> {
        let cap = max_batch.max(1);
        while let Some(slice) = self.slice_order.pop_front() {
            let Some(queue) = self.by_slice.get_mut(&slice) else {
                self.seen.remove(&slice);
                continue;
            };
            let mut seen = self.seen.get_mut(&slice);
            let take = queue.len().min(cap);
            let mut batch = Vec::with_capacity(take);
            for _ in 0..take {
                if let Some(ch) = queue.pop_front() {
                    if let Some(ref mut s) = seen {
                        s.remove(&ch);
                    }
                    self.total_entries = self.total_entries.saturating_sub(1);
                    batch.push(ch);
                }
            }
            if queue.is_empty() {
                self.by_slice.remove(&slice);
                self.seen.remove(&slice);
            } else {
                self.slice_order.push_front(slice.clone());
            }
            if !batch.is_empty() {
                return Some((slice, batch));
            }
        }
        None
    }

    pub(crate) fn purge_slice(&mut self, slice: &SliceId) {
        let key = Some(slice.clone());
        if let Some(removed) = self.by_slice.remove(&key) {
            self.total_entries = self.total_entries.saturating_sub(removed.len());
        }
        self.seen.remove(&key);
        self.slice_order.retain(|s| s != &key);
    }

    pub(crate) fn clear(&mut self) {
        self.slice_order.clear();
        self.by_slice.clear();
        self.seen.clear();
        self.total_entries = 0;
    }
}

#[derive(Debug, Clone)]
pub(crate) struct InFlightCheck {
    pub request_id: u32,
    pub slice: Option<SliceId>,
    pub channels: Vec<String>,
    pub started_at: Instant,
    pub global_epoch: u64,
    pub slice_epoch: u64,
    pub revocation_seq: u64,
    pub retry_attempts: u32,
}

#[derive(Debug, Clone)]
pub(crate) struct DelayedCheckRetry {
    pub ready_at: Instant,
    pub slice: Option<SliceId>,
    pub channels: Vec<String>,
    pub global_epoch: u64,
    pub slice_epoch: u64,
    pub retry_attempts: u32,
}

#[derive(Debug, Clone)]
pub(crate) struct PendingPull {
    pub slice: Option<SliceId>,
    pub channel: String,
    pub digest_generation: String,
    pub digest_seq: i64,
    pub digest_bytes: u64,
    pub cached_generation: Option<String>,
    pub cached_seq: Option<i64>,
    pub global_epoch: u64,
    pub slice_epoch: u64,
    pub retry_attempts: u32,
}

#[derive(Debug, Clone)]
pub(crate) struct DelayedPullRetry {
    pub ready_at: Instant,
    pub pull: PendingPull,
}

#[derive(Debug, Clone)]
pub(crate) struct InFlightPull {
    pub request_id: u32,
    pub slice: Option<SliceId>,
    pub channel: String,
    pub digest_generation: String,
    pub digest_seq: i64,
    pub digest_bytes: u64,
    pub cached_generation: Option<String>,
    pub cached_seq: Option<i64>,
    pub started_at: Instant,
    pub global_epoch: u64,
    pub slice_epoch: u64,
    pub retry_attempts: u32,
    pub cancelled: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct NextPullRequest {
    pub request_id: u32,
    pub channel: String,
    pub generation: Option<String>,
    pub since_seq: Option<i64>,
}

type PullKey = (Option<SliceId>, String);

/// Session-local bounded coordinator enforcing at most 1 in-flight `ChannelSyncCheck` and at most
/// 1 in-flight `ChannelSyncPull` at a time, sharing a monotonic `request_id` sequence so
/// `ChannelError { meta: { request_id } }` replies unambiguously identify check vs. pull errors.
pub(crate) struct ChannelSyncCoordinator {
    next_request_id: u32,
    in_flight_check: Option<InFlightCheck>,
    retry_check: Option<DelayedCheckRetry>,
    ready_retry_check: Option<DelayedCheckRetry>,
    order: VecDeque<PullKey>,
    pending: HashMap<PullKey, PendingPull>,
    in_flight_pull: Option<InFlightPull>,
    retry_pull: Option<DelayedPullRetry>,
}

impl Default for ChannelSyncCoordinator {
    fn default() -> Self {
        Self {
            next_request_id: 1,
            in_flight_check: None,
            retry_check: None,
            ready_retry_check: None,
            order: VecDeque::new(),
            pending: HashMap::new(),
            in_flight_pull: None,
            retry_pull: None,
        }
    }
}

impl ChannelSyncCoordinator {
    fn alloc_request_id(&mut self) -> u32 {
        let id = self.next_request_id;
        self.next_request_id = self.next_request_id.wrapping_add(1).max(1);
        id
    }

    pub(crate) fn has_in_flight_check(&self) -> bool {
        self.in_flight_check.is_some()
    }

    pub(crate) fn has_pending_retry_check(&self, now: Instant) -> bool {
        self.retry_check.as_ref().is_some_and(|r| r.ready_at > now)
    }

    pub(crate) fn has_pending_retry_pull(&self, now: Instant) -> bool {
        self.retry_pull.as_ref().is_some_and(|r| r.ready_at > now)
    }

    pub(crate) fn pending_pull_len(&self) -> usize {
        self.pending.len() + usize::from(self.retry_pull.is_some())
    }

    pub(crate) fn start_check(
        &mut self,
        slice: Option<SliceId>,
        channels: Vec<String>,
        global_epoch: u64,
        slice_epoch: u64,
        revocation_seq: u64,
        retry_attempts: u32,
    ) -> u32 {
        let request_id = self.alloc_request_id();
        self.in_flight_check = Some(InFlightCheck {
            request_id,
            slice,
            channels,
            started_at: Instant::now(),
            global_epoch,
            slice_epoch,
            revocation_seq,
            retry_attempts,
        });
        request_id
    }

    pub(crate) fn finish_in_flight_check(&mut self, request_id: u32) -> Option<InFlightCheck> {
        if self
            .in_flight_check
            .as_ref()
            .is_some_and(|c| c.request_id == request_id)
        {
            self.in_flight_check.take()
        } else {
            None
        }
    }

    pub(crate) fn take_in_flight_check(&mut self) -> Option<InFlightCheck> {
        self.in_flight_check.take()
    }

    pub(crate) fn schedule_check_retry(
        &mut self,
        failed: InFlightCheck,
        now: Instant,
    ) -> Option<Duration> {
        let next_attempt = failed.retry_attempts + 1;
        if next_attempt > MAX_CHANNEL_SYNC_RETRIES {
            return None;
        }
        let delay = channel_sync_retry_delay(next_attempt, failed.request_id);
        self.retry_check = Some(DelayedCheckRetry {
            ready_at: now + delay,
            slice: failed.slice,
            channels: failed.channels,
            global_epoch: failed.global_epoch,
            slice_epoch: failed.slice_epoch,
            retry_attempts: next_attempt,
        });
        Some(delay)
    }

    pub(crate) fn promote_ready_retry_check(&mut self, now: Instant) -> bool {
        if self
            .retry_check
            .as_ref()
            .is_some_and(|r| r.ready_at <= now)
        {
            if let Some(retry) = self.retry_check.take() {
                self.ready_retry_check = Some(retry);
                return true;
            }
        }
        false
    }

    pub(crate) fn take_ready_retry_check(&mut self, now: Instant) -> Option<DelayedCheckRetry> {
        self.promote_ready_retry_check(now);
        self.ready_retry_check.take()
    }

    pub(crate) fn drain_retry_checks(&mut self) -> Vec<DelayedCheckRetry> {
        let mut out = Vec::new();
        if let Some(r) = self.ready_retry_check.take() {
            out.push(r);
        }
        if let Some(r) = self.retry_check.take() {
            out.push(r);
        }
        out
    }

    pub(crate) fn enqueue_pull(&mut self, item: PendingPull) {
        if let Some(ref inflight) = self.in_flight_pull {
            if !inflight.cancelled
                && inflight.channel == item.channel
                && inflight.slice == item.slice
                && inflight.digest_generation == item.digest_generation
                && inflight.digest_seq >= item.digest_seq
            {
                return;
            }
        }
        let key: PullKey = (item.slice.clone(), item.channel.clone());
        if let Some(existing) = self.pending.get_mut(&key) {
            *existing = item;
            return;
        }
        if self.pending.len() >= MAX_PENDING_CHANNEL_SYNC_PULLS {
            return;
        }
        self.order.push_back(key.clone());
        self.pending.insert(key, item);
    }

    fn enqueue_pull_front(&mut self, item: PendingPull) {
        let key: PullKey = (item.slice.clone(), item.channel.clone());
        if let Some(existing) = self.pending.get_mut(&key) {
            *existing = item;
            self.order.retain(|k| k != &key);
            self.order.push_front(key);
            return;
        }
        // Only one delayed `retry_pull` slot exists, so bypassing `MAX_PENDING_CHANNEL_SYNC_PULLS`
        // here lets `pending.len()` reach at most `MAX_PENDING_CHANNEL_SYNC_PULLS + 1` briefly
        // until the very next `pop_next_pull` pops it off the front, guaranteeing a retrying pull
        // is never silently dropped if `DigestEvaluated` filled `pending` during backoff.
        self.order.push_front(key.clone());
        self.pending.insert(key, item);
    }

    pub(crate) fn schedule_pull_retry(
        &mut self,
        failed: InFlightPull,
        now: Instant,
    ) -> Option<Duration> {
        let next_attempt = failed.retry_attempts + 1;
        if next_attempt > MAX_CHANNEL_SYNC_RETRIES {
            return None;
        }
        let delay = channel_sync_retry_delay(next_attempt, failed.request_id);
        self.retry_pull = Some(DelayedPullRetry {
            ready_at: now + delay,
            pull: PendingPull {
                slice: failed.slice,
                channel: failed.channel,
                digest_generation: failed.digest_generation,
                digest_seq: failed.digest_seq,
                digest_bytes: failed.digest_bytes,
                cached_generation: failed.cached_generation,
                cached_seq: failed.cached_seq,
                global_epoch: failed.global_epoch,
                slice_epoch: failed.slice_epoch,
                retry_attempts: next_attempt,
            },
        });
        Some(delay)
    }

    pub(crate) fn promote_ready_retry_pull(&mut self, now: Instant) -> bool {
        if self.retry_pull.as_ref().is_some_and(|r| r.ready_at <= now) {
            if let Some(retry) = self.retry_pull.take() {
                self.enqueue_pull_front(retry.pull);
                return true;
            }
        }
        false
    }

    pub(crate) fn take_retry_pull(&mut self) -> Option<DelayedPullRetry> {
        self.retry_pull.take()
    }

    pub(crate) fn has_in_flight_pull(&self) -> bool {
        self.in_flight_pull.is_some()
    }

    pub(crate) fn in_flight_pull(&self) -> Option<&InFlightPull> {
        self.in_flight_pull.as_ref()
    }

    pub(crate) fn take_in_flight_pull(&mut self) -> Option<InFlightPull> {
        self.in_flight_pull.take()
    }

    /// Drains all remaining queued pulls (e.g. on disconnect to requeue into
    /// [`PendingChannelSyncQueue`] for seamless resumption on reconnect).
    pub(crate) fn drain_pending_pulls(&mut self) -> Vec<PendingPull> {
        let mut out = Vec::with_capacity(self.pending.len());
        while let Some(key) = self.order.pop_front() {
            if let Some(item) = self.pending.remove(&key) {
                out.push(item);
            }
        }
        self.pending.clear();
        out
    }

    /// Earliest timeout or retry-backoff deadline among active checks, pulls, and delayed retries.
    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        let candidates = [
            self.in_flight_check
                .as_ref()
                .map(|c| c.started_at + CHANNEL_SYNC_CHECK_TIMEOUT),
            self.in_flight_pull
                .as_ref()
                .map(|p| p.started_at + CHANNEL_SYNC_PULL_TIMEOUT),
            self.retry_check.as_ref().map(|r| r.ready_at),
            self.retry_pull.as_ref().map(|r| r.ready_at),
        ];
        candidates.into_iter().flatten().min()
    }

    /// Expires any in-flight check and/or pull whose timeout has elapsed as of `now`.
    pub(crate) fn expire_timed_out(
        &mut self,
        now: Instant,
    ) -> (Option<InFlightCheck>, Option<InFlightPull>) {
        let expired_check = if self
            .in_flight_check
            .as_ref()
            .is_some_and(|c| c.started_at + CHANNEL_SYNC_CHECK_TIMEOUT <= now)
        {
            self.in_flight_check.take()
        } else {
            None
        };
        let expired_pull = if self
            .in_flight_pull
            .as_ref()
            .is_some_and(|p| p.started_at + CHANNEL_SYNC_PULL_TIMEOUT <= now)
        {
            self.in_flight_pull.take()
        } else {
            None
        };
        (expired_check, expired_pull)
    }

    /// Cancels any queued, retrying, or in-flight pull for `channel` (called when `join_channel`
    /// opens it live or when a channel is revoked/denied). Clears `in_flight_pull` immediately so
    /// other queued pulls are never blocked waiting for a cancelled response; any late frame for
    /// the old `request_id` is discarded because `in_flight_pull` no longer matches it.
    pub(crate) fn cancel_channel(&mut self, channel: &str) {
        self.pending.retain(|(_, ch), _| ch != channel);
        self.order.retain(|key| self.pending.contains_key(key));
        if self
            .in_flight_pull
            .as_ref()
            .is_some_and(|f| f.channel == channel)
        {
            self.in_flight_pull = None;
        }
        if self
            .retry_pull
            .as_ref()
            .is_some_and(|r| r.pull.channel == channel)
        {
            self.retry_pull = None;
        }
    }

    /// Purges all queued, retrying, and in-flight pulls/checks associated with `slice`.
    pub(crate) fn purge_slice(&mut self, slice: &SliceId) {
        let target = Some(slice.clone());
        self.pending.retain(|(s, _), _| s != &target);
        self.order.retain(|key| self.pending.contains_key(key));
        if self
            .in_flight_pull
            .as_ref()
            .is_some_and(|f| f.slice == target)
        {
            self.in_flight_pull = None;
        }
        if self
            .retry_pull
            .as_ref()
            .is_some_and(|r| r.pull.slice == target)
        {
            self.retry_pull = None;
        }
        if self
            .in_flight_check
            .as_ref()
            .is_some_and(|c| c.slice == target)
        {
            self.in_flight_check = None;
        }
        if self
            .retry_check
            .as_ref()
            .is_some_and(|r| r.slice == target)
        {
            self.retry_check = None;
        }
        if self
            .ready_retry_check
            .as_ref()
            .is_some_and(|r| r.slice == target)
        {
            self.ready_retry_check = None;
        }
    }

    /// Clears all pending, retrying, and in-flight checks and pulls (e.g. on `clear_channel_cache`).
    pub(crate) fn clear_all(&mut self) {
        self.in_flight_check = None;
        self.retry_check = None;
        self.ready_retry_check = None;
        self.order.clear();
        self.pending.clear();
        self.in_flight_pull = None;
        self.retry_pull = None;
    }

    /// Clears `in_flight_pull` if its `request_id` matches, returning the cleared entry.
    pub(crate) fn finish_in_flight_pull(&mut self, request_id: u32) -> Option<InFlightPull> {
        if self
            .in_flight_pull
            .as_ref()
            .is_some_and(|f| f.request_id == request_id)
        {
            self.in_flight_pull.take()
        } else {
            None
        }
    }

    /// Pops the next eligible pull when no pull is currently in flight.
    pub(crate) fn pop_next_pull<F>(&mut self, mut is_eligible: F) -> Option<NextPullRequest>
    where
        F: FnMut(&PendingPull) -> bool,
    {
        if self.in_flight_pull.is_some() {
            return None;
        }
        while let Some(key) = self.order.pop_front() {
            let Some(item) = self.pending.remove(&key) else {
                continue;
            };
            if !is_eligible(&item) {
                continue;
            }
            let request_id = self.alloc_request_id();

            let use_delta = item.cached_generation.as_deref()
                == Some(item.digest_generation.as_str())
                && item.cached_seq.is_some_and(|s| s > 0);
            let (generation, since_seq) = if use_delta {
                (Some(item.digest_generation.clone()), item.cached_seq)
            } else {
                (None, None)
            };

            self.in_flight_pull = Some(InFlightPull {
                request_id,
                slice: item.slice,
                channel: item.channel.clone(),
                digest_generation: item.digest_generation,
                digest_seq: item.digest_seq,
                digest_bytes: item.digest_bytes,
                cached_generation: item.cached_generation,
                cached_seq: item.cached_seq,
                started_at: Instant::now(),
                global_epoch: item.global_epoch,
                slice_epoch: item.slice_epoch,
                retry_attempts: item.retry_attempts,
                cancelled: false,
            });
            return Some(NextPullRequest {
                request_id,
                channel: item.channel,
                generation,
                since_seq,
            });
        }
        None
    }
}

/// Outcome of merging an incoming [`ChannelSyncBinaryFrame`] with the existing local SQLite cache.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MergeOutcome {
    /// Commit this `(state, seq)` into `__warpsync_channel_cache`.
    Write { state: Vec<u8>, seq: i64 },
    /// Local entry disappeared while a delta pull was in flight; caller should retry a full pull.
    RetryFull,
    /// Incoming payload was malformed; leave local cache untouched.
    InvalidPayload(String),
}

/// Merges an incoming [`ChannelSyncBinaryFrame`] with `existing` via `yrs::Doc`, preserving any
/// local offline edits for the same `generation` across BOTH remote delta pulls and remote full
/// snapshot pulls, while cleanly replacing stale state when `generation` changes.
pub(crate) fn merge_channel_sync_payload(
    existing: Option<ChannelCacheRecord>,
    frame: &ChannelSyncBinaryFrame,
) -> MergeOutcome {
    let incoming = frame.payload.as_ref();

    // Validate incoming Yjs v1 update bytes up front (empty payload is valid for no-op / empty doc).
    let decoded_incoming = if incoming.is_empty() {
        None
    } else {
        match Update::decode_v1(incoming) {
            Ok(update) => Some(update),
            Err(err) => {
                return MergeOutcome::InvalidPayload(format!(
                    "invalid Yjs payload for channel {:?}: {err}",
                    frame.channel
                ));
            }
        }
    };

    match existing {
        Some(prev) if prev.generation == frame.generation => {
            let next_seq = prev.seq.max(frame.seq);
            if prev.state.is_empty() {
                return MergeOutcome::Write {
                    state: incoming.to_vec(),
                    seq: next_seq,
                };
            }
            let Some(incoming_update) = decoded_incoming else {
                // Empty delta / UpToDate no-op: keep local state (including any offline edits) intact.
                return MergeOutcome::Write {
                    state: prev.state,
                    seq: next_seq,
                };
            };

            // Merge local cached state (which may contain offline edits) with the incoming
            // update (delta OR full snapshot) via a fresh `yrs::Doc` so overlapping updates and
            // delete sets fold cleanly with full CRDT idempotency.
            match Update::decode_v1(&prev.state) {
                Ok(local_update) => {
                    let doc = Doc::new();
                    {
                        let mut txn = doc.transact_mut();
                        if let Err(err) = txn.apply_update(local_update) {
                            return if frame.is_full_snapshot {
                                MergeOutcome::Write {
                                    state: incoming.to_vec(),
                                    seq: frame.seq,
                                }
                            } else {
                                MergeOutcome::InvalidPayload(format!(
                                    "failed to apply local cached Yjs state: {err}"
                                ))
                            };
                        }
                        if let Err(err) = txn.apply_update(incoming_update) {
                            return MergeOutcome::InvalidPayload(format!(
                                "failed to apply incoming Yjs update: {err}"
                            ));
                        }
                    }
                    let merged = doc
                        .transact()
                        .encode_state_as_update_v1(&StateVector::default());
                    MergeOutcome::Write {
                        state: merged,
                        seq: next_seq,
                    }
                }
                Err(_) if frame.is_full_snapshot => {
                    // Corrupt local cache can be healed cleanly from a valid full snapshot.
                    MergeOutcome::Write {
                        state: incoming.to_vec(),
                        seq: frame.seq,
                    }
                }
                Err(_) => MergeOutcome::RetryFull,
            }
        }
        Some(_) | None => {
            // Cold cache or generation reset: any non-full delta (including an empty delta!) must
            // retry a full snapshot rather than caching a base-less delta or 0-byte blank doc.
            if !frame.is_full_snapshot {
                return MergeOutcome::RetryFull;
            }
            MergeOutcome::Write {
                state: incoming.to_vec(),
                seq: frame.seq,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use yrs::{GetString, Text};

    fn make_frame(
        generation: &str,
        seq: i64,
        is_full_snapshot: bool,
        payload: Vec<u8>,
    ) -> ChannelSyncBinaryFrame {
        ChannelSyncBinaryFrame {
            request_id: 1,
            seq,
            is_full_snapshot,
            channel: "doc:d1".into(),
            generation: generation.into(),
            payload: Bytes::from(payload),
        }
    }

    #[test]
    fn effective_max_bytes_formula() {
        assert_eq!(effective_max_synced_channel_bytes(2_000_000, 0), 0);
        assert_eq!(effective_max_synced_channel_bytes(0, 10_000_000), 0);
        assert_eq!(
            effective_max_synced_channel_bytes(2 * 1024 * 1024, 128 * 1024 * 1024),
            2 * 1024 * 1024
        );
        assert_eq!(
            effective_max_synced_channel_bytes(2 * 1024 * 1024, 4 * 1024 * 1024),
            1024 * 1024
        );
        assert_eq!(
            effective_max_synced_channel_bytes(2 * 1024 * 1024, 128 * 1024),
            128 * 1024
        );
    }

    #[test]
    fn pending_queue_coalesces_chunks_and_purges_per_slice() {
        let mut q = PendingChannelSyncQueue::default();
        let s1 = Some(SliceId::new("space:s1"));
        let s2 = Some(SliceId::new("space:s2"));

        q.enqueue(
            s1.clone(),
            vec!["doc:1".into(), "".into(), "doc:2".into(), "doc:1".into()],
        );
        q.enqueue(s1.clone(), vec!["doc:2".into(), "doc:3".into()]);
        q.enqueue(s2.clone(), vec!["doc:a".into(), "doc:b".into()]);
        q.enqueue(None, vec!["doc:loose".into()]);

        // Chunk size 2 splits s1 cleanly without losing order or duplicates.
        assert_eq!(
            q.pop_next_batch(2),
            Some((s1.clone(), vec!["doc:1".into(), "doc:2".into()]))
        );
        assert_eq!(q.pop_next_batch(2), Some((s1.clone(), vec!["doc:3".into()])));

        // Purging s2 removes only s2, leaving slice-less channels intact.
        q.purge_slice(&SliceId::new("space:s2"));
        assert_eq!(q.pop_next_batch(2), Some((None, vec!["doc:loose".into()])));
        assert_eq!(q.pop_next_batch(2), None);
    }

    #[test]
    fn coordinator_check_and_pull_share_request_ids_and_expire_independently() {
        let mut coord = ChannelSyncCoordinator::default();
        let s1 = Some(SliceId::new("space:s1"));
        let req1 = coord.start_check(s1.clone(), vec!["doc:1".into()], 1, 1, 0, 0);
        coord.enqueue_pull(PendingPull {
            slice: s1.clone(),
            channel: "doc:2".into(),
            digest_generation: "g1".into(),
            digest_seq: 2,
            digest_bytes: 100,
            cached_generation: None,
            cached_seq: None,
            global_epoch: 1,
            slice_epoch: 1,
            retry_attempts: 0,
        });
        let pull = coord.pop_next_pull(|_| true).unwrap();
        assert_ne!(req1, pull.request_id);

        // Purging s1 cancels both in-flight check and in-flight pull for s1.
        coord.purge_slice(&SliceId::new("space:s1"));
        assert!(!coord.has_in_flight_check());
        assert!(!coord.has_in_flight_pull());
    }

    #[test]
    fn merges_offline_edits_with_both_delta_and_full_snapshot_and_resets_on_new_generation() {
        // Base doc: "Base"
        let base_doc = Doc::with_client_id(1);
        let base_state = {
            let txt = base_doc.get_or_insert_text("body");
            let mut txn = base_doc.transact_mut();
            txt.insert(&mut txn, 0, "Base");
            txn.encode_state_as_update_v1(&StateVector::default())
        };

        // Peer B offline edit: appends " [offline]"
        let local_doc = Doc::with_client_id(2);
        {
            let mut txn = local_doc.transact_mut();
            txn.apply_update(Update::decode_v1(&base_state).unwrap())
                .unwrap();
        }
        let local_state = {
            let txt = local_doc.get_or_insert_text("body");
            let mut txn = local_doc.transact_mut();
            let end = txt.len(&txn);
            txt.insert(&mut txn, end, " [offline]");
            txn.encode_state_as_update_v1(&StateVector::default())
        };

        // Peer A remote edit on same base: appends " [remote]"
        let remote_doc = Doc::with_client_id(3);
        {
            let mut txn = remote_doc.transact_mut();
            txn.apply_update(Update::decode_v1(&base_state).unwrap())
                .unwrap();
        }
        let remote_delta = {
            let txt = remote_doc.get_or_insert_text("body");
            let mut txn = remote_doc.transact_mut();
            let end = txt.len(&txn);
            txt.insert(&mut txn, end, " [remote]");
            txn.encode_update_v1()
        };
        let remote_full = remote_doc
            .transact()
            .encode_state_as_update_v1(&StateVector::default());

        let existing = ChannelCacheRecord {
            generation: "gen-1".into(),
            seq: 1,
            used_at: 100,
            state: local_state.clone(),
        };

        // 1. Merge with remote delta.
        let delta_frame = make_frame("gen-1", 2, false, remote_delta.clone());
        let MergeOutcome::Write {
            state: merged1,
            seq: seq1,
        } = merge_channel_sync_payload(Some(existing.clone()), &delta_frame)
        else {
            panic!("expected Write for delta merge");
        };
        assert_eq!(seq1, 2);
        let check1 = Doc::new();
        check1
            .transact_mut()
            .apply_update(Update::decode_v1(&merged1).unwrap())
            .unwrap();
        let text1 = check1
            .get_or_insert_text("body")
            .get_string(&check1.transact());
        assert!(text1.contains("Base"));
        assert!(text1.contains("[offline]"));
        assert!(text1.contains("[remote]"));

        // 2. Merge with remote full snapshot (same generation).
        let full_frame = make_frame("gen-1", 5, true, remote_full.clone());
        let MergeOutcome::Write {
            state: merged2,
            seq: seq2,
        } = merge_channel_sync_payload(Some(existing.clone()), &full_frame)
        else {
            panic!("expected Write for full snapshot merge");
        };
        assert_eq!(seq2, 5);
        let check2 = Doc::new();
        check2
            .transact_mut()
            .apply_update(Update::decode_v1(&merged2).unwrap())
            .unwrap();
        let text2 = check2
            .get_or_insert_text("body")
            .get_string(&check2.transact());
        assert!(text2.contains("Base"));
        assert!(text2.contains("[offline]"));
        assert!(text2.contains("[remote]"));

        // 3. New generation replaces stale cache cleanly without merging old offline state.
        let reset_frame = make_frame("gen-2", 1, true, remote_full);
        let MergeOutcome::Write {
            state: replaced,
            seq: seq3,
        } = merge_channel_sync_payload(Some(existing), &reset_frame)
        else {
            panic!("expected Write for generation reset");
        };
        assert_eq!(seq3, 1);
        let check3 = Doc::new();
        check3
            .transact_mut()
            .apply_update(Update::decode_v1(&replaced).unwrap())
            .unwrap();
        let text3 = check3
            .get_or_insert_text("body")
            .get_string(&check3.transact());
        assert_eq!(text3, "Base [remote]");

        // 4. Cold cache receiving a delta (non-empty OR empty!) triggers RetryFull.
        let orphan_delta = make_frame("gen-1", 2, false, remote_delta);
        assert_eq!(
            merge_channel_sync_payload(None, &orphan_delta),
            MergeOutcome::RetryFull
        );
        let empty_delta = make_frame("gen-1", 2, false, Vec::new());
        assert_eq!(
            merge_channel_sync_payload(None, &empty_delta),
            MergeOutcome::RetryFull
        );
        let mismatched_gen_empty_delta = make_frame("gen-2", 2, false, Vec::new());
        assert_eq!(
            merge_channel_sync_payload(
                Some(ChannelCacheRecord {
                    generation: "gen-1".into(),
                    seq: 1,
                    used_at: 10,
                    state: base_state,
                }),
                &mismatched_gen_empty_delta,
            ),
            MergeOutcome::RetryFull
        );

        // 5. Malformed bytes rejected cleanly without panic.
        let bad = make_frame("gen-1", 2, true, vec![0xff, 0xff, 0xff, 0xff, 0xff]);
        assert!(matches!(
            merge_channel_sync_payload(None, &bad),
            MergeOutcome::InvalidPayload(_)
        ));
    }

    #[test]
    fn pending_queue_enforces_max_capacity_and_tracks_len() {
        let mut q = PendingChannelSyncQueue::default();
        let s1 = Some(SliceId::new("space:cap1"));
        let s2 = Some(SliceId::new("space:cap2"));

        let over_cap: Vec<String> = (0..(MAX_PENDING_CHANNEL_SYNC_QUEUE + 50))
            .map(|i| format!("doc:{i}"))
            .collect();
        q.enqueue(s1.clone(), over_cap);
        assert_eq!(q.len(), MAX_PENDING_CHANNEL_SYNC_QUEUE);

        // Overflow on another slice is also dropped while at capacity.
        q.enqueue(s2.clone(), vec!["doc:extra".into()]);
        assert_eq!(q.len(), MAX_PENDING_CHANNEL_SYNC_QUEUE);

        // Popping one batch frees exact capacity for new entries.
        let (_, batch) = q.pop_next_batch(MAX_CHANNEL_SYNC_CHECK_BATCH).unwrap();
        assert_eq!(batch.len(), MAX_CHANNEL_SYNC_CHECK_BATCH);
        assert_eq!(
            q.len(),
            MAX_PENDING_CHANNEL_SYNC_QUEUE - MAX_CHANNEL_SYNC_CHECK_BATCH
        );

        q.enqueue(s2, vec!["doc:extra".into()]);
        assert_eq!(
            q.len(),
            MAX_PENDING_CHANNEL_SYNC_QUEUE - MAX_CHANNEL_SYNC_CHECK_BATCH + 1
        );

        // Purging s1 drops only s1's entries, leaving s2's 1 entry.
        q.purge_slice(&SliceId::new("space:cap1"));
        assert_eq!(q.len(), 1);

        q.clear();
        assert_eq!(q.len(), 0);
    }

    #[test]
    fn coordinator_retry_backoff_and_cap() {
        let mut coord = ChannelSyncCoordinator::default();
        let s1 = Some(SliceId::new("space:r1"));
        let t0 = Instant::now();

        // Check retries: up to MAX_CHANNEL_SYNC_RETRIES attempts, then None.
        let mut attempt = 0;
        let mut now = t0;
        for expected_attempt in 1..=MAX_CHANNEL_SYNC_RETRIES {
            let req_id = coord.start_check(s1.clone(), vec!["doc:a".into()], 1, 1, 0, attempt);
            let failed = coord.finish_in_flight_check(req_id).unwrap();
            let delay = coord
                .schedule_check_retry(failed, now)
                .expect("should schedule retry within cap");
            assert!(delay >= Duration::from_millis(RETRY_BASE_DELAY_MS));
            assert!(coord.has_pending_retry_check(now));
            assert!(coord.next_deadline().is_some());
            now += delay;
            assert!(!coord.has_pending_retry_check(now));
            let ready = coord.take_ready_retry_check(now).unwrap();
            assert_eq!(ready.retry_attempts, expected_attempt);
            attempt = ready.retry_attempts;
        }
        // Exhausting MAX_CHANNEL_SYNC_RETRIES returns None.
        let req_id = coord.start_check(s1.clone(), vec!["doc:a".into()], 1, 1, 0, attempt);
        let failed = coord.finish_in_flight_check(req_id).unwrap();
        assert!(coord.schedule_check_retry(failed, now).is_none());

        // Pull retry: preserves cached_generation/cached_seq/epochs and promotes to front.
        coord.enqueue_pull(PendingPull {
            slice: s1.clone(),
            channel: "doc:p1".into(),
            digest_generation: "g1".into(),
            digest_seq: 5,
            digest_bytes: 128,
            cached_generation: Some("g1".into()),
            cached_seq: Some(2),
            global_epoch: 3,
            slice_epoch: 7,
            retry_attempts: 0,
        });
        let req = coord.pop_next_pull(|_| true).unwrap();
        assert_eq!(req.generation.as_deref(), Some("g1"));
        assert_eq!(req.since_seq, Some(2));
        let failed_pull = coord.finish_in_flight_pull(req.request_id).unwrap();
        let delay = coord.schedule_pull_retry(failed_pull, now).unwrap();
        assert_eq!(coord.pending_pull_len(), 1);
        assert!(coord.has_pending_retry_pull(now));

        // Promote once ready and verify delta parameters and epochs survived.
        now += delay;
        assert!(coord.promote_ready_retry_pull(now));
        let retried = coord.pop_next_pull(|_| true).unwrap();
        assert_eq!(retried.channel, "doc:p1");
        assert_eq!(retried.generation.as_deref(), Some("g1"));
        assert_eq!(retried.since_seq, Some(2));
        let inflight = coord.in_flight_pull().unwrap();
        assert_eq!(inflight.global_epoch, 3);
        assert_eq!(inflight.slice_epoch, 7);
        assert_eq!(inflight.retry_attempts, 1);

        // cancel_channel clears delayed retry too.
        let failed_pull2 = coord.finish_in_flight_pull(retried.request_id).unwrap();
        coord.schedule_pull_retry(failed_pull2, now).unwrap();
        coord.cancel_channel("doc:p1");
        assert_eq!(coord.pending_pull_len(), 0);
        assert!(!coord.has_pending_retry_pull(now));
    }

    #[test]
    fn promote_ready_retry_check_disarms_deadline_and_preserves_batch() {
        let mut coord = ChannelSyncCoordinator::default();
        let s1 = Some(SliceId::new("space:spin"));
        let t0 = Instant::now();

        let req_id = coord.start_check(s1.clone(), vec!["doc:retry".into()], 2, 5, 0, 0);
        let failed = coord.finish_in_flight_check(req_id).unwrap();
        let delay = coord.schedule_check_retry(failed, t0).unwrap();
        assert_eq!(coord.next_deadline(), Some(t0 + delay));

        // Before maturity, promote is a no-op and deadline stays armed.
        assert!(!coord.promote_ready_retry_check(t0));
        assert_eq!(coord.next_deadline(), Some(t0 + delay));

        // At maturity, promoting disarms next_deadline() immediately even if caller cannot send
        // yet due to backpressure (`!has_headroom`), while preserving the batch for later send.
        let t1 = t0 + delay;
        assert!(coord.promote_ready_retry_check(t1));
        assert_eq!(coord.next_deadline(), None);
        assert!(!coord.has_pending_retry_check(t1));

        // Subsequent pop returns the promoted batch once headroom opens.
        let popped = coord.take_ready_retry_check(t1).unwrap();
        assert_eq!(popped.slice, s1);
        assert_eq!(popped.channels, vec!["doc:retry".to_string()]);
        assert_eq!(popped.retry_attempts, 1);

        // purge_slice and clear_all also clear ready_retry_check.
        let req2 = coord.start_check(s1.clone(), vec!["doc:retry2".into()], 2, 5, 0, 0);
        let failed2 = coord.finish_in_flight_check(req2).unwrap();
        let delay2 = coord.schedule_check_retry(failed2, t1).unwrap();
        assert!(coord.promote_ready_retry_check(t1 + delay2));
        coord.purge_slice(&SliceId::new("space:spin"));
        assert!(coord.take_ready_retry_check(t1 + delay2).is_none());
    }

    #[test]
    fn promote_ready_retry_pull_never_drops_when_pending_at_capacity() {
        let mut coord = ChannelSyncCoordinator::default();
        let s1 = Some(SliceId::new("space:full"));
        let t0 = Instant::now();

        coord.enqueue_pull(PendingPull {
            slice: s1.clone(),
            channel: "doc:retried".into(),
            digest_generation: "g1".into(),
            digest_seq: 9,
            digest_bytes: 64,
            cached_generation: Some("g1".into()),
            cached_seq: Some(4),
            global_epoch: 1,
            slice_epoch: 1,
            retry_attempts: 0,
        });
        let req = coord.pop_next_pull(|_| true).unwrap();
        let failed = coord.finish_in_flight_pull(req.request_id).unwrap();
        let delay = coord.schedule_pull_retry(failed, t0).unwrap();

        // Fill `pending` to full MAX_PENDING_CHANNEL_SYNC_PULLS (256) while retry is backing off.
        for i in 0..MAX_PENDING_CHANNEL_SYNC_PULLS {
            coord.enqueue_pull(PendingPull {
                slice: s1.clone(),
                channel: format!("doc:fill-{i:03}"),
                digest_generation: "g1".into(),
                digest_seq: 1,
                digest_bytes: 32,
                cached_generation: None,
                cached_seq: None,
                global_epoch: 1,
                slice_epoch: 1,
                retry_attempts: 0,
            });
        }
        assert_eq!(coord.pending_pull_len(), MAX_PENDING_CHANNEL_SYNC_PULLS + 1);

        // Promoting the matured retry MUST NOT drop `doc:retried` and must place it at the front.
        assert!(coord.promote_ready_retry_pull(t0 + delay));
        assert_eq!(coord.pending_pull_len(), MAX_PENDING_CHANNEL_SYNC_PULLS + 1);
        let next = coord.pop_next_pull(|_| true).unwrap();
        assert_eq!(next.channel, "doc:retried");
        assert_eq!(next.generation.as_deref(), Some("g1"));
        assert_eq!(next.since_seq, Some(4));
        assert_eq!(coord.pending_pull_len(), MAX_PENDING_CHANNEL_SYNC_PULLS);
    }
}
