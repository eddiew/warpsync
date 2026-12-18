//! Bookkeeping for handing pending mutations to the app's sender, one at a time.

use serde::{Deserialize, Serialize};
use std::sync::Mutex as StdMutex;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;
use warpsync_protocol::RequestId;

/// What happened when the app sent a mutation to its server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MutationOutcome {
    /// The server took the write. The local edit stays visible until the change syncs back.
    Accepted,
    /// The server refused the write. The local edit is rolled back.
    Rejected,
    /// The server could not be reached, or failed. The mutation is handed out again later.
    Retry,
}

const FIRST_RETRY_DELAY: Duration = Duration::from_millis(500);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);

/// Whether a mutation may be handed out right now.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Gate {
    Open,
    /// One is out and has not been completed.
    Busy,
    /// The last attempt asked for a retry. Nothing goes out before this time.
    Backoff(Instant),
}

/// What came of trying to claim a mutation for sending.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Begin {
    Started,
    /// Another caller claimed one first.
    Busy,
    /// The caller was stopped while it waited.
    Stopped,
}

pub(crate) struct SendQueue {
    /// Woken whenever something [`crate::WarpSyncClient::next_mutation`] waits on may have changed.
    pub(crate) changed: Notify,
    state: StdMutex<SendState>,
}

struct SendState {
    in_flight: Option<RequestId>,
    retry_at: Option<Instant>,
    retry_delay: Duration,
    /// Bumped by [`SendQueue::stop`]. A waiter that sees it move gives up.
    stop_epoch: u64,
}

impl SendQueue {
    pub(crate) fn new() -> Self {
        Self {
            changed: Notify::new(),
            state: StdMutex::new(SendState {
                in_flight: None,
                retry_at: None,
                retry_delay: FIRST_RETRY_DELAY,
                stop_epoch: 0,
            }),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, SendState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) fn stop_epoch(&self) -> u64 {
        self.state().stop_epoch
    }

    pub(crate) fn gate(&self, now: Instant) -> Gate {
        let mut state = self.state();
        if state.in_flight.is_some() {
            return Gate::Busy;
        }
        match state.retry_at {
            Some(at) if at > now => Gate::Backoff(at),
            _ => {
                state.retry_at = None;
                Gate::Open
            }
        }
    }

    /// Claims `request_id` as the one mutation being sent, for a caller that started waiting
    /// at `stop_epoch`. A caller that was stopped in the meantime must not claim anything, or
    /// the mutation would stay in flight with nobody to complete it.
    pub(crate) fn try_begin(&self, request_id: &RequestId, stop_epoch: u64) -> Begin {
        let mut state = self.state();
        if state.stop_epoch != stop_epoch {
            return Begin::Stopped;
        }
        if state.in_flight.is_some() {
            return Begin::Busy;
        }
        state.in_flight = Some(request_id.clone());
        Begin::Started
    }

    pub(crate) fn finish(&self, request_id: &RequestId, outcome: MutationOutcome, now: Instant) {
        {
            let mut state = self.state();
            if state.in_flight.as_ref() == Some(request_id) {
                state.in_flight = None;
            }
            match outcome {
                MutationOutcome::Accepted | MutationOutcome::Rejected => {
                    state.retry_at = None;
                    state.retry_delay = FIRST_RETRY_DELAY;
                }
                MutationOutcome::Retry => {
                    state.retry_at = Some(now + state.retry_delay);
                    state.retry_delay = (state.retry_delay * 2).min(MAX_RETRY_DELAY);
                }
            }
        }
        self.changed.notify_waiters();
    }

    /// The connection dropped. Sending waits for the slices to catch up again, which is delay
    /// enough, so the next attempt after that is not held back further.
    pub(crate) fn clear_backoff(&self) {
        let mut state = self.state();
        state.retry_at = None;
        state.retry_delay = FIRST_RETRY_DELAY;
    }

    /// The sender is going away: waiters give up, and a mutation that was handed out but not
    /// completed returns to the queue.
    pub(crate) fn stop(&self) {
        {
            let mut state = self.state();
            state.stop_epoch += 1;
            state.in_flight = None;
        }
        self.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_at_a_time_with_doubling_backoff() {
        let queue = SendQueue::new();
        let a = RequestId::new("a");
        let b = RequestId::new("b");
        let t0 = Instant::now();

        assert_eq!(queue.gate(t0), Gate::Open);
        assert_eq!(queue.try_begin(&a, 0), Begin::Started);
        assert_eq!(queue.try_begin(&b, 0), Begin::Busy);
        assert_eq!(queue.gate(t0), Gate::Busy);

        // Completing some other mutation does not release the one in flight.
        queue.finish(&b, MutationOutcome::Accepted, t0);
        assert_eq!(queue.gate(t0), Gate::Busy);

        queue.finish(&a, MutationOutcome::Retry, t0);
        assert_eq!(queue.gate(t0), Gate::Backoff(t0 + FIRST_RETRY_DELAY));
        assert_eq!(queue.gate(t0 + FIRST_RETRY_DELAY), Gate::Open);

        assert_eq!(queue.try_begin(&a, 0), Begin::Started);
        queue.finish(&a, MutationOutcome::Retry, t0);
        assert_eq!(queue.gate(t0), Gate::Backoff(t0 + FIRST_RETRY_DELAY * 2));

        // The delay stops growing at the cap.
        for _ in 0..20 {
            queue.finish(&a, MutationOutcome::Retry, t0);
        }
        assert_eq!(queue.gate(t0), Gate::Backoff(t0 + MAX_RETRY_DELAY));

        // Success starts the delay over.
        queue.finish(&a, MutationOutcome::Accepted, t0);
        assert_eq!(queue.gate(t0), Gate::Open);
        queue.finish(&a, MutationOutcome::Retry, t0);
        assert_eq!(queue.gate(t0), Gate::Backoff(t0 + FIRST_RETRY_DELAY));

        queue.clear_backoff();
        assert_eq!(queue.gate(t0), Gate::Open);
    }

    #[test]
    fn stop_returns_the_in_flight_mutation_to_the_queue() {
        let queue = SendQueue::new();
        let a = RequestId::new("a");
        let epoch = queue.stop_epoch();
        assert_eq!(queue.try_begin(&a, epoch), Begin::Started);
        queue.stop();
        assert_ne!(queue.stop_epoch(), epoch);
        assert_eq!(queue.gate(Instant::now()), Gate::Open);

        // A caller that was waiting when the stop came cannot claim a mutation afterwards.
        assert_eq!(queue.try_begin(&a, epoch), Begin::Stopped);
        assert_eq!(queue.gate(Instant::now()), Gate::Open);
        assert_eq!(queue.try_begin(&a, queue.stop_epoch()), Begin::Started);
    }
}
