//! Bounded in-memory history of recently committed transactions.
//!
//! The hub answers most reconnects from here instead of querying the database. Transactions are
//! kept as the JSON already broadcast to clients, so replaying one copies a pointer, and memory use
//! can be measured in bytes.

use axum::extract::ws::Utf8Bytes;
use std::collections::{BTreeSet, HashMap, VecDeque};
use warpsync_protocol::{Cursor, SliceId};

/// A committed transaction as its serialized `ServerFrame::Tx`.
#[derive(Debug, Clone)]
pub(crate) struct HistoryTx {
    pub cursor: Cursor,
    pub json: Utf8Bytes,
}

impl HistoryTx {
    fn bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.json.len()
    }
}

/// The newest transactions of one slice, oldest first. Never empty while stored.
struct SliceHistory {
    txs: VecDeque<HistoryTx>,
    /// Every transaction of the slice after this cursor is in `txs`.
    complete_after: Cursor,
}

/// Recent transactions of every slice, bounded by a count per slice and by total bytes.
///
/// Going over the byte limit drops the slice that has gone longest without a write. Subscriptions
/// play no part: a slice nobody watches costs memory only until busier slices need the room.
pub(crate) struct TxHistory {
    max_txs_per_slice: usize,
    max_bytes: usize,
    slices: HashMap<SliceId, SliceHistory>,
    /// Stored slices ordered by the cursor of their newest transaction.
    by_last_write: BTreeSet<(Cursor, SliceId)>,
    /// A slice that isn't stored has no transactions after this cursor.
    complete_after: Cursor,
    entries: usize,
    bytes: usize,
}

impl TxHistory {
    pub fn new(max_txs_per_slice: usize, max_bytes: usize) -> Self {
        Self {
            max_txs_per_slice: max_txs_per_slice.max(1),
            max_bytes,
            slices: HashMap::new(),
            by_last_write: BTreeSet::new(),
            complete_after: 0,
            entries: 0,
            bytes: 0,
        }
    }

    pub fn entries(&self) -> usize {
        self.entries
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Forgets everything. The caller resumes recording with transactions after `cursor`.
    pub fn restart_after(&mut self, cursor: Cursor) {
        self.slices.clear();
        self.by_last_write.clear();
        self.complete_after = cursor;
        self.entries = 0;
        self.bytes = 0;
    }

    /// Records the next transaction of `slice`. Cursors must arrive in ascending order.
    pub fn push(&mut self, slice: SliceId, tx: HistoryTx) {
        self.entries += 1;
        self.bytes += tx.bytes();
        let cursor = tx.cursor;

        if let Some(history) = self.slices.get_mut(&slice) {
            let previous = history.txs.back().map_or(cursor, |last| last.cursor);
            history.txs.push_back(tx);
            let over_count = history.txs.len() > self.max_txs_per_slice;

            let mut order_key = (previous, slice);
            self.by_last_write.remove(&order_key);
            if over_count {
                self.drop_oldest_tx(&order_key.1);
            }
            order_key.0 = cursor;
            self.by_last_write.insert(order_key);
        } else {
            self.by_last_write.insert((cursor, slice.clone()));
            self.slices.insert(
                slice,
                SliceHistory {
                    txs: VecDeque::from([tx]),
                    complete_after: self.complete_after,
                },
            );
        }

        while self.bytes > self.max_bytes {
            self.evict();
        }
    }

    /// Returns every transaction of `slice` after `cursor`, or `None` if some may have been
    /// dropped and the database has to answer instead.
    pub fn since(&self, slice: &SliceId, cursor: Cursor) -> Option<Vec<HistoryTx>> {
        let Some(history) = self.slices.get(slice) else {
            return (cursor >= self.complete_after).then(Vec::new);
        };
        if cursor < history.complete_after {
            return None;
        }
        let start = history.txs.partition_point(|tx| tx.cursor <= cursor);
        Some(history.txs.range(start..).cloned().collect())
    }

    /// Returns `true` if [`Self::since`] can answer for `slice` from `cursor`.
    pub fn covers(&self, slice: &SliceId, cursor: Cursor) -> bool {
        let complete_after = self
            .slices
            .get(slice)
            .map_or(self.complete_after, |history| history.complete_after);
        cursor >= complete_after
    }

    /// Drops the slice written longest ago, or one transaction when a single slice fills the
    /// whole budget.
    fn evict(&mut self) {
        let Some((last_cursor, slice)) = self.by_last_write.pop_first() else {
            return;
        };
        let is_only_slice = self.by_last_write.is_empty();
        if is_only_slice && self.slices.get(&slice).is_some_and(|h| h.txs.len() > 1) {
            self.drop_oldest_tx(&slice);
            self.by_last_write.insert((last_cursor, slice));
            return;
        }
        if let Some(history) = self.slices.remove(&slice) {
            self.entries -= history.txs.len();
            self.bytes -= history.txs.iter().map(HistoryTx::bytes).sum::<usize>();
        }
        self.complete_after = self.complete_after.max(last_cursor);
    }

    fn drop_oldest_tx(&mut self, slice: &SliceId) {
        let Some(history) = self.slices.get_mut(slice) else {
            return;
        };
        if let Some(dropped) = history.txs.pop_front() {
            history.complete_after = dropped.cursor;
            self.entries -= 1;
            self.bytes -= dropped.bytes();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slice(name: &str) -> SliceId {
        SliceId::new(name)
    }

    fn tx(cursor: Cursor) -> HistoryTx {
        HistoryTx {
            cursor,
            json: "x".repeat(100).into(),
        }
    }

    fn cursors(history: &TxHistory, name: &str, after: Cursor) -> Option<Vec<Cursor>> {
        history
            .since(&slice(name), after)
            .map(|txs| txs.iter().map(|tx| tx.cursor).collect())
    }

    /// Recomputes every derived total and index from the stored transactions.
    fn assert_consistent(history: &TxHistory) {
        let all = || history.slices.values().flat_map(|h| &h.txs);
        assert_eq!(history.entries, all().count());
        assert_eq!(history.bytes, all().map(HistoryTx::bytes).sum::<usize>());
        assert!(history.bytes <= history.max_bytes);
        let expected: BTreeSet<_> = history
            .slices
            .iter()
            .map(|(slice, h)| (h.txs.back().unwrap().cursor, slice.clone()))
            .collect();
        assert_eq!(history.by_last_write, expected);
    }

    #[test]
    fn count_limit_drops_the_oldest_of_one_slice_only() {
        let mut history = TxHistory::new(2, usize::MAX);
        history.push(slice("quiet"), tx(1));
        for cursor in 2..=5 {
            history.push(slice("busy"), tx(cursor));
        }
        assert_eq!(cursors(&history, "busy", 2), None);
        assert_eq!(cursors(&history, "busy", 3), Some(vec![4, 5]));
        assert_eq!(cursors(&history, "busy", 5), Some(vec![]));
        assert_eq!(cursors(&history, "quiet", 0), Some(vec![1]));
        assert_consistent(&history);
    }

    #[test]
    fn byte_limit_drops_the_slice_written_longest_ago() {
        let mut history = TxHistory::new(100, tx(0).bytes() * 3);
        history.push(slice("a"), tx(1));
        history.push(slice("b"), tx(2));
        history.push(slice("a"), tx(3));
        history.push(slice("c"), tx(4));

        assert_eq!(cursors(&history, "b", 1), None, "b was dropped");
        assert_eq!(cursors(&history, "b", 2), Some(vec![]), "nothing in b after 2");
        assert_eq!(cursors(&history, "a", 0), Some(vec![1, 3]));
        assert_eq!(cursors(&history, "never-seen", 1), None);
        assert_eq!(cursors(&history, "never-seen", 2), Some(vec![]));

        // A slice that returns after being dropped must not claim its lost transactions.
        history.push(slice("b"), tx(5));
        assert_eq!(cursors(&history, "b", 1), None);
        assert_eq!(cursors(&history, "b", 4), Some(vec![5]));
        assert_consistent(&history);
    }

    #[test]
    fn one_slice_over_the_byte_limit_keeps_its_newest() {
        let mut history = TxHistory::new(100, tx(0).bytes() * 2);
        for cursor in 1..=4 {
            history.push(slice("a"), tx(cursor));
        }
        assert_eq!(cursors(&history, "a", 2), Some(vec![3, 4]));
        assert_eq!(cursors(&history, "a", 1), None);
        assert_consistent(&history);

        let mut tiny = TxHistory::new(100, 1);
        tiny.push(slice("a"), tx(7));
        assert_eq!(tiny.entries(), 0);
        assert_eq!(cursors(&tiny, "a", 6), None);
        assert_eq!(cursors(&tiny, "a", 7), Some(vec![]));
        assert_consistent(&tiny);
    }

    #[test]
    fn many_slices_stay_inside_the_byte_limit_and_never_hide_a_gap() {
        let mut history = TxHistory::new(4, tx(0).bytes() * 50);
        let mut written: HashMap<String, Vec<Cursor>> = HashMap::new();
        for cursor in 1..=5_000u64 {
            let name = format!("s{}", (cursor * cursor) % 211);
            history.push(slice(&name), tx(cursor));
            written.entry(name).or_default().push(cursor);
        }
        assert_consistent(&history);
        for (name, all) in &written {
            for after in (0..=5_000).step_by(97) {
                if let Some(got) = cursors(&history, name, after) {
                    let want: Vec<Cursor> = all.iter().copied().filter(|c| *c > after).collect();
                    assert_eq!(got, want, "{name} after {after}");
                }
                assert_eq!(
                    history.covers(&slice(name), after),
                    history.since(&slice(name), after).is_some()
                );
            }
        }
    }

    #[test]
    fn restart_forgets_everything_before_the_new_start() {
        let mut history = TxHistory::new(10, usize::MAX);
        history.push(slice("a"), tx(1));
        history.restart_after(9);
        assert_eq!(cursors(&history, "a", 8), None);
        assert_eq!(cursors(&history, "a", 9), Some(vec![]));
        assert_consistent(&history);
    }
}
