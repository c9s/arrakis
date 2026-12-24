//! Order books from a diff stream kept in sync with REST snapshots, by
//! update id: the procedure Binance documents, which Backpack follows too.
//!
//! - Buffer diffs from the stream; fetch a snapshot (`lastUpdateId`).
//! - Drop buffered diffs the snapshot already includes (`u <= lastUpdateId`).
//! - The first diff applied must bridge the snapshot: `U <= lastUpdateId + 1`.
//! - After that each diff must continue the last: `U <= previous u + 1`
//!   ([`Chain::FirstId`]), or carry the previous event's `u` as `pu`
//!   ([`Chain::PrevId`], Binance futures, whose ids are not contiguous).
//! - On a break the book is stale: buffer again and fetch a new snapshot.
//!
//! A venue whose snapshots are partial (KuCoin's public top 100) may ask for
//! a new snapshot while in sync ([`DiffBooks::refresh`]). Such snapshots
//! can lag the stream (KuCoin's REST snapshot is usually tens to hundreds
//! of ids behind it), so those venues keep the last diffs applied
//! ([`DiffBooks::with_history`]) and the snapshot is bridged from them while
//! the book stays live.
//!
//! [`DepthSync`] is that procedure for one symbol as a pure state machine;
//! [`DiffBooks`] keeps one per symbol and says when to fetch snapshots, so
//! an adapter's stream task only parses, fetches and forwards.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;

use arrakis_types::{BookLevels, BookUpdate, ExchangeError, Symbol};

/// Diffs kept while waiting for a snapshot. If a snapshot takes longer, the
/// oldest are dropped and the next snapshot bridges or is retried.
const MAX_BUFFER: usize = 1_000;

/// Pause before fetching a snapshot again after a failure or a snapshot
/// older than the stream.
pub const SNAPSHOT_RETRY: Duration = Duration::from_secs(1);

/// How a diff shows it continues the previous one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Chain {
    /// Contiguous ids: `first <= previous last + 1`.
    FirstId,
    /// `prev` equals the previous `last`.
    PrevId,
}

/// One event from the diff stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepthDiff {
    /// First update id in the event (Binance and Backpack `U`).
    pub first: u64,
    /// Final update id in the event (`u`); `levels.update_id` too.
    pub last: u64,
    /// Final update id of the previous event (Binance futures `pu`), for
    /// [`Chain::PrevId`].
    pub prev: Option<u64>,
    pub levels: BookLevels,
}

#[derive(Debug)]
enum State {
    /// No usable book: diffs wait here for a snapshot.
    Buffering(VecDeque<DepthDiff>),
    /// In sync up to `last`. `fresh` until the first diff after the
    /// snapshot, which is checked against the snapshot rather than `pu`.
    Synced { last: u64, fresh: bool },
}

/// What to do after a diff.
#[derive(Debug, PartialEq, Eq)]
pub enum OnDiff {
    Update(BookUpdate),
    /// Already included in the book.
    Ignored,
    /// Buffered: a snapshot is needed (unless one is being fetched).
    /// `stale` when the book was in sync until this diff broke the chain.
    NeedSnapshot {
        stale: bool,
    },
}

/// What to do after a snapshot.
#[derive(Debug, PartialEq, Eq)]
pub enum OnSnapshot {
    /// In sync: forward these, the snapshot first. Empty if the book was in
    /// sync already (a late snapshot is dropped).
    Synced(Vec<BookUpdate>),
    /// The snapshot is older than the buffered diffs reach back: fetch
    /// another.
    Retry,
}

/// One symbol's diff stream, synchronised with snapshots.
#[derive(Debug)]
pub struct DepthSync {
    venue: &'static str,
    chain: Chain,
    state: State,
    /// The last diffs applied while in sync, oldest first, at most
    /// `history_len`; for bridging a refresh snapshot.
    history: VecDeque<DepthDiff>,
    history_len: usize,
    /// A snapshot was asked for while in sync ([`DepthSync::refresh`]).
    refreshing: bool,
}

/// Whether `diff` continues a book at `last`; `fresh` right after a
/// snapshot.
fn continues(chain: Chain, fresh: bool, last: u64, diff: &DepthDiff) -> bool {
    match (chain, fresh) {
        (Chain::FirstId, _) => diff.first <= last + 1,
        (Chain::PrevId, false) => diff.prev == Some(last),
        // Right after the snapshot: the diff spans its id, or starts where
        // it ends. A snapshot taken between two events has the next
        // event's `pu` as its id, while that event's `U` may be far past
        // it (futures ids are not contiguous: quiet symbols resynced
        // forever).
        (Chain::PrevId, true) => diff.first <= last + 1 || diff.prev == Some(last),
    }
}

impl DepthSync {
    /// `venue` names the exchange in logs.
    pub fn new(venue: &'static str, chain: Chain) -> Self {
        Self::with_history(venue, chain, 0)
    }

    /// Keeps the last `history_len` diffs applied, so a snapshot asked for
    /// by [`DepthSync::refresh`] that lags the stream by up to that many
    /// diffs still bridges.
    pub fn with_history(venue: &'static str, chain: Chain, history_len: usize) -> Self {
        Self {
            venue,
            chain,
            state: State::Buffering(VecDeque::new()),
            history: VecDeque::new(),
            history_len,
            refreshing: false,
        }
    }

    pub fn on_diff(&mut self, diff: DepthDiff) -> OnDiff {
        match &mut self.state {
            State::Buffering(buffer) => {
                buffer.push_back(diff);
                if buffer.len() > MAX_BUFFER {
                    buffer.pop_front();
                }
                OnDiff::NeedSnapshot { stale: false }
            }
            State::Synced { last, fresh } => {
                if diff.last <= *last {
                    return OnDiff::Ignored;
                }
                if continues(self.chain, *fresh, *last, &diff) {
                    *last = diff.last;
                    *fresh = false;
                    if self.history_len > 0 {
                        if self.history.len() == self.history_len {
                            self.history.pop_front();
                        }
                        self.history.push_back(diff.clone());
                    }
                    OnDiff::Update(BookUpdate::Delta(diff.levels))
                } else {
                    tracing::warn!(
                        venue = self.venue,
                        symbol = %diff.levels.symbol,
                        expected = *last + 1,
                        first = diff.first,
                        prev = ?diff.prev,
                        "depth gap; resyncing"
                    );
                    self.state = State::Buffering(VecDeque::from([diff]));
                    self.history.clear();
                    self.refreshing = false;
                    OnDiff::NeedSnapshot { stale: true }
                }
            }
        }
    }

    /// Asks for a new snapshot while in sync, without going stale: for an
    /// adapter whose snapshots are partial and whose known part shrinks
    /// (KuCoin). Diffs keep being forwarded; the snapshot, once it bridges
    /// the history (see [`DepthSync::with_history`]), replaces the book and
    /// the diffs after it are forwarded again. `false` if a snapshot is
    /// awaited already.
    pub fn refresh(&mut self) -> bool {
        if matches!(self.state, State::Buffering(_)) || self.refreshing {
            return false;
        }
        self.refreshing = true;
        true
    }

    /// A refresh snapshot while in sync at `last`.
    fn on_refresh_snapshot(&mut self, snapshot: BookLevels, last: u64) -> OnSnapshot {
        let id = snapshot.update_id;
        let after: Vec<&DepthDiff> = self.history.iter().filter(|d| d.last > id).collect();
        let bridges = id >= last
            || after
                .first()
                .is_some_and(|d| continues(self.chain, true, id, d));
        if !bridges {
            return OnSnapshot::Retry;
        }
        let mut out = vec![BookUpdate::Snapshot(snapshot)];
        out.extend(
            after
                .into_iter()
                .map(|d| BookUpdate::Delta(d.levels.clone())),
        );
        self.history.retain(|d| d.last > id);
        self.refreshing = false;
        self.state = State::Synced {
            last: last.max(id),
            fresh: id >= last,
        };
        OnSnapshot::Synced(out)
    }

    /// Forgets the book (keeping buffered diffs), so the next snapshot is
    /// taken whatever the state.
    fn reset(&mut self) {
        if matches!(self.state, State::Synced { .. }) {
            self.state = State::Buffering(VecDeque::new());
            self.history.clear();
        }
    }

    /// `snapshot.update_id` is the snapshot's `lastUpdateId`.
    pub fn on_snapshot(&mut self, snapshot: BookLevels) -> OnSnapshot {
        let buffer = match &mut self.state {
            State::Buffering(buffer) => buffer,
            State::Synced { last, .. } if self.refreshing => {
                let last = *last;
                return self.on_refresh_snapshot(snapshot, last);
            }
            State::Synced { .. } => return OnSnapshot::Synced(Vec::new()),
        };
        // Older than every buffered diff it should bridge: fetch another,
        // the buffer intact (not a gap in the stream).
        if buffer
            .iter()
            .find(|d| d.last > snapshot.update_id)
            .is_some_and(|d| !continues(self.chain, true, snapshot.update_id, d))
        {
            return OnSnapshot::Retry;
        }
        self.refreshing = false;
        let mut buffered = std::mem::take(buffer);
        self.state = State::Synced {
            last: snapshot.update_id,
            fresh: true,
        };
        let mut out = vec![BookUpdate::Snapshot(snapshot)];
        while let Some(diff) = buffered.pop_front() {
            match self.on_diff(diff) {
                OnDiff::Update(update) => out.push(update),
                OnDiff::Ignored => {}
                OnDiff::NeedSnapshot { .. } => {
                    // Back to buffering, with the rest behind the failed diff.
                    if let State::Buffering(buffer) = &mut self.state {
                        buffer.extend(buffered);
                    }
                    return OnSnapshot::Retry;
                }
            }
        }
        OnSnapshot::Synced(out)
    }
}

/// What the stream task does after feeding [`DiffBooks`].
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Step {
    /// Forward these, in order.
    pub updates: Vec<BookUpdate>,
    /// Fetch a snapshot of this symbol, after the delay.
    pub fetch: Option<(Symbol, Duration)>,
}

/// One connection's order books: a [`DepthSync`] per symbol, and which
/// symbols have a snapshot on the way (so each is fetched once at a time).
/// Start a new one on every connection: diffs from before it cannot be
/// bridged.
#[derive(Debug)]
pub struct DiffBooks {
    venue: &'static str,
    chain: Chain,
    history_len: usize,
    books: HashMap<Symbol, DepthSync>,
    fetching: HashSet<Symbol>,
}

impl DiffBooks {
    pub fn new(venue: &'static str, chain: Chain) -> Self {
        Self::with_history(venue, chain, 0)
    }

    /// Each book keeps its last `history_len` diffs: see
    /// [`DepthSync::with_history`].
    pub fn with_history(venue: &'static str, chain: Chain, history_len: usize) -> Self {
        Self {
            venue,
            chain,
            history_len,
            books: HashMap::new(),
            fetching: HashSet::new(),
        }
    }

    pub fn on_diff(&mut self, diff: DepthDiff) -> Step {
        let symbol = diff.levels.symbol.clone();
        let (venue, chain, history_len) = (self.venue, self.chain, self.history_len);
        let book = self
            .books
            .entry(symbol.clone())
            .or_insert_with(|| DepthSync::with_history(venue, chain, history_len));
        match book.on_diff(diff) {
            OnDiff::Update(update) => Step {
                updates: vec![update],
                fetch: None,
            },
            OnDiff::Ignored => Step::default(),
            OnDiff::NeedSnapshot { stale } => Step {
                updates: if stale {
                    vec![BookUpdate::Stale {
                        symbol: symbol.clone(),
                    }]
                } else {
                    Vec::new()
                },
                fetch: self
                    .fetching
                    .insert(symbol.clone())
                    .then_some((symbol, Duration::ZERO)),
            },
        }
    }

    /// [`DepthSync::refresh`] for `symbol`: fetches a new snapshot without
    /// forwarding [`BookUpdate::Stale`]. Nothing if the symbol has no book
    /// yet or a snapshot is on the way.
    pub fn refresh(&mut self, symbol: &Symbol) -> Step {
        let Some(book) = self.books.get_mut(symbol) else {
            return Step::default();
        };
        if self.fetching.contains(symbol) || !book.refresh() {
            return Step::default();
        }
        self.fetching.insert(symbol.clone());
        Step {
            updates: Vec::new(),
            fetch: Some((symbol.clone(), Duration::ZERO)),
        }
    }

    /// Starts `symbol`'s book before its first diff: fetch a snapshot after
    /// `delay` (once the subscription is in place). For a diff stream that
    /// is silent while the book does not change (Gate's), so a quiet book
    /// is in sync from the start rather than from its first change. Nothing
    /// to do if the book has started already.
    pub fn expect(&mut self, symbol: Symbol, delay: Duration) -> Step {
        if self.books.contains_key(&symbol) {
            return Step::default();
        }
        let (venue, chain, history_len) = (self.venue, self.chain, self.history_len);
        self.books.insert(
            symbol.clone(),
            DepthSync::with_history(venue, chain, history_len),
        );
        Step {
            updates: Vec::new(),
            fetch: self
                .fetching
                .insert(symbol.clone())
                .then_some((symbol, delay)),
        }
    }

    /// A whole book sent on the diff stream itself (Gate's `full` flag),
    /// `update_id` its last id: it replaces the book as a snapshot does,
    /// whether or not the book was in sync.
    pub fn on_full(&mut self, snapshot: BookLevels) -> Step {
        let symbol = snapshot.symbol.clone();
        let (venue, chain, history_len) = (self.venue, self.chain, self.history_len);
        self.books
            .entry(symbol.clone())
            .or_insert_with(|| DepthSync::with_history(venue, chain, history_len))
            .reset();
        self.on_snapshot(symbol, Ok(snapshot))
    }

    pub fn on_snapshot(
        &mut self,
        symbol: Symbol,
        result: Result<BookLevels, ExchangeError>,
    ) -> Step {
        let snapshot = match result {
            Ok(snapshot) => snapshot,
            Err(error) => {
                tracing::warn!(venue = self.venue, %symbol, %error, "depth snapshot failed; retrying");
                return Step {
                    updates: Vec::new(),
                    fetch: Some((symbol, SNAPSHOT_RETRY)),
                };
            }
        };
        let Some(book) = self.books.get_mut(&symbol) else {
            self.fetching.remove(&symbol);
            return Step::default();
        };
        match book.on_snapshot(snapshot) {
            OnSnapshot::Synced(updates) => {
                self.fetching.remove(&symbol);
                if !updates.is_empty() {
                    tracing::info!(venue = self.venue, %symbol, "order book in sync");
                }
                Step {
                    updates,
                    fetch: None,
                }
            }
            OnSnapshot::Retry => {
                tracing::debug!(venue = self.venue, %symbol, "depth snapshot older than the stream; retrying");
                Step {
                    updates: Vec::new(),
                    fetch: Some((symbol, SNAPSHOT_RETRY)),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use arrakis_types::Timestamp;

    use super::*;

    fn diff(first: u64, last: u64, prev: Option<u64>) -> DepthDiff {
        DepthDiff {
            first,
            last,
            prev,
            levels: BookLevels {
                symbol: Symbol::new("BNBBTC"),
                bids: vec![],
                asks: vec![],
                update_id: last,
                event_time: Timestamp::from_millis(0),
            },
        }
    }

    fn snapshot(id: u64) -> BookLevels {
        BookLevels {
            symbol: Symbol::new("BNBBTC"),
            bids: vec![],
            asks: vec![],
            update_id: id,
            event_time: Timestamp::from_millis(0),
        }
    }

    /// The update ids of what came out, `0` standing for the snapshot.
    fn ids(updates: &[BookUpdate]) -> Vec<u64> {
        updates
            .iter()
            .map(|u| match u {
                BookUpdate::Snapshot(_) => 0,
                BookUpdate::Delta(l) => l.update_id,
                BookUpdate::Stale { .. } => panic!("unexpected stale"),
            })
            .collect()
    }

    #[test]
    fn spot_buffers_until_a_bridging_snapshot() {
        let mut s = DepthSync::new("test", Chain::FirstId);
        for (first, last) in [(100, 105), (106, 110), (111, 115)] {
            assert_eq!(
                s.on_diff(diff(first, last, None)),
                OnDiff::NeedSnapshot { stale: false }
            );
        }
        // lastUpdateId 107: drop 100..105, apply 106..110 (bridges 108), 111..115.
        let OnSnapshot::Synced(out) = s.on_snapshot(snapshot(107)) else {
            panic!("expected sync");
        };
        assert_eq!(ids(&out), [0, 110, 115]);
        assert!(matches!(s.on_diff(diff(116, 120, None)), OnDiff::Update(_)));
        assert_eq!(s.on_diff(diff(116, 120, None)), OnDiff::Ignored);
    }

    #[test]
    fn snapshot_older_than_the_buffer_is_retried() {
        let mut s = DepthSync::new("test", Chain::FirstId);
        s.on_diff(diff(200, 210, None));
        s.on_diff(diff(211, 220, None));
        assert_eq!(s.on_snapshot(snapshot(150)), OnSnapshot::Retry);
        // Nothing was lost: a newer snapshot bridges the same buffer.
        let OnSnapshot::Synced(out) = s.on_snapshot(snapshot(205)) else {
            panic!("expected sync");
        };
        assert_eq!(ids(&out), [0, 210, 220]);
        // A late duplicate snapshot changes nothing.
        assert_eq!(s.on_snapshot(snapshot(300)), OnSnapshot::Synced(vec![]));
    }

    #[test]
    fn spot_gap_goes_stale_and_resyncs() {
        let mut s = DepthSync::new("test", Chain::FirstId);
        s.on_diff(diff(1, 10, None));
        s.on_snapshot(snapshot(5));
        assert_eq!(
            s.on_diff(diff(15, 20, None)),
            OnDiff::NeedSnapshot { stale: true }
        );
        assert_eq!(
            s.on_diff(diff(21, 25, None)),
            OnDiff::NeedSnapshot { stale: false }
        );
        let OnSnapshot::Synced(out) = s.on_snapshot(snapshot(18)) else {
            panic!("expected sync");
        };
        assert_eq!(ids(&out), [0, 20, 25]);
    }

    #[test]
    fn futures_chain_by_previous_id() {
        let mut s = DepthSync::new("test", Chain::PrevId);
        s.on_diff(diff(90, 100, Some(89)));
        // First after the snapshot is checked against lastUpdateId (95).
        let OnSnapshot::Synced(out) = s.on_snapshot(snapshot(95)) else {
            panic!("expected sync");
        };
        assert_eq!(ids(&out), [0, 100]);
        // Futures ids are not contiguous; `pu` links events.
        assert!(matches!(
            s.on_diff(diff(130, 140, Some(100))),
            OnDiff::Update(_)
        ));
        assert_eq!(
            s.on_diff(diff(150, 160, Some(145))),
            OnDiff::NeedSnapshot { stale: true }
        );
    }

    #[test]
    fn futures_snapshot_between_events_bridges_by_previous_id() {
        let mut s = DepthSync::new("test", Chain::PrevId);
        // The snapshot's id is the last event's `u`; the next event starts
        // far past it but names it as `pu`.
        s.on_diff(diff(80_000, 80_100, Some(50_000)));
        let OnSnapshot::Synced(out) = s.on_snapshot(snapshot(50_000)) else {
            panic!("expected sync");
        };
        assert_eq!(ids(&out), [0, 80_100]);
        // A diff that neither spans nor follows the snapshot is still a gap.
        let mut s = DepthSync::new("test", Chain::PrevId);
        s.on_diff(diff(80_000, 80_100, Some(60_000)));
        assert_eq!(s.on_snapshot(snapshot(50_000)), OnSnapshot::Retry);
    }

    #[test]
    fn refresh_keeps_the_book_live_and_bridges_a_lagging_snapshot() {
        let mut books = DiffBooks::with_history("test", Chain::FirstId, 100);
        let symbol = Symbol::new("BNBBTC");
        assert_eq!(books.refresh(&symbol), Step::default(), "no book yet");
        books.on_diff(diff(1, 10, None));
        assert_eq!(books.refresh(&symbol), Step::default(), "fetching already");
        books.on_snapshot(symbol.clone(), Ok(snapshot(5)));
        books.on_diff(diff(11, 20, None));
        let step = books.refresh(&symbol);
        assert_eq!(step.updates, vec![]);
        assert_eq!(step.fetch, Some((symbol.clone(), Duration::ZERO)));
        assert_eq!(books.refresh(&symbol), Step::default(), "once at a time");
        // Diffs still flow while the snapshot is on the way.
        assert_eq!(ids(&books.on_diff(diff(21, 30, None)).updates), [30]);
        // The snapshot lags the stream (15 < 30): bridged from the history,
        // the diffs after it forwarded again.
        let synced = books.on_snapshot(symbol.clone(), Ok(snapshot(15)));
        assert_eq!(synced.fetch, None);
        assert_eq!(ids(&synced.updates), [0, 20, 30]);
        assert_eq!(ids(&books.on_diff(diff(31, 40, None)).updates), [40]);

        // A snapshot ahead of the stream: diffs it includes are ignored.
        books.refresh(&symbol);
        let synced = books.on_snapshot(symbol.clone(), Ok(snapshot(45)));
        assert_eq!(ids(&synced.updates), [0]);
        assert_eq!(books.on_diff(diff(41, 45, None)), Step::default());
        assert_eq!(ids(&books.on_diff(diff(46, 50, None)).updates), [50]);

        // A gap while refreshing still goes stale.
        books.refresh(&symbol);
        let gap = books.on_diff(diff(60, 70, None));
        assert!(matches!(gap.updates.as_slice(), [BookUpdate::Stale { .. }]));
        assert_eq!(gap.fetch, None, "the refresh fetch is on the way");
        let synced = books.on_snapshot(symbol, Ok(snapshot(65)));
        assert_eq!(ids(&synced.updates), [0, 70]);
    }

    #[test]
    fn refresh_snapshot_older_than_the_history_is_retried() {
        let mut s = DepthSync::with_history("test", Chain::FirstId, 2);
        s.on_diff(diff(1, 10, None));
        s.on_snapshot(snapshot(10));
        for (first, last) in [(11, 20), (21, 30), (31, 40)] {
            assert!(matches!(
                s.on_diff(diff(first, last, None)),
                OnDiff::Update(_)
            ));
        }
        assert!(s.refresh());
        // The history holds 21..40 only: 15 cannot be bridged.
        assert_eq!(s.on_snapshot(snapshot(15)), OnSnapshot::Retry);
        // Still in sync, still refreshing.
        assert!(matches!(s.on_diff(diff(41, 50, None)), OnDiff::Update(_)));
        let OnSnapshot::Synced(out) = s.on_snapshot(snapshot(35)) else {
            panic!("expected sync");
        };
        assert_eq!(ids(&out), [0, 40, 50]);
        // Without a history a lagging snapshot never bridges.
        let mut s = DepthSync::new("test", Chain::FirstId);
        s.on_diff(diff(1, 10, None));
        s.on_snapshot(snapshot(10));
        s.on_diff(diff(11, 20, None));
        assert!(s.refresh());
        assert_eq!(s.on_snapshot(snapshot(15)), OnSnapshot::Retry);
        assert!(matches!(s.on_snapshot(snapshot(20)), OnSnapshot::Synced(out) if ids(&out) == [0]));
    }

    #[test]
    fn buffer_is_bounded() {
        let mut s = DepthSync::new("test", Chain::FirstId);
        for i in 0..(MAX_BUFFER as u64 + 10) {
            s.on_diff(diff(i * 10 + 1, i * 10 + 10, None));
        }
        let State::Buffering(buffer) = &s.state else {
            panic!("expected buffering");
        };
        assert_eq!(buffer.len(), MAX_BUFFER);
        assert_eq!(buffer[0].first, 101);
    }

    #[test]
    fn books_fetch_once_per_symbol_and_forward_stale() {
        let mut books = DiffBooks::new("test", Chain::FirstId);
        let first = books.on_diff(diff(1, 10, None));
        assert_eq!(first.fetch, Some((Symbol::new("BNBBTC"), Duration::ZERO)));
        assert_eq!(
            books.on_diff(diff(11, 20, None)).fetch,
            None,
            "already fetching"
        );
        let failed = books.on_snapshot(
            Symbol::new("BNBBTC"),
            Err(ExchangeError::Network("down".into())),
        );
        assert_eq!(failed.fetch, Some((Symbol::new("BNBBTC"), SNAPSHOT_RETRY)));
        let synced = books.on_snapshot(Symbol::new("BNBBTC"), Ok(snapshot(15)));
        assert_eq!(ids(&synced.updates), [0, 20]);
        let gap = books.on_diff(diff(30, 40, None));
        assert!(matches!(gap.updates.as_slice(), [BookUpdate::Stale { .. }]));
        assert_eq!(gap.fetch, Some((Symbol::new("BNBBTC"), Duration::ZERO)));
    }

    #[test]
    fn an_expected_book_syncs_before_its_first_diff() {
        let mut books = DiffBooks::new("test", Chain::FirstId);
        let sym = Symbol::new("BNBBTC");
        let started = books.expect(sym.clone(), Duration::from_secs(1));
        assert_eq!(started.fetch, Some((sym.clone(), Duration::from_secs(1))));
        assert_eq!(books.expect(sym.clone(), Duration::ZERO), Step::default());
        // A quiet book: the snapshot alone puts it in sync.
        let synced = books.on_snapshot(sym.clone(), Ok(snapshot(15)));
        assert_eq!(ids(&synced.updates), [0]);
        assert_eq!(synced.fetch, None);
        // The first diff bridges the snapshot.
        assert_eq!(ids(&books.on_diff(diff(16, 20, None)).updates), [20]);
    }

    #[test]
    fn a_full_book_on_the_stream_replaces_the_book() {
        let mut books = DiffBooks::new("test", Chain::FirstId);
        books.on_diff(diff(1, 10, None));
        books.on_snapshot(Symbol::new("BNBBTC"), Ok(snapshot(5)));
        // In sync: a full book still replaces it, and diffs chain from it.
        let full = books.on_full(snapshot(100));
        assert_eq!(ids(&full.updates), [0]);
        assert!(matches!(full.updates[0], BookUpdate::Snapshot(ref b) if b.update_id == 100));
        assert_eq!(ids(&books.on_diff(diff(101, 110, None)).updates), [110]);
        // Before any book: it starts one.
        let mut fresh = DiffBooks::new("test", Chain::FirstId);
        assert_eq!(ids(&fresh.on_full(snapshot(7)).updates), [0]);
    }
}
