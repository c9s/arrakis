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
}

impl DepthSync {
    /// `venue` names the exchange in logs.
    pub fn new(venue: &'static str, chain: Chain) -> Self {
        Self {
            venue,
            chain,
            state: State::Buffering(VecDeque::new()),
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
                let continues = match (self.chain, *fresh) {
                    (Chain::FirstId, _) => diff.first <= *last + 1,
                    (Chain::PrevId, false) => diff.prev == Some(*last),
                    // Right after the snapshot: the diff spans its id, or
                    // starts where it ends. A snapshot taken between two
                    // events has the next event's `pu` as its id, while
                    // that event's `U` may be far past it (futures ids are
                    // not contiguous: quiet symbols resynced forever).
                    (Chain::PrevId, true) => diff.first <= *last + 1 || diff.prev == Some(*last),
                };
                if continues {
                    *last = diff.last;
                    *fresh = false;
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
                    OnDiff::NeedSnapshot { stale: true }
                }
            }
        }
    }

    /// Asks for a new snapshot while in sync, without going stale: for an
    /// adapter whose snapshots are partial and whose known part shrinks
    /// (KuCoin). The book stays valid as last forwarded; diffs wait for the
    /// snapshot, which replaces it. `false` if a snapshot is awaited
    /// already.
    pub fn refresh(&mut self) -> bool {
        if matches!(self.state, State::Buffering(_)) {
            return false;
        }
        self.state = State::Buffering(VecDeque::new());
        true
    }

    /// `snapshot.update_id` is the snapshot's `lastUpdateId`.
    pub fn on_snapshot(&mut self, snapshot: BookLevels) -> OnSnapshot {
        let State::Buffering(buffer) = &mut self.state else {
            return OnSnapshot::Synced(Vec::new());
        };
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
    books: HashMap<Symbol, DepthSync>,
    fetching: HashSet<Symbol>,
}

impl DiffBooks {
    pub fn new(venue: &'static str, chain: Chain) -> Self {
        Self {
            venue,
            chain,
            books: HashMap::new(),
            fetching: HashSet::new(),
        }
    }

    pub fn on_diff(&mut self, diff: DepthDiff) -> Step {
        let symbol = diff.levels.symbol.clone();
        let (venue, chain) = (self.venue, self.chain);
        let book = self
            .books
            .entry(symbol.clone())
            .or_insert_with(|| DepthSync::new(venue, chain));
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
        if !book.refresh() || !self.fetching.insert(symbol.clone()) {
            return Step::default();
        }
        Step {
            updates: Vec::new(),
            fetch: Some((symbol.clone(), Duration::ZERO)),
        }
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
    fn refresh_fetches_without_going_stale() {
        let mut books = DiffBooks::new("test", Chain::FirstId);
        let symbol = Symbol::new("BNBBTC");
        assert_eq!(books.refresh(&symbol), Step::default(), "no book yet");
        books.on_diff(diff(1, 10, None));
        assert_eq!(books.refresh(&symbol), Step::default(), "fetching already");
        books.on_snapshot(symbol.clone(), Ok(snapshot(5)));
        let step = books.refresh(&symbol);
        assert_eq!(step.updates, vec![]);
        assert_eq!(step.fetch, Some((symbol.clone(), Duration::ZERO)));
        // Diffs wait for the new snapshot, which bridges them.
        assert_eq!(books.on_diff(diff(11, 20, None)), Step::default());
        let synced = books.on_snapshot(symbol, Ok(snapshot(15)));
        assert_eq!(ids(&synced.updates), [0, 20]);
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
}
