//! Order book depth without an API key.
//!
//! KuCoin's full level-2 snapshot (`/api/v3/market/orderbook/level2`) needs
//! an API key, so books are built from the public pieces: the
//! `/market/level2:{symbols}` change stream (every change of every level,
//! sequences contiguous per symbol) and the public top-100 snapshot
//! `GET /api/v1/market/orderbook/level2_100`, synced by sequence with
//! [`arrakis_exchange::diff_book`] (`sequenceStart`/`sequenceEnd` chain like
//! Binance spot's `U`/`u`, the snapshot's `sequence` is its last change).
//!
//! A top-100 snapshot only knows the levels between its 100th bid and 100th
//! ask: a level further out that has not changed since is missing from it,
//! so a change out there cannot be placed in a complete book. [`Books`]
//! keeps each book to that window: changes outside it are dropped, so every
//! level forwarded is right and none inside the window is missing. As the
//! price moves or levels are canceled the window holds fewer levels; when a
//! side bounded by the snapshot falls under [`REFRESH_BELOW`] levels a new
//! snapshot is fetched (without going stale) and replaces the book. A side
//! the snapshot had fewer than 100 levels of is complete and unbounded.
//!
//! The REST snapshot lags the stream: measured live, its `sequence` was
//! usually tens to hundreds (up to ~500) of changes behind the stream when
//! the request was sent (the answer is served from a cache 30-200 ms old).
//! So the book stays live during a refresh and the last [`HISTORY`] diffs
//! are kept: the snapshot is bridged from them and the diffs after it are
//! forwarded again. The first snapshot of a connection usually lags the
//! first diff buffered and is fetched again a second later (quietly: not a
//! gap).
//!
//! The level2 stream is real time, unlike the 50-level snapshot channel
//! (`/spotMarket/level2Depth50`, every 100 ms), which is why it is used.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use arrakis_exchange::diff_book::{Chain, DepthDiff, DiffBooks, Step};
use arrakis_types::{
    BookLevels, BookUpdate, ExchangeError, Price, PriceLevel, Quantity, Symbol, Timestamp,
};
use reqwest::Method;
use rust_decimal::Decimal;

use crate::convert;
use crate::model::{RestLevel2, WsChange, WsLevel2};
use crate::rest::RestClient;

pub(crate) const SNAPSHOT_PATH: &str = "/api/v1/market/orderbook/level2_100";

/// Levels per side in a [`SNAPSHOT_PATH`] answer.
pub(crate) const SNAPSHOT_DEPTH: usize = 100;

/// Fetch a new snapshot when a side bounded by the last one holds fewer
/// levels than this.
pub(crate) const REFRESH_BELOW: usize = 50;

/// At most one refresh per symbol this often (by message time), so a book
/// that keeps thinning does not hammer the REST API.
pub(crate) const MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(5);

/// Diffs kept per symbol for bridging a refresh snapshot that lags the
/// stream (a level2 message is usually one change).
pub(crate) const HISTORY: usize = 2_000;

/// The last change of each price, oldest price first. Price 0 marks a
/// sequence that changed no level, and is skipped.
fn changes(raw: Vec<WsChange>) -> Result<Vec<PriceLevel>, String> {
    let mut last: BTreeMap<Decimal, (u64, Decimal)> = BTreeMap::new();
    for (price, size, sequence) in raw {
        if price.is_zero() {
            continue;
        }
        let sequence: u64 = sequence
            .parse()
            .map_err(|e| format!("bad level2 sequence {sequence:?}: {e}"))?;
        match last.get(&price) {
            Some((seen, _)) if *seen > sequence => {}
            _ => {
                last.insert(price, (sequence, size));
            }
        }
    }
    Ok(last
        .into_iter()
        .map(|(price, (_, size))| PriceLevel {
            price: Price::new(price),
            quantity: Quantity::new(size),
        })
        .collect())
}

/// A level2 message as a diff. Changes already in a snapshot the diff
/// bridges are applied again: each sets a level's absolute size and the
/// diff holds every later change of the level, so the result is the same.
pub(crate) fn diff(d: WsLevel2) -> Result<DepthDiff, String> {
    Ok(DepthDiff {
        first: d.sequence_start,
        last: d.sequence_end,
        prev: None,
        levels: BookLevels {
            symbol: convert::symbol(&d.symbol),
            bids: changes(d.changes.bids)?,
            asks: changes(d.changes.asks)?,
            update_id: d.sequence_end,
            event_time: Timestamp::from_millis(d.time),
        },
    })
}

fn levels(raw: Vec<(Decimal, Decimal)>) -> Vec<PriceLevel> {
    raw.into_iter()
        .map(|(price, quantity)| PriceLevel {
            price: Price::new(price),
            quantity: Quantity::new(quantity),
        })
        .collect()
}

pub(crate) fn snapshot(symbol: Symbol, d: RestLevel2) -> Result<BookLevels, ExchangeError> {
    let update_id = d.sequence.parse().map_err(|e| {
        ExchangeError::Other(format!("bad KuCoin level2 sequence {:?}: {e}", d.sequence))
    })?;
    Ok(BookLevels {
        symbol,
        bids: levels(d.bids),
        asks: levels(d.asks),
        update_id,
        event_time: Timestamp::from_millis(d.time),
    })
}

/// A snapshot of `symbol` (KuCoin name `local`), after waiting `delay`.
pub(crate) async fn fetch(
    rest: &RestClient,
    symbol: Symbol,
    local: String,
    delay: Duration,
) -> (Symbol, Result<BookLevels, ExchangeError>) {
    tokio::time::sleep(delay).await;
    let result = rest
        .public::<RestLevel2>(Method::GET, SNAPSHOT_PATH, &[("symbol", local)])
        .await
        .and_then(|d| snapshot(symbol.clone(), d));
    if let Ok(s) = &result {
        tracing::debug!(%symbol, sequence = s.update_id, "kucoin depth snapshot fetched");
    }
    (symbol, result)
}

/// The prices one side of a book holds within the last snapshot's window.
#[derive(Debug, Default)]
struct Side {
    /// The snapshot's farthest level when it was cut at
    /// [`SNAPSHOT_DEPTH`]; `None` when the snapshot had the whole side.
    bound: Option<Price>,
    prices: BTreeSet<Price>,
}

impl Side {
    fn reset(&mut self, levels: &[PriceLevel], bound: impl Fn(&[PriceLevel]) -> Option<Price>) {
        self.prices = levels
            .iter()
            .filter(|l| !l.quantity.is_zero())
            .map(|l| l.price)
            .collect();
        self.bound = if levels.len() >= SNAPSHOT_DEPTH {
            bound(levels)
        } else {
            None
        };
    }

    /// Keeps the changes within the window (`inside`), tracking which
    /// prices are held.
    fn apply(
        &mut self,
        changes: Vec<PriceLevel>,
        inside: impl Fn(Price) -> bool,
    ) -> Vec<PriceLevel> {
        changes
            .into_iter()
            .filter(|l| inside(l.price))
            .inspect(|l| {
                if l.quantity.is_zero() {
                    self.prices.remove(&l.price);
                } else {
                    self.prices.insert(l.price);
                }
            })
            .collect()
    }

    fn thin(&self) -> bool {
        self.bound.is_some() && self.prices.len() < REFRESH_BELOW
    }
}

#[derive(Debug, Default)]
struct Window {
    bids: Side,
    asks: Side,
    /// When the last snapshot was asked for, by message time.
    refreshed: Option<Timestamp>,
}

impl Window {
    fn snapshot(&mut self, levels: &BookLevels) {
        let min = |ls: &[PriceLevel]| ls.iter().map(|l| l.price).min();
        let max = |ls: &[PriceLevel]| ls.iter().map(|l| l.price).max();
        self.bids.reset(&levels.bids, min);
        self.asks.reset(&levels.asks, max);
    }

    /// The delta cut to the window; `None` if nothing in it changed.
    fn delta(&mut self, mut levels: BookLevels) -> Option<BookLevels> {
        let floor = self.bids.bound;
        let ceiling = self.asks.bound;
        levels.bids = self.bids.apply(std::mem::take(&mut levels.bids), |p| {
            floor.is_none_or(|f| p >= f)
        });
        levels.asks = self.asks.apply(std::mem::take(&mut levels.asks), |p| {
            ceiling.is_none_or(|c| p <= c)
        });
        (!levels.bids.is_empty() || !levels.asks.is_empty()).then_some(levels)
    }

    /// Whether to fetch a new snapshot at `now`.
    fn wants_refresh(&mut self, now: Timestamp) -> bool {
        if !(self.bids.thin() || self.asks.thin()) {
            return false;
        }
        if self
            .refreshed
            .is_some_and(|at| now.saturating_since(at) < MIN_REFRESH_INTERVAL)
        {
            return false;
        }
        self.refreshed = Some(now);
        true
    }
}

/// One connection's order books: [`DiffBooks`] for the sync, each book cut
/// to its snapshot's window. Start a new one on every connection.
#[derive(Debug)]
pub(crate) struct Books {
    sync: DiffBooks,
    windows: HashMap<Symbol, Window>,
}

impl Default for Books {
    fn default() -> Self {
        Self {
            sync: DiffBooks::with_history("kucoin", Chain::FirstId, HISTORY),
            windows: HashMap::new(),
        }
    }
}

impl Books {
    pub fn on_diff(&mut self, diff: DepthDiff) -> Step {
        let symbol = diff.levels.symbol.clone();
        let now = diff.levels.event_time;
        let step = self.sync.on_diff(diff);
        self.cut(step, Some((symbol, now)))
    }

    pub fn on_snapshot(
        &mut self,
        symbol: Symbol,
        result: Result<BookLevels, ExchangeError>,
    ) -> Step {
        let step = self.sync.on_snapshot(symbol, result);
        self.cut(step, None)
    }

    /// Cuts deltas to their window, and asks for a new snapshot if a
    /// window of `check` grew thin.
    fn cut(&mut self, step: Step, check: Option<(Symbol, Timestamp)>) -> Step {
        let mut updates = Vec::with_capacity(step.updates.len());
        for update in step.updates {
            let window = self.windows.entry(update.symbol().clone()).or_default();
            match update {
                BookUpdate::Snapshot(levels) => {
                    window.snapshot(&levels);
                    updates.push(BookUpdate::Snapshot(levels));
                }
                BookUpdate::Delta(levels) => {
                    if let Some(levels) = window.delta(levels) {
                        updates.push(BookUpdate::Delta(levels));
                    }
                }
                stale @ BookUpdate::Stale { .. } => updates.push(stale),
            }
        }
        let mut fetch = step.fetch;
        if fetch.is_none()
            && let Some((symbol, now)) = check
            && self
                .windows
                .get_mut(&symbol)
                .is_some_and(|w| w.wants_refresh(now))
        {
            tracing::debug!(%symbol, "kucoin order book window thin; refreshing the snapshot");
            fetch = self.sync.refresh(&symbol).fetch;
        }
        Step { updates, fetch }
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    fn level2(start: u64, end: u64, bids: &[(&str, &str)], asks: &[(&str, &str)]) -> WsLevel2 {
        let mut seq = start;
        let mut changes = |side: &[(&str, &str)]| {
            side.iter()
                .map(|(p, s)| {
                    let c = (p.parse().unwrap(), s.parse().unwrap(), seq.to_string());
                    seq += 1;
                    c
                })
                .collect()
        };
        let bids = changes(bids);
        let asks = changes(asks);
        WsLevel2 {
            symbol: "BTC-USDT".into(),
            sequence_start: start,
            sequence_end: end,
            changes: crate::model::WsChanges { asks, bids },
            time: 1_700_000_000_000 + end as i64,
        }
    }

    fn book(
        sequence: u64,
        bids: Vec<(Decimal, Decimal)>,
        asks: Vec<(Decimal, Decimal)>,
    ) -> BookLevels {
        snapshot(
            Symbol::new("BTCUSDT"),
            RestLevel2 {
                time: 1_700_000_000_000,
                sequence: sequence.to_string(),
                bids,
                asks,
            },
        )
        .unwrap()
    }

    fn prices(levels: &[PriceLevel]) -> Vec<(Decimal, Decimal)> {
        levels
            .iter()
            .map(|l| (l.price.get(), l.quantity.get()))
            .collect()
    }

    #[test]
    fn parses_the_stream_and_the_snapshot() {
        let text = r#"{"changes":{"asks":[["49136.1","0","43098565650"]],"bids":[["49085.1","0.03","43098565648"],["0","0","43098565649"],["49085.1","0.04","43098565651"]]},"sequenceEnd":43098565651,"sequenceStart":43098565648,"symbol":"BTC-USDT","time":1798124435687}"#;
        let d = diff(serde_json::from_str(text).unwrap()).unwrap();
        assert_eq!((d.first, d.last, d.prev), (43098565648, 43098565651, None));
        assert_eq!(d.levels.symbol, Symbol::new("BTCUSDT"));
        assert_eq!(d.levels.update_id, 43098565651);
        assert_eq!(d.levels.event_time.as_millis(), 1798124435687);
        // Price 0 skipped; the later change of a price wins.
        assert_eq!(prices(&d.levels.bids), [(dec!(49085.1), dec!(0.04))]);
        assert_eq!(prices(&d.levels.asks), [(dec!(49136.1), dec!(0))]);

        let text = r#"{"time":1798124416997,"sequence":"43098556419","bids":[["49111.8","0.1967831"],["49111.7","0.03113033"]],"asks":[["49112","0.5"]]}"#;
        let s = snapshot(Symbol::new("BTCUSDT"), serde_json::from_str(text).unwrap()).unwrap();
        assert_eq!(s.update_id, 43098556419);
        assert_eq!(s.event_time.as_millis(), 1798124416997);
        assert_eq!(
            prices(&s.bids),
            [
                (dec!(49111.8), dec!(0.1967831)),
                (dec!(49111.7), dec!(0.03113033))
            ]
        );
        assert_eq!(prices(&s.asks), [(dec!(49112), dec!(0.5))]);
    }

    #[test]
    fn snapshot_deltas_removal_and_gap() {
        let mut books = Books::default();
        let btc = Symbol::new("BTCUSDT");
        let step = books.on_diff(diff(level2(10, 11, &[("100", "1")], &[("102", "2")])).unwrap());
        assert_eq!(step.fetch, Some((btc.clone(), Duration::ZERO)));
        assert!(step.updates.is_empty());
        // The snapshot has 10; the buffered diff spans it (11 is new).
        let snap = book(
            10,
            vec![(dec!(100), dec!(1)), (dec!(99), dec!(1))],
            vec![(dec!(101), dec!(1))],
        );
        let step = books.on_snapshot(btc.clone(), Ok(snap));
        let [BookUpdate::Snapshot(s), BookUpdate::Delta(d)] = step.updates.as_slice() else {
            panic!("{:?}", step.updates)
        };
        assert_eq!(s.update_id, 10);
        assert_eq!(d.update_id, 11);
        assert_eq!(prices(&d.bids), [(dec!(100), dec!(1))]);

        // A removal.
        let step = books.on_diff(diff(level2(12, 12, &[("99", "0")], &[])).unwrap());
        let [BookUpdate::Delta(d)] = step.updates.as_slice() else {
            panic!("{:?}", step.updates)
        };
        assert_eq!(prices(&d.bids), [(dec!(99), dec!(0))]);
        // Already applied.
        assert_eq!(
            books.on_diff(diff(level2(12, 12, &[("99", "0")], &[])).unwrap()),
            Step::default()
        );

        // 13 is missing: stale, then a new snapshot.
        let step = books.on_diff(diff(level2(14, 14, &[("98", "1")], &[])).unwrap());
        assert_eq!(
            step.updates,
            vec![BookUpdate::Stale {
                symbol: btc.clone()
            }]
        );
        assert_eq!(step.fetch, Some((btc.clone(), Duration::ZERO)));
        let step = books.on_snapshot(btc.clone(), Ok(book(14, vec![(dec!(98), dec!(1))], vec![])));
        assert!(matches!(step.updates.as_slice(), [BookUpdate::Snapshot(s)] if s.update_id == 14));
        let step = books.on_diff(diff(level2(15, 15, &[], &[("103", "1")])).unwrap());
        assert!(matches!(step.updates.as_slice(), [BookUpdate::Delta(d)] if d.update_id == 15));
    }

    /// A full snapshot: 100 bids 1..=100 under 100.5, 100 asks 101..=200.
    fn full(sequence: u64) -> BookLevels {
        let bids = (0..100)
            .map(|i| (Decimal::from(100 - i), dec!(1)))
            .collect();
        let asks = (0..100)
            .map(|i| (Decimal::from(101 + i), dec!(1)))
            .collect();
        book(sequence, bids, asks)
    }

    #[test]
    fn changes_outside_a_cut_snapshot_are_dropped() {
        let mut books = Books::default();
        let btc = Symbol::new("BTCUSDT");
        books.on_diff(diff(level2(1, 1, &[], &[])).unwrap());
        books.on_snapshot(btc.clone(), Ok(full(1)));
        // Bid 0.5 is below the 100th bid (1); ask 250 above the 100th ask.
        let step = books.on_diff(
            diff(level2(
                2,
                5,
                &[("0.5", "1"), ("1", "2")],
                &[("250", "1"), ("200", "0")],
            ))
            .unwrap(),
        );
        let [BookUpdate::Delta(d)] = step.updates.as_slice() else {
            panic!("{:?}", step.updates)
        };
        assert_eq!(prices(&d.bids), [(dec!(1), dec!(2))]);
        assert_eq!(prices(&d.asks), [(dec!(200), dec!(0))]);
        // Nothing inside: no delta at all.
        assert!(
            books
                .on_diff(diff(level2(6, 6, &[("0.1", "1")], &[])).unwrap())
                .updates
                .is_empty()
        );

        // A snapshot short of 100 levels has the whole side.
        let mut books = Books::default();
        books.on_diff(diff(level2(1, 1, &[], &[])).unwrap());
        books.on_snapshot(
            btc,
            Ok(book(
                1,
                vec![(dec!(100), dec!(1))],
                vec![(dec!(101), dec!(1))],
            )),
        );
        let step = books.on_diff(diff(level2(2, 3, &[("0.5", "1")], &[("250", "1")])).unwrap());
        let [BookUpdate::Delta(d)] = step.updates.as_slice() else {
            panic!("{:?}", step.updates)
        };
        assert_eq!((d.bids.len(), d.asks.len()), (1, 1));
    }

    #[test]
    fn a_thin_window_refreshes_without_going_stale() {
        let mut books = Books::default();
        let btc = Symbol::new("BTCUSDT");
        books.on_diff(diff(level2(1, 1, &[], &[])).unwrap());
        books.on_snapshot(btc.clone(), Ok(full(1)));
        // Remove 50 bids (100 down to 51): 50 left, not yet thin.
        let removed: Vec<(String, &str)> = (51..=100).map(|p| (p.to_string(), "0")).collect();
        let removed: Vec<(&str, &str)> = removed.iter().map(|(p, s)| (p.as_str(), *s)).collect();
        let step = books.on_diff(diff(level2(2, 51, &removed[..50], &[])).unwrap());
        assert_eq!(step.fetch, None);
        // One more: 49 left, a refresh, no stale.
        let step = books.on_diff(diff(level2(52, 52, &[("50", "0")], &[])).unwrap());
        assert!(matches!(step.updates.as_slice(), [BookUpdate::Delta(_)]));
        assert_eq!(step.fetch, Some((btc.clone(), Duration::ZERO)));
        // The book stays live while the snapshot is on the way.
        let step = books.on_diff(diff(level2(53, 53, &[("49", "0")], &[])).unwrap());
        assert!(matches!(step.updates.as_slice(), [BookUpdate::Delta(d)] if d.update_id == 53));
        assert_eq!(step.fetch, None);
        // The snapshot lags the stream (52 < 53): bridged, 53 forwarded
        // again on top of it.
        let step = books.on_snapshot(btc.clone(), Ok(full(52)));
        assert_eq!(step.fetch, None);
        let [BookUpdate::Snapshot(_), BookUpdate::Delta(d)] = step.updates.as_slice() else {
            panic!("{:?}", step.updates)
        };
        assert_eq!(d.update_id, 53);
        assert_eq!(prices(&d.bids), [(dec!(49), dec!(0))]);
        // Thin again right away: no refresh within MIN_REFRESH_INTERVAL.
        let removed: Vec<(String, &str)> = (1..=60).map(|p| (p.to_string(), "0")).collect();
        let removed: Vec<(&str, &str)> = removed.iter().map(|(p, s)| (p.as_str(), *s)).collect();
        let step = books.on_diff(diff(level2(54, 113, &removed, &[])).unwrap());
        assert_eq!(step.fetch, None);
    }
}
