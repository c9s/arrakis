//! Order books from the `level2_batch` channel: a snapshot of the whole
//! book (every price level, ~40k for BTC-USD), then `l2update` batches of
//! changed levels every 50 ms. No sequence numbers: the feed is ordered on
//! one connection, and Coinbase closes a connection it cannot keep up with,
//! so the book is valid from its snapshot until the connection ends.
//!
//! The whole book is kept here, since a change deep in the book can come
//! into view later, but only the best [`DEPTH`] levels of each side are
//! sent on (like Kraken's 1000): a level that leaves that window is sent
//! removed, one that enters it is sent with its quantity.

use std::collections::BTreeMap;
use std::ops::Bound;

use arrakis_types::{BookLevels, Price, PriceLevel, Quantity, Symbol, Timestamp};
use rust_decimal::Decimal;

/// Levels per side sent on.
pub(crate) const DEPTH: usize = 1000;

/// One side of the whole book, keyed so that better comes first: bids by
/// negated price, asks by price.
#[derive(Debug, Default)]
struct Side {
    bid: bool,
    levels: BTreeMap<Decimal, Decimal>,
}

impl Side {
    fn new(bid: bool) -> Self {
        Self {
            bid,
            levels: BTreeMap::new(),
        }
    }

    fn key(&self, price: Decimal) -> Decimal {
        if self.bid { -price } else { price }
    }

    fn level(&self, key: Decimal, quantity: Decimal) -> PriceLevel {
        PriceLevel {
            price: Price::new(self.key(key)),
            quantity: Quantity::new(quantity),
        }
    }

    /// The worst key sent on, `None` while every level is.
    fn edge(&self, depth: usize) -> Option<Decimal> {
        if self.levels.len() <= depth {
            None
        } else {
            self.levels.keys().nth(depth - 1).copied()
        }
    }

    fn top(&self, depth: usize) -> Vec<PriceLevel> {
        self.levels
            .iter()
            .take(depth)
            .map(|(&k, &q)| self.level(k, q))
            .collect()
    }

    /// Applies `changes` (price, quantity; zero removes) and returns what
    /// changed within the window, best first.
    fn apply(&mut self, changes: &[(Decimal, Decimal)], depth: usize) -> Vec<PriceLevel> {
        let within = |key: Decimal, edge: Option<Decimal>| edge.is_none_or(|e| key <= e);
        let old = self.edge(depth);
        let keys: Vec<Decimal> = changes.iter().map(|&(p, _)| self.key(p)).collect();
        for (&key, &(_, quantity)) in keys.iter().zip(changes) {
            if quantity.is_zero() {
                self.levels.remove(&key);
            } else {
                self.levels.insert(key, quantity);
            }
        }
        let new = self.edge(depth);
        let mut out = BTreeMap::new();
        for key in keys {
            match self.levels.get(&key) {
                Some(&q) if within(key, new) => {
                    out.insert(key, q);
                }
                // Sent before (or never: removing it again is harmless).
                _ if within(key, old) => {
                    out.insert(key, Decimal::ZERO);
                }
                _ => {}
            }
        }
        let bound = |edge: Option<Decimal>| edge.map_or(Bound::Unbounded, Bound::Included);
        match (old, new) {
            // The window reaches further: levels come into view.
            (Some(o), n) if n.is_none_or(|n| n > o) => {
                for (&k, &q) in self.levels.range((Bound::Excluded(o), bound(n))) {
                    out.entry(k).or_insert(q);
                }
            }
            // It reaches less far: levels drop out of view.
            (o, Some(n)) if o.is_none_or(|o| o > n) => {
                for &k in self
                    .levels
                    .range((Bound::Excluded(n), bound(o)))
                    .map(|(k, _)| k)
                {
                    out.insert(k, Decimal::ZERO);
                }
            }
            _ => {}
        }
        out.into_iter().map(|(k, q)| self.level(k, q)).collect()
    }
}

/// One product's whole book.
#[derive(Debug)]
pub(crate) struct Book {
    symbol: Symbol,
    depth: usize,
    bids: Side,
    asks: Side,
}

impl Book {
    pub(crate) fn new(symbol: Symbol, depth: usize) -> Self {
        assert!(depth > 0);
        Self {
            symbol,
            depth,
            bids: Side::new(true),
            asks: Side::new(false),
        }
    }

    /// Replaces the book; returns its window.
    pub(crate) fn snapshot(
        &mut self,
        bids: &[(Decimal, Decimal)],
        asks: &[(Decimal, Decimal)],
        at: Timestamp,
    ) -> BookLevels {
        for (side, levels) in [(&mut self.bids, bids), (&mut self.asks, asks)] {
            side.levels.clear();
            for &(price, quantity) in levels {
                if !quantity.is_zero() {
                    side.levels.insert(side.key(price), quantity);
                }
            }
        }
        BookLevels {
            symbol: self.symbol.clone(),
            bids: self.bids.top(self.depth),
            asks: self.asks.top(self.depth),
            update_id: 0,
            event_time: at,
        }
    }

    /// Applies one batch; `None` when nothing in the window changed.
    pub(crate) fn update(
        &mut self,
        bids: &[(Decimal, Decimal)],
        asks: &[(Decimal, Decimal)],
        at: Timestamp,
    ) -> Option<BookLevels> {
        let bids = self.bids.apply(bids, self.depth);
        let asks = self.asks.apply(asks, self.depth);
        (!bids.is_empty() || !asks.is_empty()).then(|| BookLevels {
            symbol: self.symbol.clone(),
            bids,
            asks,
            update_id: 0,
            event_time: at,
        })
    }

    #[cfg(test)]
    fn window(&self) -> (Vec<PriceLevel>, Vec<PriceLevel>) {
        (self.bids.top(self.depth), self.asks.top(self.depth))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    type Levels = Vec<(Decimal, Decimal)>;

    fn d(n: i64) -> Decimal {
        Decimal::from(n)
    }

    /// A book of `depth` built only from what was sent on.
    #[derive(Default)]
    struct Mirror {
        bids: BTreeMap<Decimal, Decimal>,
        asks: BTreeMap<Decimal, Decimal>,
    }

    impl Mirror {
        fn apply(&mut self, levels: &BookLevels, snapshot: bool) {
            if snapshot {
                self.bids.clear();
                self.asks.clear();
            }
            for (side, levels) in [
                (&mut self.bids, &levels.bids),
                (&mut self.asks, &levels.asks),
            ] {
                for l in levels {
                    if l.quantity.get().is_zero() {
                        side.remove(&l.price.get());
                    } else {
                        side.insert(l.price.get(), l.quantity.get());
                    }
                }
            }
        }

        fn levels(&self) -> (Levels, Levels) {
            (
                self.bids.iter().rev().map(|(&p, &q)| (p, q)).collect(),
                self.asks.iter().map(|(&p, &q)| (p, q)).collect(),
            )
        }
    }

    fn pairs(levels: &[PriceLevel]) -> Vec<(Decimal, Decimal)> {
        levels
            .iter()
            .map(|l| (l.price.get(), l.quantity.get()))
            .collect()
    }

    #[test]
    fn only_the_window_is_sent() {
        let mut book = Book::new(Symbol::new("BTCUSD"), 2);
        let snap = book.snapshot(
            &[(d(99), d(1)), (d(98), d(2)), (d(97), d(3))],
            &[(d(101), d(1))],
            Timestamp::from_millis(1),
        );
        assert_eq!(pairs(&snap.bids), [(d(99), d(1)), (d(98), d(2))]);

        // Deeper than the window: nothing to send.
        assert_eq!(
            book.update(&[(d(96), d(4))], &[], Timestamp::from_millis(2)),
            None
        );
        // A better bid pushes 98 out.
        let u = book
            .update(&[(dec!(99.5), d(5))], &[], Timestamp::from_millis(3))
            .unwrap();
        assert_eq!(pairs(&u.bids), [(dec!(99.5), d(5)), (d(98), d(0))]);
        // Removing the best pulls 98 back in.
        let u = book
            .update(&[(d(99), d(0))], &[], Timestamp::from_millis(4))
            .unwrap();
        assert_eq!(pairs(&u.bids), [(d(99), d(0)), (d(98), d(2))]);
        // A thin side sends every level.
        let u = book
            .update(
                &[],
                &[(d(102), d(1)), (d(101), d(0))],
                Timestamp::from_millis(5),
            )
            .unwrap();
        assert_eq!(pairs(&u.asks), [(d(101), d(0)), (d(102), d(1))]);
    }

    /// Random batches: the book built from what was sent always equals the
    /// window of the whole book.
    #[test]
    fn what_is_sent_rebuilds_the_window() {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut rand = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let mut book = Book::new(Symbol::new("BTCUSD"), 5);
        let mut mirror = Mirror::default();
        let bids: Vec<_> = (90..100).map(|p| (d(p), d(1))).collect();
        let asks: Vec<_> = (101..103).map(|p| (d(p), d(1))).collect();
        mirror.apply(
            &book.snapshot(&bids, &asks, Timestamp::from_millis(0)),
            true,
        );
        for i in 0..5000 {
            let mut batch = || {
                (0..rand(6))
                    .map(|_| {
                        (
                            d(rand(20) as i64),
                            if rand(3) == 0 {
                                d(0)
                            } else {
                                d(rand(9) as i64 + 1)
                            },
                        )
                    })
                    .collect::<Vec<_>>()
            };
            let bids: Vec<_> = batch().into_iter().map(|(p, q)| (p + d(80), q)).collect();
            let asks: Vec<_> = batch().into_iter().map(|(p, q)| (p + d(101), q)).collect();
            if let Some(u) = book.update(&bids, &asks, Timestamp::from_millis(i)) {
                mirror.apply(&u, false);
            }
            let (b, a) = book.window();
            assert_eq!(mirror.levels(), (pairs(&b), pairs(&a)), "after batch {i}");
        }
    }
}
