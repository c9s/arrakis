use std::cmp::Reverse;
use std::collections::BTreeMap;

use arrakis_types::{BookLevels, BookUpdate, Price, PriceLevel, Quantity, Symbol, Timestamp};
use rust_decimal::Decimal;

/// One symbol's order book, built from [`BookUpdate`]s.
///
/// Usable only while [`OrderBook::is_synced`]: from the first snapshot until
/// the adapter reports the book stale (or the stream drops), and again after
/// the next snapshot. Deltas before a snapshot are ignored.
#[derive(Debug, Clone)]
pub struct OrderBook {
    symbol: Symbol,
    /// Best (highest) first.
    bids: BTreeMap<Reverse<Price>, Quantity>,
    /// Best (lowest) first.
    asks: BTreeMap<Price, Quantity>,
    update_id: u64,
    updated_at: Timestamp,
    synced: bool,
}

/// What [`OrderBook::apply`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookApplied {
    /// The book changed and is in sync.
    Updated,
    /// The book is out of sync now.
    Stale,
    /// Nothing changed: a delta before any snapshot, or an update the book
    /// already includes.
    Ignored,
}

impl OrderBook {
    pub fn new(symbol: Symbol) -> Self {
        Self {
            symbol,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            update_id: 0,
            updated_at: Timestamp::from_millis(0),
            synced: false,
        }
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn is_synced(&self) -> bool {
        self.synced
    }

    /// The exchange's id of the last change applied; 0 if it has none.
    pub fn update_id(&self) -> u64 {
        self.update_id
    }

    /// Exchange time of the last change applied.
    pub fn updated_at(&self) -> Timestamp {
        self.updated_at
    }

    pub fn apply(&mut self, update: &BookUpdate) -> BookApplied {
        match update {
            BookUpdate::Snapshot(levels) => {
                self.bids.clear();
                self.asks.clear();
                self.merge(levels);
                self.synced = true;
                BookApplied::Updated
            }
            BookUpdate::Delta(levels) => {
                let seen = levels.update_id != 0 && levels.update_id <= self.update_id;
                if !self.synced || seen {
                    return BookApplied::Ignored;
                }
                self.merge(levels);
                BookApplied::Updated
            }
            BookUpdate::Stale { .. } => self.invalidate(),
        }
    }

    /// Marks the book out of sync, for instance when its stream drops.
    pub fn invalidate(&mut self) -> BookApplied {
        if !self.synced {
            return BookApplied::Ignored;
        }
        self.synced = false;
        self.bids.clear();
        self.asks.clear();
        BookApplied::Stale
    }

    fn merge(&mut self, levels: &BookLevels) {
        for l in &levels.bids {
            if l.quantity.is_zero() {
                self.bids.remove(&Reverse(l.price));
            } else {
                self.bids.insert(Reverse(l.price), l.quantity);
            }
        }
        for l in &levels.asks {
            if l.quantity.is_zero() {
                self.asks.remove(&l.price);
            } else {
                self.asks.insert(l.price, l.quantity);
            }
        }
        self.update_id = levels.update_id;
        self.updated_at = levels.event_time;
    }

    /// Bids, best (highest price) first.
    pub fn bids(&self) -> impl Iterator<Item = PriceLevel> + '_ {
        self.bids
            .iter()
            .map(|(&Reverse(price), &quantity)| PriceLevel { price, quantity })
    }

    /// Asks, best (lowest price) first.
    pub fn asks(&self) -> impl Iterator<Item = PriceLevel> + '_ {
        self.asks
            .iter()
            .map(|(&price, &quantity)| PriceLevel { price, quantity })
    }

    pub fn best_bid(&self) -> Option<PriceLevel> {
        self.bids().next()
    }

    pub fn best_ask(&self) -> Option<PriceLevel> {
        self.asks().next()
    }

    /// Halfway between the best bid and ask.
    pub fn mid_price(&self) -> Option<Price> {
        Some((self.best_bid()?.price + self.best_ask()?.price) / Decimal::TWO)
    }

    /// Best ask minus best bid.
    pub fn spread(&self) -> Option<Price> {
        Some(self.best_ask()?.price - self.best_bid()?.price)
    }

    /// Number of price levels on each side: (bids, asks).
    pub fn depth(&self) -> (usize, usize) {
        (self.bids.len(), self.asks.len())
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    fn level(price: Decimal, quantity: Decimal) -> PriceLevel {
        PriceLevel {
            price: Price::new(price),
            quantity: Quantity::new(quantity),
        }
    }

    fn levels(id: u64, bids: Vec<PriceLevel>, asks: Vec<PriceLevel>) -> BookLevels {
        BookLevels {
            symbol: Symbol::new("BTCUSDT"),
            bids,
            asks,
            update_id: id,
            event_time: Timestamp::from_millis(i64::try_from(id).unwrap()),
        }
    }

    fn snapshot() -> BookUpdate {
        BookUpdate::Snapshot(levels(
            10,
            vec![level(dec!(99), dec!(1)), level(dec!(100), dec!(2))],
            vec![level(dec!(102), dec!(3)), level(dec!(101), dec!(4))],
        ))
    }

    #[test]
    fn snapshot_then_deltas() {
        let mut b = OrderBook::new(Symbol::new("BTCUSDT"));
        let delta = BookUpdate::Delta(levels(11, vec![level(dec!(100.5), dec!(1))], vec![]));
        assert_eq!(b.apply(&delta), BookApplied::Ignored, "no snapshot yet");
        assert!(!b.is_synced());

        assert_eq!(b.apply(&snapshot()), BookApplied::Updated);
        assert_eq!(b.best_bid(), Some(level(dec!(100), dec!(2))));
        assert_eq!(b.best_ask(), Some(level(dec!(101), dec!(4))));
        assert_eq!(b.mid_price(), Some(Price::new(dec!(100.5))));
        assert_eq!(b.spread(), Some(Price::new(dec!(1))));

        // A new best bid, the best ask removed, a level changed.
        let delta = BookUpdate::Delta(levels(
            11,
            vec![level(dec!(100.5), dec!(1)), level(dec!(99), dec!(5))],
            vec![level(dec!(101), dec!(0))],
        ));
        assert_eq!(b.apply(&delta), BookApplied::Updated);
        let bids: Vec<_> = b.bids().collect();
        assert_eq!(
            bids,
            [
                level(dec!(100.5), dec!(1)),
                level(dec!(100), dec!(2)),
                level(dec!(99), dec!(5))
            ]
        );
        assert_eq!(b.asks().collect::<Vec<_>>(), [level(dec!(102), dec!(3))]);
        assert_eq!((b.update_id(), b.depth()), (11, (3, 1)));

        // Replays of what the book already has change nothing.
        assert_eq!(b.apply(&delta), BookApplied::Ignored);
    }

    #[test]
    fn stale_until_the_next_snapshot() {
        let mut b = OrderBook::new(Symbol::new("BTCUSDT"));
        b.apply(&snapshot());
        let stale = BookUpdate::Stale {
            symbol: Symbol::new("BTCUSDT"),
        };
        assert_eq!(b.apply(&stale), BookApplied::Stale);
        assert_eq!(b.apply(&stale), BookApplied::Ignored);
        assert!(!b.is_synced());
        assert_eq!(b.best_bid(), None);
        let delta = BookUpdate::Delta(levels(20, vec![level(dec!(1), dec!(1))], vec![]));
        assert_eq!(b.apply(&delta), BookApplied::Ignored);
        assert_eq!(b.apply(&snapshot()), BookApplied::Updated);
        assert!(b.is_synced());
    }

    #[test]
    fn ids_of_zero_are_never_deduplicated() {
        let mut b = OrderBook::new(Symbol::new("BTCUSDT"));
        b.apply(&BookUpdate::Snapshot(levels(0, vec![], vec![])));
        let delta = BookUpdate::Delta(levels(0, vec![level(dec!(1), dec!(1))], vec![]));
        assert_eq!(b.apply(&delta), BookApplied::Updated);
        assert_eq!(b.apply(&delta), BookApplied::Updated);
    }
}
