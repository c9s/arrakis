//! WhiteBIT's `depth` channel, kept locally.
//!
//! WhiteBIT sends a snapshot of the subscribed depth, then deltas with
//! absolute amounts (zero removes a level), and asks the client to truncate
//! the book to the subscribed depth after each delta (it does not delete
//! levels pushed out). [`LocalBook`] does that and reports what changed,
//! truncated levels included (as zero amounts), so the levels arrakis keeps
//! match WhiteBIT's. There is no checksum: continuity is checked by update
//! id (`stream.rs`).

use std::cmp::Reverse;
use std::collections::BTreeMap;

use rust_decimal::Decimal;

#[derive(Debug, Clone)]
pub(crate) struct LocalBook {
    depth: usize,
    bids: BTreeMap<Reverse<Decimal>, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

/// Levels changed by an update: `(price, amount)`, zero for removed.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Changes {
    pub bids: Vec<(Decimal, Decimal)>,
    pub asks: Vec<(Decimal, Decimal)>,
}

impl Changes {
    pub(crate) fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }
}

impl LocalBook {
    pub(crate) fn new(depth: usize) -> Self {
        Self {
            depth,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    pub(crate) fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
    }

    /// Replaces the book.
    pub(crate) fn snapshot(&mut self, bids: &[(Decimal, Decimal)], asks: &[(Decimal, Decimal)]) {
        self.clear();
        self.update(bids, asks);
    }

    /// Applies levels in order, then truncates to the depth.
    pub(crate) fn update(
        &mut self,
        bids: &[(Decimal, Decimal)],
        asks: &[(Decimal, Decimal)],
    ) -> Changes {
        let mut changes = Changes::default();
        for &(price, amount) in bids {
            if amount.is_zero() {
                self.bids.remove(&Reverse(price));
            } else {
                self.bids.insert(Reverse(price), amount);
            }
            set(&mut changes.bids, price, amount);
        }
        for &(price, amount) in asks {
            if amount.is_zero() {
                self.asks.remove(&price);
            } else {
                self.asks.insert(price, amount);
            }
            set(&mut changes.asks, price, amount);
        }
        while self.bids.len() > self.depth {
            if let Some((Reverse(price), _)) = self.bids.pop_last() {
                set(&mut changes.bids, price, Decimal::ZERO);
            }
        }
        while self.asks.len() > self.depth {
            if let Some((price, _)) = self.asks.pop_last() {
                set(&mut changes.asks, price, Decimal::ZERO);
            }
        }
        changes
    }

    /// Best first.
    pub(crate) fn bids(&self) -> impl Iterator<Item = (Decimal, Decimal)> + '_ {
        self.bids.iter().map(|(Reverse(p), q)| (*p, *q))
    }

    /// Best first.
    pub(crate) fn asks(&self) -> impl Iterator<Item = (Decimal, Decimal)> + '_ {
        self.asks.iter().map(|(p, q)| (*p, *q))
    }
}

/// Keeps the last change of a price.
fn set(changes: &mut Vec<(Decimal, Decimal)>, price: Decimal, amount: Decimal) {
    match changes.iter_mut().find(|(p, _)| *p == price) {
        Some(c) => c.1 = amount,
        None => changes.push((price, amount)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn book() -> LocalBook {
        let mut b = LocalBook::new(3);
        b.snapshot(
            &[
                (dec!(99), dec!(1)),
                (dec!(98), dec!(2)),
                (dec!(97), dec!(3)),
            ],
            &[
                (dec!(101), dec!(1)),
                (dec!(102), dec!(2)),
                (dec!(103), dec!(3)),
            ],
        );
        b
    }

    #[test]
    fn deltas_set_and_remove_levels() {
        let mut b = book();
        let changes = b.update(&[(dec!(98), dec!(0))], &[(dec!(101), dec!(5))]);
        assert_eq!(changes.bids, vec![(dec!(98), dec!(0))]);
        assert_eq!(changes.asks, vec![(dec!(101), dec!(5))]);
        assert_eq!(
            b.bids().collect::<Vec<_>>(),
            vec![(dec!(99), dec!(1)), (dec!(97), dec!(3))]
        );
        assert_eq!(b.asks().next(), Some((dec!(101), dec!(5))));
        assert!(b.update(&[], &[]).is_empty());
    }

    #[test]
    fn levels_past_the_depth_are_removed_and_reported() {
        let mut b = book();
        let changes = b.update(&[], &[(dec!(100.5), dec!(1))]);
        assert_eq!(
            changes.asks,
            vec![(dec!(100.5), dec!(1)), (dec!(103), dec!(0))]
        );
        assert_eq!(b.asks().count(), 3);
        let changes = b.update(&[(dec!(99.5), dec!(2))], &[]);
        assert_eq!(
            changes.bids,
            vec![(dec!(99.5), dec!(2)), (dec!(97), dec!(0))]
        );
        assert_eq!(b.bids().next(), Some((dec!(99.5), dec!(2))));
    }
}
