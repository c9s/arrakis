//! Crypto.com's order book channel, kept in sync locally.
//!
//! `book.{instrument}.{depth}` with `book_subscription_type:
//! SNAPSHOT_AND_UPDATE` sends one snapshot, then updates with absolute
//! quantities (zero removes a level). Each message carries an update id
//! `u`, and each update the previous one's id `pu`: an update whose `pu` is
//! not the last `u` means a lost message, and the book must be fetched
//! again. [`LocalBook`] keeps the levels and the chain.
//!
//! The server keeps the book at the subscribed depth itself: when a level
//! enters the top 50, the update also removes the one pushed out, and a
//! level coming back into range is sent again. The book is still truncated
//! to the depth here (reporting truncated levels as removed), so a missed
//! removal cannot leave stale levels at the far end.
//!
//! Messages also carry an undocumented `cs` (a signed 32-bit checksum); its
//! formula is not published and matches none of the usual CRC32 layouts,
//! so it is not checked: the update id chain is.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use rust_decimal::Decimal;

use crate::model::WsLevel;

#[derive(Debug, Clone)]
pub(crate) struct LocalBook {
    depth: usize,
    bids: BTreeMap<Reverse<Decimal>, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    /// The last applied update id; `None` until a snapshot.
    last_id: Option<u64>,
}

/// Levels changed by an update: `(price, quantity)`, zero for removed.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Changes {
    pub bids: Vec<(Decimal, Decimal)>,
    pub asks: Vec<(Decimal, Decimal)>,
}

/// Why an update was not applied.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Skip {
    /// No snapshot yet (or since a gap): wait for one.
    NotSynced,
    /// `pu` is not the last applied `u`: an update was lost.
    Gap { expected: u64, previous: u64 },
}

impl LocalBook {
    pub(crate) fn new(depth: usize) -> Self {
        Self {
            depth,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            last_id: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_synced(&self) -> bool {
        self.last_id.is_some()
    }

    /// Forgets the book until the next snapshot.
    pub(crate) fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_id = None;
    }

    /// Replaces the book; `id` is the snapshot's `u`.
    pub(crate) fn snapshot(&mut self, bids: &[WsLevel], asks: &[WsLevel], id: u64) {
        self.clear();
        self.apply(bids, asks);
        self.last_id = Some(id);
    }

    /// Applies update `id` if it follows the last one (`previous` is its
    /// `pu`). On a gap the book is cleared.
    pub(crate) fn update(
        &mut self,
        bids: &[WsLevel],
        asks: &[WsLevel],
        id: u64,
        previous: u64,
    ) -> Result<Changes, Skip> {
        let expected = self.last_id.ok_or(Skip::NotSynced)?;
        if previous != expected {
            self.clear();
            return Err(Skip::Gap { expected, previous });
        }
        self.last_id = Some(id);
        Ok(self.apply(bids, asks))
    }

    /// Applies levels in order, then truncates to the depth.
    fn apply(&mut self, bids: &[WsLevel], asks: &[WsLevel]) -> Changes {
        let mut changes = Changes::default();
        for l in bids {
            if l.qty.is_zero() {
                self.bids.remove(&Reverse(l.price));
            } else {
                self.bids.insert(Reverse(l.price), l.qty);
            }
            set(&mut changes.bids, l.price, l.qty);
        }
        for l in asks {
            if l.qty.is_zero() {
                self.asks.remove(&l.price);
            } else {
                self.asks.insert(l.price, l.qty);
            }
            set(&mut changes.asks, l.price, l.qty);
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
fn set(changes: &mut Vec<(Decimal, Decimal)>, price: Decimal, qty: Decimal) {
    match changes.iter_mut().find(|(p, _)| *p == price) {
        Some(c) => c.1 = qty,
        None => changes.push((price, qty)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn levels(json: &str) -> Vec<WsLevel> {
        serde_json::from_str(json).unwrap()
    }

    fn book() -> LocalBook {
        let mut b = LocalBook::new(3);
        b.snapshot(
            &levels(r#"[["100","1","1"],["99","2","1"],["98","3","1"]]"#),
            &levels(r#"[["101","1","1"],["102","2","1"],["103","3","1"]]"#),
            10,
        );
        b
    }

    #[test]
    fn updates_follow_the_chain() {
        let mut b = book();
        let c = b
            .update(
                &levels(r#"[["99","0","0"]]"#),
                &levels(r#"[["101","5","2"]]"#),
                11,
                10,
            )
            .unwrap();
        assert_eq!(c.bids, vec![(dec!(99), dec!(0))]);
        assert_eq!(c.asks, vec![(dec!(101), dec!(5))]);
        assert_eq!(
            b.bids().collect::<Vec<_>>(),
            vec![(dec!(100), dec!(1)), (dec!(98), dec!(3))]
        );
        assert_eq!(b.asks().next(), Some((dec!(101), dec!(5))));
        // An empty update still moves the chain on.
        assert_eq!(b.update(&[], &[], 12, 11).unwrap(), Changes::default());
        assert!(b.update(&[], &[], 13, 12).is_ok());
    }

    #[test]
    fn a_gap_clears_the_book_until_the_next_snapshot() {
        let mut b = book();
        assert_eq!(
            b.update(&[], &[], 12, 11),
            Err(Skip::Gap {
                expected: 10,
                previous: 11
            })
        );
        assert!(!b.is_synced());
        assert_eq!(b.bids().count(), 0);
        assert_eq!(b.update(&[], &[], 13, 12), Err(Skip::NotSynced));
        b.snapshot(&levels(r#"[["100","1","1"]]"#), &[], 20);
        assert!(b.update(&[], &[], 21, 20).is_ok());
    }

    #[test]
    fn levels_past_the_depth_are_removed_and_reported() {
        let mut b = book();
        let c = b
            .update(&[], &levels(r#"[["100.5","1","1"]]"#), 11, 10)
            .unwrap();
        assert_eq!(c.asks, vec![(dec!(100.5), dec!(1)), (dec!(103), dec!(0))]);
        assert_eq!(b.asks().count(), 3);
        let c = b
            .update(&levels(r#"[["100.2","1","1"]]"#), &[], 12, 11)
            .unwrap();
        assert_eq!(c.bids, vec![(dec!(100.2), dec!(1)), (dec!(98), dec!(0))]);
    }
}
