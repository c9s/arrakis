//! Bybit order books (`orderbook.{depth}.{symbol}`), kept in sync locally.
//!
//! After a subscribe Bybit sends a snapshot, then deltas with absolute sizes
//! (zero removes the level). Each message of a topic carries the update id
//! `u`, one more than the previous message's, and the cross sequence `seq`,
//! increasing and shared by every depth of the symbol. A new snapshot
//! replaces the book whenever it comes: Bybit resends one after a problem on
//! its side, with `u` = 1 after a service restart. Bybit keeps the book at
//! the subscribed depth itself (levels leaving it are deleted in deltas), so
//! no truncation is needed here.
//!
//! [`LocalBook`] checks each delta: `u` must follow the previous one, `seq`
//! must not go back, and the book must not cross afterwards. Anything else
//! is a [`Applied::Gap`]: the book is cleared and waits for a new snapshot
//! (the stream resubscribes the topic to get one).

use std::cmp::Reverse;
use std::collections::BTreeMap;

use rust_decimal::Decimal;

/// `(price, size)`.
pub(crate) type Level = (Decimal, Decimal);

#[derive(Debug, Default)]
pub(crate) struct LocalBook {
    bids: BTreeMap<Reverse<Decimal>, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    /// `(u, seq)` of the last message applied; `None` until a snapshot.
    last: Option<(u64, u64)>,
}

/// What a message did to the book.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Applied {
    /// The book was replaced.
    Snapshot,
    /// The levels were applied.
    Delta,
    /// A delta before any snapshot (or after a gap): ignored.
    Waiting,
    /// The delta does not follow: the book is cleared until a snapshot.
    Gap(String),
}

impl LocalBook {
    pub(crate) fn apply(
        &mut self,
        snapshot: bool,
        u: u64,
        seq: u64,
        bids: &[Level],
        asks: &[Level],
    ) -> Applied {
        if snapshot {
            self.bids.clear();
            self.asks.clear();
            self.merge(bids, asks);
            self.last = Some((u, seq));
            return Applied::Snapshot;
        }
        let Some((last_u, last_seq)) = self.last else {
            return Applied::Waiting;
        };
        if u != last_u + 1 {
            return self.gap(format!("update id {u} after {last_u}"));
        }
        if seq < last_seq {
            return self.gap(format!("sequence {seq} after {last_seq}"));
        }
        self.merge(bids, asks);
        self.last = Some((u, seq));
        let top = self.bids().next().zip(self.asks().next());
        if let Some((bid, ask)) = top
            && bid.0 >= ask.0
        {
            return self.gap(format!("crossed book: bid {} >= ask {}", bid.0, ask.0));
        }
        Applied::Delta
    }

    fn gap(&mut self, why: String) -> Applied {
        self.bids.clear();
        self.asks.clear();
        self.last = None;
        Applied::Gap(why)
    }

    fn merge(&mut self, bids: &[Level], asks: &[Level]) {
        for &(price, size) in bids {
            if size.is_zero() {
                self.bids.remove(&Reverse(price));
            } else {
                self.bids.insert(Reverse(price), size);
            }
        }
        for &(price, size) in asks {
            if size.is_zero() {
                self.asks.remove(&price);
            } else {
                self.asks.insert(price, size);
            }
        }
    }

    /// Best first.
    pub(crate) fn bids(&self) -> impl Iterator<Item = Level> + '_ {
        self.bids.iter().map(|(Reverse(p), q)| (*p, *q))
    }

    /// Best first.
    pub(crate) fn asks(&self) -> impl Iterator<Item = Level> + '_ {
        self.asks.iter().map(|(p, q)| (*p, *q))
    }
}

/// Wire levels (`[price, size]` strings) as decimals.
pub(crate) fn levels(wire: &[(String, String)]) -> Result<Vec<Level>, String> {
    wire.iter()
        .map(|(price, size)| {
            let price = price.parse().map_err(|e| format!("price {price:?}: {e}"))?;
            let size = size.parse().map_err(|e| format!("size {size:?}: {e}"))?;
            Ok((price, size))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn snapshot() -> LocalBook {
        let mut b = LocalBook::default();
        let applied = b.apply(
            true,
            100,
            5000,
            &[(dec!(99), dec!(1)), (dec!(98), dec!(2))],
            &[(dec!(101), dec!(3)), (dec!(102), dec!(4))],
        );
        assert_eq!(applied, Applied::Snapshot);
        b
    }

    #[test]
    fn deltas_update_insert_and_remove() {
        let mut b = snapshot();
        let applied = b.apply(
            false,
            101,
            5010,
            &[(dec!(99), dec!(0)), (dec!(97), dec!(5))],
            &[(dec!(101), dec!(1.5)), (dec!(100.5), dec!(2))],
        );
        assert_eq!(applied, Applied::Delta);
        assert_eq!(
            b.bids().collect::<Vec<_>>(),
            vec![(dec!(98), dec!(2)), (dec!(97), dec!(5))]
        );
        assert_eq!(
            b.asks().collect::<Vec<_>>(),
            vec![
                (dec!(100.5), dec!(2)),
                (dec!(101), dec!(1.5)),
                (dec!(102), dec!(4))
            ]
        );
        // Removing a level that is not there is harmless.
        assert_eq!(
            b.apply(false, 102, 5011, &[(dec!(50), dec!(0))], &[]),
            Applied::Delta
        );
    }

    #[test]
    fn skipped_update_id_is_a_gap_until_the_next_snapshot() {
        let mut b = snapshot();
        assert!(matches!(
            b.apply(false, 102, 5010, &[], &[]),
            Applied::Gap(m) if m.contains("102 after 100")
        ));
        assert_eq!(b.bids().count() + b.asks().count(), 0);
        // Deltas of the old subscription are ignored meanwhile.
        assert_eq!(b.apply(false, 103, 5020, &[], &[]), Applied::Waiting);
        assert_eq!(
            b.apply(true, 200, 6000, &[(dec!(1), dec!(1))], &[]),
            Applied::Snapshot
        );
        assert_eq!(b.apply(false, 201, 6001, &[], &[]), Applied::Delta);
    }

    #[test]
    fn repeated_update_id_or_older_sequence_is_a_gap() {
        let mut b = snapshot();
        assert!(matches!(
            b.apply(false, 100, 5001, &[], &[]),
            Applied::Gap(_)
        ));
        let mut b = snapshot();
        assert!(matches!(
            b.apply(false, 101, 4999, &[], &[]),
            Applied::Gap(m) if m.contains("sequence")
        ));
    }

    #[test]
    fn crossed_book_is_a_gap() {
        let mut b = snapshot();
        assert!(matches!(
            b.apply(false, 101, 5001, &[(dec!(101), dec!(1))], &[]),
            Applied::Gap(m) if m.contains("crossed")
        ));
    }

    #[test]
    fn restart_snapshot_with_update_id_one_replaces_the_book() {
        let mut b = snapshot();
        assert_eq!(
            b.apply(
                true,
                1,
                7000,
                &[(dec!(90), dec!(1))],
                &[(dec!(91), dec!(1))]
            ),
            Applied::Snapshot
        );
        assert_eq!(b.bids().collect::<Vec<_>>(), vec![(dec!(90), dec!(1))]);
        assert_eq!(b.apply(false, 2, 7001, &[], &[]), Applied::Delta);
    }

    #[test]
    fn delta_before_any_snapshot_waits() {
        let mut b = LocalBook::default();
        assert_eq!(
            b.apply(false, 5, 1, &[(dec!(1), dec!(1))], &[]),
            Applied::Waiting
        );
        assert_eq!(b.bids().count(), 0);
    }

    #[test]
    fn wire_levels_parse() {
        let wire = vec![("29230.81".to_owned(), "0".to_owned())];
        assert_eq!(levels(&wire).unwrap(), vec![(dec!(29230.81), dec!(0))]);
        assert!(levels(&[("x".to_owned(), "1".to_owned())]).is_err());
    }
}
