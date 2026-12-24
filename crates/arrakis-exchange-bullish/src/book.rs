//! Order books from the `l2Orderbook` topic.
//!
//! Every L2 message is the whole book, up to 200 levels a side (the docs:
//! "Array of size 200" per side, which counts prices and quantities, but
//! the live stream sends up to 200 levels), always typed `snapshot`, about
//! every 50 ms on BTCUSD. Each carries `sequenceNumberRange: [first,
//! last]`, the engine's sequence numbers it covers: the next message starts
//! at the previous `last` + 1 (checked over thousands of live messages).
//!
//! [`FullBook`] keeps the previous book and emits the first one as a
//! snapshot, then the difference between consecutive books as a delta
//! (changed levels, removed ones at quantity zero; levels that leave the
//! 200-level window are removed like any other). Bullish books include
//! its AMM liquidity, spread over every tick near the price, so a trade or
//! a price move often changes most levels: when the delta would be larger
//! than the book, the book is sent whole instead (as a snapshot).
//!
//! A skipped range loses nothing (the next message is still the whole
//! book), so a gap is not a resync through the REST API or a resubscription:
//! that message is emitted as a snapshot, and logged. A message whose range
//! ends at or before the last one seen is a repeat and dropped.

use std::cmp::{Ordering, Reverse};

use arrakis_types::{BookLevels, Price, PriceLevel, Quantity, Symbol, Timestamp};

/// What one L2 message did to the book.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Applied {
    /// The first book.
    Snapshot(BookLevels),
    /// A book after a skipped sequence range: replaces the previous one.
    Resync {
        expected: u64,
        first: u64,
        book: BookLevels,
    },
    /// The changes since the previous book.
    Delta(BookLevels),
    /// A book that changed in more levels than it has: sent whole, which
    /// is smaller than its delta and replaces the previous book the same.
    Whole(BookLevels),
    /// A newer book identical to the previous one.
    Unchanged,
    /// Not newer than the last book seen.
    Repeat,
}

#[derive(Debug, Clone)]
struct Last {
    sequence: u64,
    /// Best first: bids descending, asks ascending.
    bids: Vec<PriceLevel>,
    asks: Vec<PriceLevel>,
}

/// One symbol's book, kept as the last whole book received.
#[derive(Debug, Clone, Default)]
pub(crate) struct FullBook {
    last: Option<Last>,
}

impl FullBook {
    /// Forgets the book: the next message is a snapshot.
    pub(crate) fn reset(&mut self) {
        self.last = None;
    }

    /// Applies a whole book covering sequence numbers `range`.
    pub(crate) fn apply(
        &mut self,
        symbol: &Symbol,
        range: [u64; 2],
        mut bids: Vec<PriceLevel>,
        mut asks: Vec<PriceLevel>,
        event_time: Timestamp,
    ) -> Applied {
        let [first, sequence] = range;
        // Best first, whatever order they came in; zero quantities are not
        // levels.
        bids.retain(|l| !l.quantity.get().is_zero());
        asks.retain(|l| !l.quantity.get().is_zero());
        bids.sort_by_key(|l| Reverse(l.price));
        asks.sort_by_key(|l| l.price);
        let levels = |bids: Vec<PriceLevel>, asks: Vec<PriceLevel>| BookLevels {
            symbol: symbol.clone(),
            bids,
            asks,
            update_id: sequence,
            event_time,
        };
        let Some(last) = &mut self.last else {
            self.last = Some(Last {
                sequence,
                bids: bids.clone(),
                asks: asks.clone(),
            });
            return Applied::Snapshot(levels(bids, asks));
        };
        if sequence <= last.sequence {
            return Applied::Repeat;
        }
        if first > last.sequence + 1 {
            let expected = last.sequence + 1;
            *last = Last {
                sequence,
                bids: bids.clone(),
                asks: asks.clone(),
            };
            return Applied::Resync {
                expected,
                first,
                book: levels(bids, asks),
            };
        }
        let bid_changes = diff(&last.bids, &bids, |a, b| b.cmp(a));
        let ask_changes = diff(&last.asks, &asks, |a, b| a.cmp(b));
        last.sequence = sequence;
        last.bids = bids;
        last.asks = asks;
        let changes = bid_changes.len() + ask_changes.len();
        if changes == 0 {
            return Applied::Unchanged;
        }
        // More changes than the new book has levels: sending it whole is
        // smaller.
        if changes > last.bids.len() + last.asks.len() {
            return Applied::Whole(levels(last.bids.clone(), last.asks.clone()));
        }
        Applied::Delta(levels(bid_changes, ask_changes))
    }
}

/// Levels of `new` that differ from `old`, and `old`'s levels missing from
/// `new` at quantity zero; both sides sorted best first by `order`.
fn diff(
    old: &[PriceLevel],
    new: &[PriceLevel],
    order: impl Fn(&Price, &Price) -> Ordering,
) -> Vec<PriceLevel> {
    let mut out = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < old.len() || j < new.len() {
        let cmp = match (old.get(i), new.get(j)) {
            (Some(o), Some(n)) => order(&o.price, &n.price),
            (Some(_), None) => Ordering::Less,
            (None, _) => Ordering::Greater,
        };
        match cmp {
            Ordering::Less => {
                out.push(PriceLevel {
                    price: old[i].price,
                    quantity: Quantity::ZERO,
                });
                i += 1;
            }
            Ordering::Greater => {
                out.push(new[j]);
                j += 1;
            }
            Ordering::Equal => {
                if old[i].quantity != new[j].quantity {
                    out.push(new[j]);
                }
                i += 1;
                j += 1;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn lv(levels: &[(Decimal, Decimal)]) -> Vec<PriceLevel> {
        levels
            .iter()
            .map(|&(p, q)| PriceLevel {
                price: Price::new(p),
                quantity: Quantity::new(q),
            })
            .collect()
    }

    fn pairs(levels: &[PriceLevel]) -> Vec<(Decimal, Decimal)> {
        levels
            .iter()
            .map(|l| (l.price.get(), l.quantity.get()))
            .collect()
    }

    fn sym() -> Symbol {
        Symbol::new("BTCUSD")
    }

    fn t() -> Timestamp {
        Timestamp::from_millis(1)
    }

    #[test]
    fn snapshot_then_deltas() {
        let mut book = FullBook::default();
        let bids = lv(&[(dec!(10), dec!(1)), (dec!(9), dec!(2)), (dec!(8), dec!(3))]);
        let asks = lv(&[(dec!(11), dec!(1)), (dec!(12), dec!(2))]);
        let Applied::Snapshot(s) = book.apply(&sym(), [5, 5], bids, asks, t()) else {
            panic!()
        };
        assert_eq!((s.bids.len(), s.asks.len(), s.update_id), (3, 2, 5));

        // 9 changed, 8 left the window, 7 came in; 11 removed, 13 added.
        let bids = lv(&[(dec!(10), dec!(1)), (dec!(9), dec!(5)), (dec!(7), dec!(4))]);
        let asks = lv(&[(dec!(12), dec!(2)), (dec!(13), dec!(1))]);
        let Applied::Delta(d) = book.apply(&sym(), [6, 8], bids.clone(), asks.clone(), t()) else {
            panic!()
        };
        assert_eq!(
            pairs(&d.bids),
            [(dec!(9), dec!(5)), (dec!(8), dec!(0)), (dec!(7), dec!(4))]
        );
        assert_eq!(pairs(&d.asks), [(dec!(11), dec!(0)), (dec!(13), dec!(1))]);
        assert_eq!(d.update_id, 8);

        assert_eq!(
            book.apply(&sym(), [9, 9], bids.clone(), asks.clone(), t()),
            Applied::Unchanged
        );
        assert_eq!(book.apply(&sym(), [8, 9], bids, asks, t()), Applied::Repeat);
    }

    #[test]
    fn a_book_that_moved_is_sent_whole() {
        let mut book = FullBook::default();
        let one = lv(&[(dec!(10), dec!(1)), (dec!(9), dec!(1))]);
        book.apply(&sym(), [1, 1], one, lv(&[]), t());
        // Every level moved: 4 changes for a 2-level book.
        let two = lv(&[(dec!(12), dec!(1)), (dec!(11), dec!(1))]);
        let Applied::Whole(w) = book.apply(&sym(), [2, 2], two, lv(&[]), t()) else {
            panic!()
        };
        assert_eq!(pairs(&w.bids), [(dec!(12), dec!(1)), (dec!(11), dec!(1))]);
        assert_eq!(w.update_id, 2);
        // One level changed: a delta again.
        let three = lv(&[(dec!(12), dec!(2)), (dec!(11), dec!(1))]);
        assert!(matches!(
            book.apply(&sym(), [3, 3], three, lv(&[]), t()),
            Applied::Delta(_)
        ));
    }

    #[test]
    fn a_gap_replaces_the_book() {
        let mut book = FullBook::default();
        let one = lv(&[(dec!(10), dec!(1))]);
        book.apply(&sym(), [1, 2], one.clone(), one.clone(), t());
        let two = lv(&[(dec!(9), dec!(1)), (dec!(8), dec!(1))]);
        let Applied::Resync {
            expected,
            first,
            book: b,
        } = book.apply(&sym(), [5, 6], two.clone(), lv(&[]), t())
        else {
            panic!()
        };
        assert_eq!((expected, first, b.update_id), (3, 5, 6));
        assert_eq!(pairs(&b.bids), [(dec!(9), dec!(1)), (dec!(8), dec!(1))]);
        assert!(b.asks.is_empty());
        // And it continues from there.
        let rest = lv(&[(dec!(8), dec!(1))]);
        let Applied::Delta(d) = book.apply(&sym(), [7, 7], rest, lv(&[]), t()) else {
            panic!()
        };
        assert_eq!(pairs(&d.bids), [(dec!(9), dec!(0))]);
        book.reset();
        assert!(matches!(
            book.apply(&sym(), [100, 100], two, lv(&[]), t()),
            Applied::Snapshot(_)
        ));
    }

    #[test]
    fn unsorted_input_and_zero_quantities() {
        let mut book = FullBook::default();
        let bids = lv(&[(dec!(8), dec!(1)), (dec!(10), dec!(1)), (dec!(9), dec!(0))]);
        let asks = lv(&[(dec!(12), dec!(1)), (dec!(11), dec!(1))]);
        let Applied::Snapshot(s) = book.apply(&sym(), [1, 1], bids, asks, t()) else {
            panic!()
        };
        assert_eq!(pairs(&s.bids), [(dec!(10), dec!(1)), (dec!(8), dec!(1))]);
        assert_eq!(pairs(&s.asks), [(dec!(11), dec!(1)), (dec!(12), dec!(1))]);
    }
}
