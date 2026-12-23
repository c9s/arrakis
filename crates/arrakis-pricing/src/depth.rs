//! What one side of an order book is worth: pure functions over its levels,
//! best first (as [`arrakis_marketdata::OrderBook::bids`] and `asks` give them).

use arrakis_types::{Amount, Price, PriceLevel, Quantity};
use rust_decimal::Decimal;
use serde::Serialize;

/// Taking `notional` (quote asset) from one side of a book.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Sweep {
    /// Average price paid (asks) or received (bids): notional / quantity.
    pub average: Price,
    /// The last level reached.
    pub worst: Price,
    /// Base asset taken.
    pub quantity: Quantity,
}

/// Walks levels best first until `notional` (in the quote asset) is taken.
/// `None` when the side holds less than that, or `notional` is not positive.
pub fn sweep(levels: impl IntoIterator<Item = PriceLevel>, notional: Amount) -> Option<Sweep> {
    if !notional.is_positive() {
        return None;
    }
    let mut left = notional;
    let mut quantity = Quantity::ZERO;
    for level in levels {
        if !level.price.is_positive() {
            continue;
        }
        let value = level.price * level.quantity;
        if value >= left {
            quantity += left / level.price;
            return Some(Sweep {
                average: notional / quantity,
                worst: level.price,
                quantity,
            });
        }
        quantity += level.quantity;
        left -= value;
    }
    None
}

/// Which side a level is on: bids are within the band at or above `limit`,
/// asks at or below it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Bid,
    Ask,
}

/// The quote value (price × quantity) of the levels from the best one to
/// `limit` inclusive.
pub fn value_within(
    levels: impl IntoIterator<Item = PriceLevel>,
    side: Side,
    limit: Price,
) -> Amount {
    levels
        .into_iter()
        .take_while(|l| match side {
            Side::Bid => l.price >= limit,
            Side::Ask => l.price <= limit,
        })
        .fold(Amount::ZERO, |sum, l| sum + l.price * l.quantity)
}

/// The price a taker gets after paying `fee` (0.001 is 0.1%) on top: less
/// when selling into the bids, more when buying the asks.
pub fn after_fee(price: Price, side: Side, fee: Decimal) -> Price {
    match side {
        Side::Bid => price * (Decimal::ONE - fee),
        Side::Ask => price * (Decimal::ONE + fee),
    }
}

/// The middle value; the mean of the two middle ones for an even count.
pub fn median(mut values: Vec<Decimal>) -> Option<Decimal> {
    if values.is_empty() {
        return None;
    }
    values.sort();
    let n = values.len();
    Some(if n % 2 == 1 {
        values[n / 2]
    } else {
        (values[n / 2 - 1] + values[n / 2]) / Decimal::TWO
    })
}

/// Weights as shares of 1, none over `cap`: a source over it is held at
/// it and the rest is shared by the others in proportion, until none is
/// over. Zero weights stay zero. When `cap` cannot hold (fewer positive
/// weights than 1 / `cap`), they count equally.
pub fn cap_weights(raw: &[Decimal], cap: Decimal) -> Vec<Decimal> {
    let positive = raw.iter().filter(|w| **w > Decimal::ZERO).count();
    if positive == 0 {
        return vec![Decimal::ZERO; raw.len()];
    }
    if cap * Decimal::from(positive) < Decimal::ONE {
        let share = Decimal::ONE / Decimal::from(positive);
        return raw
            .iter()
            .map(|w| {
                if *w > Decimal::ZERO {
                    share
                } else {
                    Decimal::ZERO
                }
            })
            .collect();
    }
    let mut capped = vec![false; raw.len()];
    loop {
        let held = capped.iter().filter(|c| **c).count();
        let left = Decimal::ONE - cap * Decimal::from(held);
        let free: Decimal = raw
            .iter()
            .zip(&capped)
            .filter(|(_, c)| !**c)
            .map(|(w, _)| *w)
            .sum();
        let mut changed = false;
        for (w, c) in raw.iter().zip(capped.iter_mut()) {
            if !*c && *w > Decimal::ZERO && *w * left / free > cap {
                *c = true;
                changed = true;
            }
        }
        if !changed {
            return raw
                .iter()
                .zip(&capped)
                .map(|(w, c)| if *c { cap } else { *w * left / free })
                .collect();
        }
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    fn levels(side: &[(Decimal, Decimal)]) -> Vec<PriceLevel> {
        side.iter()
            .map(|&(p, q)| PriceLevel {
                price: Price::new(p),
                quantity: Quantity::new(q),
            })
            .collect()
    }

    #[test]
    fn sweep_takes_levels_until_the_notional_is_filled() {
        // 100 × 1 = 100, then 50 more at 101.
        let asks = levels(&[
            (dec!(100), dec!(1)),
            (dec!(101), dec!(2)),
            (dec!(105), dec!(9)),
        ]);
        let s = sweep(asks.clone(), Amount::new(dec!(150))).unwrap();
        assert_eq!(s.worst.get(), dec!(101));
        let quantity = dec!(1) + dec!(50) / dec!(101);
        assert_eq!(s.quantity.get(), quantity);
        assert_eq!(s.average.get(), dec!(150) / quantity);
        assert!(s.average.get() > dec!(100) && s.average.get() < dec!(101));

        // Exactly the first level.
        let s = sweep(asks.clone(), Amount::new(dec!(100))).unwrap();
        assert_eq!(
            (s.average.get(), s.worst.get(), s.quantity.get()),
            (dec!(100), dec!(100), dec!(1))
        );

        // More than the book holds, or nothing asked.
        assert_eq!(sweep(asks.clone(), Amount::new(dec!(10000))), None);
        assert_eq!(sweep(asks, Amount::ZERO), None);
        assert_eq!(sweep(Vec::new(), Amount::new(dec!(1))), None);
    }

    #[test]
    fn sweeping_bids_receives_less_than_the_best_bid() {
        let bids = levels(&[(dec!(99), dec!(1)), (dec!(98), dec!(10))]);
        let s = sweep(bids, Amount::new(dec!(500))).unwrap();
        assert_eq!(s.worst.get(), dec!(98));
        assert!(s.average.get() < dec!(99) && s.average.get() > dec!(98));
    }

    #[test]
    fn value_within_counts_levels_up_to_the_limit() {
        let bids = levels(&[
            (dec!(100), dec!(1)),
            (dec!(99), dec!(2)),
            (dec!(98.9), dec!(5)),
        ]);
        assert_eq!(
            value_within(bids.clone(), Side::Bid, Price::new(dec!(99))).get(),
            dec!(298)
        );
        assert_eq!(
            value_within(bids, Side::Bid, Price::new(dec!(101))).get(),
            dec!(0)
        );
        let asks = levels(&[
            (dec!(101), dec!(1)),
            (dec!(102), dec!(1)),
            (dec!(110), dec!(1)),
        ]);
        assert_eq!(
            value_within(asks, Side::Ask, Price::new(dec!(102))).get(),
            dec!(203)
        );
    }

    #[test]
    fn fees_make_both_sides_worse() {
        let fee = dec!(0.001);
        assert_eq!(
            after_fee(Price::new(dec!(100)), Side::Bid, fee).get(),
            dec!(99.9)
        );
        assert_eq!(
            after_fee(Price::new(dec!(100)), Side::Ask, fee).get(),
            dec!(100.1)
        );
    }

    #[test]
    fn median_of_odd_and_even_counts() {
        assert_eq!(median(vec![]), None);
        assert_eq!(median(vec![dec!(3), dec!(1), dec!(2)]), Some(dec!(2)));
        assert_eq!(
            median(vec![dec!(4), dec!(1), dec!(3), dec!(2)]),
            Some(dec!(2.5))
        );
    }

    #[test]
    fn capped_weights_spread_the_excess_in_proportion() {
        // 60 / 30 / 10 under a 50% cap: 50, then 50 shared 3:1.
        let w = cap_weights(&[dec!(60), dec!(30), dec!(10), dec!(0)], dec!(0.5));
        assert_eq!(w, [dec!(0.5), dec!(0.375), dec!(0.125), dec!(0)]);
        // Under the cap already: plain shares.
        assert_eq!(
            cap_weights(&[dec!(1), dec!(3)], dec!(0.8)),
            [dec!(0.25), dec!(0.75)]
        );
        // Two sources cannot both stay under 40%: equal.
        assert_eq!(
            cap_weights(&[dec!(9), dec!(1)], dec!(0.4)),
            [dec!(0.5), dec!(0.5)]
        );
        // Capping one can push another over: both held.
        let w = cap_weights(&[dec!(50), dec!(40), dec!(5), dec!(5)], dec!(0.4));
        assert_eq!(w, [dec!(0.4), dec!(0.4), dec!(0.1), dec!(0.1)]);
        assert_eq!(cap_weights(&[dec!(0)], dec!(0.5)), [dec!(0)]);
    }
}
