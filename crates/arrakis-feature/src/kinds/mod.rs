//! The built-in feature kinds, registered with
//! [`register_feature!`](crate::register_feature):
//!
//! | kind | shape | value |
//! |---|---|---|
//! | `spread_bps` | market book | best ask − best bid, in bps of the mid |
//! | `microprice` | market book | mid, size-weighted microprice, top-of-book imbalance |
//! | `book_depth` | market book | value (quote currency) of bids and asks within bands of the mid, and their imbalance |
//! | `trade_flow` | market trades | over a time window: VWAP, volume, buy/sell value, imbalance, trade count, large trades |
//! | `realized_vol` | market klines | standard deviation of log returns, per bar and annualized |
//! | `ema` | market klines | exponential moving average of closes |
//! | `atr` | market klines | average true range, and in bps of the close |
//! | `venue_premium` | symbol across venues | each venue's mid against the median mid, in bps |
//! | `cross_spread` | symbol across venues | best bid and ask over all venues, and the spread between (negative: crossed) |
//! | `zscore` | another feature | z-score of its number over its last samples |

pub mod book;
pub mod derived;
pub mod klines;
pub mod trades;
pub mod venues;

use arrakis_marketdata::OrderBook;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use crate::node::BoxError;
use crate::value::Output;

pub(crate) fn f(x: Decimal) -> f64 {
    x.to_f64().unwrap_or(f64::NAN)
}

pub(crate) fn refuse(message: impl Into<String>) -> BoxError {
    message.into().into()
}

/// A book with both sides, or why not: warming before it was ever usable,
/// stale after.
pub(crate) fn usable<'a>(
    book: Option<&'a OrderBook>,
    seen: &mut bool,
) -> Result<&'a OrderBook, Output> {
    match book {
        Some(b) if b.is_synced() && b.best_bid().is_some() && b.best_ask().is_some() => {
            *seen = true;
            Ok(b)
        }
        _ if *seen => Err(Output::stale()),
        _ => Err(Output::warming()),
    }
}

/// Median of a non-empty slice (sorted in place).
pub(crate) fn median(xs: &mut [f64]) -> f64 {
    xs.sort_by(f64::total_cmp);
    let n = xs.len();
    if n % 2 == 1 {
        xs[n / 2]
    } else {
        (xs[n / 2 - 1] + xs[n / 2]) / 2.0
    }
}

/// `x` without a trailing `.0`, for field names (`bid_10bps`, `bid_2.5bps`).
pub(crate) fn short(x: f64) -> String {
    format!("{x}")
}

#[cfg(test)]
pub(crate) mod test_util {
    use arrakis_marketdata::OrderBook;
    use arrakis_types::{BookLevels, BookUpdate, Price, PriceLevel, Quantity, Symbol, Timestamp};
    use rust_decimal::Decimal;

    pub fn book(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> OrderBook {
        let level = |&(p, q): &(f64, f64)| PriceLevel {
            price: Price::new(Decimal::try_from(p).unwrap()),
            quantity: Quantity::new(Decimal::try_from(q).unwrap()),
        };
        let mut book = OrderBook::new(Symbol::new("BTCUSDT"));
        book.apply(&BookUpdate::Snapshot(BookLevels {
            symbol: Symbol::new("BTCUSDT"),
            bids: bids.iter().map(level).collect(),
            asks: asks.iter().map(level).collect(),
            update_id: 1,
            event_time: Timestamp::from_millis(0),
        }));
        book
    }

    pub fn close(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1e-9,
            "expected {expected}, got {actual}"
        );
    }
}
