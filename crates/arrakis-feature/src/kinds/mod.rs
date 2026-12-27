//! The built-in feature kinds, registered with
//! [`register_feature!`](crate::register_feature):
//!
//! | kind | shape | value |
//! |---|---|---|
//! | `spread_bps` | market book | best ask − best bid, in bps of the mid |
//! | `microprice` | market book | mid, size-weighted microprice, top-of-book imbalance |
//! | `book_depth` | market book | value (quote currency) of bids and asks within bands of the mid, and their imbalance |
//! | `book_shape` | market book | top levels: size-weighted mid and its skew, size imbalance, each side's slope |
//! | `impact_bps` | market book | cost of taking each notional against the mid, per side |
//! | `ofi` | market book | order flow imbalance at the top of the book over a time window, raw and per top size |
//! | `trade_flow` | market trades | over a time window: VWAP, volume, buy/sell value, imbalance, trade count, large trades |
//! | `vpin` | market trades | volume-synchronized probability of informed trading |
//! | `kyle_lambda` | market trades | price move per signed traded value, and its r² |
//! | `realized_vol` | market klines | standard deviation of log returns, per bar and annualized |
//! | `range_vol` | market klines | Parkinson, Garman-Klass and Rogers-Satchell volatility, annualized |
//! | `ema`, `sma` | market klines | moving averages of closes |
//! | `atr` | market klines | average true range, and in bps of the close |
//! | `rsi` | market klines | relative strength index (Wilder) |
//! | `macd` | market klines | MACD, signal, histogram |
//! | `bollinger` | market klines | bands, width, %b |
//! | `stochastic` | market klines | %K and %D |
//! | `returns` | market klines | log returns over several numbers of klines, in bps |
//! | `kline_vwap` | market klines | VWAP over a window of klines, and the close against it |
//! | `venue_premium` | symbol across venues | each venue's mid against the median mid, in bps |
//! | `cross_spread` | symbol across venues | best bid and ask over all venues, and the spread between (negative: crossed) |
//! | `lead_lag` | symbol across venues | per venue, the shift of its returns that best matches the first venue's |
//! | `zscore` | another feature | z-score of its number over its last samples |
//! | `rolling` | another feature | mean, sd, min, max, z-score, rank over its last samples |
//! | `ewm` | another feature | time-decayed mean, sd and z-score |
//! | `change` | another feature | difference and bps against some samples ago |
//! | `threshold` | another feature | 1 / 0 / −1 signal with hysteresis |
//! | `expr` | several features | a formula over them by name |
//! | `correlation` | several features (`x`, `y`) | rolling correlation and beta, of levels or changes |

pub mod book;
pub mod combine;
pub mod derived;
pub mod indicators;
pub mod klines;
pub mod micro;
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
