//! Candles for intervals nobody traded in.
//!
//! Most exchanges send such an interval as a flat candle: open, high, low and
//! close at the previous close, no volume. Some leave it out (Bitfinex in
//! both its stream and REST; Kraken's and Backpack's streams). A series with
//! holes looks like missed data, and the market data service would ask the
//! REST API to fill each one, so adapters fill them here instead.
//!
//! Only fill between candles of one stream connection (or one REST answer):
//! across a reconnect a missing interval may have had trades.

use std::time::Duration;

use arrakis_types::{Amount, KLine, Quantity, Timestamp};

use crate::KLineQuery;

/// The closed, flat candle starting at `start`, at `prev`'s close.
pub fn flat(prev: &KLine, start: Timestamp) -> KLine {
    KLine {
        start_time: start,
        end_time: start + prev.interval.duration() - Duration::from_millis(1),
        open: prev.close,
        high: prev.close,
        low: prev.close,
        volume: Quantity::ZERO,
        quote_volume: Amount::ZERO,
        trade_count: 0,
        closed: true,
        ..prev.clone()
    }
}

/// The flat candles after `prev` and before `next_start`, oldest first;
/// empty when `next_start` is the very next interval.
pub fn flat_between(prev: &KLine, next_start: Timestamp) -> Vec<KLine> {
    let step = prev.interval.duration();
    let mut out = Vec::new();
    let mut start = prev.start_time + step;
    while start < next_start {
        out.push(flat(prev, start));
        start = start + step;
    }
    out
}

/// Klines (oldest first, distinct starts) with every empty interval between
/// two of them filled by a flat candle.
pub fn fill_gaps(klines: Vec<KLine>) -> Vec<KLine> {
    let mut out: Vec<KLine> = Vec::with_capacity(klines.len());
    for k in klines {
        if let Some(prev) = out.last() {
            let flats = flat_between(prev, k.start_time);
            out.extend(flats);
        }
        out.push(k);
    }
    out
}

/// [`fill_gaps`] for a REST answer to `query`, then at most `limit` klines:
/// the oldest when the query has a start, else the newest (what a page of
/// klines is in either case).
pub fn fill_query_gaps(klines: Vec<KLine>, query: &KLineQuery, limit: usize) -> Vec<KLine> {
    let mut klines = fill_gaps(klines);
    if klines.len() > limit {
        if query.start.is_some() {
            klines.truncate(limit);
        } else {
            klines.drain(..klines.len() - limit);
        }
    }
    klines
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{ExchangeId, Interval, Price, Symbol};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn kline(minute: i64, close: Decimal) -> KLine {
        let start = Timestamp::from_millis(minute * 60_000);
        KLine {
            exchange: ExchangeId::Kraken,
            symbol: Symbol::new("BTCUSDT"),
            interval: Interval::M1,
            start_time: start,
            end_time: start + Duration::from_millis(59_999),
            open: Price::new(close),
            high: Price::new(close + dec!(1)),
            low: Price::new(close - dec!(1)),
            close: Price::new(close),
            volume: Quantity::new(dec!(2)),
            quote_volume: Amount::new(close * dec!(2)),
            trade_count: 3,
            closed: true,
        }
    }

    fn minutes(klines: &[KLine]) -> Vec<(i64, Decimal, Decimal)> {
        klines
            .iter()
            .map(|k| {
                (
                    k.start_time.as_millis() / 60_000,
                    k.close.get(),
                    k.volume.get(),
                )
            })
            .collect()
    }

    #[test]
    fn a_flat_candle_sits_at_the_previous_close() {
        let mut forming = kline(1, dec!(10));
        forming.closed = false;
        let f = flat(&forming, Timestamp::from_millis(120_000));
        assert_eq!(
            (f.open.get(), f.high.get(), f.low.get(), f.close.get()),
            (dec!(10), dec!(10), dec!(10), dec!(10))
        );
        assert_eq!(
            (f.volume, f.quote_volume, f.trade_count),
            (Quantity::ZERO, Amount::ZERO, 0)
        );
        assert!(f.closed);
        assert_eq!(
            (f.start_time.as_millis(), f.end_time.as_millis()),
            (120_000, 179_999)
        );
        assert_eq!(
            (f.exchange, f.symbol.as_str(), f.interval),
            (ExchangeId::Kraken, "BTCUSDT", Interval::M1)
        );
    }

    #[test]
    fn only_the_intervals_strictly_between_are_filled() {
        let prev = kline(1, dec!(10));
        assert!(flat_between(&prev, Timestamp::from_millis(120_000)).is_empty());
        assert!(flat_between(&prev, Timestamp::from_millis(60_000)).is_empty());
        let flats = flat_between(&prev, Timestamp::from_millis(240_000));
        assert_eq!(
            minutes(&flats),
            vec![(2, dec!(10), dec!(0)), (3, dec!(10), dec!(0))]
        );
    }

    #[test]
    fn gaps_are_filled_between_candles_only() {
        let filled = fill_gaps(vec![
            kline(1, dec!(10)),
            kline(4, dec!(12)),
            kline(5, dec!(13)),
        ]);
        assert_eq!(
            minutes(&filled),
            vec![
                (1, dec!(10), dec!(2)),
                (2, dec!(10), dec!(0)),
                (3, dec!(10), dec!(0)),
                (4, dec!(12), dec!(2)),
                (5, dec!(13), dec!(2)),
            ]
        );
        assert!(fill_gaps(Vec::new()).is_empty());
    }

    #[test]
    fn a_page_keeps_its_limit_from_the_requested_end() {
        let klines = || vec![kline(1, dec!(10)), kline(4, dec!(12))];
        let newest = fill_query_gaps(klines(), &KLineQuery::default(), 3);
        assert_eq!(
            newest
                .iter()
                .map(|k| k.start_time.as_millis() / 60_000)
                .collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
        let from_start = KLineQuery {
            start: Some(Timestamp::from_millis(60_000)),
            ..KLineQuery::default()
        };
        let oldest = fill_query_gaps(klines(), &from_start, 3);
        assert_eq!(
            oldest
                .iter()
                .map(|k| k.start_time.as_millis() / 60_000)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }
}
