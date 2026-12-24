//! Klines built from the `anonymousTrades` topic: Bullish has no candle
//! stream.
//!
//! Every trade is on the topic, and the candles built from them match
//! Bullish's REST candles exactly (open, high, low, close and volume,
//! compared live), with these rules:
//!
//! - The interval the stream connected in is skipped (its earlier trades
//!   were missed); the market data service backfills it from REST.
//! - A candle closes when a trade of a later interval arrives or [`GRACE`]
//!   after its end, whichever is first. Later trades for it are dropped.
//! - Bullish's REST candles leave out intervals without trades; here, as
//!   [`arrakis_exchange::kline`] asks, such an interval comes as a flat
//!   candle at the previous close, once it has ended (plus the grace), but
//!   only after a candle of this connection: across a reconnect a missing
//!   interval may have had trades.

use std::time::Duration;

use arrakis_exchange::kline;
use arrakis_types::{Amount, ExchangeId, Interval, KLine, Price, Quantity, Symbol, Timestamp};
use rust_decimal::Decimal;

/// How long after an interval ends its last trades may still arrive.
pub(crate) const GRACE: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub(crate) struct KLineBuilder {
    symbol: Symbol,
    interval: Interval,
    /// Trades before this belong to the partial first interval.
    first_full: Timestamp,
    /// The forming candle.
    current: Option<KLine>,
    /// The last candle emitted closed.
    last: Option<KLine>,
}

impl KLineBuilder {
    pub(crate) fn new(symbol: Symbol, interval: Interval, connected_at: Timestamp) -> Self {
        Self {
            first_full: interval.truncate(connected_at) + interval.duration(),
            symbol,
            interval,
            current: None,
            last: None,
        }
    }

    pub(crate) fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    /// The forming candle, if any.
    pub(crate) fn current(&self) -> Option<&KLine> {
        self.current.as_ref()
    }

    /// Adds a trade; returns the candles it closed, oldest first (the
    /// previous candle, after flat ones for intervals without trades).
    pub(crate) fn on_trade(
        &mut self,
        price: Decimal,
        quantity: Decimal,
        time: Timestamp,
    ) -> Vec<KLine> {
        if time < self.first_full {
            return Vec::new();
        }
        let start = self.interval.truncate(time);
        if self.last.as_ref().is_some_and(|l| start <= l.start_time) {
            tracing::debug!(symbol = %self.symbol, %time, "late trade for an emitted candle");
            return Vec::new();
        }
        let (price, quantity) = (Price::new(price), Quantity::new(quantity));
        let quote = Amount::new(price.get() * quantity.get());
        let closed = match &mut self.current {
            Some(k) if k.start_time == start => {
                k.high = k.high.max(price);
                k.low = k.low.min(price);
                k.close = price;
                k.volume += quantity;
                k.quote_volume += quote;
                k.trade_count += 1;
                return Vec::new();
            }
            Some(k) if start < k.start_time => return Vec::new(),
            Some(_) => self.close(),
            None => Vec::new(),
        };
        self.current = Some(KLine {
            exchange: ExchangeId::Bullish,
            symbol: self.symbol.clone(),
            interval: self.interval,
            start_time: start,
            end_time: start + self.interval.duration() - Duration::from_millis(1),
            open: price,
            high: price,
            low: price,
            close: price,
            volume: quantity,
            quote_volume: quote,
            trade_count: 1,
            closed: false,
        });
        closed
    }

    /// Candles due at `now`, oldest first: the forming one once [`GRACE`]
    /// past its end, and flat ones for intervals that ended without trades.
    pub(crate) fn on_tick(&mut self, now: Timestamp) -> Vec<KLine> {
        let mut out = Vec::new();
        if self
            .current
            .as_ref()
            .is_some_and(|k| now > k.end_time + GRACE)
        {
            out = self.close();
        }
        let step = self.interval.duration();
        while let Some(last) = &self.last {
            let next = last.start_time + step;
            let live = self.current.as_ref().is_some_and(|c| c.start_time <= next);
            // `next` ends at `next + step - 1 ms`.
            if live || now < next + step + GRACE {
                break;
            }
            let flat = kline::flat(last, next);
            out.push(flat.clone());
            self.last = Some(flat);
        }
        out
    }

    /// Closes the forming candle, after flat candles for the intervals
    /// between the last closed one and it.
    fn close(&mut self) -> Vec<KLine> {
        let Some(mut k) = self.current.take() else {
            return Vec::new();
        };
        k.closed = true;
        let mut out = self
            .last
            .as_ref()
            .map(|l| kline::flat_between(l, k.start_time))
            .unwrap_or_default();
        out.push(k.clone());
        self.last = Some(k);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_millis(secs * 1000)
    }

    /// A whole minute.
    const BASE: i64 = 1_798_135_200;

    fn minutes(klines: &[KLine]) -> Vec<(i64, bool, Decimal, Decimal)> {
        klines
            .iter()
            .map(|k| {
                (
                    (k.start_time.as_millis() / 1000 - BASE) / 60,
                    k.closed,
                    k.close.get(),
                    k.volume.get(),
                )
            })
            .collect()
    }

    fn builder() -> KLineBuilder {
        // Connected 30 s into minute 0: minute 0 is partial and skipped.
        KLineBuilder::new(Symbol::new("BTCUSD"), Interval::M1, at(BASE + 30))
    }

    #[test]
    fn builds_exact_candles_from_trades() {
        let mut b = builder();
        assert!(b.on_trade(dec!(1), dec!(1), at(BASE + 40)).is_empty());
        assert!(b.current().is_none());
        assert!(b.on_tick(at(BASE + 63)).is_empty(), "nothing open yet");

        let m1 = BASE + 60;
        assert!(b.on_trade(dec!(100), dec!(1), at(m1 + 1)).is_empty());
        assert!(b.on_trade(dec!(105), dec!(2), at(m1 + 20)).is_empty());
        assert!(b.on_trade(dec!(95), dec!(1), at(m1 + 40)).is_empty());
        assert!(b.on_trade(dec!(101), dec!(0.5), at(m1 + 59)).is_empty());
        assert_eq!(b.current().unwrap().close.get(), dec!(101));
        // The first trade of the next minute closes the previous one.
        let closed = b.on_trade(dec!(102), dec!(1), at(m1 + 61));
        let [k] = closed.as_slice() else {
            panic!("{closed:?}")
        };
        assert!(k.closed);
        assert_eq!(
            (k.open.get(), k.high.get(), k.low.get(), k.close.get()),
            (dec!(100), dec!(105), dec!(95), dec!(101))
        );
        assert_eq!((k.volume.get(), k.trade_count), (dec!(4.5), 4));
        assert_eq!(
            k.quote_volume.get(),
            dec!(100) + dec!(210) + dec!(95) + dec!(50.5)
        );
        assert_eq!(k.end_time.as_millis(), (m1 + 60) * 1000 - 1);
        // A late trade for the closed minute is dropped.
        assert!(b.on_trade(dec!(1), dec!(1), at(m1 + 59)).is_empty());
        assert_eq!(b.current().unwrap().volume.get(), dec!(1));
    }

    #[test]
    fn candles_close_after_the_grace_and_quiet_minutes_come_flat() {
        let mut b = builder();
        b.on_trade(dec!(100), dec!(1), at(BASE + 61));
        // Minute 1 ends at BASE + 120; closed 2 s later.
        assert!(b.on_tick(at(BASE + 121)).is_empty());
        assert_eq!(
            minutes(&b.on_tick(at(BASE + 122) + Duration::from_millis(1))),
            [(1, true, dec!(100), dec!(1))]
        );
        // Minutes 2 and 3 pass without trades: flat once each has ended.
        assert!(b.on_tick(at(BASE + 181)).is_empty());
        assert_eq!(
            minutes(&b.on_tick(at(BASE + 243))),
            [(2, true, dec!(100), dec!(0)), (3, true, dec!(100), dec!(0))]
        );
        // A trade in minute 5 (minute 4 not flat yet): minute 4 comes flat
        // when 5 closes.
        b.on_trade(dec!(110), dec!(2), at(BASE + 301));
        assert!(b.on_tick(at(BASE + 301)).is_empty(), "minute 4 not over");
        assert_eq!(
            minutes(&b.on_trade(dec!(111), dec!(1), at(BASE + 361))),
            [(4, true, dec!(100), dec!(0)), (5, true, dec!(110), dec!(2))]
        );
    }

    #[test]
    fn no_flat_candles_before_the_first_real_one() {
        let mut b = builder();
        assert!(b.on_tick(at(BASE + 600)).is_empty());
        // Trades from minute 10 on: no flats for minutes 1..9.
        b.on_trade(dec!(5), dec!(1), at(BASE + 601));
        assert_eq!(
            minutes(&b.on_tick(at(BASE + 663))),
            [(10, true, dec!(5), dec!(1))]
        );
    }
}
