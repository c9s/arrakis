//! Klines built from the `matches` feed: Coinbase has no candle channel.
//!
//! Every trade is on the feed, so the candles are exact, with two rules:
//! the interval the stream connected in is skipped (its earlier trades were
//! missed), and an interval closes when a trade of a later one arrives or
//! [`GRACE`] after its end, whichever is first. Intervals without trades
//! produce no candle, as with Coinbase's REST candles.

use std::time::Duration;

use arrakis_types::{Amount, ExchangeId, Interval, KLine, Price, Quantity, Symbol, Timestamp};
use rust_decimal::Decimal;

/// How long after an interval ends its last trades may still arrive.
pub(crate) const GRACE: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub(crate) struct KLineBuilder {
    symbol: Symbol,
    interval: Interval,
    /// Trades before this belong to the partial first interval.
    first_full: Timestamp,
    current: Option<KLine>,
    /// Start of the last interval emitted; later trades for it are late.
    last_closed: Option<Timestamp>,
}

fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

impl KLineBuilder {
    pub(crate) fn new(symbol: Symbol, interval: Interval, connected_at: Timestamp) -> Self {
        let start = interval.truncate(connected_at);
        Self {
            symbol,
            interval,
            first_full: Timestamp::from_millis(start.as_millis() + millis(interval.duration())),
            current: None,
            last_closed: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    /// Adds a trade; returns the previous candle if this trade closed it.
    pub(crate) fn on_trade(
        &mut self,
        price: Decimal,
        quantity: Decimal,
        time: Timestamp,
    ) -> Option<KLine> {
        if time < self.first_full {
            return None;
        }
        let start = self.interval.truncate(time);
        if self.last_closed.is_some_and(|closed| start <= closed) {
            tracing::debug!(symbol = %self.symbol, %time, "late trade for an emitted candle");
            return None;
        }
        let closed = match &mut self.current {
            Some(k) if k.start_time == start => {
                k.high = k.high.max(Price::new(price));
                k.low = k.low.min(Price::new(price));
                k.close = Price::new(price);
                k.volume += Quantity::new(quantity);
                k.quote_volume += Amount::new(price * quantity);
                k.trade_count += 1;
                return None;
            }
            Some(k) if start < k.start_time => return None,
            _ => self.close(),
        };
        let end = start.as_millis() + millis(self.interval.duration()) - 1;
        self.current = Some(KLine {
            exchange: ExchangeId::Coinbase,
            symbol: self.symbol.clone(),
            interval: self.interval,
            start_time: start,
            end_time: Timestamp::from_millis(end),
            open: Price::new(price),
            high: Price::new(price),
            low: Price::new(price),
            close: Price::new(price),
            volume: Quantity::new(quantity),
            quote_volume: Amount::new(price * quantity),
            trade_count: 1,
            closed: false,
        });
        closed
    }

    /// Closes the current candle once `now` is [`GRACE`] past its end.
    pub(crate) fn on_tick(&mut self, now: Timestamp) -> Option<KLine> {
        let due = self
            .current
            .as_ref()
            .is_some_and(|k| now.as_millis() > k.end_time.as_millis() + millis(GRACE));
        if due { self.close() } else { None }
    }

    fn close(&mut self) -> Option<KLine> {
        let mut k = self.current.take()?;
        k.closed = true;
        self.last_closed = Some(k.start_time);
        Some(k)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_millis(secs * 1000)
    }

    #[test]
    fn builds_exact_candles_from_trades() {
        // Connected at 10:00:30: the 10:00 minute is partial and skipped.
        let base = 1_700_000_400; // a whole minute
        let mut b = KLineBuilder::new(Symbol::new("BTCUSD"), Interval::M1, at(base + 30));
        assert_eq!(b.on_trade(dec!(1), dec!(1), at(base + 40)), None);
        assert_eq!(b.on_tick(at(base + 63)), None, "nothing open yet");

        let m1 = base + 60;
        assert_eq!(b.on_trade(dec!(100), dec!(1), at(m1 + 1)), None);
        assert_eq!(b.on_trade(dec!(105), dec!(2), at(m1 + 20)), None);
        assert_eq!(b.on_trade(dec!(95), dec!(1), at(m1 + 40)), None);
        assert_eq!(b.on_trade(dec!(101), dec!(0.5), at(m1 + 59)), None);
        // The first trade of the next minute closes the previous one.
        let k = b
            .on_trade(dec!(102), dec!(1), at(m1 + 61))
            .expect("closed candle");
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
        assert_eq!(k.start_time, at(m1));
        assert_eq!(k.end_time.as_millis(), (m1 + 60) * 1000 - 1);

        // No trade after the minute: the timer closes it after the grace.
        let m2 = m1 + 60;
        assert_eq!(b.on_tick(at(m2 + 61)), None, "within the grace");
        let k = b.on_tick(at(m2 + 63)).expect("closed by the timer");
        assert_eq!((k.open.get(), k.trade_count), (dec!(102), 1));
        // A straggler for the closed minute is dropped, not re-emitted.
        assert_eq!(b.on_trade(dec!(1), dec!(1), at(m2 + 59)), None);
        assert_eq!(b.on_tick(at(m2 + 200)), None);
    }
}
