use serde::{Deserialize, Serialize};

use crate::{Amount, ExchangeId, Interval, Price, Quantity, Symbol, Timestamp};

/// One candlestick.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KLine {
    pub exchange: ExchangeId,
    pub symbol: Symbol,
    pub interval: Interval,
    pub start_time: Timestamp,
    /// Inclusive: `start_time + interval - 1ms`, as Binance reports it.
    pub end_time: Timestamp,
    pub open: Price,
    pub high: Price,
    pub low: Price,
    pub close: Price,
    pub volume: Quantity,
    pub quote_volume: Amount,
    pub trade_count: u64,
    /// False while the candle is still forming.
    pub closed: bool,
}

impl KLine {
    pub fn is_bullish(&self) -> bool {
        self.close > self.open
    }

    /// Typical price, `(high + low + close) / 3`.
    pub fn typical_price(&self) -> Price {
        (self.high + self.low + self.close) / rust_decimal::Decimal::from(3)
    }
}
