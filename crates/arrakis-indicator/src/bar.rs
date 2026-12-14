use arrakis_types::{KLine, Price};
use rust_decimal::prelude::ToPrimitive;

/// Converts a price to `f64` for indicator math. Decimals always fit, so
/// this only loses precision beyond ~15 significant digits.
pub fn to_f64(price: Price) -> f64 {
    price.get().to_f64().unwrap_or(f64::NAN)
}

/// OHLCV of one candle, in `f64`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bar {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

impl Bar {
    pub const fn new(open: f64, high: f64, low: f64, close: f64, volume: f64) -> Self {
        Self {
            open,
            high,
            low,
            close,
            volume,
        }
    }
}

impl From<&KLine> for Bar {
    fn from(k: &KLine) -> Self {
        Self {
            open: to_f64(k.open),
            high: to_f64(k.high),
            low: to_f64(k.low),
            close: to_f64(k.close),
            volume: k.volume.get().to_f64().unwrap_or(f64::NAN),
        }
    }
}
