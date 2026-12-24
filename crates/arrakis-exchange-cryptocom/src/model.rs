//! Crypto.com Exchange v1 wire structs.
//!
//! REST and WebSocket share one envelope: `{"id", "method", "code",
//! "message", "result"}`, `code` 0 for success. Decimals are strings
//! (`"49262.02"`); times are milliseconds.

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

/// The REST envelope.
#[derive(Debug, Deserialize)]
pub(crate) struct Envelope<T> {
    #[serde(default)]
    pub code: i64,
    #[serde(default)]
    pub message: Option<String>,
    pub result: Option<T>,
}

/// A `result` that is a list under `data`.
#[derive(Debug, Deserialize)]
pub(crate) struct DataList<T> {
    pub data: Vec<T>,
}

/// One entry of `public/get-instruments`.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Instrument {
    /// `BTC_USDT` for a spot pair, `BTCUSD-PERP` for a perpetual.
    pub symbol: String,
    /// `CCY_PAIR` (spot), `PERPETUAL_SWAP` or `FUTURE`.
    pub inst_type: String,
    pub base_ccy: String,
    pub quote_ccy: String,
    /// Price decimals.
    pub quote_decimals: u32,
    pub price_tick_size: Decimal,
    pub qty_tick_size: Decimal,
    #[serde(default)]
    pub tradable: bool,
}

/// A candle, from REST `public/get-candlestick` and the `candlestick`
/// channel alike.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Candle {
    pub o: Decimal,
    pub h: Decimal,
    pub l: Decimal,
    pub c: Decimal,
    /// Base volume.
    pub v: Decimal,
    /// Start time (ms).
    pub t: i64,
}

// ---- WebSocket ----

/// Every market stream message: a channel message (`result`), a
/// subscription acknowledgement or error (`channel`, `code`, `message`), or
/// the server's `public/heartbeat`.
#[derive(Debug, Deserialize)]
pub(crate) struct WsMessage<'a> {
    /// The request id for answers to a request (subscription snapshots
    /// included), -1 for pushed updates, a timestamp for heartbeats.
    #[serde(default)]
    pub id: i64,
    #[serde(default, borrow)]
    pub method: Option<&'a str>,
    #[serde(default)]
    pub code: i64,
    #[serde(default)]
    pub message: Option<String>,
    /// On acknowledgements and errors: the subscription.
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default, borrow)]
    pub result: Option<WsResult<'a>>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsResult<'a> {
    pub instrument_name: String,
    /// `book.BTC_USDT.50`, `trade.BTC_USDT`, ...
    pub subscription: String,
    /// `book`, `book.update`, `trade`, `ticker` or `candlestick`.
    pub channel: &'a str,
    #[serde(borrow)]
    pub data: &'a RawValue,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsTrade {
    /// Trade id (a decimal number as a string).
    pub d: String,
    /// Trade time (ms).
    pub t: i64,
    pub p: Decimal,
    pub q: Decimal,
    /// Taker side: `BUY` or `SELL`.
    pub s: String,
}

/// The rolling 24-hour ticker. Prices are null without trades in the
/// window.
#[derive(Debug, Deserialize)]
pub(crate) struct WsTicker {
    #[serde(default)]
    pub h: Option<Decimal>,
    #[serde(default)]
    pub l: Option<Decimal>,
    /// Last trade price.
    #[serde(default)]
    pub a: Option<Decimal>,
    /// The 24-hour change as a fraction of the open (`0.0531` is +5.31%),
    /// rounded to four decimals. The docs call it the "price change".
    #[serde(default)]
    pub c: Option<Decimal>,
    /// Base volume.
    #[serde(default)]
    pub v: Decimal,
    /// Traded value in USD, whatever the quote.
    #[serde(default)]
    pub vv: Decimal,
    /// Publish time (ms).
    pub t: i64,
}

/// A `book` snapshot (`channel: "book"`) or update (`"book.update"`).
#[derive(Debug, Deserialize)]
pub(crate) struct WsBook {
    /// Snapshot levels.
    #[serde(default)]
    pub bids: Vec<WsLevel>,
    #[serde(default)]
    pub asks: Vec<WsLevel>,
    /// Update levels.
    #[serde(default)]
    pub update: Option<WsBookUpdate>,
    /// Publish time (ms).
    pub t: i64,
    /// Time of the last book change (ms), a few ms before `t`.
    #[serde(default)]
    pub tt: Option<i64>,
    /// This update's id.
    pub u: u64,
    /// The previous update's id (updates only).
    #[serde(default)]
    pub pu: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct WsBookUpdate {
    #[serde(default)]
    pub bids: Vec<WsLevel>,
    #[serde(default)]
    pub asks: Vec<WsLevel>,
}

/// `["price", "quantity", "orders"]`; quantity 0 removes the level.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct WsLevel {
    pub price: Decimal,
    pub qty: Decimal,
}

impl<'de> Deserialize<'de> for WsLevel {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let fields = Vec::<Decimal>::deserialize(d)?;
        match fields.as_slice() {
            [price, qty, ..] => Ok(Self {
                price: *price,
                qty: *qty,
            }),
            _ => Err(serde::de::Error::custom(
                "a book level needs price and quantity",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn levels_keep_their_digits() {
        let l: Vec<WsLevel> =
            serde_json::from_str(r#"[["49267.66","0.02320","1"],["49267.66","0","0"]]"#).unwrap();
        assert_eq!((l[0].price, l[0].qty), (dec!(49267.66), dec!(0.02320)));
        assert_eq!(l[0].qty.to_string(), "0.02320");
        assert!(l[1].qty.is_zero());
        assert!(serde_json::from_str::<WsLevel>(r#"["1"]"#).is_err());
    }

    #[test]
    fn candlestick_result() {
        let body = r#"{"id":-1,"method":"public/get-candlestick","code":0,"result":{"interval":"1m","data":[{"o":"48996.08","h":"49152.30","l":"48980.00","c":"49092.74","v":"1.51088","t":1798124220000}],"instrument_name":"BTC_USDT"}}"#;
        let e: Envelope<DataList<Candle>> = serde_json::from_str(body).unwrap();
        let c = &e.result.unwrap().data[0];
        assert_eq!(
            (c.t, c.c, c.v),
            (1798124220000, dec!(49092.74), dec!(1.51088))
        );
    }

    #[test]
    fn error_envelope() {
        let e: Envelope<DataList<Candle>> =
            serde_json::from_str(r#"{"code":40004,"message":"Invalid instrument_name"}"#).unwrap();
        assert_eq!(e.code, 40004);
        assert!(e.result.is_none());
    }
}
