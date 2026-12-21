//! Kraken wire structs.
//!
//! REST (`/0/public/...`) answers `{"error": [...], "result": ...}` with
//! decimals as strings. WebSocket v2 sends decimals as JSON numbers, which
//! are read from their text ([`decimal`]) so no precision is lost to `f64`.

use std::collections::BTreeMap;
use std::str::FromStr;

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

/// A decimal from a JSON number or string, read from its text.
pub(crate) fn decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    let raw = Box::<RawValue>::deserialize(d)?;
    parse_decimal(raw.get()).map_err(serde::de::Error::custom)
}

pub(crate) fn parse_decimal(text: &str) -> Result<Decimal, String> {
    let text = text.trim().trim_matches('"');
    Decimal::from_str(text)
        .or_else(|_| Decimal::from_scientific(text))
        .map_err(|e| format!("bad decimal {text:?}: {e}"))
}

/// The REST envelope.
#[derive(Debug, Deserialize)]
pub(crate) struct Envelope<T> {
    #[serde(default)]
    pub error: Vec<String>,
    pub result: Option<T>,
}

/// One entry of `AssetPairs?assetVersion=1`, keyed by the pair's name
/// (`BTC/USD`), the same name WebSocket v2 and `OHLC` take.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AssetPair {
    pub base: String,
    pub quote: String,
    /// Price decimals; also the precision of book checksums.
    pub pair_decimals: u32,
    /// Quantity decimals; also the precision of book checksums.
    pub lot_decimals: u32,
    #[serde(default)]
    pub ordermin: Option<Decimal>,
    #[serde(default)]
    pub costmin: Option<Decimal>,
    #[serde(default)]
    pub tick_size: Option<Decimal>,
    #[serde(default)]
    pub status: Option<String>,
}

pub(crate) type AssetPairs = BTreeMap<String, AssetPair>;

/// `OHLC` result: the pair's rows, plus `last` (the id for paging, unused).
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(crate) enum OhlcField {
    Rows(Vec<OhlcRow>),
    Other(serde::de::IgnoredAny),
}

/// `[time (s), open, high, low, close, vwap, volume, count]`.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct OhlcRow(
    pub i64,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub u64,
);

// ---- WebSocket v2 ----

/// Every v2 message: a channel message (`channel`, `type`, `data`) or a
/// method response (`method`, `success`, `error`, `result`).
#[derive(Debug, Deserialize)]
pub(crate) struct WsMessage<'a> {
    #[serde(default, borrow)]
    pub channel: Option<&'a str>,
    #[serde(default, rename = "type", borrow)]
    pub kind: Option<&'a str>,
    #[serde(default, borrow)]
    pub data: Option<&'a RawValue>,
    #[serde(default, borrow)]
    pub method: Option<&'a str>,
    #[serde(default)]
    pub success: Option<bool>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub symbol: Option<String>,
    #[serde(default)]
    pub result: Option<WsResult>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsResult {
    #[serde(default)]
    pub symbol: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsOhlc {
    pub symbol: String,
    #[serde(deserialize_with = "decimal")]
    pub open: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub high: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub low: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub close: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub vwap: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub volume: Decimal,
    pub trades: u64,
    pub interval_begin: String,
    /// Minutes.
    pub interval: u32,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsTrade {
    pub symbol: String,
    pub side: String,
    #[serde(deserialize_with = "decimal")]
    pub price: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub qty: Decimal,
    pub trade_id: u64,
    pub timestamp: String,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsTicker {
    pub symbol: String,
    #[serde(deserialize_with = "decimal")]
    pub last: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub volume: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub vwap: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub low: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub high: Decimal,
    /// `last` minus the price 24 hours ago.
    #[serde(deserialize_with = "decimal")]
    pub change: Decimal,
    #[serde(default)]
    pub trades: u64,
    /// Present on updates and snapshots since v2.0.10; else the receive time.
    #[serde(default)]
    pub timestamp: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsBook {
    pub symbol: String,
    #[serde(default)]
    pub bids: Vec<WsLevel>,
    #[serde(default)]
    pub asks: Vec<WsLevel>,
    pub checksum: u32,
    #[serde(default)]
    pub timestamp: Option<String>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
pub(crate) struct WsLevel {
    #[serde(deserialize_with = "decimal")]
    pub price: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub qty: Decimal,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn decimals_keep_their_digits() {
        let l: WsLevel = serde_json::from_str(r#"{"price":45014.7,"qty":0.00006000}"#).unwrap();
        assert_eq!((l.price, l.qty), (dec!(45014.7), dec!(0.00006000)));
        assert_eq!(l.qty.to_string(), "0.00006000");
        let l: WsLevel = serde_json::from_str(r#"{"price":"1.5","qty":1e-8}"#).unwrap();
        assert_eq!((l.price, l.qty), (dec!(1.5), dec!(0.00000001)));
    }

    #[test]
    fn ohlc_result() {
        let body = r#"{"error":[],"result":{"BTC/USD":[[1797830340,"45540.4","45554.4","45526.4","45530.8","45547.7","0.41863207",59]],"last":1797873480}}"#;
        let e: Envelope<BTreeMap<String, OhlcField>> = serde_json::from_str(body).unwrap();
        let result = e.result.unwrap();
        let OhlcField::Rows(rows) = &result["BTC/USD"] else {
            panic!()
        };
        assert_eq!(
            (rows[0].0, rows[0].4, rows[0].7),
            (1797830340, dec!(45530.8), 59)
        );
        assert!(matches!(result["last"], OhlcField::Other(_)));
    }
}
