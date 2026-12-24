//! HTX wire structs.
//!
//! REST answers `{"status": "ok", "data": ...}` or `{"status": "error",
//! "err-code": ..., "err-msg": ...}`. Both REST and WebSocket send decimals
//! as JSON numbers, some in exponent form (`3.06E-4`, `2.2736E8`), others
//! with the digits of a binary float sum (`7.8123474699481825`); they are
//! read from their text ([`decimal`]) so no precision is lost to `f64`.

use std::str::FromStr;

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

/// A decimal from a JSON number or string, read from its text.
pub(crate) fn decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    let raw = Box::<RawValue>::deserialize(d)?;
    parse_decimal(raw.get()).map_err(serde::de::Error::custom)
}

/// [`decimal`] for an optional field (absent or `null`).
pub(crate) fn opt_decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Decimal>, D::Error> {
    let raw = Option::<Box<RawValue>>::deserialize(d)?;
    match raw {
        Some(raw) if raw.get() != "null" => parse_decimal(raw.get())
            .map(Some)
            .map_err(serde::de::Error::custom),
        _ => Ok(None),
    }
}

pub(crate) fn parse_decimal(text: &str) -> Result<Decimal, String> {
    let text = text.trim().trim_matches('"');
    if text.contains(['e', 'E']) {
        return Decimal::from_scientific(text).map_err(|e| format!("bad decimal {text:?}: {e}"));
    }
    // More than 28 significant digits (a float sum printed in full) are
    // rounded, not refused.
    Decimal::from_str(text).map_err(|e| format!("bad decimal {text:?}: {e}"))
}

/// A `[price, quantity]` level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Level(pub Decimal, pub Decimal);

impl<'de> Deserialize<'de> for Level {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let [price, qty] = <[Box<RawValue>; 2]>::deserialize(d)?;
        let price = parse_decimal(price.get()).map_err(serde::de::Error::custom)?;
        let qty = parse_decimal(qty.get()).map_err(serde::de::Error::custom)?;
        Ok(Self(price, qty))
    }
}

/// The REST envelope.
#[derive(Debug, Deserialize)]
pub(crate) struct Envelope<T> {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default, rename = "err-code")]
    pub err_code: Option<String>,
    #[serde(default, rename = "err-msg")]
    pub err_msg: Option<String>,
    pub data: Option<T>,
}

/// One entry of `GET /v1/common/symbols`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct SymbolInfo {
    pub symbol: String,
    pub base_currency: String,
    pub quote_currency: String,
    pub price_precision: u32,
    pub amount_precision: u32,
    /// `online`, `offline`, `suspend` or `pre-online`.
    pub state: String,
    #[serde(default)]
    pub api_trading: Option<String>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub min_order_amt: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub max_order_amt: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub limit_order_min_order_amt: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub limit_order_max_order_amt: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub min_order_value: Option<Decimal>,
}

/// A candle, from REST `GET /market/history/kline` (`data`) and the
/// `kline` channel (`tick`).
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Candle {
    /// Start, in seconds.
    pub id: i64,
    #[serde(deserialize_with = "decimal")]
    pub open: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub close: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub low: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub high: Decimal,
    /// Base volume.
    #[serde(deserialize_with = "decimal")]
    pub amount: Decimal,
    /// Quote volume.
    #[serde(deserialize_with = "decimal")]
    pub vol: Decimal,
    #[serde(default)]
    pub count: u64,
}

// ---- WebSocket ----

/// Every WebSocket message (after GZIP decoding): a heartbeat (`ping`), a
/// subscription acknowledgement (`id`, `status`, `subbed`), the answer to a
/// `req` (`id`, `status`, `rep`, `data`), an error (`status: "error"`), or
/// a channel push (`ch`, `ts`, `tick`).
#[derive(Debug, Deserialize)]
pub(crate) struct WsMessage<'a> {
    #[serde(default)]
    pub ping: Option<u64>,
    #[serde(default, borrow)]
    pub ch: Option<&'a str>,
    #[serde(default)]
    pub ts: Option<i64>,
    #[serde(default, borrow)]
    pub tick: Option<&'a RawValue>,
    #[serde(default, borrow)]
    pub id: Option<&'a str>,
    #[serde(default, borrow)]
    pub status: Option<&'a str>,
    #[serde(default, borrow)]
    pub subbed: Option<&'a str>,
    #[serde(default, borrow)]
    pub rep: Option<&'a str>,
    #[serde(default, borrow)]
    pub data: Option<&'a RawValue>,
    #[serde(default, rename = "err-code")]
    pub err_code: Option<String>,
    #[serde(default, rename = "err-msg")]
    pub err_msg: Option<String>,
}

/// `market.$symbol.trade.detail` tick.
#[derive(Debug, Deserialize)]
pub(crate) struct WsTrades {
    pub data: Vec<WsTrade>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WsTrade {
    /// The unique trade id. (`id` is a longer one that does not fit 64
    /// bits.)
    pub trade_id: u64,
    pub ts: i64,
    #[serde(deserialize_with = "decimal")]
    pub amount: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub price: Decimal,
    /// The taker's side, `buy` or `sell`.
    pub direction: String,
}

/// `market.$symbol.bbo` tick.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WsBbo {
    #[serde(deserialize_with = "decimal")]
    pub ask: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub ask_size: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub bid: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub bid_size: Decimal,
    pub quote_time: i64,
}

/// `market.$symbol.detail` tick: the rolling 24 hours.
#[derive(Debug, Deserialize)]
pub(crate) struct WsDetail {
    #[serde(deserialize_with = "decimal")]
    pub open: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub close: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub low: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub high: Decimal,
    /// Base volume.
    #[serde(deserialize_with = "decimal")]
    pub amount: Decimal,
    /// Quote volume.
    #[serde(deserialize_with = "decimal")]
    pub vol: Decimal,
    #[serde(default)]
    pub count: u64,
}

/// `market.$symbol.mbp.$levels`: an incremental update (`tick`) or, as the
/// answer to a `req`, the full book (`data`, without `prevSeqNum`).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WsMbp {
    pub seq_num: u64,
    #[serde(default)]
    pub prev_seq_num: Option<u64>,
    #[serde(default)]
    pub bids: Vec<Level>,
    #[serde(default)]
    pub asks: Vec<Level>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn decimals_keep_their_digits() {
        let l: Level = serde_json::from_str("[49074.21,3.06E-4]").unwrap();
        assert_eq!(l, Level(dec!(49074.21), dec!(0.000306)));
        let l: Level = serde_json::from_str("[1.0,0.00006000]").unwrap();
        assert_eq!(l.1.to_string(), "0.00006000");
        assert_eq!(
            parse_decimal("2.2736750741875315E8").unwrap(),
            dec!(227367507.41875315)
        );
        assert_eq!(
            parse_decimal("7.8123474699481825").unwrap(),
            dec!(7.8123474699481825)
        );
        // Too many digits for a Decimal: rounded, not refused.
        let long = parse_decimal("1234567890.123456789012345678901234").unwrap();
        assert!((long - dec!(1234567890.1234567890123456789)).abs() < dec!(0.000000001));
    }

    #[test]
    fn symbols() {
        let body = r#"{"status":"ok","data":[{"base-currency":"btc","quote-currency":"usdt","price-precision":2,"amount-precision":6,"symbol-partition":"main","symbol":"btcusdt","state":"online","value-precision":8,"min-order-amt":1e-05,"max-order-amt":1000,"min-order-value":1,"limit-order-min-order-amt":1e-05,"limit-order-max-order-amt":1000,"api-trading":"enabled","tags":"activities"}]}"#;
        let e: Envelope<Vec<SymbolInfo>> = serde_json::from_str(body).unwrap();
        let s = &e.data.unwrap()[0];
        assert_eq!(
            (s.symbol.as_str(), s.price_precision, s.amount_precision),
            ("btcusdt", 2, 6)
        );
        assert_eq!(
            (s.min_order_amt, s.min_order_value),
            (Some(dec!(0.00001)), Some(dec!(1)))
        );
    }

    #[test]
    fn errors() {
        let body = r#"{"ts":1798124511581,"status":"error","err-code":"invalid-parameter","err-msg":"invalid symbol"}"#;
        let e: Envelope<Vec<Candle>> = serde_json::from_str(body).unwrap();
        assert_eq!(e.status.as_deref(), Some("error"));
        assert_eq!(e.err_code.as_deref(), Some("invalid-parameter"));
        assert!(e.data.is_none());
    }
}
