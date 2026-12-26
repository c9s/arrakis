//! Coinbase Exchange wire formats.
//!
//! REST sends decimals as strings; the WebSocket feed as strings too, but
//! bbgo's recorded feed samples have plain numbers, so every decimal here
//! accepts both.

use std::str::FromStr;

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::Value;

fn parse_decimal(v: &Value) -> Result<Option<Decimal>, String> {
    let text = match v {
        Value::Null => return Ok(None),
        Value::String(s) if s.is_empty() => return Ok(None),
        Value::String(s) => s.clone(),
        // Shortest round-trip text, so 0.1 stays 0.1.
        Value::Number(n) => n.to_string(),
        other => return Err(format!("expected a decimal, got {other}")),
    };
    Decimal::from_str(&text)
        .or_else(|_| Decimal::from_scientific(&text))
        .map(Some)
        .map_err(|e| format!("bad decimal {text:?}: {e}"))
}

/// A decimal given as a string or a number; missing, null or `""` is zero.
pub(crate) fn decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    let v = Value::deserialize(d)?;
    parse_decimal(&v)
        .map(Option::unwrap_or_default)
        .map_err(serde::de::Error::custom)
}

/// Like [`decimal`], but keeps "absent" apart from zero.
pub(crate) fn opt_decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Decimal>, D::Error> {
    let v = Value::deserialize(d)?;
    parse_decimal(&v).map_err(serde::de::Error::custom)
}

/// `GET /products`.
#[derive(Debug, Clone, Deserialize)]
pub struct Product {
    pub id: String,
    pub base_currency: String,
    pub quote_currency: String,
    #[serde(deserialize_with = "decimal")]
    pub quote_increment: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub base_increment: Decimal,
    #[serde(default, deserialize_with = "decimal")]
    pub min_market_funds: Decimal,
    pub status: String,
    #[serde(default)]
    pub trading_disabled: bool,
    #[serde(default)]
    pub cancel_only: bool,
}

/// `GET /time`.
#[derive(Debug, Deserialize)]
pub struct ServerTime {
    /// Seconds, with a fraction.
    pub epoch: f64,
}

/// `GET /accounts`: one per currency.
#[derive(Debug, Clone, Deserialize)]
pub struct Account {
    pub id: String,
    pub currency: String,
    #[serde(deserialize_with = "decimal")]
    pub balance: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub hold: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub available: Decimal,
}

/// An order as `GET /orders`, `GET /orders/{id}` and `POST /orders` return
/// it.
#[derive(Debug, Clone, Deserialize)]
pub struct RestOrder {
    pub id: String,
    pub product_id: String,
    pub side: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub price: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub size: Option<Decimal>,
    #[serde(default)]
    pub time_in_force: Option<String>,
    #[serde(default)]
    pub post_only: bool,
    /// `loss` or `entry`, for stop orders.
    #[serde(default)]
    pub stop: Option<String>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub stop_price: Option<Decimal>,
    pub created_at: String,
    #[serde(default)]
    pub done_at: Option<String>,
    #[serde(default)]
    pub done_reason: Option<String>,
    #[serde(default, deserialize_with = "decimal")]
    pub filled_size: Decimal,
    pub status: String,
    #[serde(default)]
    pub client_oid: Option<String>,
}

/// `GET /products/{id}/candles` row: `[time (s), low, high, open, close,
/// volume]`, newest first.
pub type CandleRow = (i64, f64, f64, f64, f64, f64);

/// `{"message": "..."}`, the body of every failed request.
#[derive(Debug, Deserialize)]
pub struct ErrorBody {
    pub message: String,
}

/// The fields every feed message shares.
#[derive(Debug, Deserialize)]
pub struct Envelope<'a> {
    #[serde(rename = "type", borrow)]
    pub kind: &'a str,
}

#[derive(Debug, Deserialize)]
pub struct WsError {
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub reason: String,
}

#[derive(Debug, Deserialize)]
pub struct WsTicker {
    pub product_id: String,
    #[serde(deserialize_with = "decimal")]
    pub best_bid: Decimal,
    #[serde(default, deserialize_with = "decimal")]
    pub best_bid_size: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub best_ask: Decimal,
    #[serde(default, deserialize_with = "decimal")]
    pub best_ask_size: Decimal,
    #[serde(default)]
    pub time: Option<String>,
    /// The rolling 24h figures; absent from bbgo's older recordings.
    #[serde(default, deserialize_with = "opt_decimal")]
    pub price: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub open_24h: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub high_24h: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub low_24h: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub volume_24h: Option<Decimal>,
}

/// `level2_batch`: the whole book, `[price, size]` per level, best first.
#[derive(Debug, Deserialize)]
pub struct WsL2Snapshot<'a> {
    #[serde(borrow)]
    pub product_id: &'a str,
    #[serde(borrow)]
    pub bids: Vec<(&'a str, &'a str)>,
    #[serde(borrow)]
    pub asks: Vec<(&'a str, &'a str)>,
    #[serde(default, borrow)]
    pub time: Option<&'a str>,
}

/// `level2_batch`: changed levels, `[side, price, size]`; size 0 removes.
#[derive(Debug, Deserialize)]
pub struct WsL2Update<'a> {
    #[serde(borrow)]
    pub product_id: &'a str,
    #[serde(borrow)]
    pub changes: Vec<(&'a str, &'a str, &'a str)>,
    #[serde(default, borrow)]
    pub time: Option<&'a str>,
}

/// A trade, on the public `matches` channel and the private `user`
/// channel. `side` is the maker order's side.
#[derive(Debug, Deserialize)]
pub struct WsMatch {
    pub product_id: String,
    pub trade_id: u64,
    pub maker_order_id: String,
    pub taker_order_id: String,
    pub time: String,
    #[serde(deserialize_with = "decimal")]
    pub size: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub price: Decimal,
    pub side: String,
    /// Present on the user channel when we were the taker.
    #[serde(default)]
    pub taker_user_id: Option<String>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub taker_fee_rate: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub maker_fee_rate: Option<Decimal>,
}

#[derive(Debug, Deserialize)]
pub struct WsReceived {
    pub product_id: String,
    pub order_id: String,
    #[serde(rename = "client-oid", default)]
    pub client_oid: Option<String>,
    pub order_type: String,
    pub side: String,
    pub time: String,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub size: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub price: Option<Decimal>,
}

#[derive(Debug, Deserialize)]
pub struct WsOpen {
    pub order_id: String,
    pub time: String,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub remaining_size: Option<Decimal>,
}

#[derive(Debug, Deserialize)]
pub struct WsDone {
    pub order_id: String,
    pub time: String,
    /// `filled` or `canceled`.
    pub reason: String,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub remaining_size: Option<Decimal>,
}

#[derive(Debug, Deserialize)]
pub struct WsChange {
    pub order_id: String,
    pub time: String,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub new_size: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub new_price: Option<Decimal>,
}

/// A stop order accepted and waiting for its trigger.
#[derive(Debug, Deserialize)]
pub struct WsActivate {
    pub product_id: String,
    pub order_id: String,
    #[serde(default)]
    pub client_oid: Option<String>,
    pub side: String,
    /// `loss` or `entry`.
    pub stop_type: String,
    #[serde(deserialize_with = "decimal")]
    pub stop_price: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub size: Decimal,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub limit_price: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub price: Option<Decimal>,
    /// Seconds since the epoch, as a decimal string.
    #[serde(default)]
    pub timestamp: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct WsBalance {
    pub currency: String,
    #[serde(deserialize_with = "decimal")]
    pub holds: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub available: Decimal,
}
