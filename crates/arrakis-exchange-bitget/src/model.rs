//! Bitget API v2 and WebSocket wire formats.
//!
//! Bitget sends numbers, timestamps and ids as JSON strings, and an absent
//! value is often `""` rather than `null`: optional fields go through
//! [`opt_decimal`] and [`opt_string`].

use std::str::FromStr;

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::Value;

/// The `{code, msg, data}` envelope of every REST response; `code` is
/// `"00000"` on success.
#[derive(Debug, Deserialize)]
pub struct Envelope {
    pub code: String,
    #[serde(default)]
    pub msg: String,
    #[serde(default)]
    pub data: Value,
}

pub const SUCCESS: &str = "00000";

/// A string or number holding an integer: timestamps and precisions.
pub(crate) fn int<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    match Value::deserialize(d)? {
        Value::String(s) => s.parse().map_err(serde::de::Error::custom),
        Value::Number(n) => n
            .as_i64()
            .ok_or_else(|| serde::de::Error::custom(format!("not an integer: {n}"))),
        other => Err(serde::de::Error::custom(format!(
            "expected an integer, got {other}"
        ))),
    }
}

/// A decimal that may be missing, `null` or `""`.
pub(crate) fn opt_decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Decimal>, D::Error> {
    match Option::<Value>::deserialize(d)? {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if s.is_empty() => Ok(None),
        Some(Value::String(s)) => Decimal::from_str(&s)
            .or_else(|_| Decimal::from_scientific(&s))
            .map(Some)
            .map_err(serde::de::Error::custom),
        Some(Value::Number(n)) => Decimal::from_str(&n.to_string())
            .or_else(|_| Decimal::from_scientific(&n.to_string()))
            .map(Some)
            .map_err(serde::de::Error::custom),
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected a decimal, got {other}"
        ))),
    }
}

/// A string that may be missing, `null` or `""`; ids also arrive as numbers.
pub(crate) fn opt_string<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    match Option::<Value>::deserialize(d)? {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if s.is_empty() || s == "0" => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(Value::Number(n)) if n.as_u64() == Some(0) => Ok(None),
        Some(Value::Number(n)) => Ok(Some(n.to_string())),
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected a string, got {other}"
        ))),
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SymbolInfo {
    pub symbol: String,
    pub base_coin: String,
    pub quote_coin: String,
    pub min_trade_amount: Decimal,
    pub max_trade_amount: Decimal,
    #[serde(deserialize_with = "int")]
    pub price_precision: i64,
    #[serde(deserialize_with = "int")]
    pub quantity_precision: i64,
    /// Minimum order value, in USDT whatever the quote currency.
    #[serde(rename = "minTradeUSDT")]
    pub min_trade_usdt: Decimal,
    /// `online`, `gray` (not yet open) or `offline`.
    pub status: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerTime {
    #[serde(deserialize_with = "int")]
    pub server_time: i64,
}

/// `[ts, open, high, low, close, base volume, quote volume, usdt volume]`,
/// all strings; the same row on REST and the `candle*` channels.
pub type CandleRow = Vec<Decimal>;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Asset {
    pub coin: String,
    pub available: Decimal,
    /// Held by open orders.
    pub frozen: Decimal,
    /// Held for other reasons (e.g. fiat merchant deposits).
    pub locked: Decimal,
}

/// An order from `/api/v2/spot/trade/unfilled-orders` (and
/// `history-orders`).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestOrder {
    pub symbol: String,
    #[serde(deserialize_with = "opt_string")]
    pub order_id: Option<String>,
    #[serde(default, rename = "clientOid", deserialize_with = "opt_string")]
    pub client_oid: Option<String>,
    /// Limit price; `unfilled-orders` has no `price` and puts it here.
    #[serde(default, deserialize_with = "opt_decimal")]
    pub price: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub price_avg: Option<Decimal>,
    /// Base quantity, except for market buys: quote amount.
    pub size: Decimal,
    pub order_type: String,
    pub side: String,
    pub status: String,
    /// Executed base quantity.
    #[serde(default, deserialize_with = "opt_decimal")]
    pub base_volume: Option<Decimal>,
    /// Executed quote amount.
    #[serde(default, deserialize_with = "opt_decimal")]
    pub quote_volume: Option<Decimal>,
    #[serde(rename = "cTime", deserialize_with = "int")]
    pub c_time: i64,
    #[serde(rename = "uTime", deserialize_with = "int")]
    pub u_time: i64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderRef {
    #[serde(deserialize_with = "opt_string")]
    pub order_id: Option<String>,
    #[serde(default, rename = "clientOid", deserialize_with = "opt_string")]
    pub client_oid: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchCancel {
    #[serde(default)]
    pub success_list: Vec<OrderRef>,
    #[serde(default)]
    pub failure_list: Vec<BatchFailure>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchFailure {
    #[serde(default, deserialize_with = "opt_string")]
    pub order_id: Option<String>,
    #[serde(default)]
    pub error_msg: String,
}

// ---- WebSocket ----

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsArg {
    #[serde(default)]
    pub channel: String,
    #[serde(default)]
    pub inst_id: String,
}

/// Every non-`pong` WebSocket message: an operation result (`event`) or
/// channel data (`action` + `data`).
#[derive(Debug, Deserialize)]
pub struct WsMessage {
    #[serde(default)]
    pub event: Option<String>,
    #[serde(default)]
    pub code: Option<Value>,
    #[serde(default)]
    pub msg: Option<String>,
    #[serde(default)]
    pub action: Option<String>,
    #[serde(default)]
    pub arg: Option<WsArg>,
    #[serde(default)]
    pub data: Value,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WsBook {
    pub asks: Vec<(Decimal, Decimal)>,
    pub bids: Vec<(Decimal, Decimal)>,
    #[serde(deserialize_with = "int")]
    pub ts: i64,
}

/// A `books` (full depth) push. Prices and sizes stay as sent: the
/// checksum is computed over the original strings.
#[derive(Debug, Clone, Deserialize)]
pub struct WsDepth {
    #[serde(default)]
    pub asks: Vec<(String, String)>,
    #[serde(default)]
    pub bids: Vec<(String, String)>,
    #[serde(deserialize_with = "int")]
    pub ts: i64,
    /// Increases with every change of the book.
    #[serde(default)]
    pub seq: Option<u64>,
    /// The `seq` of the previous push; 0 in a snapshot. Sent, not documented.
    #[serde(default)]
    pub pseq: Option<u64>,
    /// CRC32 of the top 25 levels, when sent (documented for v1, absent
    /// from v2 pushes at the time of writing).
    #[serde(default)]
    pub checksum: Option<i64>,
}

/// A `ticker` push: rolling 24 hours.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsTicker {
    pub last_pr: Decimal,
    pub open24h: Decimal,
    pub high24h: Decimal,
    pub low24h: Decimal,
    pub base_volume: Decimal,
    pub quote_volume: Decimal,
    #[serde(deserialize_with = "int")]
    pub ts: i64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsTrade {
    #[serde(deserialize_with = "int")]
    pub ts: i64,
    pub price: Decimal,
    pub size: Decimal,
    /// Taker side.
    pub side: String,
    pub trade_id: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsBalance {
    pub coin: String,
    pub available: Decimal,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub frozen: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub locked: Option<Decimal>,
}

/// An `orders` channel entry: the order, plus the fill that caused the
/// update when there is one.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsOrder {
    pub inst_id: String,
    #[serde(deserialize_with = "opt_string")]
    pub order_id: Option<String>,
    #[serde(default, rename = "clientOid", deserialize_with = "opt_string")]
    pub client_oid: Option<String>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub price: Option<Decimal>,
    /// Base quantity, except for market buys: quote amount.
    pub new_size: Decimal,
    pub order_type: String,
    #[serde(default)]
    pub force: Option<String>,
    pub side: String,
    pub status: String,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub acc_base_volume: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub price_avg: Option<Decimal>,
    #[serde(rename = "cTime", deserialize_with = "int")]
    pub c_time: i64,
    #[serde(rename = "uTime", deserialize_with = "int")]
    pub u_time: i64,
    // The fill, when this update comes from one.
    #[serde(default, deserialize_with = "opt_string")]
    pub trade_id: Option<String>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub fill_price: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub base_volume: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_string")]
    pub fill_time: Option<String>,
    /// Negative: what the fill cost.
    #[serde(default, deserialize_with = "opt_decimal")]
    pub fill_fee: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_string")]
    pub fill_fee_coin: Option<String>,
    /// `M` (maker) or `T` (taker).
    #[serde(default, deserialize_with = "opt_string")]
    pub trade_scope: Option<String>,
}
