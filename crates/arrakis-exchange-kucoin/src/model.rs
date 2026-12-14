//! KuCoin REST and WebSocket wire formats. KuCoin sends every number as a
//! string; timestamps are integers in milliseconds, except the WebSocket
//! `ts`, `orderTime` and match `time`, which are nanoseconds.

use std::str::FromStr;

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::Value;

/// A decimal that KuCoin may send as `null`, `""` or a string or number.
fn opt_decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Decimal>, D::Error> {
    match Option::<Value>::deserialize(d)? {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if s.is_empty() => Ok(None),
        Some(Value::String(s)) => Decimal::from_str(&s)
            .or_else(|_| Decimal::from_scientific(&s))
            .map(Some)
            .map_err(serde::de::Error::custom),
        Some(Value::Number(n)) => Decimal::from_str(&n.to_string())
            .map(Some)
            .map_err(serde::de::Error::custom),
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected a decimal, got {other}"
        ))),
    }
}

/// An integer KuCoin may send as a number or a numeric string.
fn int_or_string<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    match Value::deserialize(d)? {
        Value::Number(n) => n
            .as_i64()
            .ok_or_else(|| serde::de::Error::custom(format!("not an integer: {n}"))),
        Value::String(s) => s.parse().map_err(serde::de::Error::custom),
        other => Err(serde::de::Error::custom(format!(
            "expected an integer, got {other}"
        ))),
    }
}

/// Every REST response: `code` is `"200000"` on success.
#[derive(Debug, Deserialize)]
pub struct Envelope<T> {
    pub code: String,
    #[serde(default)]
    pub msg: Option<String>,
    #[serde(default = "Option::default")]
    pub data: Option<T>,
}

/// `GET /api/v2/symbols`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SymbolInfo {
    pub symbol: String,
    pub base_currency: String,
    pub quote_currency: String,
    pub base_min_size: Decimal,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub base_max_size: Option<Decimal>,
    pub base_increment: Decimal,
    pub price_increment: Decimal,
    /// Minimum funds of a market buy.
    pub quote_min_size: Decimal,
    /// Minimum order value (v2 only; `null` on some markets).
    #[serde(default, deserialize_with = "opt_decimal")]
    pub min_funds: Option<Decimal>,
    #[serde(default)]
    pub enable_trading: bool,
}

/// `GET /api/v1/accounts`.
#[derive(Debug, Clone, Deserialize)]
pub struct Account {
    pub currency: String,
    #[serde(rename = "type")]
    pub account_type: String,
    pub available: Decimal,
    pub holds: Decimal,
}

/// `GET /api/v1/orders` pages.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderPage {
    pub current_page: u32,
    pub total_page: u32,
    pub items: Vec<RestOrder>,
}

/// An order as `GET /api/v1/orders[/:id]` returns it.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestOrder {
    pub id: String,
    pub symbol: String,
    #[serde(rename = "type")]
    pub order_type: String,
    pub side: String,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub price: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub size: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub deal_size: Option<Decimal>,
    /// `""`, `"loss"` or `"entry"` for stop orders.
    #[serde(default)]
    pub stop: Option<String>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub stop_price: Option<Decimal>,
    #[serde(default)]
    pub time_in_force: Option<String>,
    #[serde(default)]
    pub post_only: bool,
    #[serde(default)]
    pub client_oid: Option<String>,
    pub is_active: bool,
    #[serde(default)]
    pub cancel_exist: bool,
    pub created_at: i64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlacedOrder {
    pub order_id: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Canceled {
    #[serde(default)]
    pub cancelled_order_ids: Vec<String>,
}

/// `POST /api/v1/bullet-public` and `bullet-private`: a WebSocket token and
/// the servers to use it on.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Bullet {
    pub token: String,
    pub instance_servers: Vec<InstanceServer>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstanceServer {
    pub endpoint: String,
    /// Milliseconds.
    pub ping_interval: u64,
    /// Milliseconds.
    pub ping_timeout: u64,
}

/// Every WebSocket message.
#[derive(Debug, Deserialize)]
pub struct WsMessage {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub subject: Option<String>,
    #[serde(default)]
    pub data: Value,
    #[serde(default)]
    pub code: Value,
}

/// `/market/ticker:{symbol}`, subject `trade.ticker`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsTicker {
    pub best_bid: Decimal,
    pub best_bid_size: Decimal,
    pub best_ask: Decimal,
    pub best_ask_size: Decimal,
    /// Milliseconds.
    #[serde(default)]
    pub time: Option<i64>,
}

/// `/market/match:{symbol}`, subject `trade.l3match`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsMatch {
    pub symbol: String,
    /// The taker's side.
    pub side: String,
    pub price: Decimal,
    pub size: Decimal,
    pub trade_id: String,
    /// Nanoseconds.
    #[serde(deserialize_with = "int_or_string")]
    pub time: i64,
}

/// `/market/candles:{symbol}_{type}`, subject `trade.candles.update`.
#[derive(Debug, Deserialize)]
pub struct WsCandle {
    pub symbol: String,
    /// Start (seconds), open, close, high, low, volume, turnover.
    pub candles: Vec<String>,
}

/// `/spotMarket/tradeOrders`, subject `orderChange`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsOrderChange {
    pub symbol: String,
    pub order_type: String,
    pub side: String,
    pub order_id: String,
    /// `open`, `match`, `filled`, `canceled` or `update`.
    #[serde(rename = "type")]
    pub change: String,
    /// Nanoseconds.
    #[serde(default)]
    pub order_time: Option<i64>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub size: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub filled_size: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub price: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub match_price: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_decimal")]
    pub match_size: Option<Decimal>,
    #[serde(default)]
    pub trade_id: Option<String>,
    #[serde(default)]
    pub liquidity: Option<String>,
    #[serde(default)]
    pub client_oid: Option<String>,
    /// Nanoseconds.
    pub ts: i64,
}

/// `/account/balance`, subject `account.balance`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsBalance {
    pub currency: String,
    pub available: Decimal,
    pub hold: Decimal,
    /// `trade.hold`, `trade.setted`, `main.deposit`, `margin.*`...: the
    /// prefix names the account that changed.
    pub relation_event: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn lenient_decimals() {
        #[derive(Deserialize)]
        struct T {
            #[serde(default, deserialize_with = "opt_decimal")]
            a: Option<Decimal>,
        }
        let parse = |s: &str| serde_json::from_str::<T>(s).unwrap().a;
        assert_eq!(parse(r#"{"a":""}"#), None);
        assert_eq!(parse(r#"{"a":null}"#), None);
        assert_eq!(parse(r#"{}"#), None);
        assert_eq!(parse(r#"{"a":"0.0001"}"#), Some(dec!(0.0001)));
        assert_eq!(parse(r#"{"a":"1e-8"}"#), Some(dec!(0.00000001)));
        assert_eq!(parse(r#"{"a":2.5}"#), Some(dec!(2.5)));
    }
}
