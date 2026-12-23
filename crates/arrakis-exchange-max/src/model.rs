//! MAX API v3 and WebSocket wire formats.

use std::str::FromStr;

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};

/// A JSON number read through its shortest round-trip text, so `0.00008`
/// becomes exactly `0.00008` rather than the nearest binary float.
fn float_decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    let v = f64::deserialize(d)?;
    Decimal::from_str(&v.to_string()).map_err(serde::de::Error::custom)
}

#[derive(Debug, Clone, Deserialize)]
pub struct MarketInfo {
    pub id: String,
    pub status: String,
    pub base_unit: String,
    /// Decimal places of quantities; negative means multiples of 10^n.
    pub base_unit_precision: i32,
    pub quote_unit: String,
    pub quote_unit_precision: i32,
    #[serde(deserialize_with = "float_decimal")]
    pub min_base_amount: Decimal,
    #[serde(deserialize_with = "float_decimal")]
    pub min_quote_amount: Decimal,
    #[serde(default)]
    pub m_wallet_supported: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Account {
    pub currency: String,
    pub balance: Decimal,
    pub locked: Decimal,
    /// M wallet only: borrowed amount.
    #[serde(default)]
    pub principal: Option<Decimal>,
    /// M wallet only: accrued interest.
    #[serde(default)]
    pub interest: Option<Decimal>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RestOrder {
    pub id: u64,
    pub client_oid: Option<String>,
    pub market: String,
    pub side: String,
    pub ord_type: String,
    pub price: Option<Decimal>,
    pub stop_price: Option<Decimal>,
    pub volume: Decimal,
    pub executed_volume: Decimal,
    pub state: String,
    pub created_at: i64,
    pub updated_at: i64,
}

/// One entry of `DELETE /wallet/:type/orders`.
#[derive(Debug, Clone, Deserialize)]
pub struct CanceledEntry {
    pub error: Option<serde_json::Value>,
    pub order: Option<RestOrder>,
}

/// `[time_seconds, open, high, low, close, volume]`, numbers as JSON floats.
pub type KLineRow = (i64, f64, f64, f64, f64, f64);

// ---- WebSocket ----

/// Fields shared by every message; dispatch on `c` (channel) and `e`.
#[derive(Debug, Deserialize)]
pub struct Envelope<'a> {
    #[serde(default, borrow)]
    pub c: Option<&'a str>,
    #[serde(default, borrow)]
    pub e: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
pub struct WsKLineEvent {
    pub k: WsKLine,
}

#[derive(Debug, Deserialize)]
pub struct WsKLine {
    #[serde(rename = "ST")]
    pub start: i64,
    #[serde(rename = "M")]
    pub market: String,
    #[serde(rename = "R")]
    pub resolution: String,
    #[serde(rename = "O")]
    pub open: Decimal,
    #[serde(rename = "H")]
    pub high: Decimal,
    #[serde(rename = "L")]
    pub low: Decimal,
    #[serde(rename = "C")]
    pub close: Decimal,
    pub v: Decimal,
    #[serde(default)]
    pub x: bool,
}

/// `ticker` channel (`snapshot`, then `update` every few seconds): rolling 24h
/// statistics. `V` is the volume converted to BTC, not in the quote asset;
/// MAX sends neither a quote volume nor a trade count.
#[derive(Debug, Deserialize)]
pub struct WsTickerEvent {
    #[serde(rename = "T")]
    pub time: i64,
    pub tk: WsTicker,
}

#[derive(Debug, Deserialize)]
pub struct WsTicker {
    #[serde(rename = "M")]
    pub market: String,
    #[serde(rename = "O")]
    pub open: Decimal,
    #[serde(rename = "H")]
    pub high: Decimal,
    #[serde(rename = "L")]
    pub low: Decimal,
    #[serde(rename = "C")]
    pub close: Decimal,
    pub v: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct WsTradeEvent {
    #[serde(rename = "M")]
    pub market: String,
    pub t: Vec<WsTrade>,
}

#[derive(Debug, Deserialize)]
pub struct WsTrade {
    pub p: Decimal,
    pub v: Decimal,
    #[serde(rename = "T")]
    pub time: i64,
    /// `up` when the taker bought, `down` when they sold.
    pub tr: String,
}

#[derive(Debug, Deserialize)]
pub struct WsBookEvent {
    #[serde(rename = "M")]
    pub market: String,
    #[serde(default)]
    pub a: Vec<(Decimal, Decimal)>,
    #[serde(default)]
    pub b: Vec<(Decimal, Decimal)>,
    #[serde(rename = "T")]
    pub time: i64,
    /// First and last update id in this message; an update follows the
    /// previous message when `fi` is its `li` + 1.
    #[serde(default)]
    pub fi: Option<i64>,
    #[serde(default)]
    pub li: Option<i64>,
    /// The book's version: a new one starts a new id sequence.
    #[serde(default)]
    pub v: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct WsOrderEvent {
    pub o: Vec<WsOrder>,
}

#[derive(Debug, Deserialize)]
pub struct WsOrder {
    pub i: u64,
    pub sd: String,
    pub ot: String,
    #[serde(default)]
    pub p: Option<Decimal>,
    #[serde(default)]
    pub sp: Option<Decimal>,
    pub v: Decimal,
    #[serde(rename = "S")]
    pub state: String,
    #[serde(rename = "M")]
    pub market: String,
    pub ev: Decimal,
    #[serde(default)]
    pub ci: Option<String>,
    #[serde(rename = "T")]
    pub created_at: i64,
    #[serde(rename = "TU", default)]
    pub updated_at: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct WsTradeUpdateEvent {
    pub t: Vec<WsUserTrade>,
}

#[derive(Debug, Deserialize)]
pub struct WsUserTrade {
    pub i: u64,
    pub sd: String,
    pub p: Decimal,
    pub v: Decimal,
    /// Quote amount ("funds").
    #[serde(rename = "fn", default)]
    pub funds: Option<Decimal>,
    #[serde(rename = "M")]
    pub market: String,
    pub f: Decimal,
    pub fc: String,
    #[serde(rename = "T")]
    pub time: i64,
    pub oi: u64,
    pub m: bool,
    /// Client order id of the order, when it had one.
    #[serde(default)]
    pub ci: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct WsAccountEvent {
    #[serde(rename = "B")]
    pub balances: Vec<WsBalance>,
}

#[derive(Debug, Deserialize)]
pub struct WsBalance {
    pub cu: String,
    pub av: Decimal,
    pub l: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct WsError {
    #[serde(rename = "E", default)]
    pub errors: Vec<String>,
}
