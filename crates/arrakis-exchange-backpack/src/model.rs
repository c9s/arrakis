//! Backpack wire formats. Decimals arrive as strings; timestamps as unix
//! milliseconds (REST orders), microseconds (stream engine times) or naive
//! UTC datetimes (klines).

use std::collections::HashMap;

use rust_decimal::Decimal;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketInfo {
    pub symbol: String,
    pub base_symbol: String,
    pub quote_symbol: String,
    pub market_type: String,
    pub order_book_state: String,
    #[serde(default = "visible")]
    pub visible: bool,
    pub filters: Filters,
}

fn visible() -> bool {
    true
}

#[derive(Debug, Deserialize)]
pub struct Filters {
    pub price: PriceFilter,
    pub quantity: QuantityFilter,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceFilter {
    pub min_price: Decimal,
    pub tick_size: Decimal,
    #[serde(default)]
    pub max_price: Option<Decimal>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuantityFilter {
    pub min_quantity: Decimal,
    pub step_size: Decimal,
    #[serde(default)]
    pub max_quantity: Option<Decimal>,
}

/// A REST kline; prices are null for an interval without trades.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KLineRow {
    /// `2026-09-02 06:56:00`, UTC.
    pub start: String,
    pub open: Option<Decimal>,
    pub high: Option<Decimal>,
    pub low: Option<Decimal>,
    pub close: Option<Decimal>,
    #[serde(default)]
    pub volume: Option<Decimal>,
    #[serde(default)]
    pub quote_volume: Option<Decimal>,
    #[serde(default)]
    pub trades: Option<Decimal>,
}

/// `GET /api/v1/capital`: asset -> amounts.
pub type Capital = HashMap<String, CapitalEntry>;

#[derive(Debug, Deserialize)]
pub struct CapitalEntry {
    pub available: Decimal,
    pub locked: Decimal,
    #[serde(default)]
    pub staked: Decimal,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestOrder {
    pub id: String,
    #[serde(default)]
    pub client_id: Option<u32>,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    #[serde(default)]
    pub price: Option<Decimal>,
    #[serde(default)]
    pub quantity: Option<Decimal>,
    #[serde(default)]
    pub executed_quantity: Decimal,
    pub status: String,
    #[serde(default)]
    pub time_in_force: Option<String>,
    #[serde(default)]
    pub post_only: Option<bool>,
    #[serde(default)]
    pub reduce_only: Option<bool>,
    #[serde(default)]
    pub trigger_price: Option<Decimal>,
    /// Unix milliseconds.
    pub created_at: i64,
}

#[derive(Debug, Deserialize)]
pub struct ApiError {
    pub code: String,
    #[serde(default)]
    pub message: String,
}

// --- WebSocket ---------------------------------------------------------

/// Every frame: a stream payload, or an error for a rejected request.
#[derive(Debug, Deserialize)]
pub struct Envelope {
    #[serde(default)]
    pub stream: Option<String>,
    #[serde(default)]
    pub data: Option<serde_json::Value>,
    #[serde(default)]
    pub error: Option<WsError>,
}

#[derive(Debug, Deserialize)]
pub struct WsError {
    #[serde(default)]
    pub code: i64,
    #[serde(default)]
    pub message: String,
}

#[derive(Debug, Deserialize)]
pub struct WsBookTicker {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "b")]
    pub bid_price: Decimal,
    #[serde(rename = "B")]
    pub bid_quantity: Decimal,
    #[serde(rename = "a")]
    pub ask_price: Decimal,
    #[serde(rename = "A")]
    pub ask_quantity: Decimal,
    /// Engine time, microseconds.
    #[serde(rename = "T")]
    pub time: i64,
}

#[derive(Debug, Deserialize)]
pub struct WsTrade {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "p")]
    pub price: Decimal,
    #[serde(rename = "q")]
    pub quantity: Decimal,
    #[serde(rename = "t")]
    pub trade_id: i64,
    /// The buyer was the maker, so the taker sold.
    #[serde(rename = "m")]
    pub buyer_is_maker: bool,
    #[serde(rename = "T")]
    pub time: i64,
}

#[derive(Debug, Deserialize)]
pub struct WsKLine {
    #[serde(rename = "s")]
    pub symbol: String,
    /// `2026-09-02T16:44:00`, UTC.
    #[serde(rename = "t")]
    pub start: String,
    #[serde(rename = "o")]
    pub open: Option<Decimal>,
    #[serde(rename = "h")]
    pub high: Option<Decimal>,
    #[serde(rename = "l")]
    pub low: Option<Decimal>,
    #[serde(rename = "c")]
    pub close: Option<Decimal>,
    #[serde(rename = "v")]
    pub volume: Option<Decimal>,
    #[serde(rename = "n", default)]
    pub trades: u64,
    #[serde(rename = "X")]
    pub closed: bool,
}

/// One `account.orderUpdate` frame. Its `e` names the stage (orderAccepted,
/// orderFill, orderCancelled, ...); the status and fill fields say the same.
#[derive(Debug, Deserialize)]
pub struct WsOrderUpdate {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "i")]
    pub order_id: String,
    #[serde(rename = "c", default)]
    pub client_id: Option<u32>,
    #[serde(rename = "S")]
    pub side: String,
    /// `LIMIT` / `MARKET` (upper case here, unlike REST).
    #[serde(rename = "o")]
    pub order_type: String,
    #[serde(rename = "X")]
    pub status: String,
    #[serde(rename = "p", default)]
    pub price: Option<Decimal>,
    #[serde(rename = "P", default)]
    pub trigger_price: Option<Decimal>,
    #[serde(rename = "q", default)]
    pub quantity: Option<Decimal>,
    #[serde(rename = "z", default)]
    pub executed_quantity: Decimal,
    #[serde(rename = "f", default)]
    pub time_in_force: Option<String>,
    #[serde(rename = "y", default)]
    pub post_only: Option<bool>,
    #[serde(rename = "r", default)]
    pub reduce_only: Option<bool>,
    // Set on fills only.
    #[serde(rename = "t", default)]
    pub trade_id: Option<i64>,
    #[serde(rename = "L", default)]
    pub fill_price: Option<Decimal>,
    #[serde(rename = "l", default)]
    pub fill_quantity: Option<Decimal>,
    #[serde(rename = "n", default)]
    pub fee: Option<Decimal>,
    #[serde(rename = "N", default)]
    pub fee_symbol: Option<String>,
    #[serde(rename = "m", default)]
    pub is_maker: Option<bool>,
    /// Engine time, microseconds.
    #[serde(rename = "T")]
    pub time: i64,
}

/// `account.balanceUpdate`: the asset's amounts after the change.
#[derive(Debug, Deserialize)]
pub struct WsBalanceUpdate {
    #[serde(rename = "a")]
    pub asset: String,
    #[serde(rename = "A")]
    pub available: Decimal,
    #[serde(rename = "L")]
    pub locked: Decimal,
    #[serde(rename = "S", default)]
    pub staked: Decimal,
}

/// `depth.<symbol>`: one diff of the order book.
#[derive(Debug, Deserialize)]
pub struct WsDepth {
    #[serde(rename = "s")]
    pub symbol: String,
    /// First update id in the event.
    #[serde(rename = "U")]
    pub first: u64,
    /// Final update id in the event.
    #[serde(rename = "u")]
    pub last: u64,
    #[serde(rename = "b")]
    pub bids: Vec<(Decimal, Decimal)>,
    #[serde(rename = "a")]
    pub asks: Vec<(Decimal, Decimal)>,
    /// Engine time, microseconds.
    #[serde(rename = "T")]
    pub time: i64,
}

/// `ticker.<symbol>`: rolling 24h statistics.
#[derive(Debug, Deserialize)]
pub struct WsTicker {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "o")]
    pub open: Decimal,
    #[serde(rename = "h")]
    pub high: Decimal,
    #[serde(rename = "l")]
    pub low: Decimal,
    #[serde(rename = "c")]
    pub last: Decimal,
    /// Base asset volume.
    #[serde(rename = "v")]
    pub volume: Decimal,
    /// Quote asset volume.
    #[serde(rename = "V")]
    pub quote_volume: Decimal,
    #[serde(rename = "n", default)]
    pub trades: u64,
    /// Event time, microseconds.
    #[serde(rename = "E")]
    pub time: i64,
}

/// `GET /api/v1/depth`: the order book (ids as strings, time in microseconds).
#[derive(Debug, Deserialize)]
pub struct RestDepth {
    #[serde(rename = "lastUpdateId")]
    pub last_update_id: String,
    pub bids: Vec<(Decimal, Decimal)>,
    pub asks: Vec<(Decimal, Decimal)>,
    #[serde(default)]
    pub timestamp: Option<i64>,
}
