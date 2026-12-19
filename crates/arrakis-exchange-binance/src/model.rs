//! Binance wire formats. Field names follow the API; conversion to arrakis
//! types lives in `convert`.

use arrakis_types::{Amount, Decimal, Price, Quantity};
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::value::RawValue;

#[derive(Debug, Deserialize)]
pub(crate) struct ExchangeInfo {
    pub symbols: Vec<SymbolInfo>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SymbolInfo {
    pub symbol: String,
    pub status: String,
    pub base_asset: String,
    pub quote_asset: String,
    #[serde(default)]
    pub is_margin_trading_allowed: bool,
    /// Futures only: `PERPETUAL`, `CURRENT_QUARTER`, ...
    #[serde(default)]
    pub contract_type: Option<String>,
    pub filters: Vec<Filter>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "filterType")]
pub(crate) enum Filter {
    #[serde(rename = "PRICE_FILTER", rename_all = "camelCase")]
    Price {
        min_price: Price,
        max_price: Price,
        tick_size: Price,
    },
    #[serde(rename = "LOT_SIZE", rename_all = "camelCase")]
    LotSize {
        min_qty: Quantity,
        max_qty: Quantity,
        step_size: Quantity,
    },
    #[serde(rename = "NOTIONAL", rename_all = "camelCase")]
    Notional { min_notional: Amount },
    /// Spot calls the field `minNotional`, futures `notional`.
    #[serde(rename = "MIN_NOTIONAL", rename_all = "camelCase")]
    MinNotional {
        #[serde(alias = "notional")]
        min_notional: Amount,
    },
    #[serde(rename = "PERCENT_PRICE_BY_SIDE", rename_all = "camelCase")]
    PercentPriceBySide {
        bid_multiplier_up: Decimal,
        bid_multiplier_down: Decimal,
        ask_multiplier_up: Decimal,
        ask_multiplier_down: Decimal,
    },
    #[serde(rename = "PERCENT_PRICE", rename_all = "camelCase")]
    PercentPrice {
        multiplier_up: Decimal,
        multiplier_down: Decimal,
    },
    #[serde(other)]
    Other,
}

/// One row of `GET /api/v3/klines`.
#[derive(Debug, Deserialize)]
pub(crate) struct KLineRow(
    pub i64,        // open time
    pub Price,      // open
    pub Price,      // high
    pub Price,      // low
    pub Price,      // close
    pub Quantity,   // volume
    pub i64,        // close time
    pub Amount,     // quote volume
    pub u64,        // number of trades
    pub IgnoredAny, // taker buy base volume
    pub IgnoredAny, // taker buy quote volume
    pub IgnoredAny, // unused
);

#[derive(Debug, Deserialize)]
pub(crate) struct Account {
    pub balances: Vec<AccountBalance>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct AccountBalance {
    pub asset: String,
    pub free: Decimal,
    pub locked: Decimal,
}

/// `GET /sapi/v1/margin/account` (cross margin).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MarginAccount {
    pub user_assets: Vec<MarginAsset>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct MarginAsset {
    pub asset: String,
    pub free: Decimal,
    pub locked: Decimal,
    pub borrowed: Decimal,
    pub interest: Decimal,
}

/// `GET /sapi/v1/margin/isolated/account`.
#[derive(Debug, Deserialize)]
pub(crate) struct IsolatedAccount {
    pub assets: Vec<IsolatedPair>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct IsolatedPair {
    pub symbol: String,
    pub base_asset: MarginAsset,
    pub quote_asset: MarginAsset,
}

/// `POST /sapi/v2/margin/listen-key`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ListenKey {
    pub listen_key: String,
}

/// An order from `POST /api/v3/order` (RESULT response), `GET openOrders`
/// and friends. Endpoints differ in which time fields they include.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RestOrder {
    pub symbol: String,
    pub order_id: u64,
    pub client_order_id: String,
    pub price: Price,
    pub orig_qty: Quantity,
    pub executed_qty: Quantity,
    pub status: String,
    #[serde(default)]
    pub time_in_force: Option<String>,
    #[serde(rename = "type")]
    pub order_type: String,
    pub side: String,
    #[serde(default)]
    pub stop_price: Option<Price>,
    #[serde(default)]
    pub time: Option<i64>,
    #[serde(default)]
    pub update_time: Option<i64>,
    #[serde(default)]
    pub transact_time: Option<i64>,
    /// Futures only.
    #[serde(default)]
    pub reduce_only: Option<bool>,
}

/// One asset of `GET /fapi/v2/balance`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FuturesBalance {
    pub asset: String,
    /// Wallet balance: deposits plus realized PnL, without unrealized PnL.
    pub balance: Decimal,
    /// What new orders can use as margin.
    pub available_balance: Decimal,
}

/// `ORDER_TRADE_UPDATE` on the futures user stream.
#[derive(Debug, Deserialize)]
pub(crate) struct FuturesOrderUpdate {
    #[serde(rename = "T")]
    pub transaction_time: i64,
    #[serde(rename = "o")]
    pub order: FuturesOrder,
}

#[derive(Debug, Deserialize)]
pub(crate) struct FuturesOrder {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "c")]
    pub client_order_id: String,
    #[serde(rename = "S")]
    pub side: String,
    #[serde(rename = "o")]
    pub order_type: String,
    #[serde(rename = "f")]
    pub time_in_force: String,
    #[serde(rename = "q")]
    pub quantity: Quantity,
    #[serde(rename = "p")]
    pub price: Price,
    #[serde(rename = "sp")]
    pub stop_price: Price,
    #[serde(rename = "x")]
    pub execution_type: String,
    #[serde(rename = "X")]
    pub status: String,
    #[serde(rename = "i")]
    pub order_id: u64,
    #[serde(rename = "l")]
    pub last_qty: Quantity,
    #[serde(rename = "z")]
    pub cumulative_qty: Quantity,
    #[serde(rename = "L")]
    pub last_price: Price,
    #[serde(rename = "n", default)]
    pub commission: Option<Decimal>,
    #[serde(rename = "N", default)]
    pub commission_asset: Option<String>,
    #[serde(rename = "T")]
    pub trade_time: i64,
    #[serde(rename = "t")]
    pub trade_id: i64,
    #[serde(rename = "m")]
    pub is_maker: bool,
    #[serde(rename = "R")]
    pub reduce_only: bool,
}

/// `<symbol>@aggTrade` (futures has no raw trade stream for everyone).
#[derive(Debug, Deserialize)]
pub(crate) struct WsAggTrade {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "a")]
    pub agg_id: u64,
    #[serde(rename = "p")]
    pub price: Price,
    #[serde(rename = "q")]
    pub quantity: Quantity,
    #[serde(rename = "T")]
    pub trade_time: i64,
    #[serde(rename = "m")]
    pub buyer_is_maker: bool,
}

/// `{"stream": "...", "data": {...}}` from the combined market stream.
#[derive(Debug, Deserialize)]
pub(crate) struct CombinedMessage<'a> {
    pub stream: &'a str,
    #[serde(borrow)]
    pub data: &'a RawValue,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsKLineEvent {
    #[serde(rename = "k")]
    pub kline: WsKLine,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsKLine {
    #[serde(rename = "t")]
    pub start_time: i64,
    #[serde(rename = "T")]
    pub end_time: i64,
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "i")]
    pub interval: String,
    #[serde(rename = "o")]
    pub open: Price,
    #[serde(rename = "c")]
    pub close: Price,
    #[serde(rename = "h")]
    pub high: Price,
    #[serde(rename = "l")]
    pub low: Price,
    #[serde(rename = "v")]
    pub volume: Quantity,
    #[serde(rename = "q")]
    pub quote_volume: Amount,
    #[serde(rename = "n")]
    pub trade_count: u64,
    #[serde(rename = "x")]
    pub closed: bool,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsBookTicker {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "b")]
    pub bid_price: Price,
    #[serde(rename = "B")]
    pub bid_qty: Quantity,
    #[serde(rename = "a")]
    pub ask_price: Price,
    #[serde(rename = "A")]
    pub ask_qty: Quantity,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsTrade {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "t")]
    pub trade_id: u64,
    #[serde(rename = "p")]
    pub price: Price,
    #[serde(rename = "q")]
    pub quantity: Quantity,
    #[serde(rename = "T")]
    pub trade_time: i64,
    #[serde(rename = "m")]
    pub buyer_is_maker: bool,
}

/// A `<symbol>@ticker` message: rolling 24h statistics, pushed every
/// second. Spot and futures share these fields (spot adds the book top).
#[derive(Debug, Deserialize)]
pub(crate) struct WsTicker {
    #[serde(rename = "E")]
    pub event_time: i64,
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "o")]
    pub open: Price,
    #[serde(rename = "h")]
    pub high: Price,
    #[serde(rename = "l")]
    pub low: Price,
    #[serde(rename = "c")]
    pub last: Price,
    #[serde(rename = "v")]
    pub volume: Quantity,
    #[serde(rename = "q")]
    pub quote_volume: Amount,
    #[serde(rename = "O")]
    pub open_time: i64,
    #[serde(rename = "n")]
    pub trade_count: u64,
}

/// The error part of a failed WebSocket API response:
/// `{"id": ..., "status": 400, "error": {"code": ..., "msg": ...}}`.
#[derive(Debug, Deserialize)]
pub(crate) struct WsApiResponse {
    #[serde(default)]
    pub error: Option<WsApiError>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsApiError {
    pub code: i64,
    pub msg: String,
}

/// Either a response to one of our requests or a pushed user data event.
#[derive(Debug, Deserialize)]
pub(crate) struct WsApiMessage<'a> {
    #[serde(default)]
    pub status: Option<u16>,
    #[serde(default, borrow)]
    pub event: Option<&'a RawValue>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct UserEventType<'a> {
    #[serde(rename = "e")]
    pub event_type: &'a str,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ExecutionReport {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "c")]
    pub client_order_id: String,
    /// Original client order id; set on cancels, where `c` is the cancel's id.
    #[serde(rename = "C", default)]
    pub orig_client_order_id: String,
    #[serde(rename = "S")]
    pub side: String,
    #[serde(rename = "o")]
    pub order_type: String,
    #[serde(rename = "f")]
    pub time_in_force: String,
    #[serde(rename = "q")]
    pub quantity: Quantity,
    #[serde(rename = "p")]
    pub price: Price,
    #[serde(rename = "P")]
    pub stop_price: Price,
    #[serde(rename = "x")]
    pub execution_type: String,
    #[serde(rename = "X")]
    pub status: String,
    #[serde(rename = "i")]
    pub order_id: u64,
    #[serde(rename = "l")]
    pub last_qty: Quantity,
    #[serde(rename = "z")]
    pub cumulative_qty: Quantity,
    #[serde(rename = "L")]
    pub last_price: Price,
    #[serde(rename = "n", default)]
    pub commission: Option<Decimal>,
    #[serde(rename = "N", default)]
    pub commission_asset: Option<String>,
    #[serde(rename = "T")]
    pub transaction_time: i64,
    #[serde(rename = "t")]
    pub trade_id: i64,
    #[serde(rename = "m")]
    pub is_maker: bool,
    #[serde(rename = "O")]
    pub creation_time: i64,
    #[serde(rename = "Y", default)]
    pub last_quote_qty: Amount,
}

#[derive(Debug, Deserialize)]
pub(crate) struct OutboundAccountPosition {
    #[serde(rename = "B")]
    pub balances: Vec<WsBalance>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsBalance {
    #[serde(rename = "a")]
    pub asset: String,
    #[serde(rename = "f")]
    pub free: Decimal,
    #[serde(rename = "l")]
    pub locked: Decimal,
}
