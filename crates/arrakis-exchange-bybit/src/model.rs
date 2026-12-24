//! Bybit API v5 and WebSocket wire formats.
//!
//! Bybit sends numbers as strings, and fields that do not apply as `""`
//! (an execution's `execFee` on some accounts, a wallet coin's
//! `borrowAmount`): [`dec`] reads both, `""` as zero. Times are
//! millisecond strings in REST and private stream payloads and numbers in
//! public ones: [`millis`] takes either.

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::Value;

pub(crate) fn dec<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    let text = Option::<String>::deserialize(d)?.unwrap_or_default();
    if text.is_empty() {
        return Ok(Decimal::ZERO);
    }
    text.parse()
        .or_else(|_| Decimal::from_scientific(&text))
        .map_err(serde::de::Error::custom)
}

pub(crate) fn millis<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Millis {
        Number(i64),
        Text(String),
    }
    match Millis::deserialize(d)? {
        Millis::Number(n) => Ok(n),
        Millis::Text(t) if t.is_empty() => Ok(0),
        Millis::Text(t) => t.parse().map_err(serde::de::Error::custom),
    }
}

/// The REST response envelope: `retCode` 0 is success, whatever the HTTP
/// status said.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Envelope {
    pub ret_code: i64,
    #[serde(default)]
    pub ret_msg: String,
    #[serde(default)]
    pub result: Value,
    /// Server time, milliseconds.
    #[serde(default)]
    pub time: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListResult<T> {
    pub list: Vec<T>,
    #[serde(default)]
    pub next_page_cursor: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Instrument {
    pub symbol: String,
    pub base_coin: String,
    pub quote_coin: String,
    pub status: String,
    pub lot_size_filter: LotSizeFilter,
    pub price_filter: PriceFilter,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LotSizeFilter {
    /// Quantity step.
    #[serde(deserialize_with = "dec")]
    pub base_precision: Decimal,
    #[serde(deserialize_with = "dec")]
    pub min_order_qty: Decimal,
    #[serde(deserialize_with = "dec")]
    pub max_order_qty: Decimal,
    /// Minimum order value in the quote currency.
    #[serde(deserialize_with = "dec", default)]
    pub min_order_amt: Decimal,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceFilter {
    #[serde(deserialize_with = "dec")]
    pub tick_size: Decimal,
}

/// `[start, open, high, low, close, volume, turnover]`, all strings.
pub type KLineRow = Vec<String>;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KLineResult {
    pub list: Vec<KLineRow>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletAccount {
    #[serde(default)]
    pub coin: Vec<WalletCoin>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletCoin {
    pub coin: String,
    #[serde(deserialize_with = "dec", default)]
    pub wallet_balance: Decimal,
    /// Held by open spot orders.
    #[serde(deserialize_with = "dec", default)]
    pub locked: Decimal,
    #[serde(deserialize_with = "dec", default)]
    pub borrow_amount: Decimal,
    #[serde(deserialize_with = "dec", default)]
    pub accrued_interest: Decimal,
}

/// An order, as `GET /v5/order/realtime` and the `order` topic give it.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestOrder {
    pub order_id: String,
    #[serde(default)]
    pub order_link_id: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    #[serde(default)]
    pub time_in_force: String,
    #[serde(deserialize_with = "dec", default)]
    pub price: Decimal,
    #[serde(deserialize_with = "dec")]
    pub qty: Decimal,
    #[serde(deserialize_with = "dec", default)]
    pub cum_exec_qty: Decimal,
    pub order_status: String,
    #[serde(deserialize_with = "dec", default)]
    pub trigger_price: Decimal,
    #[serde(default)]
    pub reduce_only: bool,
    #[serde(deserialize_with = "millis")]
    pub created_time: i64,
    #[serde(deserialize_with = "millis", default)]
    pub updated_time: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreatedOrder {
    pub order_id: String,
    #[serde(default)]
    pub order_link_id: String,
}

/// One entry of `POST /v5/order/cancel-all`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CanceledOrder {
    pub order_id: String,
}

/// An `execution` topic entry: one fill of one of our orders.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Execution {
    pub symbol: String,
    pub exec_id: String,
    pub order_id: String,
    #[serde(default)]
    pub order_link_id: String,
    pub side: String,
    #[serde(deserialize_with = "dec")]
    pub exec_price: Decimal,
    #[serde(deserialize_with = "dec")]
    pub exec_qty: Decimal,
    #[serde(deserialize_with = "dec", default)]
    pub exec_value: Decimal,
    #[serde(deserialize_with = "dec", default)]
    pub exec_fee: Decimal,
    /// Unified accounts name the spot fee currency; older payloads leave
    /// it out.
    #[serde(default)]
    pub fee_currency: String,
    /// `Trade` for fills; funding and settlement entries are skipped.
    #[serde(default)]
    pub exec_type: String,
    #[serde(default)]
    pub is_maker: bool,
    #[serde(deserialize_with = "millis")]
    pub exec_time: i64,
}

/// A WebSocket message: either an operation reply (`op`) or topic data.
#[derive(Debug, Deserialize)]
pub struct WsMessage<'a> {
    #[serde(default, borrow)]
    pub op: Option<&'a str>,
    #[serde(default)]
    pub success: Option<bool>,
    #[serde(default)]
    pub ret_msg: Option<String>,
    #[serde(default, borrow)]
    pub topic: Option<&'a str>,
    #[serde(default, rename = "type", borrow)]
    pub kind: Option<&'a str>,
    #[serde(default)]
    pub ts: Option<i64>,
    /// Matching engine time of order book data, ms.
    #[serde(default)]
    pub cts: Option<i64>,
    #[serde(default)]
    pub data: Value,
}

/// `orderbook.{depth}.{symbol}` data: absolute sizes, zero removes.
#[derive(Debug, Deserialize)]
pub struct WsBook {
    pub s: String,
    #[serde(default)]
    pub b: Vec<(String, String)>,
    #[serde(default)]
    pub a: Vec<(String, String)>,
    /// Update id, + 1 per message of the topic; 1 after a service restart.
    #[serde(default)]
    pub u: u64,
    /// Cross sequence: increasing, shared by every depth of the symbol.
    #[serde(default)]
    pub seq: u64,
}

/// `tickers.{symbol}` data for spot (always a full snapshot).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsTicker {
    pub symbol: String,
    #[serde(deserialize_with = "dec")]
    pub last_price: Decimal,
    #[serde(deserialize_with = "dec")]
    pub high_price24h: Decimal,
    #[serde(deserialize_with = "dec")]
    pub low_price24h: Decimal,
    /// The price 24 hours ago.
    #[serde(deserialize_with = "dec")]
    pub prev_price24h: Decimal,
    /// Base volume.
    #[serde(deserialize_with = "dec")]
    pub volume24h: Decimal,
    /// Quote volume.
    #[serde(deserialize_with = "dec")]
    pub turnover24h: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct WsPublicTrade {
    /// Trade id.
    pub i: String,
    #[serde(rename = "T")]
    pub time: i64,
    #[serde(deserialize_with = "dec")]
    pub p: Decimal,
    #[serde(deserialize_with = "dec")]
    pub v: Decimal,
    /// Taker side.
    #[serde(rename = "S")]
    pub side: String,
    pub s: String,
}

#[derive(Debug, Deserialize)]
pub struct WsKLine {
    #[serde(deserialize_with = "millis")]
    pub start: i64,
    #[serde(deserialize_with = "millis")]
    pub end: i64,
    pub interval: String,
    #[serde(deserialize_with = "dec")]
    pub open: Decimal,
    #[serde(deserialize_with = "dec")]
    pub high: Decimal,
    #[serde(deserialize_with = "dec")]
    pub low: Decimal,
    #[serde(deserialize_with = "dec")]
    pub close: Decimal,
    #[serde(deserialize_with = "dec")]
    pub volume: Decimal,
    #[serde(deserialize_with = "dec")]
    pub turnover: Decimal,
    pub confirm: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn empty_strings_are_zero_and_times_take_both_forms() {
        #[derive(Deserialize)]
        struct T {
            #[serde(deserialize_with = "dec")]
            a: Decimal,
            #[serde(deserialize_with = "dec")]
            b: Decimal,
            #[serde(deserialize_with = "millis")]
            t: i64,
            #[serde(deserialize_with = "millis")]
            u: i64,
        }
        let t: T =
            serde_json::from_str(r#"{"a":"","b":"1.5e-7","t":"1691419102282","u":1}"#).unwrap();
        assert_eq!(
            (t.a, t.b, t.t, t.u),
            (dec!(0), dec!(0.00000015), 1691419102282, 1)
        );
    }
}
