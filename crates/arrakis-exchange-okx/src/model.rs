//! OKX API v5 and WebSocket wire formats.
//!
//! OKX sends every number as a string, and an absent value as `""`.

use std::str::FromStr;

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::Value;

/// A decimal string; `""` reads as zero.
fn dec<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    Ok(opt_dec(d)?.unwrap_or_default())
}

/// A decimal string; `""` reads as `None`.
fn opt_dec<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Decimal>, D::Error> {
    let s = Option::<String>::deserialize(d)?.unwrap_or_default();
    if s.is_empty() {
        return Ok(None);
    }
    Decimal::from_str(&s)
        .or_else(|_| Decimal::from_scientific(&s))
        .map(Some)
        .map_err(serde::de::Error::custom)
}

/// Milliseconds as a string; `""` reads as zero.
fn millis<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    let s = Option::<String>::deserialize(d)?.unwrap_or_default();
    if s.is_empty() {
        return Ok(0);
    }
    s.parse().map_err(serde::de::Error::custom)
}

/// Every REST response: `code` `"0"` is success, anything else an error,
/// with per-item `sCode` / `sMsg` in `data` for order operations.
#[derive(Debug, Deserialize)]
pub struct Envelope {
    pub code: String,
    #[serde(default)]
    pub msg: String,
    #[serde(default)]
    pub data: Value,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Instrument {
    pub inst_type: String,
    pub inst_id: String,
    pub base_ccy: String,
    pub quote_ccy: String,
    #[serde(deserialize_with = "dec")]
    pub tick_sz: Decimal,
    #[serde(deserialize_with = "dec")]
    pub lot_sz: Decimal,
    #[serde(deserialize_with = "dec")]
    pub min_sz: Decimal,
    #[serde(default, deserialize_with = "opt_dec")]
    pub max_lmt_sz: Option<Decimal>,
    pub state: String,
}

/// `[ts, o, h, l, c, vol, volCcy, volCcyQuote, confirm]`, all strings.
pub type CandleRow = Vec<String>;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerTime {
    #[serde(deserialize_with = "millis")]
    pub ts: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AccountBalance {
    #[serde(default)]
    pub details: Vec<BalanceDetail>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BalanceDetail {
    pub ccy: String,
    /// Empty in the multi-currency and portfolio margin modes, which
    /// report `availEq` instead.
    #[serde(default, deserialize_with = "opt_dec")]
    pub avail_bal: Option<Decimal>,
    #[serde(default, deserialize_with = "opt_dec")]
    pub avail_eq: Option<Decimal>,
    #[serde(default, deserialize_with = "dec")]
    pub cash_bal: Decimal,
    #[serde(default, deserialize_with = "dec")]
    pub frozen_bal: Decimal,
    /// Spot-mode borrowing.
    #[serde(default, deserialize_with = "dec")]
    pub liab: Decimal,
    /// Cross margin borrowing (multi-currency margin).
    #[serde(default, deserialize_with = "dec")]
    pub cross_liab: Decimal,
    #[serde(default, deserialize_with = "dec")]
    pub interest: Decimal,
}

/// An order, from `orders-pending` or the `orders` channel; the `fill*`
/// fields are only set on the channel, for the fill that caused the push.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderDetail {
    pub inst_id: String,
    pub ord_id: String,
    #[serde(default)]
    pub cl_ord_id: String,
    pub side: String,
    pub ord_type: String,
    #[serde(default, deserialize_with = "opt_dec")]
    pub px: Option<Decimal>,
    #[serde(deserialize_with = "dec")]
    pub sz: Decimal,
    #[serde(default, deserialize_with = "dec")]
    pub acc_fill_sz: Decimal,
    pub state: String,
    /// `base_ccy` / `quote_ccy`: the unit of `sz` for spot market orders.
    #[serde(default)]
    pub tgt_ccy: String,
    /// `"true"` / `"false"`.
    #[serde(default)]
    pub reduce_only: String,
    #[serde(deserialize_with = "millis")]
    pub c_time: i64,
    #[serde(default, deserialize_with = "millis")]
    pub u_time: i64,

    #[serde(default)]
    pub trade_id: String,
    #[serde(default, deserialize_with = "dec")]
    pub fill_px: Decimal,
    #[serde(default, deserialize_with = "dec")]
    pub fill_sz: Decimal,
    #[serde(default, deserialize_with = "millis")]
    pub fill_time: i64,
    /// Negative is a fee charged, positive a rebate.
    #[serde(default, deserialize_with = "dec")]
    pub fill_fee: Decimal,
    #[serde(default)]
    pub fill_fee_ccy: String,
    /// `M` maker, `T` taker.
    #[serde(default)]
    pub exec_type: String,
}

/// Per-order result of placing or canceling.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderAck {
    #[serde(default)]
    pub ord_id: String,
    #[serde(default)]
    pub cl_ord_id: String,
    #[serde(default, deserialize_with = "millis")]
    pub ts: i64,
    pub s_code: String,
    #[serde(default)]
    pub s_msg: String,
}

/// Any WebSocket message: an `event` (login, subscribe, error, notice) or
/// a push with `arg` and `data`.
#[derive(Debug, Deserialize)]
pub struct WsMessage {
    pub event: Option<String>,
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub msg: String,
    pub arg: Option<WsArg>,
    /// `snapshot` / `update`, on order book pushes.
    pub action: Option<String>,
    pub data: Option<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsArg {
    pub channel: String,
    #[serde(default)]
    pub inst_id: String,
}

#[derive(Debug, Deserialize)]
pub struct WsBook {
    /// `[price, size, deprecated, order count]`.
    pub asks: Vec<Vec<String>>,
    pub bids: Vec<Vec<String>>,
    #[serde(deserialize_with = "millis")]
    pub ts: i64,
}

/// A `books` push: levels as `[price, size, deprecated, order count]`
/// strings, kept as sent for the checksum.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsBookUpdate {
    #[serde(default)]
    pub asks: Vec<Vec<String>>,
    #[serde(default)]
    pub bids: Vec<Vec<String>>,
    #[serde(deserialize_with = "millis")]
    pub ts: i64,
    /// CRC32 of the top 25 levels; 0 (what OKX sends now) for none.
    #[serde(default)]
    pub checksum: i32,
    /// -1 in a snapshot.
    #[serde(default = "minus_one")]
    pub prev_seq_id: i64,
    pub seq_id: i64,
}

fn minus_one() -> i64 {
    -1
}

/// A `tickers` push (or a `market/ticker` row): the rolling 24 hours.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsTicker {
    pub inst_id: String,
    #[serde(deserialize_with = "dec")]
    pub last: Decimal,
    #[serde(deserialize_with = "dec")]
    pub open24h: Decimal,
    #[serde(deserialize_with = "dec")]
    pub high24h: Decimal,
    #[serde(deserialize_with = "dec")]
    pub low24h: Decimal,
    /// Base currency for spot.
    #[serde(deserialize_with = "dec")]
    pub vol24h: Decimal,
    /// Quote currency for spot.
    #[serde(deserialize_with = "dec")]
    pub vol_ccy24h: Decimal,
    #[serde(deserialize_with = "millis")]
    pub ts: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsTrade {
    pub inst_id: String,
    pub trade_id: String,
    #[serde(deserialize_with = "dec")]
    pub px: Decimal,
    #[serde(deserialize_with = "dec")]
    pub sz: Decimal,
    /// The taker's side.
    pub side: String,
    #[serde(deserialize_with = "millis")]
    pub ts: i64,
}
