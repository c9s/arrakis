//! WhiteBIT wire structs.
//!
//! REST sends decimals as strings. The WebSocket sends prices and amounts as
//! strings too, but times as JSON numbers in seconds with a fraction
//! (`1798124538.342083`); those are read from their text ([`Num`]) so no
//! digit is lost to `f64`.

use std::str::FromStr;

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

/// A decimal from a JSON number or string, read from its text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Num(pub Decimal);

impl<'de> Deserialize<'de> for Num {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(d)?;
        parse_decimal(raw.get())
            .map(Num)
            .map_err(serde::de::Error::custom)
    }
}

pub(crate) fn parse_decimal(text: &str) -> Result<Decimal, String> {
    let text = text.trim().trim_matches('"');
    Decimal::from_str(text)
        .or_else(|_| Decimal::from_scientific(text))
        .map_err(|e| format!("bad decimal {text:?}: {e}"))
}

/// One entry of `GET /api/v4/public/markets` (spot, futures and TradFi
/// futures alike; `type` tells them apart).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MarketInfo {
    /// `BTC_USDT`.
    pub name: String,
    /// Base currency.
    pub stock: String,
    /// Quote currency.
    pub money: String,
    /// Quantity decimals.
    pub stock_prec: String,
    /// Price decimals.
    pub money_prec: String,
    pub min_amount: Decimal,
    pub min_total: Decimal,
    pub trades_enabled: bool,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub tick_size: Option<Decimal>,
    #[serde(default)]
    pub step_size: Option<Decimal>,
}

/// `GET /api/v1/public/kline`: `{"success", "message", "result"}`, HTTP
/// 200 even when `success` is false (`message` then maps each bad field to
/// its messages).
#[derive(Debug, Deserialize)]
pub(crate) struct Envelope<T> {
    pub success: bool,
    #[serde(default)]
    pub message: Option<serde_json::Value>,
    pub result: Option<T>,
}

/// `[time (s), open, close, high, low, volume (base), deal (quote)]`; the
/// WebSocket appends the market name.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct KlineRow(
    pub i64,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
);

// ---- WebSocket ----

/// Every message: a response (`id`, `result`, `error`) or an update
/// (`method`, `params`, `id` null).
#[derive(Debug, Deserialize)]
pub(crate) struct WsMessage<'a> {
    #[serde(default)]
    pub id: Option<u64>,
    #[serde(default, borrow)]
    pub method: Option<&'a str>,
    #[serde(default, borrow)]
    pub params: Option<&'a RawValue>,
    #[serde(default)]
    pub error: Option<WsError>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct WsError {
    pub code: i64,
    pub message: String,
}

/// `candles_update` row: [`KlineRow`] plus the market.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct WsCandle(
    pub i64,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub String,
);

/// One trade of `trades_update` (`params`: market, trades newest first).
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct WsTrade {
    pub id: u64,
    /// Seconds.
    pub time: Num,
    pub price: Decimal,
    pub amount: Decimal,
    /// The taker's side: `buy` removed an ask, `sell` a bid.
    #[serde(rename = "type")]
    pub side: String,
}

/// `depth_update` (`params`: full reload flag, this, market).
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct WsDepth {
    /// Seconds.
    pub timestamp: Num,
    pub update_id: u64,
    /// The previous message's `update_id`; absent on a full snapshot.
    #[serde(default)]
    pub past_update_id: Option<u64>,
    #[serde(default)]
    pub asks: Vec<(Decimal, Decimal)>,
    #[serde(default)]
    pub bids: Vec<(Decimal, Decimal)>,
    /// Seconds.
    #[serde(default)]
    pub event_time: Option<Num>,
}

/// `bookTicker_update` row: `[transaction time (s), message time (s),
/// market, update id, bid price, bid amount, ask price, ask amount]`.
#[derive(Debug, Deserialize)]
pub(crate) struct WsBookTicker(
    pub serde::de::IgnoredAny,
    pub Num,
    pub String,
    pub serde::de::IgnoredAny,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
);

/// `market_update` statistics (`params`: market, this): a rolling window of
/// `period` seconds (always 86400 for subscriptions).
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct WsMarketStats {
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub last: Decimal,
    /// Base traded.
    pub volume: Decimal,
    /// Quote traded.
    pub deal: Decimal,
    pub period: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn times_keep_their_digits() {
        let n: Num = serde_json::from_str("1798124538.342083").unwrap();
        assert_eq!(n.0, dec!(1798124538.342083));
        let n: Num = serde_json::from_str(r#""1.5""#).unwrap();
        assert_eq!(n.0, dec!(1.5));
    }

    #[test]
    fn markets() {
        let m: MarketInfo = serde_json::from_str(
            r#"{"name":"BTC_USDT","stock":"BTC","money":"USDT","stockPrec":"6","moneyPrec":"2","feePrec":"6",
                "makerFee":"0.1","takerFee":"0.1","minAmount":"0.00001","minTotal":"1","tradesEnabled":true,
                "type":"spot","isCollateral":true,"maxTotal":"10000000","isTradFiFutures":false,"delistedAt":null,
                "tickSize":"0.01","stepSize":"0.000001"}"#,
        )
        .unwrap();
        assert_eq!((m.name.as_str(), m.kind.as_str()), ("BTC_USDT", "spot"));
        assert_eq!(
            (m.tick_size, m.step_size),
            (Some(dec!(0.01)), Some(dec!(0.000001)))
        );
    }

    #[test]
    fn klines_and_errors() {
        let ok: Envelope<Vec<KlineRow>> = serde_json::from_str(
            r#"{"success":true,"message":null,"result":[[1798124160,"49032.4","48970.56","49073.87","48940.85","15.379101","753911.00104088"]]}"#,
        )
        .unwrap();
        let r = &ok.result.unwrap()[0];
        assert_eq!(
            (r.0, r.2, r.3),
            (1798124160, dec!(48970.56), dec!(49073.87))
        );
        let bad: Envelope<Vec<KlineRow>> = serde_json::from_str(
            r#"{"success":false,"message":{"market":["Market is not available."]},"result":null}"#,
        )
        .unwrap();
        assert!(!bad.success && bad.result.is_none());
    }
}
