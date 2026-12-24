//! Gate wire structs.
//!
//! REST (`/api/v4/spot/...`) and WebSocket v4 both send decimals as JSON
//! strings, which `rust_decimal` reads exactly.

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;

/// A REST error body: `{"label": "INVALID_CURRENCY_PAIR", "message": ...}`.
#[derive(Debug, Deserialize)]
pub(crate) struct ErrorBody {
    pub label: String,
    #[serde(default)]
    pub message: String,
}

/// One entry of `GET /spot/currency_pairs`.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CurrencyPair {
    /// `BTC_USDT`.
    pub id: String,
    pub base: String,
    pub quote: String,
    #[serde(default)]
    pub min_base_amount: Option<Decimal>,
    #[serde(default)]
    pub min_quote_amount: Option<Decimal>,
    #[serde(default)]
    pub max_base_amount: Option<Decimal>,
    /// Quantity decimals.
    pub amount_precision: u32,
    /// Price decimals.
    pub precision: u32,
    /// `tradable`, `untradable`, `buyable`, `sellable`.
    pub trade_status: String,
}

/// A `GET /spot/candlesticks` row: `[start (s), quote volume, close, high,
/// low, open, base volume, window closed]`, all strings.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CandleRow(
    pub String,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    pub Decimal,
    #[serde(default)] pub Option<Decimal>,
    #[serde(default)] pub Option<String>,
);

/// `GET /spot/order_book?with_id=true`.
#[derive(Debug, Deserialize)]
pub(crate) struct RestBook {
    /// The book's update id, comparable with the stream's `U` / `u`.
    pub id: u64,
    /// Last change of the book, in milliseconds.
    #[serde(default)]
    pub update: Option<i64>,
    pub bids: Vec<(Decimal, Decimal)>,
    pub asks: Vec<(Decimal, Decimal)>,
}

// ---- WebSocket v4 ----

/// Every frame: a subscription answer (`event` `subscribe`, `error` set on
/// failure), a pong, or an `update` of a channel with its `result`.
#[derive(Debug, Deserialize)]
pub(crate) struct WsFrame<'a> {
    #[serde(default, borrow)]
    pub channel: Option<&'a str>,
    #[serde(default, borrow)]
    pub event: Option<&'a str>,
    #[serde(default)]
    pub time_ms: Option<i64>,
    #[serde(default)]
    pub error: Option<WsError>,
    #[serde(default, borrow)]
    pub result: Option<&'a RawValue>,
    #[serde(default)]
    pub payload: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsError {
    pub code: i64,
    pub message: String,
}

/// `spot.candlesticks`.
#[derive(Debug, Deserialize)]
pub(crate) struct WsCandle {
    /// Window start, seconds.
    pub t: String,
    /// Quote volume.
    pub v: Decimal,
    pub c: Decimal,
    pub h: Decimal,
    pub l: Decimal,
    pub o: Decimal,
    /// `<interval>_<pair>`, e.g. `1m_BTC_USDT`.
    pub n: String,
    /// Base volume.
    pub a: Decimal,
    /// The window has closed; may be absent.
    #[serde(default)]
    pub w: Option<bool>,
}

/// `spot.trades`.
#[derive(Debug, Deserialize)]
pub(crate) struct WsTrade {
    pub id: u64,
    /// Milliseconds with a fraction: `"1798124634492.028000"`.
    pub create_time_ms: Decimal,
    /// The taker's side.
    pub side: String,
    pub currency_pair: String,
    pub amount: Decimal,
    pub price: Decimal,
}

/// `spot.book_ticker`.
#[derive(Debug, Deserialize)]
pub(crate) struct WsBookTicker {
    /// Milliseconds.
    pub t: i64,
    pub s: String,
    pub b: Decimal,
    #[serde(rename = "B")]
    pub bid_size: Decimal,
    pub a: Decimal,
    #[serde(rename = "A")]
    pub ask_size: Decimal,
}

/// `spot.order_book_update`.
#[derive(Debug, Deserialize)]
pub(crate) struct WsBookUpdate {
    /// Milliseconds.
    pub t: i64,
    pub s: String,
    #[serde(rename = "U")]
    pub first: u64,
    pub u: u64,
    #[serde(default)]
    pub b: Vec<(Decimal, Decimal)>,
    #[serde(default)]
    pub a: Vec<(Decimal, Decimal)>,
    /// A whole book replacing the local one; absent when false.
    #[serde(default)]
    pub full: bool,
}

/// `spot.tickers`: a rolling 24 hours, without a time of its own.
#[derive(Debug, Deserialize)]
pub(crate) struct WsTicker {
    pub currency_pair: String,
    pub last: Decimal,
    /// Percent change over 24 hours (`"5.3729"`).
    pub change_percentage: Decimal,
    pub base_volume: Decimal,
    pub quote_volume: Decimal,
    pub high_24h: Decimal,
    pub low_24h: Decimal,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn candle_rows() {
        let body = r#"[["1798124340","2764134.39072520","49045.7","49107.8","49000","49073.8","56.35425900","true"]]"#;
        let rows: Vec<CandleRow> = serde_json::from_str(body).unwrap();
        let r = &rows[0];
        assert_eq!(
            (r.0.as_str(), r.1, r.2),
            ("1798124340", dec!(2764134.39072520), dec!(49045.7))
        );
        assert_eq!(
            (r.6, r.7.as_deref()),
            (Some(dec!(56.35425900)), Some("true"))
        );
    }

    #[test]
    fn trade_times_keep_their_fraction() {
        let t: WsTrade = serde_json::from_str(
            r#"{"id":244641398,"id_market":244641398,"create_time":1798124634,"create_time_ms":"1798124634492.028000",
                "side":"buy","currency_pair":"BTC_USDT","amount":"0.004132","price":"49301.5","range":"244641398-244641398",
                "stock":"BTC","money":"USDT","trade_mode":0}"#,
        )
        .unwrap();
        assert_eq!(t.create_time_ms, dec!(1798124634492.028000));
    }
}
