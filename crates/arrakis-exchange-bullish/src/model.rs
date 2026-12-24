//! Bullish wire structs (REST `trading-api/v1` and the public market data
//! WebSockets). Decimals and times are strings (`"49546.4000"`,
//! `"1798135206707"`); Bullish adds fields freely, so nothing here denies
//! unknown ones.

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

/// An error answer: `{"message", "errorCode", "errorCodeName"}`, or
/// `{"type", "message"}` for a bad parameter.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ErrorBody {
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub error_code: Option<i64>,
    #[serde(default)]
    pub error_code_name: Option<String>,
    #[serde(default, rename = "type")]
    pub kind: Option<String>,
}

/// One entry of `GET /markets`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MarketInfo {
    /// `BTCUSD` for spot, `BTC-USDC-PERP` for a perpetual.
    pub symbol: String,
    pub base_symbol: String,
    pub quote_symbol: String,
    /// `SPOT`, `PERPETUAL`, `DATED_FUTURE` or `OPTION`.
    pub market_type: String,
    pub tick_size: Decimal,
    /// Quantity decimals.
    #[serde(deserialize_with = "u32_text")]
    pub quantity_precision: u32,
    pub min_quantity_limit: Decimal,
    pub max_quantity_limit: Decimal,
    #[serde(default)]
    pub market_enabled: bool,
}

/// `GET /markets/:symbol/candle`. `createdAtTimestamp` is the start.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Candle {
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    /// Base volume.
    pub volume: Decimal,
    #[serde(deserialize_with = "i64_text")]
    pub created_at_timestamp: i64,
}

// ---- WebSocket ----

/// Every message of the market data WebSockets: a JSON-RPC answer to a
/// command (`id` with `result` or `error`; the result is not read), or data (`type` `snapshot` or
/// `update`, `dataType`, `data`).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WsMessage<'a> {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub error: Option<RpcError>,
    #[serde(default, rename = "type", borrow)]
    pub kind: Option<&'a str>,
    #[serde(default, borrow)]
    pub data_type: Option<&'a str>,
    #[serde(default, borrow)]
    pub data: Option<&'a RawValue>,
}

/// `{"code": "-32602", "errorCode": "29013", "errorCodeName": "'NOPEUSD'
/// is not a valid symbol"}`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RpcError {
    #[serde(default, deserialize_with = "opt_text")]
    pub error_code: Option<String>,
    #[serde(default)]
    pub error_code_name: Option<String>,
}

/// `V1TALevel2`: the whole book, up to 200 levels a side, as flat
/// `[price, quantity, price, quantity, ...]` arrays.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WsLevel2 {
    pub symbol: String,
    pub bids: Vec<Decimal>,
    pub asks: Vec<Decimal>,
    /// The engine's sequence numbers this book covers, `[first, last]`.
    pub sequence_number_range: [u64; 2],
    #[serde(deserialize_with = "i64_text")]
    pub timestamp: i64,
}

/// `V1TALevel1`: best bid and ask as `[price, quantity]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WsLevel1 {
    pub symbol: String,
    #[serde(default)]
    pub bid: Vec<Decimal>,
    #[serde(default)]
    pub ask: Vec<Decimal>,
    #[serde(deserialize_with = "i64_text")]
    pub timestamp: i64,
}

/// `V1TAAnonymousTradeUpdate`: trades of one symbol, oldest first.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct WsTrades {
    pub symbol: String,
    #[serde(default)]
    pub trades: Vec<Trade>,
}

/// A public trade, from REST `GET /markets/:symbol/trades` and the
/// `anonymousTrades` topic alike.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Trade {
    pub trade_id: String,
    pub price: Decimal,
    pub quantity: Decimal,
    /// The taker's side, `BUY` or `SELL`.
    pub side: String,
    #[serde(deserialize_with = "i64_text")]
    pub created_at_timestamp: i64,
}

/// `V1TATickerResponse` (and REST `GET /markets/:symbol/tick`). Prices are
/// null on a market without trades in the window.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Tick {
    pub symbol: String,
    #[serde(default)]
    pub open: Option<Decimal>,
    #[serde(default)]
    pub high: Option<Decimal>,
    #[serde(default)]
    pub low: Option<Decimal>,
    #[serde(default)]
    pub last: Option<Decimal>,
    #[serde(default)]
    pub base_volume: Option<Decimal>,
    #[serde(default)]
    pub quote_volume: Option<Decimal>,
    #[serde(deserialize_with = "i64_text")]
    pub created_at_timestamp: i64,
}

fn i64_text<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw<'a> {
        Int(i64),
        Text(&'a str),
    }
    match Raw::deserialize(d)? {
        Raw::Int(n) => Ok(n),
        Raw::Text(s) => s.parse().map_err(serde::de::Error::custom),
    }
}

fn u32_text<'de, D: Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    let n = i64_text(d)?;
    u32::try_from(n).map_err(serde::de::Error::custom)
}

/// A string or a number, as text.
fn opt_text<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Ok(match Option::<serde_json::Value>::deserialize(d)? {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(s)) => Some(s),
        Some(other) => Some(other.to_string()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn markets_parse() {
        let text = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/testdata/markets.json"
        ))
        .unwrap();
        let markets: Vec<MarketInfo> = serde_json::from_str(&text).unwrap();
        let btc = markets.iter().find(|m| m.symbol == "BTCUSD").unwrap();
        assert_eq!(
            (
                btc.tick_size,
                btc.quantity_precision,
                btc.min_quantity_limit
            ),
            (dec!(0.1), 8, dec!(0.0001))
        );
        assert!(markets.iter().any(|m| m.market_type == "PERPETUAL"));
    }

    #[test]
    fn numbers_from_text_or_json() {
        let c: Candle = serde_json::from_str(
            r#"{"open":"1","high":"2","low":"0.5","close":"1.5","volume":"3","otcVolume":"0","createdAtTimestamp":"1798135260000","createdAtDatetime":"2026-12-24T18:01:00.000Z","publishedAtTimestamp":"1798135265071"}"#,
        )
        .unwrap();
        assert_eq!(c.created_at_timestamp, 1_798_135_260_000);
        let e: RpcError =
            serde_json::from_str(r#"{"code":"-32602","errorCode":29013,"errorCodeName":"x"}"#)
                .unwrap();
        assert_eq!(e.error_code.as_deref(), Some("29013"));
    }
}
