//! Order book depth: the diff stream (`<symbol>@depth@100ms`) kept in sync
//! with REST snapshots by [`arrakis_exchange::diff_book`]: spot diffs chain
//! by first id, futures diffs by `pu`. This module parses diffs and fetches
//! snapshots.

use std::time::Duration;

use arrakis_types::{BookLevels, ExchangeError, Price, PriceLevel, Quantity, Symbol, Timestamp};
use serde::Deserialize;

pub(crate) use arrakis_exchange::diff_book::DepthDiff;

use crate::model::CombinedMessage;
use crate::rest::RestClient;

/// Levels per snapshot (request weight 50 on spot, 20 on futures).
pub(crate) const SNAPSHOT_LIMIT: u16 = 1000;

/// Where a market stream gets depth snapshots from.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DepthSource<'a> {
    pub rest: &'a RestClient,
    /// `/api/v3/depth` or `/fapi/v1/depth`.
    pub path: &'static str,
    pub futures: bool,
}

impl DepthSource<'_> {
    /// A snapshot of `symbol`, after waiting `delay` (to back off retries).
    pub(crate) async fn fetch(
        self,
        symbol: Symbol,
        delay: Duration,
    ) -> (Symbol, Result<BookLevels, ExchangeError>) {
        tokio::time::sleep(delay).await;
        let params = vec![
            ("symbol", symbol.as_str().to_owned()),
            ("limit", SNAPSHOT_LIMIT.to_string()),
        ];
        let result = self
            .rest
            .public::<RestDepth>(self.path, params)
            .await
            .map(|d| d.into_levels(symbol.clone()));
        (symbol, result)
    }
}

#[derive(Debug, Deserialize)]
struct WsDepthUpdate {
    #[serde(rename = "E")]
    event_time: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "U")]
    first: u64,
    #[serde(rename = "u")]
    last: u64,
    #[serde(rename = "pu", default)]
    prev: Option<u64>,
    #[serde(rename = "b")]
    bids: Vec<(Price, Quantity)>,
    #[serde(rename = "a")]
    asks: Vec<(Price, Quantity)>,
}

/// `GET /api/v3/depth` and `GET /fapi/v1/depth`.
#[derive(Debug, Deserialize)]
pub(crate) struct RestDepth {
    #[serde(rename = "lastUpdateId")]
    last_update_id: u64,
    /// Futures only: message time.
    #[serde(rename = "E", default)]
    event_time: Option<i64>,
    bids: Vec<(Price, Quantity)>,
    asks: Vec<(Price, Quantity)>,
}

fn levels(raw: Vec<(Price, Quantity)>) -> Vec<PriceLevel> {
    raw.into_iter()
        .map(|(price, quantity)| PriceLevel { price, quantity })
        .collect()
}

impl RestDepth {
    pub(crate) fn into_levels(self, symbol: Symbol) -> BookLevels {
        BookLevels {
            symbol,
            bids: levels(self.bids),
            asks: levels(self.asks),
            update_id: self.last_update_id,
            event_time: self
                .event_time
                .map_or_else(Timestamp::now, Timestamp::from_millis),
        }
    }
}

/// A diff from the combined stream, or `None` for any other stream.
pub(crate) fn parse_depth_message(text: &str) -> Result<Option<DepthDiff>, String> {
    let msg: CombinedMessage<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
    if !msg.stream.contains("@depth") {
        return Ok(None);
    }
    let u: WsDepthUpdate = serde_json::from_str(msg.data.get()).map_err(|e| e.to_string())?;
    Ok(Some(DepthDiff {
        first: u.first,
        last: u.last,
        prev: u.prev,
        levels: BookLevels {
            symbol: Symbol::new(&u.symbol),
            bids: levels(u.bids),
            asks: levels(u.asks),
            update_id: u.last,
            event_time: Timestamp::from_millis(u.event_time),
        },
    }))
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn parses_spot_and_futures_diffs() {
        // From Binance's API docs (spot) and bbgo's futures fixture.
        let spot = r#"{"stream":"bnbbtc@depth@100ms","data":{"e":"depthUpdate","E":1672515782136,"s":"BNBBTC","U":157,"u":160,"b":[["0.0024","10"]],"a":[["0.0026","100"],["0.0027","0"]]}}"#;
        let d = parse_depth_message(spot).unwrap().unwrap();
        assert_eq!((d.first, d.last, d.prev), (157, 160, None));
        assert_eq!(d.levels.symbol.as_str(), "BNBBTC");
        assert_eq!(d.levels.bids[0].price, Price::new(dec!(0.0024)));
        assert_eq!(d.levels.asks[1].quantity, Quantity::new(dec!(0)));
        assert_eq!(d.levels.update_id, 160);

        let futures = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":123456789,"T":123456788,"s":"BTCUSDT","U":157,"u":160,"pu":149,"b":[["7403.89","0.002"]],"a":[["7405.96","3.340"]]}}"#;
        let d = parse_depth_message(futures).unwrap().unwrap();
        assert_eq!(d.prev, Some(149));

        let other = r#"{"stream":"btcusdt@trade","data":{}}"#;
        assert_eq!(parse_depth_message(other).unwrap(), None);
    }

    #[test]
    fn parses_rest_snapshot() {
        let body = r#"{"lastUpdateId":1027024,"bids":[["4.00000000","431.00000000"]],"asks":[["4.00000200","12.00000000"]]}"#;
        let raw: RestDepth = serde_json::from_str(body).unwrap();
        let l = raw.into_levels(Symbol::new("BNBBTC"));
        assert_eq!(l.update_id, 1027024);
        assert_eq!(l.bids[0].quantity, Quantity::new(dec!(431)));
        assert_eq!(l.asks[0].price, Price::new(dec!(4.000002)));
    }
}
