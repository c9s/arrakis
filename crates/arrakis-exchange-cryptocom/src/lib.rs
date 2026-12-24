//! Crypto.com Exchange adapter: spot public market data over the v1 REST
//! API and market WebSocket ([`MarketDataApi`] and [`MarketStreamApi`]
//! only). Trading is not implemented, so a Crypto.com session cannot trade:
//! that is a compile error, not a runtime one.
//!
//! Crypto.com specifics worth knowing:
//!
//! - Names: spot pairs are `BTC_USDT` (`inst_type` `CCY_PAIR`);
//!   derivatives share the instrument list (`BTCUSD-PERP`) and are left
//!   out. arrakis symbols are base and quote concatenated (`BTCUSDT`).
//!   `BTC_USD` is a separate pair from `BTC_USDT`.
//! - Klines: `public/get-candlestick` returns at most 300 candles, the
//!   newest within `[start_ts, end_ts]` (it ignores `start_ts` without
//!   `end_ts`); intervals without trades come as flat candles. No quote
//!   volume or trade count.
//! - Order books: `book.{inst}.50` (50 is the deepest), a snapshot and
//!   updates chained by update id (see `book.rs`).
//! - 24h tickers: a rolling 24 hours; the open is derived from the change
//!   ratio, the traded value is in USD (see `convert.rs`).

mod book;
mod convert;
mod model;
mod rest;
mod stream;

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use arrakis_exchange::{
    EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result, kline,
};
use arrakis_types::{
    ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Subscription, Symbol, Timestamp,
};

use crate::model::{Candle, DataList, Instrument};
use crate::rest::RestClient;
use crate::stream::Pair;

pub const PRODUCTION_REST: &str = "https://api.crypto.com/exchange/v1";
pub const PRODUCTION_WS: &str = "wss://stream.crypto.com/exchange/v1/market";

/// The most candles `public/get-candlestick` returns.
const MAX_CANDLES: u16 = 300;

#[derive(Debug, Clone)]
pub struct CryptoComConfig {
    pub market_type: MarketType,
    /// REST base URL, up to `/exchange/v1`. Defaults to production.
    pub rest_url: String,
    /// The market data WebSocket.
    pub ws_url: String,
}

impl CryptoComConfig {
    pub fn new(market_type: MarketType) -> Self {
        Self {
            market_type,
            rest_url: PRODUCTION_REST.into(),
            ws_url: PRODUCTION_WS.into(),
        }
    }
}

/// Crypto.com Exchange spot, public data only.
#[derive(Debug)]
pub struct CryptoCom {
    rest: RestClient,
    pairs: Mutex<HashMap<Symbol, Pair>>,
    ws_url: String,
}

impl CryptoCom {
    pub fn new(config: CryptoComConfig) -> Result<Self> {
        if config.market_type != MarketType::Spot {
            return Err(ExchangeError::Unsupported(format!(
                "the Crypto.com adapter supports spot only, not {:?}",
                config.market_type
            )));
        }
        Ok(Self {
            rest: RestClient::new(&config.rest_url)?,
            pairs: Mutex::new(HashMap::new()),
            ws_url: config.ws_url,
        })
    }

    /// The instrument list; caches the spot pairs' names.
    async fn instruments(&self) -> Result<Vec<Instrument>> {
        let list: DataList<Instrument> = self.rest.public("public/get-instruments", &[]).await?;
        let mut map = self.pairs.lock().unwrap_or_else(|p| p.into_inner());
        for i in list.data.iter().filter(|i| convert::is_spot(i)) {
            let symbol = convert::symbol(i);
            map.insert(
                symbol.clone(),
                Pair {
                    symbol,
                    local: i.symbol.clone(),
                    quote: i.quote_ccy.clone(),
                    price_decimals: i.quote_decimals,
                },
            );
        }
        drop(map);
        Ok(list.data)
    }

    /// The pair of `symbol`, fetching the instrument list on a miss (a new
    /// listing).
    async fn pair(&self, symbol: &Symbol) -> Result<Pair> {
        if let Some(pair) = self.cached(symbol) {
            return Ok(pair);
        }
        self.instruments().await?;
        self.cached(symbol).ok_or_else(|| ExchangeError::Rejected {
            code: None,
            message: format!("Crypto.com has no spot pair {symbol}"),
        })
    }

    fn cached(&self, symbol: &Symbol) -> Option<Pair> {
        let map = self.pairs.lock().unwrap_or_else(|p| p.into_inner());
        map.get(symbol).cloned()
    }
}

impl Exchange for CryptoCom {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::CryptoCom
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }
}

impl MarketDataApi for CryptoCom {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        let instruments = self.instruments().await?;
        Ok(instruments.iter().filter_map(convert::market).collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let timeframe = convert::timeframe(interval)?;
        let pair = self.pair(symbol).await?;
        let limit = query.limit.unwrap_or(MAX_CANDLES).clamp(1, MAX_CANDLES);
        let params = candle_params(&pair.local, timeframe, interval, &query, limit);
        let result: DataList<Candle> = self.rest.public("public/get-candlestick", &params).await?;
        let now = Timestamp::now();
        let mut klines: Vec<KLine> = result
            .data
            .iter()
            .map(|c| convert::rest_kline(symbol, interval, c, now))
            .filter(|k| query.start.is_none_or(|s| k.start_time >= s))
            .filter(|k| query.end.is_none_or(|e| k.start_time <= e))
            .collect();
        klines.sort_by_key(|k| k.start_time);
        klines.dedup_by_key(|k| k.start_time);
        // REST sends intervals without trades as flat candles already; this
        // only guards against holes.
        Ok(kline::fill_query_gaps(klines, &query, usize::from(limit)))
    }
}

/// `public/get-candlestick` parameters. Crypto.com answers with the newest
/// `count` candles overlapping `[start_ts, end_ts]` and ignores a
/// `start_ts` alone, so a query from a start asks for the `limit`
/// intervals that follow it.
fn candle_params(
    local: &str,
    timeframe: &str,
    interval: Interval,
    query: &KLineQuery,
    limit: u16,
) -> Vec<(&'static str, String)> {
    let mut params = vec![
        ("instrument_name", local.to_owned()),
        ("timeframe", timeframe.to_owned()),
        ("count", limit.to_string()),
    ];
    let end = match query.start {
        Some(start) => {
            let span = interval.duration() * u32::from(limit) - Duration::from_millis(1);
            let last = start + span;
            params.push(("start_ts", start.as_millis().to_string()));
            Some(query.end.map_or(last, |e| e.min(last)))
        }
        None => query.end,
    };
    if let Some(end) = end {
        params.push(("end_ts", end.as_millis().to_string()));
    }
    params
}

impl MarketStreamApi for CryptoCom {
    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        match subscription {
            Subscription::KLine { interval, .. } => convert::timeframe(*interval).map(drop),
            _ => Ok(()),
        }
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        if subscriptions.is_empty() {
            return;
        }
        // Resolve Crypto.com names first; retry while the REST API is away.
        let mut delay = Duration::from_secs(1);
        let resolved = loop {
            let mut resolved = Vec::with_capacity(subscriptions.len());
            let mut failure = None;
            for sub in &subscriptions {
                match self.pair(sub.symbol()).await {
                    Ok(pair) => resolved.push((sub.clone(), pair)),
                    Err(ExchangeError::Rejected { message, .. }) => {
                        tracing::error!(session = %sink.session(), "{message}; not subscribed");
                    }
                    Err(e) => {
                        failure = Some(e);
                        break;
                    }
                }
            }
            match failure {
                None => break resolved,
                Some(e) => {
                    tracing::warn!(error = %e, "Crypto.com instrument list unavailable, retrying");
                    tokio::select! {
                        () = tokio::time::sleep(delay) => {}
                        () = sink.closed() => return,
                    }
                    delay = (delay * 2).min(Duration::from_secs(60));
                }
            }
        };
        stream::run_market_stream(&self.ws_url, resolved, sink).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(query: KLineQuery, limit: u16) -> Vec<(&'static str, String)> {
        candle_params("BTC_USDT", "1m", Interval::M1, &query, limit)
    }

    #[test]
    fn candle_queries() {
        assert_eq!(
            params(KLineQuery::default(), 300),
            vec![
                ("instrument_name", "BTC_USDT".to_owned()),
                ("timeframe", "1m".to_owned()),
                ("count", "300".to_owned()),
            ]
        );
        // From a start: the `limit` minutes after it.
        let from = params(
            KLineQuery {
                start: Some(Timestamp::from_millis(60_000)),
                ..KLineQuery::default()
            },
            3,
        );
        assert_eq!(
            &from[3..],
            &[
                ("start_ts", "60000".to_owned()),
                ("end_ts", "239999".to_owned())
            ]
        );
        // An earlier end wins.
        let both = params(
            KLineQuery {
                start: Some(Timestamp::from_millis(60_000)),
                end: Some(Timestamp::from_millis(120_000)),
                limit: None,
            },
            3,
        );
        assert_eq!(both[4], ("end_ts", "120000".to_owned()));
        let to = params(
            KLineQuery {
                end: Some(Timestamp::from_millis(120_000)),
                ..KLineQuery::default()
            },
            3,
        );
        assert_eq!(&to[3..], &[("end_ts", "120000".to_owned())]);
    }
}
