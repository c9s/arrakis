//! HTX (formerly Huobi) exchange adapter: spot public market data over REST
//! and WebSocket ([`MarketDataApi`] and [`MarketStreamApi`] only). Trading
//! is not implemented, so an HTX session cannot trade: that is a compile
//! error, not a runtime one.
//!
//! HTX specifics worth knowing:
//!
//! - Names: HTX symbols are lowercase base and quote (`btcusdt`); arrakis
//!   symbols are the same in uppercase (`BTCUSDT`).
//! - Klines: REST `GET /market/history/kline` returns the latest `size`
//!   candles (at most 2000), newest first, and takes no start or end: a
//!   query's start and end only filter those. Minutes without trades come
//!   as flat candles in REST and the stream alike. Intervals: 1m, 5m, 15m,
//!   30m, 1h, 4h; HTX's day and week candles start at 00:00 UTC+8, so they
//!   are refused.
//! - Numbers: decimals are JSON numbers, some in exponent form; they are
//!   read from their text, never through `f64`.
//! - WebSocket: every frame is GZIP-compressed binary; the application
//!   heartbeat is `{"ping": n}` answered by `{"pong": n}`. Order books
//!   (incremental, 400 levels) live on a second endpoint, `/feed`.
//! - 24h tickers: HTX's market detail is a rolling 24 hours, like arrakis's.

mod convert;
mod model;
mod rest;
mod stream;

use arrakis_exchange::{
    EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result, kline,
};
use arrakis_types::{
    ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Subscription, Symbol, Timestamp,
};

use crate::model::{Candle, SymbolInfo};
use crate::rest::RestClient;

pub const PRODUCTION_REST: &str = "https://api.huobi.pro";
/// Klines, trades, best bid/offer and tickers.
pub const PRODUCTION_WS: &str = "wss://api.huobi.pro/ws";
/// Incremental order books (MBP).
pub const PRODUCTION_FEED: &str = "wss://api.huobi.pro/feed";

/// The most candles `GET /market/history/kline` returns.
const MAX_CANDLES: usize = 2000;

#[derive(Debug, Clone)]
pub struct HtxConfig {
    pub market_type: MarketType,
    /// REST base URL. Defaults to production.
    pub rest_url: String,
    /// Market WebSocket (`/ws`).
    pub ws_url: String,
    /// Order book WebSocket (`/feed`).
    pub feed_url: String,
}

impl HtxConfig {
    pub fn new(market_type: MarketType) -> Self {
        Self {
            market_type,
            rest_url: PRODUCTION_REST.into(),
            ws_url: PRODUCTION_WS.into(),
            feed_url: PRODUCTION_FEED.into(),
        }
    }
}

/// HTX spot, public data only.
#[derive(Debug)]
pub struct Htx {
    rest: RestClient,
    ws_url: String,
    feed_url: String,
}

impl Htx {
    pub fn new(config: HtxConfig) -> Result<Self> {
        if config.market_type != MarketType::Spot {
            return Err(ExchangeError::Unsupported(format!(
                "the HTX adapter supports spot only, not {:?}",
                config.market_type
            )));
        }
        Ok(Self {
            rest: RestClient::new(&config.rest_url)?,
            ws_url: config.ws_url,
            feed_url: config.feed_url,
        })
    }
}

impl Exchange for Htx {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Htx
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }
}

impl MarketDataApi for Htx {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        let symbols: Vec<SymbolInfo> = self.rest.public("/v1/common/symbols", &[]).await?;
        Ok(symbols.iter().filter_map(convert::market).collect())
    }

    /// The latest candles only (HTX takes no start or end): `query.start`
    /// and `query.end` filter them, `query.limit` (default and most 2000)
    /// sets how many are asked for.
    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let period = convert::period(interval)?;
        let limit = query
            .limit
            .map_or(MAX_CANDLES, usize::from)
            .min(MAX_CANDLES);
        // With a start, ask for everything there is: the oldest are wanted.
        let size = if query.start.is_some() {
            MAX_CANDLES
        } else {
            limit
        };
        let params = [
            ("symbol", convert::local_symbol(symbol)),
            ("period", period.to_owned()),
            ("size", size.max(1).to_string()),
        ];
        let candles: Vec<Candle> = self.rest.public("/market/history/kline", &params).await?;
        let now = Timestamp::now();
        let mut klines: Vec<KLine> = candles
            .iter()
            .map(|c| convert::rest_kline(symbol, interval, c, now))
            .filter(|k| query.start.is_none_or(|s| k.start_time >= s))
            .filter(|k| query.end.is_none_or(|e| k.start_time <= e))
            .collect();
        klines.sort_by_key(|k| k.start_time);
        klines.dedup_by_key(|k| k.start_time);
        // HTX sends minutes without trades as flat candles already; this
        // only guards against holes.
        Ok(kline::fill_query_gaps(klines, &query, limit))
    }
}

impl MarketStreamApi for Htx {
    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        match subscription {
            Subscription::KLine { interval, .. } => convert::period(*interval).map(drop),
            _ => Ok(()),
        }
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        if subscriptions.is_empty() {
            return;
        }
        stream::run_market_stream(&self.ws_url, &self.feed_url, subscriptions, sink).await;
    }
}
