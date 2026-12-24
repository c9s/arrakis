//! Bullish (exchange.bullish.com) adapter: spot public market data over
//! REST and WebSocket ([`MarketDataApi`] and [`MarketStreamApi`] only).
//! Trading is not implemented, so a Bullish session cannot trade: that is
//! a compile error, not a runtime one.
//!
//! Bullish specifics worth knowing:
//!
//! - Names: spot markets are base and quote concatenated (`BTCUSD`,
//!   `BTCUSDC`), as arrakis names them; derivatives (`BTC-USDC-PERP`,
//!   dated futures, options) are left out. Several USD markets are listed
//!   but dead (XRPUSD: an empty book, no trades for days) or disabled
//!   (USDCUSD; Bullish lists USDUSDC instead).
//! - Klines: `GET /markets/:symbol/candle`, intervals 1m 5m 30m 1h 6h 12h
//!   1d, newest first, at most 100 a request; intervals without trades are
//!   left out (filled flat here). There is no candle stream: klines are
//!   built from trades, see `kline.rs`.
//! - Order books: the whole book, 200 levels a side, in every message;
//!   see `book.rs`.
//! - 24h tickers: a rolling 24 hours; no trade count.
//! - Rate limit: documented as 50 requests a second per IP, a 429
//!   blocking the IP for 60 s, but far lower in practice: REST requests
//!   are spaced 500 ms apart (see `rest.rs`), so a warmup of 1000 1m
//!   klines takes 5 s per topic.

mod book;
mod convert;
mod kline;
mod model;
mod rest;
mod stream;

use std::collections::HashSet;
use std::sync::Mutex;
use std::time::Duration;

use arrakis_exchange::{
    EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result, kline as kline_fill,
};
use arrakis_types::{
    ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Subscription, Symbol, Timestamp,
};

use crate::model::{Candle, MarketInfo};
use crate::rest::RestClient;

pub const PRODUCTION_REST: &str = "https://api.exchange.bullish.com/trading-api/v1";
/// The market data WebSockets live under this path (`/orderbook`,
/// `/trades`, `/tick`).
pub const PRODUCTION_WS: &str = "wss://api.exchange.bullish.com/trading-api/v1/market-data";

/// The most candles one `candle` request returns (`_pageSize` 100).
const PAGE: usize = 100;
/// The most klines one query returns (in up to 10 requests).
const MAX_KLINES: u16 = 1000;

#[derive(Debug, Clone)]
pub struct BullishConfig {
    pub market_type: MarketType,
    /// REST base URL, with `/trading-api/v1`. Defaults to production.
    pub rest_url: String,
    /// WebSocket base URL, with `/trading-api/v1/market-data`.
    pub ws_url: String,
}

impl BullishConfig {
    pub fn new(market_type: MarketType) -> Self {
        Self {
            market_type,
            rest_url: PRODUCTION_REST.into(),
            ws_url: PRODUCTION_WS.into(),
        }
    }
}

/// Bullish spot, public data only.
#[derive(Debug)]
pub struct Bullish {
    rest: RestClient,
    /// Spot symbols, from the market list.
    spot: Mutex<HashSet<Symbol>>,
    ws_url: String,
}

impl Bullish {
    pub fn new(config: BullishConfig) -> Result<Self> {
        if config.market_type != MarketType::Spot {
            return Err(ExchangeError::Unsupported(format!(
                "the Bullish adapter supports spot only, not {:?}",
                config.market_type
            )));
        }
        Ok(Self {
            rest: RestClient::new(&config.rest_url)?,
            spot: Mutex::new(HashSet::new()),
            ws_url: config.ws_url,
        })
    }

    async fn markets(&self) -> Result<Vec<MarketInfo>> {
        let markets: Vec<MarketInfo> = self.rest.public("/markets", &[]).await?;
        let mut spot = self.spot.lock().unwrap_or_else(|p| p.into_inner());
        spot.extend(
            markets
                .iter()
                .filter(|m| convert::is_spot(m))
                .map(|m| Symbol::new(&m.symbol)),
        );
        drop(spot);
        Ok(markets)
    }

    /// Fails unless `symbol` is a Bullish spot market, fetching the market
    /// list on a miss (a new listing).
    async fn check_spot(&self, symbol: &Symbol) -> Result<()> {
        if self.is_cached(symbol) {
            return Ok(());
        }
        self.markets().await?;
        if self.is_cached(symbol) {
            return Ok(());
        }
        Err(ExchangeError::Rejected {
            code: None,
            message: format!("Bullish has no spot market {symbol}"),
        })
    }

    fn is_cached(&self, symbol: &Symbol) -> bool {
        let spot = self.spot.lock().unwrap_or_else(|p| p.into_inner());
        spot.contains(symbol)
    }
}

impl Exchange for Bullish {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Bullish
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }
}

/// The start times a kline query covers, `[from, to]`: from `start`, at
/// most `limit` intervals (up to `end`); else the `limit` intervals up to
/// `end` (or `now`).
fn window(
    query: &KLineQuery,
    interval: Interval,
    limit: u16,
    now: Timestamp,
) -> (Timestamp, Timestamp) {
    let span = interval.duration() * u32::from(limit - 1);
    match query.start {
        Some(start) => {
            let last = start + span;
            (start, query.end.map_or(last, |e| e.min(last)))
        }
        None => {
            let to = query.end.unwrap_or(now);
            (interval.truncate(to) - span, to)
        }
    }
}

/// Query parameters for candles starting in `[from, to]`. Bullish's
/// datetime filters are exclusive at both ends (`gte` 17:00, `lte` 17:01
/// returns nothing), whatever their names say: widened by 1 ms each side.
fn candle_params(bucket: &str, from: Timestamp, to: Timestamp) -> Vec<(&'static str, String)> {
    let ms = Duration::from_millis(1);
    vec![
        ("timeBucket", bucket.to_owned()),
        ("createdAtDatetime[gte]", (from - ms).to_string()),
        ("createdAtDatetime[lte]", (to + ms).to_string()),
        ("_pageSize", PAGE.to_string()),
    ]
}

impl MarketDataApi for Bullish {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        let markets = self.markets().await?;
        Ok(markets.iter().filter_map(convert::market).collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let bucket = convert::time_bucket(interval)?;
        self.check_spot(symbol).await?;
        let limit = query.limit.unwrap_or(MAX_KLINES).clamp(1, MAX_KLINES);
        let now = Timestamp::now();
        let (from, mut to) = window(&query, interval, limit, now);
        let mut klines = Vec::new();
        // Newest first, a page at a time: each next page ends before the
        // oldest candle of the last.
        while from <= to {
            let page: Vec<Candle> = self
                .rest
                .public(
                    &format!("/markets/{symbol}/candle"),
                    &candle_params(bucket, from, to),
                )
                .await?;
            let full = page.len() >= PAGE;
            let oldest = page.iter().map(|c| c.created_at_timestamp).min();
            klines.extend(
                page.iter()
                    .map(|c| convert::rest_kline(symbol, interval, c, now))
                    .filter(|k| k.start_time >= from && k.start_time <= to),
            );
            match oldest {
                Some(oldest) if full => to = Timestamp::from_millis(oldest - 1),
                _ => break,
            }
        }
        klines.sort_by_key(|k| k.start_time);
        klines.dedup_by_key(|k| k.start_time);
        Ok(kline_fill::fill_query_gaps(
            klines,
            &query,
            usize::from(limit),
        ))
    }
}

impl MarketStreamApi for Bullish {
    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        match subscription {
            Subscription::KLine { interval, .. } => convert::time_bucket(*interval).map(drop),
            Subscription::Depth { .. }
            | Subscription::Trade { .. }
            | Subscription::Ticker { .. }
            | Subscription::BookTicker { .. } => Ok(()),
        }
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        if subscriptions.is_empty() {
            return;
        }
        // Only spot symbols; retry while the REST API is away.
        let mut delay = Duration::from_secs(1);
        let spot = loop {
            let mut spot = Vec::with_capacity(subscriptions.len());
            let mut failure = None;
            for sub in &subscriptions {
                match self.check_spot(sub.symbol()).await {
                    Ok(()) => spot.push(sub.clone()),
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
                None => break spot,
                Some(e) => {
                    tracing::warn!(error = %e, "Bullish market list unavailable, retrying");
                    tokio::select! {
                        () = tokio::time::sleep(delay) => {}
                        () = sink.closed() => return,
                    }
                    delay = (delay * 2).min(Duration::from_secs(60));
                }
            }
        };
        stream::run_market_stream(&self.ws_url, spot, sink).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: i64 = 60_000;
    /// 2026-12-24T17:00:00Z.
    const T0: i64 = 1_798_131_600_000;

    fn ts(ms: i64) -> Timestamp {
        Timestamp::from_millis(ms)
    }

    #[test]
    fn windows() {
        let now = ts(T0 + 10 * MIN + 30_000);
        // The latest 5, the newest forming.
        assert_eq!(
            window(&KLineQuery::default(), Interval::M1, 5, now),
            (ts(T0 + 6 * MIN), now)
        );
        let from = KLineQuery {
            start: Some(ts(T0)),
            ..Default::default()
        };
        assert_eq!(
            window(&from, Interval::M1, 3, now),
            (ts(T0), ts(T0 + 2 * MIN))
        );
        let gap = KLineQuery {
            start: Some(ts(T0)),
            end: Some(ts(T0 + MIN)),
            limit: Some(10),
        };
        assert_eq!(window(&gap, Interval::M1, 10, now), (ts(T0), ts(T0 + MIN)));
        let until = KLineQuery {
            end: Some(ts(T0 + 5 * MIN)),
            ..Default::default()
        };
        assert_eq!(
            window(&until, Interval::M1, 4, now),
            (ts(T0 + 2 * MIN), ts(T0 + 5 * MIN))
        );
    }

    #[test]
    fn candle_requests_widen_the_exclusive_filters() {
        assert_eq!(
            candle_params("1m", ts(T0), ts(T0 + MIN)),
            [
                ("timeBucket", "1m".to_owned()),
                (
                    "createdAtDatetime[gte]",
                    "2026-12-24T16:59:59.999Z".to_owned()
                ),
                (
                    "createdAtDatetime[lte]",
                    "2026-12-24T17:01:00.001Z".to_owned()
                ),
                ("_pageSize", "100".to_owned()),
            ]
        );
    }
}
