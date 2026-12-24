//! WhiteBIT exchange adapter: spot public market data over REST and
//! WebSocket ([`MarketDataApi`] and [`MarketStreamApi`] only). Trading is
//! not implemented, so a WhiteBIT session cannot trade: that is a compile
//! error, not a runtime one.
//!
//! WhiteBIT specifics worth knowing:
//!
//! - Names: markets are `BTC_USDT`; arrakis symbols are base and quote
//!   concatenated (`BTCUSDT`). `/api/v4/public/markets` also lists futures
//!   (`BTC_PERP`, base BTC, quote USDT), left out here.
//! - Klines: `/api/v1/public/kline`, at most 1440 a request. With `limit`
//!   the server ignores `start` (it counts back from `end`), so the adapter
//!   always asks for an explicit `start`..`end` window instead; `end` may
//!   not be in the future. Intervals without trades come as flat candles.
//! - WebSocket: `wss://wss.whitebit.com/ws` (`api.whitebit.com` is
//!   deprecated, closing on 2027-03-01). Most channels hold one
//!   subscription per connection, so kline subscriptions take a connection
//!   each (see `stream.rs`).
//! - Order books: 100 levels (WhiteBIT's most) kept locally, continuity
//!   checked by update id; no checksum.
//! - 24h tickers: rolling 24 hours, like arrakis's; no trade count and no
//!   time (the receive time is used).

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

use crate::model::{KlineRow, MarketInfo};
use crate::rest::RestClient;
use crate::stream::Pair;

pub const PRODUCTION_REST: &str = "https://whitebit.com";
pub const PRODUCTION_WS: &str = "wss://wss.whitebit.com/ws";

/// The most candles asked for at once: WhiteBIT's 1440 less one, as a
/// window whose end is left to the server may reach one candle further.
const MAX_CANDLES: u64 = 1439;

/// Candles per query when none is asked for.
const DEFAULT_CANDLES: u64 = 1000;

#[derive(Debug, Clone)]
pub struct WhitebitConfig {
    pub market_type: MarketType,
    /// REST base URL. Defaults to production.
    pub rest_url: String,
    pub ws_url: String,
}

impl WhitebitConfig {
    pub fn new(market_type: MarketType) -> Self {
        Self {
            market_type,
            rest_url: PRODUCTION_REST.into(),
            ws_url: PRODUCTION_WS.into(),
        }
    }
}

/// WhiteBIT spot, public data only.
#[derive(Debug)]
pub struct Whitebit {
    rest: RestClient,
    /// arrakis symbol -> WhiteBIT market name, spot only.
    markets: Mutex<HashMap<Symbol, String>>,
    ws_url: String,
}

impl Whitebit {
    pub fn new(config: WhitebitConfig) -> Result<Self> {
        if config.market_type != MarketType::Spot {
            return Err(ExchangeError::Unsupported(format!(
                "the WhiteBIT adapter supports spot only, not {:?}",
                config.market_type
            )));
        }
        Ok(Self {
            rest: RestClient::new(&config.rest_url)?,
            markets: Mutex::new(HashMap::new()),
            ws_url: config.ws_url,
        })
    }

    async fn market_infos(&self) -> Result<Vec<MarketInfo>> {
        let infos: Vec<MarketInfo> = self.rest.bare("/api/v4/public/markets", &[]).await?;
        let mut map = self.markets.lock().unwrap_or_else(|p| p.into_inner());
        for m in infos.iter().filter(|m| convert::is_spot(m)) {
            map.insert(convert::symbol(m), m.name.clone());
        }
        drop(map);
        Ok(infos)
    }

    /// The WhiteBIT name of `symbol`, fetching the market list on a miss (a
    /// new listing).
    async fn local(&self, symbol: &Symbol) -> Result<String> {
        if let Some(local) = self.cached(symbol) {
            return Ok(local);
        }
        self.market_infos().await?;
        self.cached(symbol).ok_or_else(|| ExchangeError::Rejected {
            code: None,
            message: format!("WhiteBIT has no spot market {symbol}"),
        })
    }

    fn cached(&self, symbol: &Symbol) -> Option<String> {
        let map = self.markets.lock().unwrap_or_else(|p| p.into_inner());
        map.get(symbol).cloned()
    }
}

/// The `start` and `end` (seconds, both inclusive; `end` `None` for "now")
/// of a kline request for `query`, at most `limit` candles of `step`
/// seconds. WhiteBIT ignores `start` when given `limit`, so the window is
/// always spelled out.
fn kline_window(query: &KLineQuery, step: u64, limit: u64, now_s: i64) -> (i64, Option<i64>) {
    let span = (step * (limit - 1)) as i64;
    let step = step as i64;
    // Leave the server's "now" to the server: `end` past its clock fails.
    let end_of = |end: i64| (end < now_s - step).then_some(end);
    match (query.start, query.end) {
        (Some(start), end) => {
            let start = start.as_millis().div_euclid(1000);
            let mut last = start + span;
            if let Some(end) = end {
                last = last.min(end.as_millis().div_euclid(1000));
            }
            (start, end_of(last))
        }
        (None, Some(end)) => {
            let end = end.as_millis().div_euclid(1000);
            (end - span, end_of(end))
        }
        (None, None) => (now_s - span, None),
    }
}

impl Exchange for Whitebit {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Whitebit
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }
}

impl MarketDataApi for Whitebit {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        let infos = self.market_infos().await?;
        Ok(infos.iter().filter_map(convert::market).collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let local = self.local(symbol).await?;
        let limit = query
            .limit
            .map_or(DEFAULT_CANDLES, u64::from)
            .clamp(1, MAX_CANDLES);
        let now = Timestamp::now();
        let (start, end) = kline_window(
            &query,
            convert::interval_seconds(interval),
            limit,
            now.as_millis().div_euclid(1000),
        );
        let mut params = vec![
            ("market", local),
            ("interval", convert::interval_name(interval).to_owned()),
            ("start", start.max(0).to_string()),
        ];
        if let Some(end) = end {
            params.push(("end", end.to_string()));
        }
        let rows: Vec<KlineRow> = self.rest.wrapped("/api/v1/public/kline", &params).await?;
        let mut klines: Vec<KLine> = rows
            .iter()
            .map(|r| convert::rest_kline(symbol, interval, r, now))
            .filter(|k| query.start.is_none_or(|s| k.start_time >= s))
            .filter(|k| query.end.is_none_or(|e| k.start_time <= e))
            .collect();
        klines.sort_by_key(|k| k.start_time);
        klines.dedup_by_key(|k| k.start_time);
        // REST sends intervals without trades as flat candles already; this
        // only guards against holes.
        Ok(kline::fill_query_gaps(klines, &query, limit as usize))
    }
}

impl MarketStreamApi for Whitebit {
    /// Every channel and every arrakis interval is supported.
    fn check_subscription(&self, _subscription: &Subscription) -> Result<()> {
        Ok(())
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        if subscriptions.is_empty() {
            return;
        }
        // Resolve WhiteBIT names first; retry while the REST API is away.
        let mut delay = Duration::from_secs(1);
        let resolved = loop {
            let mut resolved = Vec::with_capacity(subscriptions.len());
            let mut failure = None;
            for sub in &subscriptions {
                match self.local(sub.symbol()).await {
                    Ok(local) => resolved.push((
                        sub.clone(),
                        Pair {
                            symbol: sub.symbol().clone(),
                            local,
                        },
                    )),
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
                    tracing::warn!(error = %e, "WhiteBIT market list unavailable, retrying");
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

    fn at(s: i64) -> Option<Timestamp> {
        Some(Timestamp::from_millis(s * 1000))
    }

    #[test]
    fn kline_windows_are_explicit() {
        let now = 10_000;
        // The latest `limit`: from `limit - 1` intervals back, to now.
        let latest = KLineQuery::default();
        assert_eq!(kline_window(&latest, 60, 3, now), (9_880, None));
        // From a start: `limit` intervals on.
        let from = KLineQuery {
            start: at(600),
            ..KLineQuery::default()
        };
        assert_eq!(kline_window(&from, 60, 3, now), (600, Some(720)));
        // ... no further than the end asked for.
        let between = KLineQuery {
            start: at(600),
            end: at(660),
            ..KLineQuery::default()
        };
        assert_eq!(kline_window(&between, 60, 3, now), (600, Some(660)));
        // Up to an end.
        let until = KLineQuery {
            end: at(1_200),
            ..KLineQuery::default()
        };
        assert_eq!(kline_window(&until, 60, 3, now), (1_080, Some(1_200)));
        // An end at (or near) now is left to the server's clock.
        let recent = KLineQuery {
            start: at(9_900),
            ..KLineQuery::default()
        };
        assert_eq!(kline_window(&recent, 60, 3, now), (9_900, None));
    }
}
