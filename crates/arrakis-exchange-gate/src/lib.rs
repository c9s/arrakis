//! Gate (gate.com) exchange adapter: spot public market data over REST and
//! WebSocket v4 ([`MarketDataApi`] and [`MarketStreamApi`] only). Trading
//! is not implemented, so a Gate session cannot trade: that is a compile
//! error, not a runtime one.
//!
//! Gate specifics worth knowing:
//!
//! - Names: Gate names pairs `BTC_USDT` (`GET /spot/currency_pairs`);
//!   arrakis symbols are base and quote concatenated (`BTCUSDT`).
//! - Klines: `GET /spot/candlesticks` returns at most 1000 candles a
//!   request and none older than 10000 intervals back (about a week of
//!   1m). Intervals without trades come as flat candles, in REST and the
//!   stream. Gate counts no trades per candle (`trade_count` 0).
//! - Order books: the top 100 levels, see `depth.rs`.
//! - 24h tickers: Gate's are a rolling 24 hours, like arrakis's; the open
//!   is derived from the percent change; no trade count.

mod convert;
mod depth;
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

use crate::model::{CandleRow, CurrencyPair};
use crate::rest::RestClient;

pub const PRODUCTION_REST: &str = "https://api.gateio.ws/api/v4";
pub const PRODUCTION_WS: &str = "wss://api.gateio.ws/ws/v4/";

/// The most candles one `candlesticks` request returns.
const MAX_CANDLES: u16 = 1000;

#[derive(Debug, Clone)]
pub struct GateConfig {
    pub market_type: MarketType,
    /// REST base URL, with `/api/v4`. Defaults to production.
    pub rest_url: String,
    pub ws_url: String,
}

impl GateConfig {
    pub fn new(market_type: MarketType) -> Self {
        Self {
            market_type,
            rest_url: PRODUCTION_REST.into(),
            ws_url: PRODUCTION_WS.into(),
        }
    }
}

/// Gate spot, public data only.
#[derive(Debug)]
pub struct Gate {
    rest: RestClient,
    /// arrakis symbol -> Gate pair (`BTC_USDT`).
    pairs: Mutex<HashMap<Symbol, String>>,
    ws_url: String,
}

impl Gate {
    pub fn new(config: GateConfig) -> Result<Self> {
        if config.market_type != MarketType::Spot {
            return Err(ExchangeError::Unsupported(format!(
                "the Gate adapter supports spot only, not {:?}",
                config.market_type
            )));
        }
        Ok(Self {
            rest: RestClient::new(&config.rest_url)?,
            pairs: Mutex::new(HashMap::new()),
            ws_url: config.ws_url,
        })
    }

    async fn currency_pairs(&self) -> Result<Vec<CurrencyPair>> {
        let pairs: Vec<CurrencyPair> = self.rest.public("/spot/currency_pairs", &[]).await?;
        let mut map = self.pairs.lock().unwrap_or_else(|p| p.into_inner());
        for p in &pairs {
            map.insert(convert::symbol(&p.id), p.id.clone());
        }
        drop(map);
        Ok(pairs)
    }

    /// The Gate pair of `symbol`, fetching the pair list on a miss (a new
    /// listing).
    async fn pair(&self, symbol: &Symbol) -> Result<String> {
        if let Some(pair) = self.cached(symbol) {
            return Ok(pair);
        }
        self.currency_pairs().await?;
        self.cached(symbol).ok_or_else(|| ExchangeError::Rejected {
            code: None,
            message: format!("Gate has no pair {symbol}"),
        })
    }

    fn cached(&self, symbol: &Symbol) -> Option<String> {
        let map = self.pairs.lock().unwrap_or_else(|p| p.into_inner());
        map.get(symbol).cloned()
    }
}

impl Exchange for Gate {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Gate
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }
}

/// Query parameters of a candle request: from `start` when given (Gate
/// then counts `limit` from there), else the `limit` up to `end` (or now).
/// Never `from` and `to` together: Gate then ignores `limit` and refuses
/// ranges over 1000 candles.
fn candle_params(query: &KLineQuery, limit: u16) -> Vec<(&'static str, String)> {
    let mut params = vec![("limit", limit.to_string())];
    if let Some(start) = query.start {
        // Seconds, rounded up: Gate answers from the candle containing
        // `from`, which may start before `start`.
        params.push((
            "from",
            (start.as_millis() + 999).div_euclid(1000).to_string(),
        ));
    } else if let Some(end) = query.end {
        params.push(("to", end.as_millis().div_euclid(1000).to_string()));
    }
    params
}

impl MarketDataApi for Gate {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        let pairs = self.currency_pairs().await?;
        Ok(pairs.iter().filter_map(convert::market).collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let name = convert::interval(interval)?;
        let pair = self.pair(symbol).await?;
        let limit = query.limit.unwrap_or(MAX_CANDLES).clamp(1, MAX_CANDLES);
        let mut params = vec![("currency_pair", pair), ("interval", name.to_owned())];
        params.extend(candle_params(&query, limit));
        let rows: Vec<CandleRow> = self.rest.public("/spot/candlesticks", &params).await?;
        let now = Timestamp::now();
        let mut klines = Vec::with_capacity(rows.len());
        for row in &rows {
            let k =
                convert::rest_kline(symbol, interval, row, now).map_err(ExchangeError::Other)?;
            if query.start.is_none_or(|s| k.start_time >= s)
                && query.end.is_none_or(|e| k.start_time <= e)
            {
                klines.push(k);
            }
        }
        klines.sort_by_key(|k| k.start_time);
        klines.dedup_by_key(|k| k.start_time);
        // Gate sends intervals without trades as flat candles already;
        // this only guards against holes.
        Ok(kline::fill_query_gaps(klines, &query, usize::from(limit)))
    }
}

impl MarketStreamApi for Gate {
    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        match subscription {
            Subscription::KLine { interval, .. } => convert::interval(*interval).map(drop),
            _ => Ok(()),
        }
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        if subscriptions.is_empty() {
            return;
        }
        // Resolve Gate names first; retry while the REST API is away.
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
                    tracing::warn!(error = %e, "Gate pair list unavailable, retrying");
                    tokio::select! {
                        () = tokio::time::sleep(delay) => {}
                        () = sink.closed() => return,
                    }
                    delay = (delay * 2).min(Duration::from_secs(60));
                }
            }
        };
        stream::run_market_stream(&self.ws_url, &self.rest, resolved, sink).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(query: KLineQuery) -> Vec<(&'static str, String)> {
        candle_params(&query, 10)
    }

    #[test]
    fn candle_requests() {
        assert_eq!(params(KLineQuery::default()), [("limit", "10".into())]);
        let start = Timestamp::from_millis(1_798_000_000_500);
        let end = Timestamp::from_millis(1_798_000_600_000);
        assert_eq!(
            params(KLineQuery {
                start: Some(start),
                end: Some(end),
                limit: None
            }),
            [("limit", "10".into()), ("from", "1798000001".into())]
        );
        assert_eq!(
            params(KLineQuery {
                end: Some(end),
                ..Default::default()
            }),
            [("limit", "10".into()), ("to", "1798000600".into())]
        );
    }
}
