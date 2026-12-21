//! Kraken exchange adapter: spot public market data over REST and
//! WebSocket v2. Trading is not implemented yet: account and order calls
//! fail with [`ExchangeError::Unsupported`].
//!
//! Kraken specifics worth knowing:
//!
//! - Names: `AssetPairs?assetVersion=1` names pairs `BTC/USD` (not the
//!   legacy `XXBTZUSD` / `XBT/USD`); REST and WebSocket v2 both take that
//!   name. arrakis symbols are base and quote concatenated (`BTCUSD`).
//! - Klines: REST `OHLC` returns at most the latest 720 candles of an
//!   interval, whatever the start asked for. Intervals: 1m, 5m, 15m, 30m,
//!   1h, 4h, 1d, 1w.
//! - Numbers: WebSocket v2 sends decimals as JSON numbers; they are read
//!   from their text, never through `f64`.
//! - Order books: kept locally to the subscribed depth and verified with
//!   Kraken's CRC32 checksum (see `book.rs`).
//! - 24h tickers: Kraken's are a rolling 24 hours, like arrakis's; the open
//!   is derived from the change.

mod book;
mod convert;
mod model;
mod rest;
mod stream;

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use arrakis_exchange::{EventSink, ExchangeApi, KLineQuery, Result};
use arrakis_types::{
    BalanceMap, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Order, OrderId,
    SubmitOrder, Subscription, Symbol, Timestamp,
};

use crate::model::{AssetPairs, OhlcField};
use crate::rest::RestClient;
use crate::stream::Pair;

pub const PRODUCTION_REST: &str = "https://api.kraken.com";
pub const PRODUCTION_WS: &str = "wss://ws.kraken.com/v2";

/// The most candles `OHLC` returns.
const MAX_CANDLES: usize = 720;

#[derive(Debug, Clone)]
pub struct KrakenConfig {
    pub market_type: MarketType,
    /// REST base URL, without `/0`. Defaults to production.
    pub rest_url: String,
    pub ws_url: String,
}

impl KrakenConfig {
    pub fn new(market_type: MarketType) -> Self {
        Self {
            market_type,
            rest_url: PRODUCTION_REST.into(),
            ws_url: PRODUCTION_WS.into(),
        }
    }
}

/// Kraken spot, public data only.
#[derive(Debug)]
pub struct Kraken {
    rest: RestClient,
    pairs: Mutex<HashMap<Symbol, Pair>>,
    ws_url: String,
}

impl Kraken {
    pub fn new(config: KrakenConfig) -> Result<Self> {
        if config.market_type != MarketType::Spot {
            return Err(ExchangeError::Unsupported(format!(
                "the Kraken adapter supports spot only, not {:?}",
                config.market_type
            )));
        }
        Ok(Self {
            rest: RestClient::new(&config.rest_url)?,
            pairs: Mutex::new(HashMap::new()),
            ws_url: config.ws_url,
        })
    }

    async fn asset_pairs(&self) -> Result<AssetPairs> {
        let params = [("assetVersion", "1".to_owned())];
        let pairs: AssetPairs = self.rest.public("/0/public/AssetPairs", &params).await?;
        let mut map = self.pairs.lock().unwrap_or_else(|p| p.into_inner());
        for (local, p) in &pairs {
            map.entry(convert::symbol(p)).or_insert_with(|| Pair {
                symbol: convert::symbol(p),
                local: local.clone(),
                price_decimals: p.pair_decimals,
                qty_decimals: p.lot_decimals,
            });
        }
        drop(map);
        Ok(pairs)
    }

    /// The pair of `symbol`, fetching the pair list on a miss (a new
    /// listing).
    async fn pair(&self, symbol: &Symbol) -> Result<Pair> {
        if let Some(pair) = self.cached(symbol) {
            return Ok(pair);
        }
        self.asset_pairs().await?;
        self.cached(symbol).ok_or_else(|| ExchangeError::Rejected {
            code: None,
            message: format!("Kraken has no pair {symbol}"),
        })
    }

    fn cached(&self, symbol: &Symbol) -> Option<Pair> {
        let map = self.pairs.lock().unwrap_or_else(|p| p.into_inner());
        map.get(symbol).cloned()
    }
}

fn no_trading<T>() -> Result<T> {
    Err(ExchangeError::Unsupported(
        "Kraken trading is not implemented yet (public market data only)".into(),
    ))
}

impl ExchangeApi for Kraken {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Kraken
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }

    async fn query_markets(&self) -> Result<Vec<Market>> {
        let pairs = self.asset_pairs().await?;
        Ok(pairs
            .iter()
            .filter_map(|(local, p)| convert::market(local, p))
            .collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let minutes = convert::interval_minutes(interval)?;
        let pair = self.pair(symbol).await?;
        let mut params = vec![
            ("pair", pair.local.clone()),
            ("interval", minutes.to_string()),
        ];
        // `since` is exclusive and in seconds.
        if let Some(start) = query.start {
            params.push(("since", (start.as_millis() / 1000 - 1).to_string()));
        }
        let result: BTreeMap<String, OhlcField> =
            self.rest.public("/0/public/OHLC", &params).await?;
        let rows = result
            .into_iter()
            .find_map(|(_, field)| match field {
                OhlcField::Rows(rows) => Some(rows),
                OhlcField::Other(_) => None,
            })
            .unwrap_or_default();
        let now = Timestamp::now();
        let mut klines: Vec<KLine> = rows
            .iter()
            .map(|r| convert::rest_kline(symbol, interval, r, now))
            .filter(|k| query.start.is_none_or(|s| k.start_time >= s))
            .filter(|k| query.end.is_none_or(|e| k.start_time <= e))
            .collect();
        klines.sort_by_key(|k| k.start_time);
        klines.dedup_by_key(|k| k.start_time);
        let limit = query.limit.map_or(MAX_CANDLES, usize::from);
        if klines.len() > limit {
            // From a start: the first `limit`; otherwise the newest.
            if query.start.is_some() {
                klines.truncate(limit);
            } else {
                klines.drain(..klines.len() - limit);
            }
        }
        Ok(klines)
    }

    async fn query_balances(&self) -> Result<BalanceMap> {
        no_trading()
    }

    async fn query_open_orders(&self, _symbol: &Symbol) -> Result<Vec<Order>> {
        no_trading()
    }

    async fn submit_order(&self, _order: &SubmitOrder) -> Result<Order> {
        no_trading()
    }

    async fn cancel_order(&self, _symbol: &Symbol, _order_id: &OrderId) -> Result<()> {
        no_trading()
    }

    async fn cancel_all_orders(&self, _symbol: &Symbol) -> Result<Vec<OrderId>> {
        no_trading()
    }

    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        match subscription {
            Subscription::KLine { interval, .. } => convert::interval_minutes(*interval).map(drop),
            _ => Ok(()),
        }
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        if subscriptions.is_empty() {
            return;
        }
        // Resolve Kraken names first; retry while the REST API is away.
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
                    tracing::warn!(error = %e, "Kraken pair list unavailable, retrying");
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

    async fn run_user_stream(&self, sink: EventSink) {
        tracing::error!(session = %sink.session(), "Kraken has no user stream yet (public market data only)");
    }
}
