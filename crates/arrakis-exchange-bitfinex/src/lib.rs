//! Bitfinex exchange adapter: spot trading on the "exchange" wallet over
//! REST API v2 and WebSocket v2.
//!
//! Only [`MarketType::Spot`] is supported; margin and derivatives sessions
//! are refused with [`ExchangeError::Unsupported`], as are take-profit and
//! reduce-only orders.
//!
//! Bitfinex specifics worth knowing:
//!
//! - Symbols: Bitfinex pairs are `tBTCUST` or `tAVAX:UST` and spell some
//!   currencies differently (`UST` is USDT, `UDC` USDC). arrakis symbols are
//!   the translated concatenation (`BTCUSDT`); the Bitfinex name is learned
//!   from the pair list.
//! - Prices: Bitfinex rounds prices to five significant digits, so markets
//!   report no fixed tick size.
//! - Order books: the `book` channel at P0 (exact prices), 250 levels a
//!   side, with a CRC32 checksum of the top 25 after each update; a mismatch
//!   marks the book stale and subscribes it again. A symbol's top of book
//!   and depth share one channel.
//! - Tickers: Bitfinex gives the 24h change, not the open (open = last -
//!   change), and no quote volume or trade count (both 0).
//! - Client order ids: Bitfinex takes integers. Numeric ids are sent as is;
//!   others (like the engine's) are hashed to an integer and mapped back on
//!   orders and fills this adapter reports.

mod convert;
mod model;
mod rest;
mod stream;
mod symbols;

use arrakis_exchange::{EventSink, ExchangeApi, KLineQuery, Result};
use arrakis_types::{
    BalanceMap, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Order, OrderId,
    SubmitOrder, Subscription, Symbol, Timestamp,
};
use serde_json::json;

use crate::model::{Candle, Notification, PairInfo, WireOrder, WireWallet, bad};
use crate::rest::RestClient;
use crate::symbols::{ClientIds, SymbolMap};

pub use arrakis_exchange::Credentials;

pub const PRODUCTION_REST: &str = "https://api.bitfinex.com";
/// Public channels; Bitfinex asks clients to keep them off the private host.
pub const PRODUCTION_PUBLIC_WS: &str = "wss://api-pub.bitfinex.com/ws/2";
pub const PRODUCTION_PRIVATE_WS: &str = "wss://api.bitfinex.com/ws/2";

const PAIRS_PATH: &str = "/v2/conf/pub:info:pair";
/// The most candles Bitfinex returns per request.
const MAX_CANDLES: u16 = 10_000;
const DEFAULT_CANDLES: u16 = 500;

#[derive(Debug, Clone)]
pub struct BitfinexConfig {
    pub market_type: MarketType,
    /// Needed for account endpoints and the user stream.
    pub credentials: Option<Credentials>,
    /// REST base URL, without `/v2`. Defaults to production.
    pub rest_url: String,
    pub public_ws_url: String,
    pub private_ws_url: String,
}

impl BitfinexConfig {
    pub fn new(market_type: MarketType, credentials: Option<Credentials>) -> Self {
        Self {
            market_type,
            credentials,
            rest_url: PRODUCTION_REST.into(),
            public_ws_url: PRODUCTION_PUBLIC_WS.into(),
            private_ws_url: PRODUCTION_PRIVATE_WS.into(),
        }
    }
}

/// One Bitfinex account's exchange (spot) wallet.
#[derive(Debug)]
pub struct Bitfinex {
    rest: RestClient,
    symbols: SymbolMap,
    client_ids: ClientIds,
    public_ws_url: String,
    private_ws_url: String,
}

impl Bitfinex {
    pub fn new(config: BitfinexConfig) -> Result<Self> {
        if config.market_type != MarketType::Spot {
            return Err(ExchangeError::Unsupported(format!(
                "the Bitfinex adapter supports spot only, not {:?}",
                config.market_type
            )));
        }
        Ok(Self {
            rest: RestClient::new(&config.rest_url, config.credentials)?,
            symbols: SymbolMap::default(),
            client_ids: ClientIds::default(),
            public_ws_url: config.public_ws_url,
            private_ws_url: config.private_ws_url,
        })
    }

    async fn pairs(&self) -> Result<Vec<PairInfo>> {
        let pairs = PairInfo::parse_response(&self.rest.public(PAIRS_PATH, &[]).await?)?;
        self.symbols.remember(pairs.iter().map(|p| p.pair.as_str()));
        Ok(pairs)
    }

    /// Bitfinex's trading symbol (`tBTCUST`) for `symbol`, fetching the pair
    /// list on a miss (a new listing).
    async fn local(&self, symbol: &Symbol) -> Result<String> {
        if let Some(local) = self.symbols.get(symbol) {
            return Ok(local);
        }
        self.pairs().await?;
        self.symbols
            .get(symbol)
            .ok_or_else(|| ExchangeError::Rejected {
                code: None,
                message: format!("Bitfinex has no pair {symbol}"),
            })
    }

    async fn open_orders(&self, local: &str) -> Result<Vec<WireOrder>> {
        let path = format!("/v2/auth/r/orders/{local}");
        WireOrder::parse_list(&self.rest.auth(&path, &json!({})).await?)
    }
}

fn order_id(id: &OrderId) -> Result<i64> {
    id.as_str().parse().map_err(|_| ExchangeError::Rejected {
        code: None,
        message: format!("{id} is not a Bitfinex order id"),
    })
}

impl ExchangeApi for Bitfinex {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Bitfinex
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }

    async fn query_markets(&self) -> Result<Vec<Market>> {
        Ok(self
            .pairs()
            .await?
            .iter()
            .filter_map(convert::market)
            .collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let time_frame = convert::time_frame(interval)?;
        let local = self.local(symbol).await?;
        let limit = query.limit.unwrap_or(DEFAULT_CANDLES).clamp(1, MAX_CANDLES);
        let mut params = vec![("limit", limit.to_string())];
        // Oldest first from a start; otherwise the newest `limit` candles.
        match query.start {
            Some(start) => {
                params.push(("start", start.as_millis().to_string()));
                params.push(("sort", "1".into()));
            }
            None => params.push(("sort", "-1".into())),
        }
        if let Some(end) = query.end {
            params.push(("end", end.as_millis().to_string()));
        }
        let path = format!("/v2/candles/trade:{time_frame}:{local}/hist");
        let candles = Candle::parse_list(&self.rest.public(&path, &params).await?)?;
        let now = Timestamp::now();
        let mut klines: Vec<KLine> = candles
            .iter()
            .map(|c| {
                let mut k = convert::kline(symbol, interval, c, false);
                k.closed = k.end_time < now;
                k
            })
            .collect();
        klines.sort_by_key(|k| k.start_time);
        klines.dedup_by_key(|k| k.start_time);
        // Intervals without trades come back missing; fill them flat, then
        // keep `limit` from the requested end (the oldest from a start).
        let mut klines = convert::fill_gaps(klines);
        let limit = usize::from(limit);
        if klines.len() > limit {
            if query.start.is_some() {
                klines.truncate(limit);
            } else {
                klines.drain(..klines.len() - limit);
            }
        }
        Ok(klines)
    }

    async fn query_balances(&self) -> Result<BalanceMap> {
        let wallets =
            WireWallet::parse_list(&self.rest.auth("/v2/auth/r/wallets", &json!({})).await?)?;
        Ok(wallets
            .iter()
            .filter_map(convert::balance)
            .filter(|b| !b.total().is_zero())
            .map(|b| (b.currency.clone(), b))
            .collect())
    }

    async fn query_open_orders(&self, symbol: &Symbol) -> Result<Vec<Order>> {
        let local = self.local(symbol).await?;
        let mut orders = Vec::new();
        for o in self.open_orders(&local).await? {
            if let Some(order) = convert::order(&o, &self.client_ids)? {
                orders.push(order);
            }
        }
        Ok(orders)
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        let local = self.local(&order.symbol).await?;
        let cid = match &order.client_order_id {
            Some(id) => self.client_ids.cid(id),
            None => Timestamp::now().as_millis(),
        };
        let body = convert::submit_body(order, &local, cid)?;
        let response = self.rest.auth("/v2/auth/w/order/submit", &body).await?;
        let notification = Notification::parse(&response)?.into_result()?;
        let placed = notification
            .data
            .as_array()
            .and_then(|orders| orders.first())
            .ok_or_else(|| bad("order submit answered without the order"))?;
        let mut placed = convert::order(&WireOrder::parse(placed)?, &self.client_ids)?
            .ok_or_else(|| bad("order submit answered with another wallet's order"))?;
        if order.client_order_id.is_some() {
            placed.client_order_id = order.client_order_id.clone();
        }
        Ok(placed)
    }

    async fn cancel_order(&self, _symbol: &Symbol, order_id: &OrderId) -> Result<()> {
        let body = json!({ "id": self::order_id(order_id)? });
        let response = self.rest.auth("/v2/auth/w/order/cancel", &body).await?;
        Notification::parse(&response)?.into_result()?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: &Symbol) -> Result<Vec<OrderId>> {
        // Bitfinex's cancel-all spans every pair; cancel this pair's by id.
        let local = self.local(symbol).await?;
        let ids: Vec<i64> = self
            .open_orders(&local)
            .await?
            .iter()
            .filter(|o| o.order_type.starts_with("EXCHANGE "))
            .map(|o| o.id)
            .collect();
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let response = self
            .rest
            .auth("/v2/auth/w/order/cancel/multi", &json!({ "id": ids }))
            .await?;
        Notification::parse(&response)?.into_result()?;
        Ok(ids
            .into_iter()
            .map(|id| OrderId::from(id.unsigned_abs()))
            .collect())
    }

    /// Every channel: order books (P0, 250 levels a side, checked by CRC32)
    /// and 24h tickers included.
    fn check_subscription(&self, _subscription: &Subscription) -> Result<()> {
        Ok(())
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        if subscriptions.is_empty() {
            return;
        }
        // Resolve Bitfinex names first; retry while the REST API is away.
        let mut delay = std::time::Duration::from_secs(1);
        let resolved = loop {
            let mut resolved = Vec::with_capacity(subscriptions.len());
            let mut failure = None;
            for sub in &subscriptions {
                match self.local(sub.symbol()).await {
                    Ok(local) => resolved.push((sub.clone(), local)),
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
                    tracing::warn!(error = %e, "Bitfinex pair list unavailable, retrying");
                    tokio::select! {
                        () = tokio::time::sleep(delay) => {}
                        () = sink.closed() => return,
                    }
                    delay = (delay * 2).min(std::time::Duration::from_secs(60));
                }
            }
        };
        stream::run_market_stream(&self.public_ws_url, resolved, sink).await;
    }

    async fn run_user_stream(&self, sink: EventSink) {
        let Some(credentials) = self.rest.credentials() else {
            tracing::error!(session = %sink.session(), "Bitfinex user stream needs API credentials");
            return;
        };
        stream::run_user_stream(&self.private_ws_url, credentials, &self.client_ids, sink).await;
    }
}
