//! Backpack Exchange adapter: spot trading over the REST API (requests
//! signed with ED25519) and the WebSocket streams.
//!
//! Only [`MarketType::Spot`] is supported; margin (Backpack's
//! auto-borrow/lend flags) and perpetuals are refused with
//! [`ExchangeError::Unsupported`].
//!
//! Notes:
//! - Credentials are an ED25519 key pair as the Backpack console issues
//!   it: the API key is the base64 verifying key, the secret the base64
//!   32-byte seed. A mismatched pair is refused by [`Backpack::new`].
//! - Backpack client order ids are `u32`. A numeric arrakis id is sent as
//!   is; any other (the engine's `ak...` ids) as its 32-bit FNV-1a hash,
//!   mapped back to the original on the user stream for the life of the
//!   adapter.
//! - Conditional orders and reduce-only are refused. Market orders are
//!   sized in base currency.
//! - Klines for intervals without trades are omitted (Backpack sends null
//!   prices for them).

mod convert;
mod depth;
mod model;
mod rest;
mod stream;

use std::collections::HashMap;
use std::sync::Mutex;

use arrakis_exchange::{
    EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result, TradingApi,
    UserStreamApi, kline,
};
use arrakis_types::{
    BalanceMap, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Order, OrderId,
    SubmitOrder, Subscription, Symbol, Timestamp,
};
use reqwest::Method;
use serde_json::json;

use crate::convert::ClientIds;
use crate::model::{Capital, KLineRow, MarketInfo, RestOrder};
use crate::rest::{Params, RestClient};

pub use arrakis_exchange::Credentials;

pub const PRODUCTION_REST: &str = "https://api.backpack.exchange";
pub const PRODUCTION_WS: &str = "wss://ws.backpack.exchange";

/// Klines asked for when the query has no limit.
const DEFAULT_KLINES: u16 = 500;
/// Most klines one request is asked for.
const MAX_KLINES: u16 = 1000;

#[derive(Debug, Clone)]
pub struct BackpackConfig {
    pub market_type: MarketType,
    /// Needed for account endpoints and the user stream.
    pub credentials: Option<Credentials>,
    pub rest_url: String,
    pub ws_url: String,
}

impl BackpackConfig {
    pub fn new(market_type: MarketType, credentials: Option<Credentials>) -> Self {
        Self {
            market_type,
            credentials,
            rest_url: PRODUCTION_REST.into(),
            ws_url: PRODUCTION_WS.into(),
        }
    }
}

/// One Backpack account, spot.
#[derive(Debug)]
pub struct Backpack {
    rest: RestClient,
    ws_url: String,
    symbols: SymbolMap,
    client_ids: ClientIds,
}

impl Backpack {
    pub fn new(config: BackpackConfig) -> Result<Self> {
        match config.market_type {
            MarketType::Spot => {}
            other => {
                return Err(ExchangeError::Unsupported(format!(
                    "Backpack supports spot only, not {other:?}"
                )));
            }
        }
        Ok(Self {
            rest: RestClient::new(&config.rest_url, config.credentials.as_ref())?,
            ws_url: config.ws_url,
            symbols: SymbolMap::default(),
            client_ids: ClientIds::default(),
        })
    }

    async fn markets(&self) -> Result<Vec<Market>> {
        let infos: Vec<MarketInfo> = self
            .rest
            .public("/api/v1/markets", &[("marketType", "SPOT".into())])
            .await?;
        let markets: Vec<Market> = infos.iter().filter_map(convert::market).collect();
        self.symbols.remember(&markets);
        Ok(markets)
    }

    /// Backpack's name for `symbol` (`SOLUSDC` -> `SOL_USDC`), fetching the
    /// market list on a miss.
    async fn local_symbol(&self, symbol: &Symbol) -> Result<String> {
        if let Some(local) = self.symbols.get(symbol) {
            return Ok(local);
        }
        self.markets().await?;
        self.symbols
            .get(symbol)
            .ok_or_else(|| ExchangeError::Rejected {
                code: None,
                message: format!("Backpack has no spot market {symbol}"),
            })
    }
}

/// arrakis symbol -> Backpack symbol. The underscore cannot be put back by
/// rule (`WUSDC` is `W_USDC`), so it is learned from the market list.
#[derive(Debug, Default)]
struct SymbolMap(Mutex<HashMap<Symbol, String>>);

impl SymbolMap {
    fn remember(&self, markets: &[Market]) {
        let mut map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        for m in markets {
            map.insert(m.symbol.clone(), m.local_symbol.clone());
        }
    }

    fn get(&self, symbol: &Symbol) -> Option<String> {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(symbol)
            .cloned()
    }
}

fn params(value: serde_json::Value) -> Params {
    match value {
        serde_json::Value::Object(map) => map,
        _ => Params::new(),
    }
}

impl Exchange for Backpack {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Backpack
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }
}

impl MarketDataApi for Backpack {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        self.markets().await
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let local = self.local_symbol(symbol).await?;
        let limit = query.limit.unwrap_or(DEFAULT_KLINES).clamp(1, MAX_KLINES);
        let span = interval.duration() * u32::from(limit);
        // Backpack has no limit parameter and needs a start: a forward page
        // from `start`, else the `limit` klines that end at `end` (or now).
        let (start, end) = match (query.start, query.end) {
            (Some(start), end) => {
                let page_end = start + span;
                (start, Some(end.map_or(page_end, |e| e.min(page_end))))
            }
            (None, end) => {
                let end_at = end.unwrap_or_else(Timestamp::now);
                (end_at - span, end)
            }
        };
        let seconds = |t: Timestamp| (t.as_millis().div_euclid(1000)).to_string();
        let mut params = vec![
            ("symbol", local),
            ("interval", interval.as_str().to_owned()),
            ("startTime", seconds(start)),
        ];
        if let Some(end) = end {
            params.push(("endTime", seconds(end)));
        }
        let rows: Vec<KLineRow> = self.rest.public("/api/v1/klines", &params).await?;
        let now = Timestamp::now();
        let mut klines = Vec::with_capacity(rows.len());
        for row in &rows {
            if let Some(kline) = convert::kline(symbol, interval, row, now)? {
                klines.push(kline);
            }
        }
        klines.sort_by_key(|k| k.start_time);
        klines.dedup_by_key(|k| k.start_time);
        // REST sends intervals without trades flat already; rows without
        // prices (skipped above) would leave holes, so fill those.
        Ok(kline::fill_query_gaps(klines, &query, usize::from(limit)))
    }
}

impl MarketStreamApi for Backpack {
    /// Every public channel is supported, depth and 24h tickers included.
    fn check_subscription(&self, _subscription: &Subscription) -> Result<()> {
        Ok(())
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        let mut streams = Vec::with_capacity(subscriptions.len());
        let mut depth_symbols = HashMap::new();
        for sub in &subscriptions {
            let local = self
                .local_symbol(sub.symbol())
                .await
                .map_err(|e| e.to_string());
            if let (Subscription::Depth { symbol }, Ok(local)) = (sub, &local) {
                depth_symbols.insert(symbol.clone(), local.clone());
            }
            match local.and_then(|local| stream::stream_name(sub, &local)) {
                Ok(name) => streams.push(name),
                Err(error) => {
                    tracing::error!(session = %sink.session(), symbol = %sub.symbol(), %error, "Backpack subscription skipped");
                }
            }
        }
        stream::run_market_stream(&self.ws_url, &self.rest, streams, depth_symbols, sink).await;
    }
}

impl TradingApi for Backpack {
    async fn query_balances(&self) -> Result<BalanceMap> {
        let capital: Capital = self
            .rest
            .signed(
                Method::GET,
                "/api/v1/capital",
                "balanceQuery",
                Params::new(),
            )
            .await?;
        Ok(capital
            .iter()
            .map(|(asset, entry)| convert::balance(asset, entry))
            .filter(|b| !b.total().is_zero())
            .map(|b| (b.currency.clone(), b))
            .collect())
    }

    async fn query_open_orders(&self, symbol: &Symbol) -> Result<Vec<Order>> {
        let local = self.local_symbol(symbol).await?;
        let orders: Vec<RestOrder> = self
            .rest
            .signed(
                Method::GET,
                "/api/v1/orders",
                "orderQueryAll",
                params(json!({"marketType": "SPOT", "symbol": local})),
            )
            .await?;
        orders
            .iter()
            .map(|o| convert::rest_order(o, self.client_ids.decode(o.client_id)))
            .collect()
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        let local = self.local_symbol(&order.symbol).await?;
        let client_id = order
            .client_order_id
            .as_ref()
            .map(|id| self.client_ids.encode(id));
        let body = convert::submit_params(order, &local, client_id)?;
        let placed: RestOrder = self
            .rest
            .signed(Method::POST, "/api/v1/order", "orderExecute", body)
            .await?;
        // Report the id the caller used, not its wire form.
        let client_order_id = order
            .client_order_id
            .clone()
            .or_else(|| self.client_ids.decode(placed.client_id));
        convert::rest_order(&placed, client_order_id)
    }

    async fn cancel_order(&self, symbol: &Symbol, order_id: &OrderId) -> Result<()> {
        let local = self.local_symbol(symbol).await?;
        let _: RestOrder = self
            .rest
            .signed(
                Method::DELETE,
                "/api/v1/order",
                "orderCancel",
                params(json!({"orderId": order_id.as_str(), "symbol": local})),
            )
            .await?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: &Symbol) -> Result<Vec<OrderId>> {
        let local = self.local_symbol(symbol).await?;
        let canceled: Vec<RestOrder> = self
            .rest
            .signed(
                Method::DELETE,
                "/api/v1/orders",
                "orderCancelAll",
                params(json!({"symbol": local})),
            )
            .await?;
        Ok(canceled
            .iter()
            .map(|o| OrderId::new(o.id.as_str()))
            .collect())
    }
}

impl UserStreamApi for Backpack {
    async fn run_user_stream(&self, sink: EventSink) {
        if !self.rest.has_credentials() {
            tracing::error!(session = %sink.session(), "Backpack user stream needs API credentials");
            return;
        }
        stream::run_user_stream(&self.ws_url, &self.rest, &self.client_ids, sink).await;
    }
}
