//! OKX exchange adapter: spot and cross margin over API v5 REST and the
//! v5 WebSocket endpoints.
//!
//! Market type mapping: [`MarketType::Spot`] trades in `cash` mode,
//! [`MarketType::Margin`] with `isolated: false` in `cross` mode on the
//! pairs OKX lists as `MARGIN`. Both use the one OKX trading account, so
//! balances are the same in either session. Isolated margin and futures
//! are refused; USDT-margined swaps are a planned follow-up.
//!
//! What is refused rather than approximated:
//! - margin market buys: OKX sizes them in quote currency;
//! - trigger (stop / take-profit) orders: OKX puts them behind a separate
//!   algo order API;
//! - orders with a [`MarginSideEffect`](arrakis_types::MarginSideEffect)
//!   other than `None`: OKX borrows in cross mode per the account's
//!   auto-borrow setting, not per order.
//!
//! OKX instrument ids (`BTC-USDT`) cannot be derived from an arrakis
//! symbol (`BTCUSDT`), so the adapter keeps the instrument list it reads
//! and fetches it on first use.

mod book;
mod convert;
mod model;
mod rest;
mod stream;

use std::collections::HashMap;
use std::sync::Mutex;

use arrakis_exchange::{
    EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result, TradingApi,
    UserStreamApi,
};
use arrakis_types::{
    BalanceMap, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Network, Order,
    OrderId, SubmitOrder, Subscription, Symbol,
};
use reqwest::Method;
use serde_json::{Value, json};

use crate::model::{AccountBalance, CandleRow, Instrument, OrderAck, OrderDetail};
use crate::rest::{Keys, RestClient};

pub use arrakis_exchange::Credentials;

pub const PRODUCTION_REST: &str = "https://www.okx.com";
pub const PRODUCTION_WS_PUBLIC: &str = "wss://ws.okx.com/ws/v5/public";
pub const PRODUCTION_WS_PRIVATE: &str = "wss://ws.okx.com/ws/v5/private";
pub const PRODUCTION_WS_BUSINESS: &str = "wss://ws.okx.com/ws/v5/business";
pub const DEMO_WS_PUBLIC: &str = "wss://wspap.okx.com/ws/v5/public";
pub const DEMO_WS_PRIVATE: &str = "wss://wspap.okx.com/ws/v5/private";
pub const DEMO_WS_BUSINESS: &str = "wss://wspap.okx.com/ws/v5/business";

/// `orders-pending` page size (the maximum).
const ORDERS_PAGE: usize = 100;
/// `cancel-batch-orders` accepts at most 20 orders.
const CANCEL_BATCH: usize = 20;
/// `market/candles` page size; it only reaches the last 1440 bars.
const CANDLES_PAGE: usize = 300;
/// `market/history-candles` page size, for anything older.
const HISTORY_PAGE: usize = 100;

#[derive(Clone)]
pub struct OkxConfig {
    pub market_type: MarketType,
    /// Needed for account endpoints and the user stream, with `passphrase`.
    pub credentials: Option<Credentials>,
    /// The passphrase set when the API key was created.
    pub passphrase: Option<String>,
    /// REST base URL, without `/api/v5`. Defaults to production.
    pub rest_url: String,
    pub ws_public_url: String,
    pub ws_private_url: String,
    pub ws_business_url: String,
    /// Demo trading: sends `x-simulated-trading: 1` on REST requests. The
    /// WebSocket URLs must point at the demo endpoints too (see
    /// [`OkxConfig::demo`]).
    pub demo_trading: bool,
}

impl std::fmt::Debug for OkxConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OkxConfig")
            .field("market_type", &self.market_type)
            .field("credentials", &self.credentials)
            .field(
                "passphrase",
                &self.passphrase.as_ref().map(|_| "<redacted>"),
            )
            .field("rest_url", &self.rest_url)
            .field("ws_public_url", &self.ws_public_url)
            .field("ws_private_url", &self.ws_private_url)
            .field("ws_business_url", &self.ws_business_url)
            .field("demo_trading", &self.demo_trading)
            .finish()
    }
}

impl OkxConfig {
    pub fn new(
        market_type: MarketType,
        credentials: Option<Credentials>,
        passphrase: Option<String>,
    ) -> Self {
        Self {
            market_type,
            credentials,
            passphrase,
            rest_url: PRODUCTION_REST.into(),
            ws_public_url: PRODUCTION_WS_PUBLIC.into(),
            ws_private_url: PRODUCTION_WS_PRIVATE.into(),
            ws_business_url: PRODUCTION_WS_BUSINESS.into(),
            demo_trading: false,
        }
    }

    /// OKX demo trading, with demo API keys.
    pub fn demo(
        market_type: MarketType,
        credentials: Option<Credentials>,
        passphrase: Option<String>,
    ) -> Self {
        Self {
            ws_public_url: DEMO_WS_PUBLIC.into(),
            ws_private_url: DEMO_WS_PRIVATE.into(),
            ws_business_url: DEMO_WS_BUSINESS.into(),
            demo_trading: true,
            ..Self::new(market_type, credentials, passphrase)
        }
    }
}

/// One OKX account in one market type (spot or cross margin).
#[derive(Debug)]
pub struct Okx {
    market_type: MarketType,
    network: Network,
    rest: RestClient,
    ws_public_url: String,
    ws_private_url: String,
    ws_business_url: String,
    /// Symbol -> instrument id, from the instrument list.
    inst_ids: Mutex<HashMap<Symbol, String>>,
}

impl Okx {
    pub fn new(config: OkxConfig) -> Result<Self> {
        match config.market_type {
            MarketType::Spot | MarketType::Margin { isolated: false } => {}
            MarketType::Margin { isolated: true } => {
                return Err(ExchangeError::Unsupported(
                    "OKX isolated margin is not implemented".into(),
                ));
            }
            MarketType::UsdtFutures => {
                return Err(ExchangeError::Unsupported(
                    "OKX USDT-margined swaps are not implemented yet".into(),
                ));
            }
        }
        let keys = match (config.credentials, config.passphrase) {
            (Some(credentials), Some(passphrase)) if !passphrase.is_empty() => Some(Keys {
                credentials,
                passphrase,
            }),
            (Some(_), _) => {
                return Err(ExchangeError::Auth(
                    "OKX API keys need their passphrase".into(),
                ));
            }
            (None, _) => None,
        };
        Ok(Self {
            market_type: config.market_type,
            network: if config.demo_trading {
                Network::Testnet
            } else {
                Network::Mainnet
            },
            rest: RestClient::new(&config.rest_url, keys, config.demo_trading)?,
            ws_public_url: config.ws_public_url,
            ws_private_url: config.ws_private_url,
            ws_business_url: config.ws_business_url,
            inst_ids: Mutex::new(HashMap::new()),
        })
    }

    async fn instruments(&self) -> Result<Vec<Instrument>> {
        let instruments: Vec<Instrument> = self
            .rest
            .public(
                "/api/v5/public/instruments",
                &[("instType", convert::inst_type(self.market_type).to_owned())],
            )
            .await?;
        let mut ids = self.inst_ids.lock().unwrap_or_else(|p| p.into_inner());
        for i in &instruments {
            ids.insert(convert::symbol(&i.inst_id), i.inst_id.clone());
        }
        Ok(instruments)
    }

    fn cached_inst_id(&self, symbol: &Symbol) -> Option<String> {
        let ids = self.inst_ids.lock().unwrap_or_else(|p| p.into_inner());
        ids.get(symbol).cloned()
    }

    /// The instrument id of `symbol`, reading the instrument list if it is
    /// not known yet.
    async fn inst_id(&self, symbol: &Symbol) -> Result<String> {
        if let Some(id) = self.cached_inst_id(symbol) {
            return Ok(id);
        }
        self.instruments().await?;
        self.cached_inst_id(symbol)
            .ok_or_else(|| ExchangeError::Rejected {
                code: None,
                message: format!(
                    "OKX lists no {} instrument for {symbol}",
                    convert::inst_type(self.market_type)
                ),
            })
    }

    async fn open_order_details(&self, inst_id: &str) -> Result<Vec<OrderDetail>> {
        let mut orders = Vec::new();
        loop {
            let mut query = vec![
                ("instType", convert::inst_type(self.market_type).to_owned()),
                ("instId", inst_id.to_owned()),
                ("limit", ORDERS_PAGE.to_string()),
            ];
            if let Some(last) = orders.last().map(|o: &OrderDetail| o.ord_id.clone()) {
                query.push(("after", last));
            }
            let page: Vec<OrderDetail> = self
                .rest
                .signed(Method::GET, "/api/v5/trade/orders-pending", &query, None)
                .await?
                .into_data()?;
            let done = page.len() < ORDERS_PAGE;
            orders.extend(page);
            if done {
                return Ok(orders);
            }
        }
    }
}

impl Exchange for Okx {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Okx
    }

    fn market_type(&self) -> MarketType {
        self.market_type
    }

    fn network(&self) -> Network {
        self.network
    }
}

impl MarketDataApi for Okx {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        Ok(self
            .instruments()
            .await?
            .iter()
            .filter_map(|i| convert::market(i, self.market_type))
            .collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let bar = convert::bar(interval)?;
        let inst_id = self.inst_id(symbol).await?;
        let limit = usize::from(query.limit.unwrap_or(500));
        // OKX pages backwards: `after` returns bars that start before it.
        // Without an end, read from `start` forward (`limit` bars) or up
        // to now.
        let end = match (query.start, query.end) {
            (_, Some(end)) => Some(end),
            (Some(start), None) => {
                Some(start + interval.duration() * u32::from(query.limit.unwrap_or(500)))
            }
            (None, None) => None,
        };
        let mut cursor = end.map(|e| e.as_millis() + 1);
        let mut history = false;
        let mut klines = Vec::new();
        'pages: while klines.len() < limit {
            let page = if history { HISTORY_PAGE } else { CANDLES_PAGE };
            let path = if history {
                "/api/v5/market/history-candles"
            } else {
                "/api/v5/market/candles"
            };
            let mut params = vec![
                ("instId", inst_id.clone()),
                ("bar", bar.to_owned()),
                ("limit", page.min(limit - klines.len()).to_string()),
            ];
            if let Some(cursor) = cursor {
                params.push(("after", cursor.to_string()));
            }
            let rows: Vec<CandleRow> = self.rest.public(path, &params).await?;
            let requested = page.min(limit - klines.len());
            for row in &rows {
                let kline = convert::kline(symbol, interval, row)?;
                if query.start.is_some_and(|start| kline.start_time < start) {
                    break 'pages;
                }
                cursor = Some(kline.start_time.as_millis());
                klines.push(kline);
            }
            if rows.len() < requested {
                if history {
                    break;
                }
                // `candles` ran out of its recent window; keep going in
                // the archive from the same cursor.
                history = true;
            }
        }
        klines.reverse();
        Ok(klines)
    }
}

impl MarketStreamApi for Okx {
    /// Klines, trades, book tickers, order book depth (`books`, 400
    /// levels) and 24-hour tickers.
    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        match subscription {
            Subscription::KLine { interval, .. } => convert::bar(*interval).map(|_| ()),
            Subscription::Trade { .. }
            | Subscription::BookTicker { .. }
            | Subscription::Depth { .. }
            | Subscription::Ticker { .. } => Ok(()),
        }
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        let mut resolved = Vec::with_capacity(subscriptions.len());
        for sub in subscriptions {
            if let Subscription::KLine { interval, .. } = &sub
                && let Err(e) = convert::bar(*interval)
            {
                tracing::error!(session = %sink.session(), error = %e, "skipping OKX subscription");
                continue;
            }
            match self.inst_id(sub.symbol()).await {
                Ok(id) => resolved.push((sub, id)),
                Err(e) => {
                    tracing::error!(session = %sink.session(), symbol = %sub.symbol(), error = %e, "skipping OKX subscription");
                }
            }
        }
        if resolved.is_empty() {
            return;
        }
        stream::run_market_stream(&self.ws_public_url, &self.ws_business_url, resolved, sink).await;
    }
}

impl TradingApi for Okx {
    async fn query_balances(&self) -> Result<BalanceMap> {
        let accounts: Vec<AccountBalance> = self
            .rest
            .signed(Method::GET, "/api/v5/account/balance", &[], None)
            .await?
            .into_data()?;
        Ok(accounts
            .iter()
            .flat_map(|a| a.details.iter().map(convert::balance))
            .filter(|b| !b.total().is_zero() || !b.borrowed.is_zero() || !b.interest.is_zero())
            .map(|b| (b.currency.clone(), b))
            .collect())
    }

    async fn query_open_orders(&self, symbol: &Symbol) -> Result<Vec<Order>> {
        let inst_id = self.inst_id(symbol).await?;
        self.open_order_details(&inst_id)
            .await?
            .iter()
            .map(|o| convert::order(o, self.market_type))
            .collect()
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        let inst_id = self.inst_id(&order.symbol).await?;
        let body = convert::submit_body(order, &inst_id, self.market_type)?;
        let acks: Vec<OrderAck> = self
            .rest
            .signed(Method::POST, "/api/v5/trade/order", &[], Some(&body))
            .await?
            .into_data()?;
        let ack = acks
            .first()
            .ok_or_else(|| ExchangeError::Other("OKX placed no order".into()))?;
        Ok(convert::placed_order(order, ack, self.market_type))
    }

    async fn cancel_order(&self, symbol: &Symbol, order_id: &OrderId) -> Result<()> {
        let inst_id = self.inst_id(symbol).await?;
        let body = json!({"instId": inst_id, "ordId": order_id.as_str()});
        let _: Value = self
            .rest
            .signed(Method::POST, "/api/v5/trade/cancel-order", &[], Some(&body))
            .await?
            .into_data()?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: &Symbol) -> Result<Vec<OrderId>> {
        // OKX has no cancel-all for spot: list, then cancel in batches.
        let inst_id = self.inst_id(symbol).await?;
        let open = self.open_order_details(&inst_id).await?;
        let mut canceled = Vec::new();
        for batch in open.chunks(CANCEL_BATCH) {
            let body: Value = batch
                .iter()
                .map(|o| json!({"instId": inst_id, "ordId": o.ord_id}))
                .collect();
            let acks: Vec<OrderAck> = self
                .rest
                .signed(
                    Method::POST,
                    "/api/v5/trade/cancel-batch-orders",
                    &[],
                    Some(&body),
                )
                .await?
                .into_items()?;
            for ack in acks {
                if ack.s_code == "0" {
                    canceled.push(OrderId::new(&ack.ord_id));
                } else {
                    tracing::warn!(order_id = %ack.ord_id, code = %ack.s_code, reason = %ack.s_msg, "OKX did not cancel order");
                }
            }
        }
        Ok(canceled)
    }
}

impl UserStreamApi for Okx {
    async fn run_user_stream(&self, sink: EventSink) {
        let Some(keys) = self.rest.keys() else {
            tracing::error!(session = %sink.session(), "OKX user stream needs API credentials");
            return;
        };
        stream::run_user_stream(
            &self.ws_private_url,
            keys,
            &self.rest,
            self.market_type,
            sink,
        )
        .await;
    }
}
