//! MAX (maicoin) exchange adapter: spot and the margin "M wallet", over
//! REST API v3 and the WebSocket stream.
//!
//! Market type mapping: [`MarketType::Spot`] is the spot wallet,
//! [`MarketType::Margin`] with `isolated: false` is the M wallet (MAX's
//! margin is cross margin). Borrowing is a separate loan API on MAX, so
//! orders with a [`MarginSideEffect`](arrakis_types::MarginSideEffect)
//! other than `None` are refused.

mod convert;
mod model;
mod rest;
mod stream;

use arrakis_exchange::{EventSink, ExchangeApi, KLineQuery, Result};
use arrakis_types::{
    BalanceMap, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Order, OrderId,
    SubmitOrder, Subscription, Symbol, Timestamp,
};
use reqwest::Method;

use crate::model::{Account, CanceledEntry, KLineRow, MarketInfo, RestOrder};
use crate::rest::RestClient;

pub use arrakis_exchange::Credentials;

pub const PRODUCTION_REST: &str = "https://max-api.maicoin.com";
pub const PRODUCTION_WS: &str = "wss://max-stream.maicoin.com/ws";

#[derive(Debug, Clone)]
pub struct MaxConfig {
    pub market_type: MarketType,
    /// Needed for account endpoints and the user stream.
    pub credentials: Option<Credentials>,
    /// REST base URL, without `/api/v3`. Defaults to production.
    pub rest_url: String,
    pub ws_url: String,
}

impl MaxConfig {
    pub fn new(market_type: MarketType, credentials: Option<Credentials>) -> Self {
        Self {
            market_type,
            credentials,
            rest_url: PRODUCTION_REST.into(),
            ws_url: PRODUCTION_WS.into(),
        }
    }
}

/// One MAX account in one wallet (spot or M).
#[derive(Debug)]
pub struct Max {
    market_type: MarketType,
    wallet: &'static str,
    rest: RestClient,
    ws_url: String,
}

impl Max {
    pub fn new(config: MaxConfig) -> Result<Self> {
        let wallet = match config.market_type {
            MarketType::Spot => "spot",
            MarketType::Margin { isolated: false } => "m",
            MarketType::Margin { isolated: true } => {
                return Err(ExchangeError::Unsupported(
                    "MAX has no isolated margin".into(),
                ));
            }
            MarketType::UsdtFutures => {
                return Err(ExchangeError::Unsupported("MAX has no futures".into()));
            }
        };
        Ok(Self {
            market_type: config.market_type,
            wallet,
            rest: RestClient::new(&config.rest_url, config.credentials)?,
            ws_url: config.ws_url,
        })
    }

    fn wallet_path(&self, rest: &str) -> String {
        format!("/api/v3/wallet/{}/{rest}", self.wallet)
    }
}

impl ExchangeApi for Max {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Max
    }

    fn market_type(&self) -> MarketType {
        self.market_type
    }

    async fn query_markets(&self) -> Result<Vec<Market>> {
        let markets: Vec<MarketInfo> = self.rest.public("/api/v3/markets", &[]).await?;
        Ok(markets
            .iter()
            .filter_map(|m| convert::market(m, self.market_type))
            .collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let period = convert::period_minutes(interval)?;
        let limit = query.limit.unwrap_or(500).min(10_000);
        let mut params = vec![
            ("market", convert::local_symbol(symbol)),
            ("period", period.to_string()),
            ("limit", limit.to_string()),
        ];
        // MAX pages forward from `timestamp`; without a start, ask for the
        // window that ends at `end` (or now).
        let start = match (query.start, query.end) {
            (Some(start), _) => Some(start),
            (None, end) => {
                let end = end.unwrap_or_else(Timestamp::now);
                Some(end - interval.duration() * u32::from(limit))
            }
        };
        if let Some(start) = start {
            params.push(("timestamp", (start.as_millis() / 1000).to_string()));
        }
        let rows: Vec<KLineRow> = self.rest.public("/api/v3/k", &params).await?;
        let now = Timestamp::now();
        let mut klines = rows
            .into_iter()
            .map(|row| convert::kline(symbol, interval, row, now))
            .collect::<Result<Vec<_>>>()?;
        if let Some(end) = query.end {
            klines.retain(|k| k.start_time <= end);
        }
        Ok(klines)
    }

    async fn query_balances(&self) -> Result<BalanceMap> {
        let accounts: Vec<Account> = self
            .rest
            .signed(Method::GET, &self.wallet_path("accounts"), vec![])
            .await?;
        Ok(accounts
            .iter()
            .map(convert::balance)
            .filter(|b| !b.total().is_zero() || !b.borrowed.is_zero() || !b.interest.is_zero())
            .map(|b| (b.currency.clone(), b))
            .collect())
    }

    async fn query_open_orders(&self, symbol: &Symbol) -> Result<Vec<Order>> {
        let params = vec![
            ("market", convert::local_symbol(symbol)),
            ("limit", "1000".into()),
        ];
        let orders: Vec<RestOrder> = self
            .rest
            .signed(Method::GET, &self.wallet_path("orders/open"), params)
            .await?;
        orders
            .iter()
            .map(|o| convert::rest_order(o, self.market_type))
            .collect()
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        let params = convert::submit_params(order)?;
        let created: RestOrder = self
            .rest
            .signed(Method::POST, &self.wallet_path("order"), params)
            .await?;
        convert::rest_order(&created, self.market_type)
    }

    async fn cancel_order(&self, _symbol: &Symbol, order_id: &OrderId) -> Result<()> {
        let _: serde_json::Value = self
            .rest
            .signed(
                Method::DELETE,
                "/api/v3/order",
                vec![("id", order_id.as_str().to_owned())],
            )
            .await?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: &Symbol) -> Result<Vec<OrderId>> {
        let params = vec![("market", convert::local_symbol(symbol))];
        let entries: Vec<CanceledEntry> = self
            .rest
            .signed(Method::DELETE, &self.wallet_path("orders"), params)
            .await?;
        Ok(entries
            .into_iter()
            .filter(|e| e.error.as_ref().is_none_or(serde_json::Value::is_null))
            .filter_map(|e| e.order.map(|o| OrderId::from(o.id)))
            .collect())
    }

    /// Order book depth is supported; 24h tickers are not yet.
    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        match subscription {
            Subscription::Ticker { symbol } => Err(ExchangeError::Unsupported(format!(
                "max 24h tickers ({symbol}) are not implemented yet"
            ))),
            _ => Ok(()),
        }
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        stream::run_market_stream(&self.ws_url, subscriptions, sink).await;
    }

    async fn run_user_stream(&self, sink: EventSink) {
        let Some(credentials) = self.rest.credentials() else {
            tracing::error!(session = %sink.session(), "MAX user stream needs API credentials");
            return;
        };
        stream::run_user_stream(&self.ws_url, credentials, self.market_type, sink).await;
    }
}
