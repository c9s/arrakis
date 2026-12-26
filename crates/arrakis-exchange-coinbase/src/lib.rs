//! Coinbase Exchange adapter (`api.exchange.coinbase.com`, the API bbgo
//! uses): spot trading over REST and the WebSocket feed.
//!
//! Only [`MarketType::Spot`] exists on Coinbase Exchange; every other market
//! type is refused with [`ExchangeError::Unsupported`]. So are stop-market
//! orders (Coinbase stop orders always carry a limit price), margin side
//! effects and reduce-only orders.
//!
//! Things that work differently from other exchanges:
//!
//! - API keys come with a passphrase, and the secret is base64.
//! - `client_oid` must be a UUID: arrakis client ids are sent as a stable
//!   UUID derived from them ([`client_uuid`]), and mapped back on orders
//!   this process submitted.
//! - There is no candle channel: stream klines are built from the
//!   `matches` feed (exact, but the interval the stream connected in is
//!   skipped), and REST klines exist for 1m, 5m, 15m, 1h, 6h and 1d only.
//! - The book ticker comes from the `ticker` channel, which updates on
//!   trades, not on every top-of-book change.
//! - The `user` channel needs product ids: the user stream covers
//!   [`CoinbaseConfig::user_symbols`], or every online product when that is
//!   empty.

mod book;
mod convert;
mod kline;
mod model;
mod orders;
mod products;
mod rest;
mod stream;
mod submitted;

use std::collections::BTreeSet;

use arrakis_exchange::{
    EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result, TradingApi,
    UserStreamApi,
};
use arrakis_types::{
    BalanceMap, Currency, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Network,
    Order, OrderId, OrderKind, SubmitOrder, Subscription, Symbol, Timestamp,
};
use reqwest::Method;

use crate::model::{Account, CandleRow, RestOrder};
use crate::products::ProductMap;
use crate::rest::{Auth, RestClient};
use crate::submitted::Submitted;

pub use arrakis_exchange::Credentials;
pub use convert::client_uuid;

pub const PRODUCTION_REST: &str = "https://api.exchange.coinbase.com";
pub const PRODUCTION_WS: &str = "wss://ws-feed.exchange.coinbase.com";
pub const SANDBOX_REST: &str = "https://api-public.sandbox.exchange.coinbase.com";
pub const SANDBOX_WS: &str = "wss://ws-feed-public.sandbox.exchange.coinbase.com";

/// The most candles Coinbase returns per request.
const MAX_CANDLES: u16 = 300;
/// The most orders per page of `GET /orders`.
const ORDER_PAGE: usize = 1000;

#[derive(Clone)]
pub struct CoinbaseConfig {
    pub market_type: MarketType,
    /// Needed, with the passphrase, for account endpoints and the user
    /// stream. The secret is base64, as Coinbase issues it.
    pub credentials: Option<Credentials>,
    /// The API key's passphrase.
    pub passphrase: Option<String>,
    /// Products the user stream follows; empty means every online product.
    pub user_symbols: Vec<Symbol>,
    /// Set by [`CoinbaseConfig::sandbox`]; keep it in step with the URLs.
    pub network: Network,
    pub rest_url: String,
    pub ws_url: String,
}

impl CoinbaseConfig {
    pub fn new(
        market_type: MarketType,
        credentials: Option<Credentials>,
        passphrase: Option<String>,
    ) -> Self {
        Self {
            market_type,
            credentials,
            passphrase,
            user_symbols: Vec::new(),
            network: Network::Mainnet,
            rest_url: PRODUCTION_REST.into(),
            ws_url: PRODUCTION_WS.into(),
        }
    }

    /// Coinbase's public sandbox, with sandbox API keys.
    pub fn sandbox(
        market_type: MarketType,
        credentials: Option<Credentials>,
        passphrase: Option<String>,
    ) -> Self {
        Self {
            network: Network::Testnet,
            rest_url: SANDBOX_REST.into(),
            ws_url: SANDBOX_WS.into(),
            ..Self::new(market_type, credentials, passphrase)
        }
    }
}

impl std::fmt::Debug for CoinbaseConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoinbaseConfig")
            .field("market_type", &self.market_type)
            .field("credentials", &self.credentials)
            .field(
                "passphrase",
                &self.passphrase.as_ref().map(|_| "<redacted>"),
            )
            .field("user_symbols", &self.user_symbols)
            .field("network", &self.network)
            .field("rest_url", &self.rest_url)
            .field("ws_url", &self.ws_url)
            .finish()
    }
}

/// One Coinbase Exchange profile (spot).
#[derive(Debug)]
pub struct Coinbase {
    market_type: MarketType,
    network: Network,
    rest: RestClient,
    products: ProductMap,
    submitted: Submitted,
    user_symbols: Vec<Symbol>,
    ws_url: String,
}

impl Coinbase {
    pub fn new(config: CoinbaseConfig) -> Result<Self> {
        if config.market_type != MarketType::Spot {
            return Err(ExchangeError::Unsupported(format!(
                "Coinbase Exchange is spot only, not {:?}",
                config.market_type
            )));
        }
        let auth = match (config.credentials, config.passphrase) {
            (Some(credentials), Some(passphrase)) => Some(Auth::new(credentials, passphrase)?),
            (None, _) => None,
            (Some(_), None) => {
                return Err(ExchangeError::Auth(
                    "Coinbase API keys need their passphrase".into(),
                ));
            }
        };
        Ok(Self {
            market_type: config.market_type,
            network: config.network,
            rest: RestClient::new(&config.rest_url, auth)?,
            products: ProductMap::default(),
            submitted: Submitted::default(),
            user_symbols: config.user_symbols,
            ws_url: config.ws_url,
        })
    }

    async fn product_id(&self, symbol: &Symbol) -> Result<String> {
        self.products.product_id(&self.rest, symbol).await
    }

    fn convert_order(&self, o: &RestOrder) -> Result<Order> {
        convert::rest_order(o, &|uuid: &str| self.submitted.get(uuid))
    }

    /// Product ids and their currencies for the user stream.
    async fn user_products(&self) -> Result<(BTreeSet<String>, BTreeSet<Currency>)> {
        let products: Vec<String> = if self.user_symbols.is_empty() {
            let all = self.products.fetch(&self.rest).await?;
            all.iter()
                .filter(|p| convert::tradable(p))
                .map(|p| p.id.clone())
                .collect()
        } else {
            let mut ids = Vec::new();
            for symbol in &self.user_symbols {
                ids.push(self.product_id(symbol).await?);
            }
            ids
        };
        let currencies = products
            .iter()
            .filter_map(|p| convert::currencies(p))
            .flat_map(|(base, quote)| [base, quote])
            .collect();
        Ok((products.into_iter().collect(), currencies))
    }

    async fn account_ids(&self, currencies: &BTreeSet<Currency>) -> Result<Vec<String>> {
        let accounts: Vec<Account> = self
            .rest
            .signed(Method::GET, "/accounts", &[], None)
            .await?;
        Ok(accounts
            .into_iter()
            .filter(|a| currencies.contains(&Currency::new(a.currency.to_ascii_uppercase())))
            .map(|a| a.id)
            .collect())
    }

    async fn fetch_order(&self, order_id: &str) -> Result<Order> {
        let order: RestOrder = self
            .rest
            .signed(Method::GET, &format!("/orders/{order_id}"), &[], None)
            .await?;
        self.convert_order(&order)
    }

    /// Orders that can still trade, newest first, across `GET /orders`
    /// pages (the cursor is the oldest `created_at` seen).
    async fn query_orders(&self, product_id: Option<&str>) -> Result<Vec<Order>> {
        let mut params = vec![
            ("limit", ORDER_PAGE.to_string()),
            ("sortedBy", "created_at".to_owned()),
            ("sorting", "desc".to_owned()),
            ("status[]", "open".to_owned()),
            ("status[]", "pending".to_owned()),
            ("status[]", "active".to_owned()),
        ];
        if let Some(product_id) = product_id {
            params.push(("product_id", product_id.to_owned()));
        }
        let mut orders = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let mut page_params = params.clone();
            if let Some(after) = &after {
                page_params.push(("after", after.clone()));
            }
            let page: Vec<RestOrder> = self
                .rest
                .signed(Method::GET, "/orders", &page_params, None)
                .await?;
            let full = page.len() >= ORDER_PAGE;
            let next = page.last().map(|o| o.created_at.clone());
            for o in &page {
                orders.push(self.convert_order(o)?);
            }
            if !full || next.is_none() || next == after {
                return Ok(orders);
            }
            after = next;
        }
    }

    async fn working_orders(&self) -> Result<Vec<Order>> {
        self.query_orders(None).await
    }
}

impl Exchange for Coinbase {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Coinbase
    }

    fn market_type(&self) -> MarketType {
        self.market_type
    }

    fn network(&self) -> Network {
        self.network
    }
}

impl MarketDataApi for Coinbase {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        let products = self.products.fetch(&self.rest).await?;
        Ok(products
            .iter()
            .filter(|p| convert::tradable(p))
            .map(convert::market)
            .collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let granularity = convert::granularity(interval)?;
        let product_id = self.product_id(symbol).await?;
        let limit = query.limit.unwrap_or(MAX_CANDLES).clamp(1, MAX_CANDLES);
        let span = i64::from(limit) * i64::try_from(granularity * 1000).unwrap_or(i64::MAX);
        // Coinbase wants both ends of the window (in seconds); a page
        // starts at `start` when given, else ends at `end` (or now).
        let (start, end) = match (query.start, query.end) {
            (Some(start), end) => {
                let page_end = start.as_millis().saturating_add(span);
                (
                    start.as_millis(),
                    end.map_or(page_end, |e| e.as_millis().min(page_end)),
                )
            }
            (None, end) => {
                let end = end.unwrap_or_else(Timestamp::now).as_millis();
                (end - span, end)
            }
        };
        let params = [
            ("granularity", granularity.to_string()),
            ("start", (start / 1000).to_string()),
            ("end", (end / 1000).to_string()),
        ];
        let rows: Vec<CandleRow> = self
            .rest
            .public(&format!("/products/{product_id}/candles"), &params)
            .await?;
        let now = Timestamp::now();
        let mut klines = rows
            .into_iter()
            .map(|row| convert::candle(symbol, interval, row, now))
            .collect::<Result<Vec<_>>>()?;
        // Rows come newest first.
        klines.sort_by_key(|k| k.start_time);
        klines.retain(|k| {
            k.start_time.as_millis() >= interval.truncate(Timestamp::from_millis(start)).as_millis()
                && k.start_time.as_millis() <= end
        });
        let excess = klines.len().saturating_sub(usize::from(limit));
        if query.start.is_some() {
            klines.truncate(usize::from(limit));
        } else {
            klines.drain(..excess);
        }
        Ok(klines)
    }
}

impl MarketStreamApi for Coinbase {
    /// Every public channel is streamed: books from `level2_batch`, 24h
    /// tickers from `ticker`.
    fn check_subscription(&self, _subscription: &Subscription) -> Result<()> {
        Ok(())
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        stream::run_market_stream(self, subscriptions, sink).await;
    }
}

impl TradingApi for Coinbase {
    async fn query_balances(&self) -> Result<BalanceMap> {
        let accounts: Vec<Account> = self
            .rest
            .signed(Method::GET, "/accounts", &[], None)
            .await?;
        Ok(accounts
            .iter()
            .filter(|a| !(a.balance.is_zero() && a.hold.is_zero() && a.available.is_zero()))
            .map(convert::balance)
            .map(|b| (b.currency.clone(), b))
            .collect())
    }

    async fn query_open_orders(&self, symbol: &Symbol) -> Result<Vec<Order>> {
        let product_id = self.product_id(symbol).await?;
        self.query_orders(Some(&product_id)).await
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        let product_id = self.product_id(&order.symbol).await?;
        let client_uuid = order
            .client_order_id
            .as_ref()
            .map(|c| client_uuid(c.as_str()));
        let body = convert::submit_body(order, &product_id, client_uuid.as_deref())?;
        // Registered before sending: the feed may report the order before
        // the response arrives.
        if let (Some(uuid), Some(client)) = (&client_uuid, &order.client_order_id) {
            self.submitted
                .insert(uuid.clone(), client.clone(), order.kind);
        }
        let created: Result<RestOrder> = self
            .rest
            .signed(Method::POST, "/orders", &[], Some(&body))
            .await;
        let created = match created {
            Ok(created) => created,
            Err(e) => {
                if let Some(uuid) = &client_uuid {
                    self.submitted.remove(uuid);
                }
                return Err(e);
            }
        };
        let mut placed = self.convert_order(&created)?;
        // The response omits `client_oid`; it is the one we sent.
        if placed.client_order_id.is_none() {
            placed.client_order_id.clone_from(&order.client_order_id);
        }
        if matches!(
            order.kind,
            OrderKind::StopLimit { .. } | OrderKind::TakeProfitLimit { .. }
        ) {
            placed.kind = order.kind;
        }
        Ok(placed)
    }

    async fn cancel_order(&self, _symbol: &Symbol, order_id: &OrderId) -> Result<()> {
        let _: serde_json::Value = self
            .rest
            .signed(
                Method::DELETE,
                &format!("/orders/{}", order_id.as_str()),
                &[],
                None,
            )
            .await?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: &Symbol) -> Result<Vec<OrderId>> {
        let product_id = self.product_id(symbol).await?;
        let ids: Vec<String> = self
            .rest
            .signed(
                Method::DELETE,
                "/orders",
                &[("product_id", product_id)],
                None,
            )
            .await?;
        Ok(ids.into_iter().map(OrderId::new).collect())
    }
}

impl UserStreamApi for Coinbase {
    async fn run_user_stream(&self, sink: EventSink) {
        stream::run_user_stream(self, sink).await;
    }
}
