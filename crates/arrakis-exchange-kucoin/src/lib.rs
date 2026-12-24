//! KuCoin exchange adapter: spot trading over the REST API and the
//! WebSocket feeds.
//!
//! Only [`MarketType::Spot`] (KuCoin's "trade" account) is supported; margin
//! and futures sessions are refused with [`ExchangeError::Unsupported`], as
//! are stop and take-profit orders, which KuCoin keeps in a separate
//! stop-order API with its own ids.
//!
//! Public market data needs no key: klines (quiet intervals KuCoin leaves
//! out filled with flat candles), trades, book tickers, order books (level-2
//! changes kept to the window of the public top-100 snapshot; the full
//! snapshot needs a key) and 24h tickers (`/market/snapshot`, no trade
//! count).
//!
//! KuCoin API keys come with a passphrase chosen when the key was created;
//! private endpoints need all three.

mod convert;
mod depth;
mod model;
mod rest;
mod stream;
mod symbols;

use std::sync::atomic::{AtomicU64, Ordering};

use arrakis_exchange::{
    EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result, TradingApi,
    UserStreamApi, kline,
};
use arrakis_types::{
    BalanceMap, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Order, OrderId,
    SubmitOrder, Subscription, Symbol, Timestamp,
};
use reqwest::Method;

use crate::model::{Account, Canceled, OrderPage, PlacedOrder, RestOrder, SymbolInfo};
use crate::rest::{Auth, RestClient};
use crate::symbols::{SYMBOLS_PATH, SymbolMap};

pub use arrakis_exchange::Credentials;

pub const PRODUCTION_REST: &str = "https://api.kucoin.com";

/// The most candles KuCoin returns per request.
const MAX_CANDLES: u16 = 1500;
const DEFAULT_CANDLES: u16 = 500;

#[derive(Clone)]
pub struct KucoinConfig {
    pub market_type: MarketType,
    /// Needed, with the passphrase, for account endpoints and the user
    /// stream.
    pub credentials: Option<Credentials>,
    /// The API key's passphrase.
    pub passphrase: Option<String>,
    /// REST base URL, without `/api`. Defaults to production. The WebSocket
    /// endpoint comes from the REST API (`bullet-public` / `bullet-private`).
    pub rest_url: String,
}

impl KucoinConfig {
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
        }
    }
}

impl std::fmt::Debug for KucoinConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KucoinConfig")
            .field("market_type", &self.market_type)
            .field("credentials", &self.credentials)
            .field(
                "passphrase",
                &self.passphrase.as_ref().map(|_| "<redacted>"),
            )
            .field("rest_url", &self.rest_url)
            .finish()
    }
}

/// One KuCoin account's spot ("trade") account.
#[derive(Debug)]
pub struct Kucoin {
    market_type: MarketType,
    rest: RestClient,
    symbols: SymbolMap,
}

impl Kucoin {
    pub fn new(config: KucoinConfig) -> Result<Self> {
        match config.market_type {
            MarketType::Spot => {}
            other => {
                return Err(ExchangeError::Unsupported(format!(
                    "the KuCoin adapter supports spot only, not {other:?}"
                )));
            }
        }
        let auth = match (config.credentials, config.passphrase) {
            (Some(credentials), Some(passphrase)) => Some(Auth::new(credentials, passphrase)),
            (None, _) => None,
            (Some(_), None) => {
                return Err(ExchangeError::Auth(
                    "KuCoin API keys need their passphrase".into(),
                ));
            }
        };
        Ok(Self {
            market_type: config.market_type,
            rest: RestClient::new(&config.rest_url, auth)?,
            symbols: SymbolMap::default(),
        })
    }

    async fn local(&self, symbol: &Symbol) -> Result<String> {
        self.symbols.local(&self.rest, symbol).await
    }
}

/// A client order id for orders submitted without one: KuCoin requires it
/// (at most 40 characters).
fn generate_client_oid() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "arrakis{}x{}",
        Timestamp::now().as_millis(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

impl Exchange for Kucoin {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Kucoin
    }

    fn market_type(&self) -> MarketType {
        self.market_type
    }
}

impl MarketDataApi for Kucoin {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        let infos: Vec<SymbolInfo> = self.rest.public(Method::GET, SYMBOLS_PATH, &[]).await?;
        self.symbols.remember(&infos);
        Ok(infos
            .iter()
            .filter_map(|info| convert::market(info, self.market_type))
            .collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let kind = convert::interval_type(interval)?;
        let limit = query.limit.unwrap_or(DEFAULT_CANDLES).clamp(1, MAX_CANDLES);
        let span = interval.duration() * u32::from(limit);
        // KuCoin returns up to 1500 candles of [startAt, endAt), newest
        // first, and has no limit parameter: the window sets the count.
        let (start, end) = match (query.start, query.end) {
            (Some(start), Some(end)) => (start, end),
            (Some(start), None) => (start, start + span),
            (None, end) => {
                let end = end.unwrap_or_else(Timestamp::now);
                (end - span, end)
            }
        };
        let params = [
            ("symbol", self.local(symbol).await?),
            ("type", kind.to_owned()),
            ("startAt", (start.as_millis() / 1000).to_string()),
            ("endAt", (end.as_millis() / 1000).to_string()),
        ];
        let rows: Vec<Vec<String>> = self
            .rest
            .public(Method::GET, "/api/v1/market/candles", &params)
            .await?;
        let now = Timestamp::now();
        let mut klines = rows
            .iter()
            .map(|row| convert::kline(symbol, interval, row, false))
            .map(|k| {
                k.map(|mut k| {
                    k.closed = k.end_time < now;
                    k
                })
            })
            .collect::<Result<Vec<_>>>()?;
        klines.sort_by_key(|k| k.start_time);
        klines.dedup_by_key(|k| k.start_time);
        // KuCoin sends flat candles for quiet intervals only for some hours
        // after a trade; past that it leaves them out.
        Ok(kline::fill_query_gaps(klines, &query, usize::from(limit)))
    }
}

impl MarketStreamApi for Kucoin {
    /// Every channel: klines, trades, book tickers, order book depth (the
    /// window of a public top-100 snapshot, see the `depth` module) and 24h
    /// tickers.
    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        match subscription {
            Subscription::KLine { interval, .. } => convert::interval_type(*interval).map(|_| ()),
            Subscription::Trade { .. }
            | Subscription::BookTicker { .. }
            | Subscription::Depth { .. }
            | Subscription::Ticker { .. } => Ok(()),
        }
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        stream::run_market_stream(&self.rest, &self.symbols, subscriptions, sink).await;
    }
}

impl TradingApi for Kucoin {
    async fn query_balances(&self) -> Result<BalanceMap> {
        let accounts: Vec<Account> = self
            .rest
            .signed(
                Method::GET,
                "/api/v1/accounts",
                &[("type", "trade".into())],
                None,
            )
            .await?;
        Ok(accounts
            .iter()
            .filter_map(convert::balance)
            .filter(|b| !b.total().is_zero())
            .map(|b| (b.currency.clone(), b))
            .collect())
    }

    async fn query_open_orders(&self, symbol: &Symbol) -> Result<Vec<Order>> {
        let local = self.local(symbol).await?;
        let mut orders = Vec::new();
        let mut page = 1u32;
        loop {
            let params = [
                ("status", "active".to_owned()),
                ("symbol", local.clone()),
                ("tradeType", "TRADE".into()),
                ("pageSize", "500".into()),
                ("currentPage", page.to_string()),
            ];
            let result: OrderPage = self
                .rest
                .signed(Method::GET, "/api/v1/orders", &params, None)
                .await?;
            for o in &result.items {
                orders.push(convert::rest_order(o, self.market_type)?);
            }
            if result.current_page >= result.total_page || result.items.is_empty() {
                return Ok(orders);
            }
            page = result.current_page + 1;
        }
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        let local = self.local(&order.symbol).await?;
        let client_oid = order
            .client_order_id
            .as_ref()
            .map_or_else(generate_client_oid, |id| id.as_str().to_owned());
        let body = convert::submit_body(order, &local, &client_oid)?;
        let placed: PlacedOrder = self
            .rest
            .signed(Method::POST, "/api/v1/orders", &[], Some(&body))
            .await?;
        // The response is only the id; read the order back (a market order
        // may be filled already). The order exists either way, so a failed
        // lookup is not a failed submission.
        let path = format!("/api/v1/orders/{}", placed.order_id);
        match self
            .rest
            .signed::<RestOrder>(Method::GET, &path, &[], None)
            .await
            .and_then(|o| convert::rest_order(&o, self.market_type))
        {
            Ok(created) => Ok(created),
            Err(e) => {
                tracing::warn!(error = %e, order_id = %placed.order_id, "could not read back the submitted KuCoin order");
                Ok(convert::submitted_order(
                    order,
                    &placed.order_id,
                    &client_oid,
                    self.market_type,
                    Timestamp::now(),
                ))
            }
        }
    }

    async fn cancel_order(&self, _symbol: &Symbol, order_id: &OrderId) -> Result<()> {
        let path = format!("/api/v1/orders/{}", order_id.as_str());
        let _: Canceled = self.rest.signed(Method::DELETE, &path, &[], None).await?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: &Symbol) -> Result<Vec<OrderId>> {
        let params = [
            ("symbol", self.local(symbol).await?),
            ("tradeType", "TRADE".to_owned()),
        ];
        let canceled: Canceled = self
            .rest
            .signed(Method::DELETE, "/api/v1/orders", &params, None)
            .await?;
        Ok(canceled
            .cancelled_order_ids
            .iter()
            .map(OrderId::new)
            .collect())
    }
}

impl UserStreamApi for Kucoin {
    async fn run_user_stream(&self, sink: EventSink) {
        if !self.rest.has_auth() {
            tracing::error!(session = %sink.session(), "KuCoin user stream needs API credentials and passphrase");
            return;
        }
        stream::run_user_stream(&self.rest, self.market_type, sink).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_other_market_types_and_missing_passphrase() {
        for market_type in [
            MarketType::Margin { isolated: false },
            MarketType::Margin { isolated: true },
            MarketType::UsdtFutures,
        ] {
            assert!(matches!(
                Kucoin::new(KucoinConfig::new(market_type, None, None)),
                Err(ExchangeError::Unsupported(_))
            ));
        }
        let no_passphrase =
            KucoinConfig::new(MarketType::Spot, Some(Credentials::new("k", "s")), None);
        assert!(matches!(
            Kucoin::new(no_passphrase),
            Err(ExchangeError::Auth(_))
        ));
        let config = KucoinConfig::new(
            MarketType::Spot,
            Some(Credentials::new("k", "s")),
            Some("my-passphrase".into()),
        );
        assert!(!format!("{config:?}").contains("my-passphrase"));
    }

    #[test]
    fn generated_client_oids_are_unique_and_short() {
        let a = generate_client_oid();
        let b = generate_client_oid();
        assert_ne!(a, b);
        assert!(a.len() <= 40, "{a}");
    }
}
