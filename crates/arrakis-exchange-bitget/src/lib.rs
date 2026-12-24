//! Bitget exchange adapter: spot, over REST API v2 and the v2 WebSocket.
//!
//! Only [`MarketType::Spot`] is supported; margin and futures are refused.
//! Bitget API keys come with a passphrase, set in [`BitgetConfig`].
//!
//! Refused order kinds: market buys (Bitget sizes them in the quote
//! currency, so a base quantity cannot be sent as is), stop and take-profit
//! orders (Bitget's separate plan-order API), reduce-only orders and margin
//! side effects.

mod book;
mod convert;
mod model;
mod rest;
mod stream;

use arrakis_exchange::{
    EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result, TradingApi,
    UserStreamApi, kline,
};
use arrakis_types::{
    BalanceMap, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Order, OrderId,
    OrderStatus, SubmitOrder, Subscription, Symbol, Timestamp,
};
use reqwest::Method;
use serde_json::json;

use crate::model::{Asset, BatchCancel, CandleRow, OrderRef, RestOrder, SymbolInfo};
use crate::rest::{Payload, RestClient, Signer};

pub use arrakis_exchange::Credentials;

pub const PRODUCTION_REST: &str = "https://api.bitget.com";
pub const PRODUCTION_PUBLIC_WS: &str = "wss://ws.bitget.com/v2/ws/public";
pub const PRODUCTION_PRIVATE_WS: &str = "wss://ws.bitget.com/v2/ws/private";

/// Most orders one `batch-cancel-order` request takes.
const BATCH_CANCEL_LIMIT: usize = 50;

#[derive(Clone)]
pub struct BitgetConfig {
    pub market_type: MarketType,
    /// Needed for account endpoints and the user stream, together with
    /// [`passphrase`](Self::passphrase).
    pub credentials: Option<Credentials>,
    /// The passphrase chosen when the API key was created.
    pub passphrase: Option<String>,
    /// REST base URL, without `/api/v2`. Defaults to production.
    pub rest_url: String,
    pub public_ws_url: String,
    pub private_ws_url: String,
}

impl std::fmt::Debug for BitgetConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BitgetConfig")
            .field("market_type", &self.market_type)
            .field("credentials", &self.credentials)
            .field(
                "passphrase",
                &self.passphrase.as_ref().map(|_| "<redacted>"),
            )
            .field("rest_url", &self.rest_url)
            .field("public_ws_url", &self.public_ws_url)
            .field("private_ws_url", &self.private_ws_url)
            .finish()
    }
}

impl BitgetConfig {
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
            public_ws_url: PRODUCTION_PUBLIC_WS.into(),
            private_ws_url: PRODUCTION_PRIVATE_WS.into(),
        }
    }

    /// Credentials from `{PREFIX}_API_KEY`, `{PREFIX}_API_SECRET` and
    /// `{PREFIX}_API_PASSPHRASE`.
    pub fn from_env(market_type: MarketType, prefix: &str) -> Self {
        let passphrase = std::env::var(format!("{prefix}_API_PASSPHRASE"))
            .ok()
            .filter(|p| !p.is_empty());
        Self::new(market_type, Credentials::from_env(prefix), passphrase)
    }
}

/// One Bitget spot account.
#[derive(Debug)]
pub struct Bitget {
    market_type: MarketType,
    rest: RestClient,
    public_ws_url: String,
    private_ws_url: String,
}

impl Bitget {
    pub fn new(config: BitgetConfig) -> Result<Self> {
        match config.market_type {
            MarketType::Spot => {}
            MarketType::Margin { .. } => {
                return Err(ExchangeError::Unsupported(
                    "Bitget margin is not implemented".into(),
                ));
            }
            MarketType::UsdtFutures => {
                return Err(ExchangeError::Unsupported(
                    "Bitget futures are not implemented".into(),
                ));
            }
        }
        let signer = match (config.credentials, config.passphrase) {
            (Some(credentials), Some(passphrase)) => Some(Signer {
                credentials,
                passphrase,
            }),
            (Some(_), None) => {
                return Err(ExchangeError::Auth(
                    "Bitget API keys need their passphrase".into(),
                ));
            }
            (None, _) => None,
        };
        Ok(Self {
            market_type: config.market_type,
            rest: RestClient::new(&config.rest_url, signer)?,
            public_ws_url: config.public_ws_url,
            private_ws_url: config.private_ws_url,
        })
    }

    async fn cancel_batch(&self, symbol: &str, ids: &[OrderId]) -> Result<Vec<OrderId>> {
        let orders: Vec<_> = ids
            .iter()
            .map(|id| json!({"symbol": symbol, "orderId": id.as_str()}))
            .collect();
        let result: BatchCancel = self
            .rest
            .signed(
                Method::POST,
                "/api/v2/spot/trade/batch-cancel-order",
                Payload::Json(
                    json!({"symbol": symbol, "batchMode": "single", "orderList": orders}),
                ),
            )
            .await?;
        for failure in &result.failure_list {
            tracing::warn!(order_id = ?failure.order_id, error = %failure.error_msg, "Bitget could not cancel order");
        }
        Ok(result
            .success_list
            .into_iter()
            .filter_map(|o| o.order_id.map(OrderId::new))
            .collect())
    }
}

impl Exchange for Bitget {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Bitget
    }

    fn market_type(&self) -> MarketType {
        self.market_type
    }
}

impl MarketDataApi for Bitget {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        let symbols: Vec<SymbolInfo> = self.rest.public("/api/v2/spot/public/symbols", &[]).await?;
        Ok(symbols
            .iter()
            .filter_map(|s| convert::market(s, self.market_type))
            .collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let limit = query.limit.unwrap_or(500).clamp(1, 1000);
        let mut params = vec![
            ("symbol", convert::local_symbol(symbol)),
            ("granularity", convert::granularity(interval)?.to_owned()),
            ("limit", limit.to_string()),
        ];
        // Bitget returns the `limit` candles that end at `endTime` (or now);
        // from a start alone, ask for the window that follows it.
        let end = match (query.start, query.end) {
            (_, Some(end)) => Some(end),
            (Some(start), None) => Some(start + interval.duration() * u32::from(limit)),
            (None, None) => None,
        };
        if let Some(start) = query.start {
            params.push(("startTime", start.as_millis().to_string()));
        }
        if let Some(end) = end {
            params.push(("endTime", end.as_millis().to_string()));
        }
        let rows: Vec<CandleRow> = self
            .rest
            .public("/api/v2/spot/market/candles", &params)
            .await?;
        let now = Timestamp::now();
        let mut klines = rows
            .iter()
            .map(|row| {
                let k = convert::kline(symbol, interval, row, false)?;
                Ok(KLine {
                    closed: k.end_time < now,
                    ..k
                })
            })
            .collect::<Result<Vec<_>>>()?;
        klines.sort_by_key(|k| k.start_time);
        klines.dedup_by_key(|k| k.start_time);
        klines.retain(|k| {
            query.start.is_none_or(|s| k.start_time >= s)
                && query.end.is_none_or(|e| k.start_time <= e)
        });
        // Most markets get flat candles for intervals without trades; some
        // (tokenized stocks, outside their trading hours) get none.
        Ok(kline::fill_query_gaps(klines, &query, usize::from(limit)))
    }
}

impl MarketStreamApi for Bitget {
    /// Klines (of the intervals Bitget has channels for), trades, book
    /// tickers, order book depth and 24h tickers.
    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        match subscription {
            Subscription::KLine { interval, .. } => convert::candle_channel(*interval).map(drop),
            Subscription::Trade { .. }
            | Subscription::BookTicker { .. }
            | Subscription::Depth { .. }
            | Subscription::Ticker { .. } => Ok(()),
        }
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        stream::run_market_stream(&self.public_ws_url, subscriptions, sink).await;
    }
}

impl TradingApi for Bitget {
    async fn query_balances(&self) -> Result<BalanceMap> {
        let assets: Vec<Asset> = self
            .rest
            .signed(
                Method::GET,
                "/api/v2/spot/account/assets",
                Payload::Query(vec![("assetType", "hold_only".into())]),
            )
            .await?;
        Ok(assets
            .iter()
            .map(convert::balance)
            .filter(|b| !b.total().is_zero())
            .map(|b| (b.currency.clone(), b))
            .collect())
    }

    async fn query_open_orders(&self, symbol: &Symbol) -> Result<Vec<Order>> {
        let mut orders = Vec::new();
        let mut before: Option<String> = None;
        // Newest first, at most 100 a page; page back with `idLessThan`.
        loop {
            let mut params = vec![
                ("symbol", convert::local_symbol(symbol)),
                ("limit", "100".to_owned()),
            ];
            if let Some(id) = &before {
                params.push(("idLessThan", id.clone()));
            }
            let page: Vec<RestOrder> = self
                .rest
                .signed(
                    Method::GET,
                    "/api/v2/spot/trade/unfilled-orders",
                    Payload::Query(params),
                )
                .await?;
            let full = page.len() >= 100;
            for o in &page {
                orders.push(convert::rest_order(o, self.market_type)?);
            }
            match (full, orders.last()) {
                (true, Some(last)) => before = Some(last.order_id.as_str().to_owned()),
                _ => break,
            }
        }
        Ok(orders)
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        let body = convert::submit_body(order)?;
        let created: OrderRef = self
            .rest
            .signed(
                Method::POST,
                "/api/v2/spot/trade/place-order",
                Payload::Json(body),
            )
            .await?;
        if let (Some(sent), Some(echoed)) = (&order.client_order_id, &created.client_oid)
            && sent.as_str() != echoed
        {
            tracing::warn!(
                sent = sent.as_str(),
                echoed,
                "Bitget echoed another client order id"
            );
        }
        let order_id = created
            .order_id
            .map(OrderId::new)
            .ok_or_else(|| ExchangeError::Other("Bitget placed an order without an id".into()))?;
        // Bitget answers with the ids only; the order is accepted and working.
        let now = Timestamp::now();
        Ok(Order {
            exchange: ExchangeId::Bitget,
            market_type: self.market_type,
            order_id,
            client_order_id: order.client_order_id.clone(),
            symbol: order.symbol.clone(),
            side: order.side,
            kind: order.kind,
            quantity: order.quantity,
            executed_quantity: arrakis_types::Quantity::ZERO,
            status: OrderStatus::New,
            reduce_only: false,
            created_at: now,
            updated_at: now,
        })
    }

    async fn cancel_order(&self, symbol: &Symbol, order_id: &OrderId) -> Result<()> {
        let _: OrderRef = self
            .rest
            .signed(
                Method::POST,
                "/api/v2/spot/trade/cancel-order",
                Payload::Json(json!({
                    "symbol": convert::local_symbol(symbol),
                    "orderId": order_id.as_str(),
                })),
            )
            .await?;
        Ok(())
    }

    /// Bitget's cancel-all (`cancel-symbol-order`) is asynchronous and
    /// returns no ids: list the open orders and cancel them in batches.
    async fn cancel_all_orders(&self, symbol: &Symbol) -> Result<Vec<OrderId>> {
        let ids: Vec<OrderId> = self
            .query_open_orders(symbol)
            .await?
            .into_iter()
            .map(|o| o.order_id)
            .collect();
        let local = convert::local_symbol(symbol);
        let mut canceled = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(BATCH_CANCEL_LIMIT) {
            canceled.extend(self.cancel_batch(&local, chunk).await?);
        }
        Ok(canceled)
    }
}

impl UserStreamApi for Bitget {
    async fn run_user_stream(&self, sink: EventSink) {
        let Some(signer) = self.rest.signer() else {
            tracing::error!(session = %sink.session(), "Bitget user stream needs API credentials");
            return;
        };
        stream::run_user_stream(&self.private_ws_url, signer, self.market_type, sink).await;
    }
}
