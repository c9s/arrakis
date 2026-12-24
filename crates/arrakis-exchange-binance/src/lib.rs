//! Binance adapter.
//!
//! Supported: spot, cross margin, isolated margin on one pair per
//! session, and USDT-M futures (linear perpetuals, one-way position mode).
//! They share REST signing, market streams and conversions; they differ in
//! endpoints (`/api/v3/*`, `/sapi/v1/margin/*` with isolated adding
//! `isIsolated=TRUE`, `fapi.binance.com/fapi/*`) and in the user data
//! stream (spot subscribes over the WebSocket API; margin uses a margin
//! listen key V2; futures a futures listen key).
//!
//! Futures: orders may be `reduce_only`; post-only is `GTX`; hedge mode
//! accounts are refused (Binance's -4061 becomes
//! [`ExchangeError::Unsupported`]). Leverage and margin type are left as
//! the account has them. A futures balance totals the wallet balance
//! (without unrealized PnL), its available part being what can back new
//! orders (`availableBalance`) and the rest locked as margin. Exchange
//! positions are not reported yet; strategies track theirs from trades.
//!
//! The margin listen key V2 is account-wide: it carries cross and every
//! isolated pair. An isolated session keeps only its own pair's execution
//! reports, and since balance pushes do not say which account they belong
//! to, it reloads its pair's balances over REST after each of its reports
//! instead of trusting them.

mod convert;
mod depth;
mod feed;
mod model;
mod rest;
mod stream;

use arrakis_exchange::{
    Credentials, EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result,
    TradingApi, UserStreamApi,
};
use arrakis_types::{
    BalanceMap, ExchangeError, ExchangeId, Interval, KLine, MarginSideEffect, Market, MarketType,
    Network, Order, OrderId, SubmitOrder, Subscription, Symbol, Timestamp,
};
use reqwest::Method;

use crate::rest::{Params, RestClient, UNKNOWN_ORDER, missing_credentials};

#[derive(Debug, Clone)]
struct Endpoints {
    rest: &'static str,
    market_ws: &'static str,
    /// Spot user data: WebSocket API.
    ws_api: &'static str,
    /// Margin user data: `<listen_key_ws>/<listenKey>`. Futures: the base
    /// of the `/public`, `/market` and `/private` hosts.
    listen_key_ws: &'static str,
}

const PRODUCTION: Endpoints = Endpoints {
    rest: "https://api.binance.com",
    market_ws: "wss://stream.binance.com:9443",
    ws_api: "wss://ws-api.binance.com:443/ws-api/v3",
    listen_key_ws: "wss://fstream.binance.com/private/ws",
};

const SPOT_TESTNET: Endpoints = Endpoints {
    rest: "https://testnet.binance.vision",
    market_ws: "wss://stream.testnet.binance.vision",
    ws_api: "wss://ws-api.testnet.binance.vision/ws-api/v3",
    listen_key_ws: "",
};

const FUTURES: Endpoints = Endpoints {
    rest: "https://fapi.binance.com",
    market_ws: "wss://fstream.binance.com",
    ws_api: "",
    listen_key_ws: "wss://fstream.binance.com",
};

const FUTURES_TESTNET: Endpoints = Endpoints {
    rest: "https://testnet.binancefuture.com",
    market_ws: "wss://stream.binancefuture.com",
    ws_api: "",
    listen_key_ws: "wss://stream.binancefuture.com",
};

/// REST paths that differ between market types.
struct Paths {
    exchange_info: &'static str,
    klines: &'static str,
    account: &'static str,
    order: &'static str,
    test_order: &'static str,
    open_orders: &'static str,
}

const SPOT_PATHS: Paths = Paths {
    exchange_info: "/api/v3/exchangeInfo",
    klines: "/api/v3/klines",
    account: "/api/v3/account",
    order: "/api/v3/order",
    test_order: "/api/v3/order/test",
    open_orders: "/api/v3/openOrders",
};

/// Margin trades spot symbols: market data comes from the spot API, and
/// orders are validated against the spot test endpoint.
const MARGIN_PATHS: Paths = Paths {
    account: "/sapi/v1/margin/account",
    order: "/sapi/v1/margin/order",
    open_orders: "/sapi/v1/margin/openOrders",
    ..SPOT_PATHS
};

const FUTURES_PATHS: Paths = Paths {
    exchange_info: "/fapi/v1/exchangeInfo",
    klines: "/fapi/v1/klines",
    account: "/fapi/v2/balance",
    order: "/fapi/v1/order",
    test_order: "/fapi/v1/order/test",
    open_orders: "/fapi/v1/openOrders",
};

#[derive(Debug, Clone)]
pub struct BinanceConfig {
    pub market_type: MarketType,
    /// Use the testnet: testnet.binance.vision for spot,
    /// testnet.binancefuture.com for futures. No margin.
    pub testnet: bool,
    /// Needed for account endpoints and the user data stream.
    pub credentials: Option<Credentials>,
    /// The pair of an isolated margin session: required for
    /// `Margin { isolated: true }`, refused for anything else.
    pub isolated_symbol: Option<Symbol>,
    /// Overrides the REST base URL (tests).
    pub rest_url: Option<String>,
}

impl BinanceConfig {
    pub fn new(market_type: MarketType, credentials: Option<Credentials>) -> Self {
        Self {
            market_type,
            testnet: false,
            credentials,
            isolated_symbol: None,
            rest_url: None,
        }
    }
}

/// One Binance account in one market type.
#[derive(Debug, Clone)]
pub struct Binance {
    market_type: MarketType,
    network: Network,
    endpoints: Endpoints,
    rest: RestClient,
    /// Set exactly for isolated margin sessions.
    isolated: Option<Symbol>,
}

impl Binance {
    pub fn new(config: BinanceConfig) -> Result<Self> {
        let unsupported = |what: &str| Err(ExchangeError::Unsupported(what.to_owned()));
        match config.market_type {
            MarketType::Spot => {}
            MarketType::Margin { .. } if config.testnet => {
                return unsupported("binance testnet has no margin trading");
            }
            MarketType::Margin { isolated: false } => {}
            MarketType::Margin { isolated: true } if config.isolated_symbol.is_none() => {
                return Err(ExchangeError::Other(
                    "binance isolated margin needs isolated_symbol".into(),
                ));
            }
            MarketType::Margin { isolated: true } => {}
            MarketType::UsdtFutures => {}
        }
        let isolated = config.market_type.is_isolated_margin();
        if !isolated && config.isolated_symbol.is_some() {
            return Err(ExchangeError::Other(
                "isolated_symbol is only for isolated margin sessions".into(),
            ));
        }
        let endpoints = match (config.market_type.is_futures(), config.testnet) {
            (false, false) => PRODUCTION,
            (false, true) => SPOT_TESTNET,
            (true, false) => FUTURES,
            (true, true) => FUTURES_TESTNET,
        };
        let rest_url = config.rest_url.as_deref().unwrap_or(endpoints.rest);
        let rest = RestClient::new(rest_url, config.credentials)?;
        Ok(Self {
            market_type: config.market_type,
            network: if config.testnet {
                Network::Testnet
            } else {
                Network::Mainnet
            },
            endpoints,
            rest,
            isolated: config.isolated_symbol,
        })
    }

    /// Margin endpoints take `isIsolated=TRUE` for isolated pairs; an
    /// isolated session refuses any other symbol.
    fn scope(&self, symbol: &Symbol, mut params: Params) -> Result<Params> {
        if let Some(pair) = &self.isolated {
            if pair != symbol {
                return Err(ExchangeError::Unsupported(format!(
                    "this isolated margin session trades {pair} only, not {symbol}"
                )));
            }
            params.push(("isIsolated", "TRUE".to_owned()));
        }
        Ok(params)
    }

    fn paths(&self) -> &'static Paths {
        match self.market_type {
            MarketType::Spot => &SPOT_PATHS,
            MarketType::Margin { .. } => &MARGIN_PATHS,
            MarketType::UsdtFutures => &FUTURES_PATHS,
        }
    }

    /// Has Binance check an order (signature, filters, parameters) without
    /// placing it, via `POST /api/v3/order/test` (`/fapi/v1/order/test` for
    /// futures). Balance is not checked, and for margin sessions neither is
    /// the margin side effect: Binance has no margin test endpoint, but the
    /// symbol filters are the same.
    pub async fn validate_order(&self, order: &SubmitOrder) -> Result<()> {
        let mut params = if self.market_type.is_futures() {
            futures_order_params(order)?
        } else {
            order_params(order)
        };
        params.retain(|(k, _)| *k != "sideEffectType" && *k != "isIsolated");
        let _: serde::de::IgnoredAny = self
            .rest
            .signed(Method::POST, self.paths().test_order, params)
            .await?;
        Ok(())
    }

    fn submit_params(&self, order: &SubmitOrder) -> Result<Params> {
        if self.market_type.is_futures() {
            return futures_order_params(order);
        }
        let mut params = order_params(order);
        if self.market_type.is_margin() {
            params.push((
                "sideEffectType",
                convert::side_effect_str(order.margin_side_effect).into(),
            ));
        }
        self.scope(&order.symbol, params)
    }
}

/// The balances of one isolated pair: its base and quote assets.
pub(crate) async fn isolated_balances(
    rest: &RestClient,
    pair: &Symbol,
) -> Result<Vec<arrakis_types::Balance>> {
    let account: model::IsolatedAccount = rest
        .signed(
            Method::GET,
            "/sapi/v1/margin/isolated/account",
            vec![("symbols", pair.to_string())],
        )
        .await?;
    let pair_account = account
        .assets
        .into_iter()
        .find(|a| a.symbol == pair.as_str())
        .ok_or_else(|| ExchangeError::Rejected {
            code: None,
            message: format!("no isolated margin account for {pair}"),
        })?;
    Ok([pair_account.base_asset, pair_account.quote_asset]
        .into_iter()
        .map(convert::margin_balance)
        .collect())
}

/// Every futures asset (zero ones too, so a balance that went to zero is
/// reported as such).
pub(crate) async fn futures_balances(rest: &RestClient) -> Result<Vec<arrakis_types::Balance>> {
    let assets: Vec<model::FuturesBalance> = rest
        .signed(Method::GET, FUTURES_PATHS.account, vec![])
        .await?;
    Ok(assets.into_iter().map(convert::futures_balance).collect())
}

/// One-way mode: no `positionSide`; `reduceOnly` only when asked.
fn futures_order_params(order: &SubmitOrder) -> Result<Params> {
    if order.margin_side_effect != MarginSideEffect::None {
        return Err(ExchangeError::Unsupported(
            "margin side effects do not apply to futures orders".into(),
        ));
    }
    let mut params: Params = vec![
        ("symbol", order.symbol.to_string()),
        ("side", convert::side_str(order.side).to_owned()),
        ("quantity", order.quantity.to_string()),
        ("newOrderRespType", "RESULT".to_owned()),
    ];
    params.extend(convert::futures_order_kind_params(&order.kind));
    if order.reduce_only {
        params.push(("reduceOnly", "true".to_owned()));
    }
    if let Some(id) = &order.client_order_id {
        params.push(("newClientOrderId", id.to_string()));
    }
    Ok(params)
}

fn order_params(order: &SubmitOrder) -> Params {
    let mut params: Params = vec![
        ("symbol", order.symbol.to_string()),
        ("side", convert::side_str(order.side).to_owned()),
        ("quantity", order.quantity.to_string()),
        ("newOrderRespType", "RESULT".to_owned()),
    ];
    params.extend(convert::order_kind_params(&order.kind));
    if let Some(id) = &order.client_order_id {
        params.push(("newClientOrderId", id.to_string()));
    }
    params
}

impl Exchange for Binance {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Binance
    }

    fn market_type(&self) -> MarketType {
        self.market_type
    }

    fn network(&self) -> Network {
        self.network
    }
}

impl MarketDataApi for Binance {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        let info: model::ExchangeInfo =
            self.rest.public(self.paths().exchange_info, vec![]).await?;
        Ok(info
            .symbols
            .into_iter()
            .filter_map(|s| convert::market(s, self.market_type))
            .filter(|m| self.isolated.as_ref().is_none_or(|pair| *pair == m.symbol))
            .collect())
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        let mut params: Params = vec![
            ("symbol", symbol.to_string()),
            ("interval", interval.to_string()),
        ];
        if let Some(start) = query.start {
            params.push(("startTime", start.as_millis().to_string()));
        }
        if let Some(end) = query.end {
            params.push(("endTime", end.as_millis().to_string()));
        }
        if let Some(limit) = query.limit {
            params.push(("limit", limit.min(1000).to_string()));
        }
        let rows: Vec<model::KLineRow> = self.rest.public(self.paths().klines, params).await?;
        let now = Timestamp::now();
        Ok(rows
            .into_iter()
            .map(|r| convert::kline(r, symbol, interval, now))
            .collect())
    }
}

impl MarketStreamApi for Binance {
    fn check_subscription(&self, _subscription: &Subscription) -> Result<()> {
        Ok(())
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        let futures = self.market_type.is_futures();
        let depth = depth::DepthSource {
            rest: &self.rest,
            path: if futures {
                "/fapi/v1/depth"
            } else {
                "/api/v3/depth"
            },
            futures,
        };
        if futures {
            stream::run_futures_market_stream(self.endpoints.market_ws, depth, subscriptions, sink)
                .await;
        } else {
            stream::run_market_stream(self.endpoints.market_ws, depth, subscriptions, sink).await;
        }
    }
}

impl TradingApi for Binance {
    async fn query_balances(&self) -> Result<BalanceMap> {
        let balances: Vec<_> = if self.market_type.is_futures() {
            futures_balances(&self.rest).await?
        } else if let Some(pair) = &self.isolated {
            isolated_balances(&self.rest, pair).await?
        } else if self.market_type.is_margin() {
            let account: model::MarginAccount = self
                .rest
                .signed(Method::GET, self.paths().account, vec![])
                .await?;
            account
                .user_assets
                .into_iter()
                .map(convert::margin_balance)
                .collect()
        } else {
            let params = vec![("omitZeroBalances", "true".to_owned())];
            let account: model::Account = self
                .rest
                .signed(Method::GET, self.paths().account, params)
                .await?;
            account.balances.into_iter().map(convert::balance).collect()
        };
        Ok(balances
            .into_iter()
            .filter(|b| !(b.total().is_zero() && b.borrowed.is_zero() && b.interest.is_zero()))
            .map(|b| (b.currency.clone(), b))
            .collect())
    }

    async fn query_open_orders(&self, symbol: &Symbol) -> Result<Vec<Order>> {
        let params = self.scope(symbol, vec![("symbol", symbol.to_string())])?;
        let orders: Vec<model::RestOrder> = self
            .rest
            .signed(Method::GET, self.paths().open_orders, params)
            .await?;
        orders
            .into_iter()
            .map(|o| convert::rest_order(o, self.market_type))
            .collect()
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        let created: model::RestOrder = self
            .rest
            .signed(Method::POST, self.paths().order, self.submit_params(order)?)
            .await?;
        convert::rest_order(created, self.market_type)
    }

    async fn cancel_order(&self, symbol: &Symbol, order_id: &OrderId) -> Result<()> {
        let params = self.scope(
            symbol,
            vec![
                ("symbol", symbol.to_string()),
                ("orderId", order_id.to_string()),
            ],
        )?;
        let _: serde::de::IgnoredAny = self
            .rest
            .signed(Method::DELETE, self.paths().order, params)
            .await?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: &Symbol) -> Result<Vec<OrderId>> {
        if self.market_type.is_futures() {
            // `allOpenOrders` answers with a status only: list first, so the
            // canceled ids can be reported.
            let open = self.query_open_orders(symbol).await?;
            if open.is_empty() {
                return Ok(vec![]);
            }
            let _: serde::de::IgnoredAny = self
                .rest
                .signed(
                    Method::DELETE,
                    "/fapi/v1/allOpenOrders",
                    vec![("symbol", symbol.to_string())],
                )
                .await?;
            return Ok(open.into_iter().map(|o| o.order_id).collect());
        }
        let params = self.scope(symbol, vec![("symbol", symbol.to_string())])?;
        let canceled: Vec<serde_json::Value> = match self
            .rest
            .signed(Method::DELETE, self.paths().open_orders, params)
            .await
        {
            Ok(v) => v,
            Err(ExchangeError::Rejected {
                code: Some(UNKNOWN_ORDER),
                ..
            }) => return Ok(vec![]),
            Err(e) => return Err(e),
        };
        // Plain orders carry `orderId`; OCO lists carry `orderReports`.
        let mut ids = Vec::new();
        for entry in &canceled {
            let reports = entry.get("orderReports").and_then(|r| r.as_array());
            for item in reports.map_or_else(|| std::slice::from_ref(entry), Vec::as_slice) {
                if let Some(id) = item.get("orderId").and_then(serde_json::Value::as_u64) {
                    ids.push(OrderId::from(id));
                }
            }
        }
        Ok(ids)
    }
}

impl UserStreamApi for Binance {
    async fn run_user_stream(&self, sink: EventSink) {
        let Some(credentials) = self.rest.credentials() else {
            tracing::error!(session = %sink.session(), error = %missing_credentials(), "cannot start user data stream");
            return;
        };
        if self.market_type.is_futures() {
            stream::run_futures_user_stream(&self.rest, self.endpoints.listen_key_ws, sink).await;
        } else if self.market_type.is_margin() {
            stream::run_margin_user_stream(
                &self.rest,
                self.endpoints.listen_key_ws,
                self.market_type,
                self.isolated.as_ref(),
                sink,
            )
            .await;
        } else {
            stream::run_user_stream(self.endpoints.ws_api, credentials, self.market_type, sink)
                .await;
        }
    }
}
