//! Binance adapter.
//!
//! Spot is implemented. Margin and USDT-M futures will share the REST signing
//! and stream code but use different endpoints; constructing [`Binance`] for
//! them currently fails with [`ExchangeError::Unsupported`].

mod convert;
mod model;
mod rest;
mod stream;

use arrakis_exchange::{Credentials, EventSink, ExchangeApi, KLineQuery, Result};
use arrakis_types::{
    BalanceMap, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Order, OrderId,
    SubmitOrder, Subscription, Symbol, Timestamp,
};
use reqwest::Method;

use crate::rest::{Params, RestClient, UNKNOWN_ORDER, missing_credentials};

#[derive(Debug, Clone)]
struct Endpoints {
    rest: &'static str,
    market_ws: &'static str,
    ws_api: &'static str,
}

const SPOT: Endpoints = Endpoints {
    rest: "https://api.binance.com",
    market_ws: "wss://stream.binance.com:9443",
    ws_api: "wss://ws-api.binance.com:443/ws-api/v3",
};

const SPOT_TESTNET: Endpoints = Endpoints {
    rest: "https://testnet.binance.vision",
    market_ws: "wss://stream.testnet.binance.vision",
    ws_api: "wss://ws-api.testnet.binance.vision/ws-api/v3",
};

#[derive(Debug, Clone)]
pub struct BinanceConfig {
    pub market_type: MarketType,
    /// Use the spot testnet (testnet.binance.vision).
    pub testnet: bool,
    /// Needed for account endpoints and the user data stream.
    pub credentials: Option<Credentials>,
}

/// One Binance account in one market type.
#[derive(Debug, Clone)]
pub struct Binance {
    market_type: MarketType,
    endpoints: Endpoints,
    rest: RestClient,
}

impl Binance {
    pub fn new(config: BinanceConfig) -> Result<Self> {
        if !config.market_type.is_spot() {
            return Err(ExchangeError::Unsupported(format!(
                "binance {:?} is not implemented yet",
                config.market_type
            )));
        }
        let endpoints = if config.testnet { SPOT_TESTNET } else { SPOT };
        let rest = RestClient::new(endpoints.rest, config.credentials)?;
        Ok(Self {
            market_type: config.market_type,
            endpoints,
            rest,
        })
    }
}

impl Binance {
    /// Has Binance check an order (signature, filters, parameters) without
    /// placing it, via `POST /api/v3/order/test`. Balance is not checked.
    pub async fn validate_order(&self, order: &SubmitOrder) -> Result<()> {
        let _: serde::de::IgnoredAny = self
            .rest
            .signed(Method::POST, "/api/v3/order/test", order_params(order))
            .await?;
        Ok(())
    }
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

impl ExchangeApi for Binance {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Binance
    }

    fn market_type(&self) -> MarketType {
        self.market_type
    }

    async fn query_markets(&self) -> Result<Vec<Market>> {
        let info: model::ExchangeInfo = self.rest.public("/api/v3/exchangeInfo", vec![]).await?;
        Ok(info
            .symbols
            .into_iter()
            .filter_map(|s| convert::market(s, self.market_type))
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
        let rows: Vec<model::KLineRow> = self.rest.public("/api/v3/klines", params).await?;
        let now = Timestamp::now();
        Ok(rows
            .into_iter()
            .map(|r| convert::kline(r, symbol, interval, now))
            .collect())
    }

    async fn query_balances(&self) -> Result<BalanceMap> {
        let params = vec![("omitZeroBalances", "true".to_owned())];
        let account: model::Account = self
            .rest
            .signed(Method::GET, "/api/v3/account", params)
            .await?;
        Ok(account
            .balances
            .into_iter()
            .map(convert::balance)
            .map(|b| (b.currency.clone(), b))
            .collect())
    }

    async fn query_open_orders(&self, symbol: &Symbol) -> Result<Vec<Order>> {
        let params = vec![("symbol", symbol.to_string())];
        let orders: Vec<model::RestOrder> = self
            .rest
            .signed(Method::GET, "/api/v3/openOrders", params)
            .await?;
        orders
            .into_iter()
            .map(|o| convert::rest_order(o, self.market_type))
            .collect()
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        let params = order_params(order);
        let created: model::RestOrder = self
            .rest
            .signed(Method::POST, "/api/v3/order", params)
            .await?;
        convert::rest_order(created, self.market_type)
    }

    async fn cancel_order(&self, symbol: &Symbol, order_id: OrderId) -> Result<()> {
        let params = vec![
            ("symbol", symbol.to_string()),
            ("orderId", order_id.to_string()),
        ];
        let _: serde::de::IgnoredAny = self
            .rest
            .signed(Method::DELETE, "/api/v3/order", params)
            .await?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: &Symbol) -> Result<Vec<OrderId>> {
        let params = vec![("symbol", symbol.to_string())];
        let canceled: Vec<serde_json::Value> = match self
            .rest
            .signed(Method::DELETE, "/api/v3/openOrders", params)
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
                    ids.push(OrderId(id));
                }
            }
        }
        Ok(ids)
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        stream::run_market_stream(self.endpoints.market_ws, subscriptions, sink).await;
    }

    async fn run_user_stream(&self, sink: EventSink) {
        let Some(credentials) = self.rest.credentials() else {
            tracing::error!(session = %sink.session(), error = %missing_credentials(), "cannot start user data stream");
            return;
        };
        stream::run_user_stream(self.endpoints.ws_api, credentials, self.market_type, sink).await;
    }
}
