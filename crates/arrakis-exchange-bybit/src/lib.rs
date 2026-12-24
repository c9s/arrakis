//! Bybit exchange adapter: spot trading on a unified trading account, over
//! REST API v5 (`category=spot`) and the v5 WebSocket streams.
//!
//! Only [`MarketType::Spot`] is supported for now. Spot margin on a
//! unified account is a per-account switch rather than separate orders,
//! and linear USDT perpetuals (`category=linear`) are the planned next
//! step; both are refused with [`ExchangeError::Unsupported`] until then.
//!
//! Public market data streams klines, trades, book tickers, order book
//! depth (1000 levels, checked by update id) and 24h tickers.
//!
//! Order notes:
//! - Market buys are sent with `marketUnit=baseCoin`, so the quantity is
//!   always in the base currency, as everywhere in arrakis.
//! - Conditional orders (stop, take-profit) are refused: on spot they sit
//!   behind `orderFilter=StopOrder` for queries and cancels.
//! - [`TradingApi::submit_order`] returns the order built from the request
//!   and the ids Bybit assigned; its fills arrive on the user stream.

mod book;
mod convert;
mod model;
mod rest;
mod stream;

use arrakis_exchange::{
    EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result, TradingApi,
    UserStreamApi,
};
use arrakis_types::{
    BalanceMap, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Network, Order,
    OrderId, SubmitOrder, Subscription, Symbol, Timestamp,
};
use serde_json::json;

use crate::model::{
    CanceledOrder, CreatedOrder, Instrument, KLineResult, ListResult, RestOrder, WalletAccount,
};
use crate::rest::RestClient;

pub use arrakis_exchange::Credentials;

pub const PRODUCTION_REST: &str = "https://api.bybit.com";
pub const PRODUCTION_PUBLIC_WS: &str = "wss://stream.bybit.com/v5/public/spot";
pub const PRODUCTION_PRIVATE_WS: &str = "wss://stream.bybit.com/v5/private";
pub const TESTNET_REST: &str = "https://api-testnet.bybit.com";
pub const TESTNET_PUBLIC_WS: &str = "wss://stream-testnet.bybit.com/v5/public/spot";
pub const TESTNET_PRIVATE_WS: &str = "wss://stream-testnet.bybit.com/v5/private";

/// Bybit's page size limit for open orders.
const OPEN_ORDERS_PAGE: &str = "50";
/// Most klines one request returns.
const MAX_KLINES: u16 = 1000;

#[derive(Debug, Clone)]
pub struct BybitConfig {
    pub market_type: MarketType,
    /// Needed for account endpoints and the user stream.
    pub credentials: Option<Credentials>,
    /// Set by [`BybitConfig::testnet`]; keep it in step with the URLs.
    pub network: Network,
    pub rest_url: String,
    pub public_ws_url: String,
    pub private_ws_url: String,
}

impl BybitConfig {
    pub fn new(market_type: MarketType, credentials: Option<Credentials>) -> Self {
        Self {
            market_type,
            credentials,
            network: Network::Mainnet,
            rest_url: PRODUCTION_REST.into(),
            public_ws_url: PRODUCTION_PUBLIC_WS.into(),
            private_ws_url: PRODUCTION_PRIVATE_WS.into(),
        }
    }

    /// The same, against Bybit's testnet.
    pub fn testnet(market_type: MarketType, credentials: Option<Credentials>) -> Self {
        Self {
            network: Network::Testnet,
            rest_url: TESTNET_REST.into(),
            public_ws_url: TESTNET_PUBLIC_WS.into(),
            private_ws_url: TESTNET_PRIVATE_WS.into(),
            ..Self::new(market_type, credentials)
        }
    }
}

/// One Bybit unified trading account, spot category.
#[derive(Debug)]
pub struct Bybit {
    market_type: MarketType,
    network: Network,
    rest: RestClient,
    public_ws_url: String,
    private_ws_url: String,
}

impl Bybit {
    pub fn new(config: BybitConfig) -> Result<Self> {
        match config.market_type {
            MarketType::Spot => {}
            MarketType::Margin { .. } => {
                return Err(ExchangeError::Unsupported(
                    "Bybit margin: unified-account spot margin is not supported yet".into(),
                ));
            }
            MarketType::UsdtFutures => {
                return Err(ExchangeError::Unsupported(
                    "Bybit USDT perpetuals (category=linear) are not supported yet".into(),
                ));
            }
        }
        Ok(Self {
            market_type: config.market_type,
            network: config.network,
            rest: RestClient::new(&config.rest_url, config.credentials)?,
            public_ws_url: config.public_ws_url,
            private_ws_url: config.private_ws_url,
        })
    }

    async fn instruments(&self) -> Result<Vec<Instrument>> {
        // Spot instruments come in one page.
        let result: ListResult<Instrument> = self
            .rest
            .public(
                "/v5/market/instruments-info",
                &[("category", "spot".into())],
            )
            .await?;
        Ok(result.list)
    }
}

impl Exchange for Bybit {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Bybit
    }

    fn market_type(&self) -> MarketType {
        self.market_type
    }

    fn network(&self) -> Network {
        self.network
    }
}

impl MarketDataApi for Bybit {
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
        let limit = query.limit.unwrap_or(500).clamp(1, MAX_KLINES);
        let mut params = vec![
            ("category", "spot".to_owned()),
            ("symbol", symbol.as_str().to_owned()),
            ("interval", convert::interval_param(interval)?.to_owned()),
            ("limit", limit.to_string()),
        ];
        // Bybit returns the newest `limit` klines of the range; with a
        // start, bound the end so the page begins at the start.
        let end = match query.start {
            Some(start) => {
                let page_end = start + interval.duration() * u32::from(limit)
                    - std::time::Duration::from_millis(1);
                Some(query.end.map_or(page_end, |end| end.min(page_end)))
            }
            None => query.end,
        };
        if let Some(start) = query.start {
            params.push(("start", start.as_millis().to_string()));
        }
        if let Some(end) = end {
            params.push(("end", end.as_millis().to_string()));
        }
        let result: KLineResult = self.rest.public("/v5/market/kline", &params).await?;
        let now = Timestamp::now();
        // Newest first on the wire.
        result
            .list
            .iter()
            .rev()
            .map(|row| convert::kline(symbol, interval, row, now))
            .collect()
    }
}

impl MarketStreamApi for Bybit {
    /// Klines (Bybit's intervals only), trades, book tickers, order book
    /// depth and 24h tickers.
    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        stream::topic(subscription)
            .map(drop)
            .map_err(ExchangeError::Unsupported)
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        stream::run_market_stream(&self.public_ws_url, subscriptions, sink).await;
    }
}

impl TradingApi for Bybit {
    async fn query_balances(&self) -> Result<BalanceMap> {
        let result: ListResult<WalletAccount> = self
            .rest
            .get(
                "/v5/account/wallet-balance",
                &[("accountType", "UNIFIED".into())],
            )
            .await?;
        Ok(result
            .list
            .iter()
            .flat_map(|a| a.coin.iter().map(convert::balance))
            .filter(|b| !b.total().is_zero() || !b.borrowed.is_zero() || !b.interest.is_zero())
            .map(|b| (b.currency.clone(), b))
            .collect())
    }

    async fn query_open_orders(&self, symbol: &Symbol) -> Result<Vec<Order>> {
        let mut orders = Vec::new();
        let mut cursor = String::new();
        loop {
            let mut params = vec![
                ("category", "spot".to_owned()),
                ("symbol", symbol.as_str().to_owned()),
                ("openOnly", "0".to_owned()),
                ("limit", OPEN_ORDERS_PAGE.to_owned()),
            ];
            if !cursor.is_empty() {
                params.push(("cursor", cursor.clone()));
            }
            let page: ListResult<RestOrder> = self.rest.get("/v5/order/realtime", &params).await?;
            for o in &page.list {
                orders.push(convert::order(o, self.market_type)?);
            }
            if page.next_page_cursor.is_empty() || page.list.is_empty() {
                return Ok(orders);
            }
            cursor = page.next_page_cursor;
        }
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        let body = convert::submit_body(order)?;
        let response = self
            .rest
            .post::<CreatedOrder>("/v5/order/create", &body)
            .await?;
        Ok(convert::accepted_order(
            order,
            &response.result.order_id,
            &response.result.order_link_id,
            self.market_type,
            response.time,
        ))
    }

    async fn cancel_order(&self, symbol: &Symbol, order_id: &OrderId) -> Result<()> {
        let body = json!({
            "category": "spot",
            "symbol": symbol.as_str(),
            "orderId": order_id.as_str(),
        });
        self.rest
            .post::<serde_json::Value>("/v5/order/cancel", &body)
            .await?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: &Symbol) -> Result<Vec<OrderId>> {
        let body = json!({"category": "spot", "symbol": symbol.as_str()});
        let response = self
            .rest
            .post::<ListResult<CanceledOrder>>("/v5/order/cancel-all", &body)
            .await?;
        Ok(response
            .result
            .list
            .into_iter()
            .map(|o| OrderId::new(o.order_id))
            .collect())
    }
}

impl UserStreamApi for Bybit {
    async fn run_user_stream(&self, sink: EventSink) {
        let Some(credentials) = self.rest.credentials() else {
            tracing::error!(session = %sink.session(), "Bybit user stream needs API credentials");
            return;
        };
        let currencies = match self.instruments().await {
            Ok(list) => list
                .into_iter()
                .map(|i| {
                    let pair = (
                        convert::currency(&i.base_coin),
                        convert::currency(&i.quote_coin),
                    );
                    (i.symbol, pair)
                })
                .collect(),
            Err(e) => {
                tracing::warn!(error = %e, "could not load Bybit instruments; fills without a fee currency keep it empty");
                stream::Currencies::new()
            }
        };
        stream::run_user_stream(
            &self.private_ws_url,
            credentials,
            self.market_type,
            currencies,
            sink,
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_public_channel_is_accepted_but_unknown_intervals() {
        let ex = Bybit::new(BybitConfig::new(MarketType::Spot, None)).unwrap();
        let symbol = Symbol::new("BTCUSDT");
        for sub in [
            Subscription::Depth {
                symbol: symbol.clone(),
            },
            Subscription::Ticker {
                symbol: symbol.clone(),
            },
            Subscription::BookTicker {
                symbol: symbol.clone(),
            },
            Subscription::Trade {
                symbol: symbol.clone(),
            },
            Subscription::KLine {
                symbol: symbol.clone(),
                interval: Interval::M1,
            },
        ] {
            ex.check_subscription(&sub).unwrap();
        }
        let h8 = Subscription::KLine {
            symbol,
            interval: Interval::H8,
        };
        assert!(matches!(
            ex.check_subscription(&h8),
            Err(ExchangeError::Unsupported(_))
        ));
    }
}
