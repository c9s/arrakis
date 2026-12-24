//! The boundary between exchanges and the engine.
//!
//! An exchange adapter implements [`ExchangeApi`]. The I/O layer uses it in
//! two ways:
//!
//! - [`execute`] runs one [`Command`] from the engine and turns the outcome
//!   into an [`Event::CommandResult`].
//! - [`ExchangeApi::run_market_stream`] and [`ExchangeApi::run_user_stream`]
//!   push stream data into an [`EventSink`] until the engine goes away.
//!
//! The trait uses `impl Future` returns rather than `dyn`: each session's I/O
//! task is generic over its concrete exchange type, so no boxing is needed.

pub mod auth;
mod backoff;
mod credentials;
pub mod diff_book;
pub mod http;
pub mod kline;
mod sink;
pub mod ws;

use std::future::Future;

pub use arrakis_types::ExchangeError;
use arrakis_types::{
    BalanceMap, Command, CommandOutput, Event, ExchangeId, Interval, KLine, Market, MarketType,
    Network, Order, OrderId, SubmitOrder, Subscription, Symbol, Timestamp,
};
pub use backoff::Backoff;
pub use credentials::Credentials;
pub use http::{HttpClient, HttpResponse};
pub use sink::{EventSink, SinkClosed, StreamError, reconnect_loop};
pub use ws::{Heartbeat, WsConnection, WsOptions};

pub type Result<T, E = ExchangeError> = std::result::Result<T, E>;

/// Time range and size of a kline query. Unset fields use the exchange's
/// defaults (usually: the most recent klines).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KLineQuery {
    pub start: Option<Timestamp>,
    pub end: Option<Timestamp>,
    pub limit: Option<u16>,
}

/// One exchange account in one market type (spot, margin or futures).
pub trait ExchangeApi: Send + Sync + 'static {
    fn exchange(&self) -> ExchangeId;

    fn market_type(&self) -> MarketType;

    /// Production or the exchange's test environment. Market data from the
    /// two never mixes.
    fn network(&self) -> Network {
        Network::Mainnet
    }

    /// Trading rules of every tradable symbol.
    fn query_markets(&self) -> impl Future<Output = Result<Vec<Market>>> + Send;

    /// Klines in ascending time order. The last one may still be forming
    /// (`closed == false`).
    fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> impl Future<Output = Result<Vec<KLine>>> + Send;

    /// Non-zero balances.
    fn query_balances(&self) -> impl Future<Output = Result<BalanceMap>> + Send;

    fn query_open_orders(&self, symbol: &Symbol)
    -> impl Future<Output = Result<Vec<Order>>> + Send;

    fn submit_order(&self, order: &SubmitOrder) -> impl Future<Output = Result<Order>> + Send;

    fn cancel_order(
        &self,
        symbol: &Symbol,
        order_id: &OrderId,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Cancels every open order of `symbol` and returns their ids. No open
    /// orders is not an error.
    fn cancel_all_orders(
        &self,
        symbol: &Symbol,
    ) -> impl Future<Output = Result<Vec<OrderId>>> + Send;

    /// Refuses a market data channel this adapter cannot stream, so the
    /// runtime fails at startup instead of a strategy silently getting no
    /// data. By default every channel but order book depth and 24-hour
    /// tickers is supported.
    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        match subscription {
            Subscription::Depth { symbol } => Err(ExchangeError::Unsupported(format!(
                "{} order book depth ({symbol}) is not implemented yet",
                self.exchange().as_str()
            ))),
            Subscription::Ticker { symbol } => Err(ExchangeError::Unsupported(format!(
                "{} 24h tickers ({symbol}) are not implemented yet",
                self.exchange().as_str()
            ))),
            _ => Ok(()),
        }
    }

    /// Streams public market data into `sink` until the sink is closed,
    /// reconnecting on its own and reporting each connect and disconnect.
    fn run_market_stream(
        &self,
        subscriptions: Vec<Subscription>,
        sink: EventSink,
    ) -> impl Future<Output = ()> + Send;

    /// Streams private account updates (orders, trades, balances) into
    /// `sink` until the sink is closed. Requires credentials.
    fn run_user_stream(&self, sink: EventSink) -> impl Future<Output = ()> + Send;
}

/// Runs one engine command against `exchange` and wraps the outcome in the
/// event the engine waits for.
pub async fn execute<E: ExchangeApi>(exchange: &E, command: Command) -> Event {
    let request_id = command.request_id();
    let result = match command {
        Command::SubmitOrder { order, .. } => exchange
            .submit_order(&order)
            .await
            .map(CommandOutput::OrderSubmitted),
        Command::CancelOrder {
            symbol, order_id, ..
        } => exchange
            .cancel_order(&symbol, &order_id)
            .await
            .map(|()| CommandOutput::OrderCanceled(order_id)),
        Command::CancelAllOrders { symbol, .. } => exchange
            .cancel_all_orders(&symbol)
            .await
            .map(CommandOutput::OrdersCanceled),
        Command::QueryOpenOrders { symbol, .. } => exchange
            .query_open_orders(&symbol)
            .await
            .map(CommandOutput::OpenOrders),
        Command::QueryBalances { .. } => {
            exchange.query_balances().await.map(CommandOutput::Balances)
        }
        Command::QueryKLines {
            symbol,
            interval,
            start,
            end,
            limit,
            ..
        } => {
            let query = KLineQuery {
                start: Some(start),
                end: Some(end),
                limit: Some(limit),
            };
            exchange
                .query_klines(&symbol, interval, query)
                .await
                .map(CommandOutput::KLines)
        }
    };
    Event::CommandResult { request_id, result }
}
