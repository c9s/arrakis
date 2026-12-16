use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{
    BalanceMap, Interval, KLine, Order, OrderId, SessionId, SubmitOrder, Symbol, Timestamp,
};

/// Correlates a [`Command`] with its [`Event::CommandResult`](crate::Event::CommandResult).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RequestId(pub u64);

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{}", self.0)
    }
}

/// A request from the engine to an exchange. The engine never awaits it:
/// the I/O layer executes it and reports back with an event, so the engine
/// loop keeps processing market data meanwhile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    SubmitOrder {
        request_id: RequestId,
        session: SessionId,
        order: SubmitOrder,
    },
    CancelOrder {
        request_id: RequestId,
        session: SessionId,
        symbol: Symbol,
        order_id: OrderId,
    },
    CancelAllOrders {
        request_id: RequestId,
        session: SessionId,
        symbol: Symbol,
    },
    QueryOpenOrders {
        request_id: RequestId,
        session: SessionId,
        symbol: Symbol,
    },
    QueryBalances {
        request_id: RequestId,
        session: SessionId,
    },
    /// Klines whose start time is in `start..=end`, oldest first, at most
    /// `limit`. Used to fill gaps in a live kline series.
    QueryKLines {
        request_id: RequestId,
        session: SessionId,
        symbol: Symbol,
        interval: Interval,
        start: Timestamp,
        end: Timestamp,
        limit: u16,
    },
}

impl Command {
    pub const fn request_id(&self) -> RequestId {
        match *self {
            Self::SubmitOrder { request_id, .. }
            | Self::CancelOrder { request_id, .. }
            | Self::CancelAllOrders { request_id, .. }
            | Self::QueryOpenOrders { request_id, .. }
            | Self::QueryBalances { request_id, .. }
            | Self::QueryKLines { request_id, .. } => request_id,
        }
    }

    pub const fn session(&self) -> &SessionId {
        match self {
            Self::SubmitOrder { session, .. }
            | Self::CancelOrder { session, .. }
            | Self::CancelAllOrders { session, .. }
            | Self::QueryOpenOrders { session, .. }
            | Self::QueryBalances { session, .. }
            | Self::QueryKLines { session, .. } => session,
        }
    }
}

/// A successful command result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CommandOutput {
    OrderSubmitted(Order),
    OrderCanceled(OrderId),
    OrdersCanceled(Vec<OrderId>),
    OpenOrders(Vec<Order>),
    Balances(BalanceMap),
    KLines(Vec<KLine>),
}

/// A failed exchange request. Cloneable so it can travel inside events.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
pub enum ExchangeError {
    /// The exchange understood the request and refused it.
    #[error("rejected by exchange (code {code:?}): {message}")]
    Rejected { code: Option<i64>, message: String },
    #[error("rate limited{}", retry_after.map(|d| format!(", retry after {d:?}")).unwrap_or_default())]
    RateLimited { retry_after: Option<Duration> },
    #[error("authentication failed: {0}")]
    Auth(String),
    /// The request may or may not have reached the exchange.
    #[error("network error: {0}")]
    Network(String),
    #[error("unsupported: {0}")]
    Unsupported(String),
    #[error("{0}")]
    Other(String),
}

impl ExchangeError {
    /// Whether retrying the same request may succeed.
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::RateLimited { .. } | Self::Network(_))
    }
}
