use serde::{Deserialize, Serialize};

use crate::{
    Balance, BookTicker, BookUpdate, CommandOutput, ExchangeError, KLine, Order, PublicTrade,
    RequestId, SessionId, Ticker, Timestamp, Trade,
};

/// Everything the engine reacts to. The I/O layer (websocket streams, REST
/// responses, timers) turns what it receives into `Event`s and sends them
/// down one channel; the engine handles them one at a time, in order. A
/// backtest produces the same events from historical data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Event {
    Market {
        session: SessionId,
        event: MarketEvent,
    },
    Account {
        session: SessionId,
        event: AccountEvent,
    },
    Connection {
        session: SessionId,
        stream: StreamKind,
        state: ConnectionState,
    },
    /// The answer to a [`Command`](crate::Command) the engine sent earlier.
    CommandResult {
        request_id: RequestId,
        result: Result<CommandOutput, ExchangeError>,
    },
    /// A timer the engine scheduled has fired.
    Timer { id: u64, at: Timestamp },
}

/// Public market data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MarketEvent {
    KLine(KLine),
    BookTicker(BookTicker),
    Trade(PublicTrade),
    /// Order book depth; see [`Subscription::Depth`](crate::Subscription::Depth).
    Book(BookUpdate),
    /// Rolling 24-hour statistics; see [`Subscription::Ticker`](crate::Subscription::Ticker).
    Ticker(Ticker),
}

/// Private updates about our own account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccountEvent {
    Order(Order),
    Trade(Trade),
    /// Changed balances only; currencies not listed are unchanged.
    Balances(Vec<Balance>),
}

/// Which of a session's streams a connection event is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StreamKind {
    /// Public market data.
    Market,
    /// Private account updates.
    User,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ConnectionState {
    Connected,
    /// The stream dropped. Updates may have been missed until the next
    /// `Connected`, so state must be resynced from REST.
    Disconnected,
}
