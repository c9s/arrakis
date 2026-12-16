//! The arrakis engine.
//!
//! - [`Engine`] is the synchronous, single-threaded core: it owns all
//!   session state and strategies and handles one [`Event`] at a time,
//!   emitting [`Command`]s instead of doing I/O. Deterministic, so a
//!   backtest can drive it directly.
//! - [`Strategy`] is what trading logic implements; it acts through a
//!   [`Context`].
//! - [`Runtime`] wires an engine to real exchanges with tokio: bootstrap,
//!   warmup, streams, command execution, shutdown.
//!
//! [`Event`]: arrakis_types::Event
//! [`Command`]: arrakis_types::Command

mod clock;
mod context;
mod dispatch;
mod engine;
mod order_store;
mod position;
mod runtime;
mod session;
mod strategy;

pub use arrakis_marketdata::{KLineSeries, MarketData, OrderBook, Topic};
pub use clock::{Clock, LiveClock, ManualClock};
pub use context::{Context, OrderError};
pub use engine::{Engine, EngineError, KLineRequest, StrategyId};
pub use order_store::{CancelState, OrderStore, TrackedOrder};
pub use position::Position;
pub use runtime::{Runtime, RuntimeError};
pub use session::SessionState;
pub use strategy::{BoxError, HookResult, Strategy};
