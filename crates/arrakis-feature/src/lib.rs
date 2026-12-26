//! Feature engine: a graph of incremental features over market data
//! (order books, trades, klines, one symbol across venues) and over each
//! other.
//!
//! Synchronous and free of I/O, like the trading and pricing engines: the
//! same code runs in its own process behind a market data client, inside
//! another service, or in a strategy's process. Time comes in with each
//! call, so replaying recorded market data computes the same values.
//!
//! - A [`FeatureConfig`] (TOML) names features: a kind, its settings, and
//!   the venues and symbols (or the feature, `of`) it reads. Its
//!   [`plan`](FeatureConfig::plan) checks it and expands it into nodes, one
//!   per feature and key (`feature:<name>:<key>`), each after what it reads.
//! - A [`FeatureEngine`] runs a plan: `apply_*` market data, then
//!   [`take_updates`](FeatureEngine::take_updates) computes what is due and
//!   returns what changed. [`reconfigure`](FeatureEngine::reconfigure)
//!   switches to a new plan without stopping, keeping the state of nodes
//!   that did not change.
//! - Values have a fixed [`Schema`]: a number or a record of named numbers,
//!   with a [`Status`] (warming, ready, stale).
//! - Kinds implement [`FeatureKind`] and register at compile time with
//!   [`register_feature!`]; the built-in ones are in [`kinds`].

pub mod config;
mod engine;
pub mod kinds;
pub mod node;
pub mod value;

pub use config::{ConfigError, FeatureConfig, FeatureSpec, Plan};
pub use engine::{FeatureEngine, Reconfigured};
pub use node::{
    BoxError, Channel, Ctx, FeatureKind, Input, Instance, Node, Registration, Shape, find,
    kinds as registered,
};
pub use value::{FeatureUpdate, Output, Schema, Status, Value};

#[doc(hidden)]
pub mod __private {
    pub use inventory;
}
