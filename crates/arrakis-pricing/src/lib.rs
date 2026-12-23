//! Pricing core: index, median and mark prices, depth quotes, liquidity and
//! fee-adjusted quotes, computed from order books the market data service
//! publishes.
//!
//! Synchronous and free of I/O (the same model as the trading engine), so
//! the same code runs in its own process behind a market data client, inside
//! the market data service, or in a strategy's process. Time comes in with
//! each call; replaying recorded market data gives the same prices.

pub mod config;
pub mod depth;
mod engine;
pub mod fx;
pub mod output;

pub use config::{ConfigError, Plan, PricingConfig};
pub use engine::PricingEngine;
pub use output::PriceUpdate;
