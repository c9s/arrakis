//! Core domain types shared by every arrakis crate.
//!
//! This crate has no I/O and no async: it only describes the trading domain
//! (markets, orders, trades, balances, klines) and the messages that flow
//! between the I/O layer and the single-threaded engine ([`Event`] and
//! [`Command`]).

mod balance;
mod book;
mod command;
mod event;
mod id;
mod interval;
mod kline;
mod market;
mod num;
mod order;
mod subscription;
mod time;
mod trade;
mod venue;

pub use balance::{Balance, BalanceMap};
pub use book::{BookLevels, BookUpdate};
pub use command::{Command, CommandOutput, ExchangeError, RequestId};
pub use event::{AccountEvent, ConnectionState, Event, MarketEvent, StreamKind};
pub use id::{
    ClientOrderId, Currency, ExchangeId, ExchangeName, OrderId, ParseExchangeIdError, SessionId,
    Symbol, TradeId,
};
pub use interval::{Interval, ParseIntervalError};
pub use kline::KLine;
pub use market::{Market, MarketRuleViolation, MarketType, PriceBand};
pub use num::{Amount, Price, Quantity};
pub use order::{MarginSideEffect, Order, OrderKind, OrderStatus, Side, SubmitOrder, TimeInForce};
pub use rust_decimal::Decimal;
pub use subscription::Subscription;
pub use time::Timestamp;
pub use trade::{BookTicker, PriceLevel, PublicTrade, Ticker, Trade};
pub use venue::{Network, Product, Venue};
