use std::fmt;

use serde::{Deserialize, Serialize};
use smol_str::SmolStr;

use crate::{ClientOrderId, ExchangeId, MarketType, Price, Quantity, Symbol, Timestamp};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub const fn opposite(self) -> Self {
        match self {
            Self::Buy => Self::Sell,
            Self::Sell => Self::Buy,
        }
    }

    /// `+1` for buy, `-1` for sell: handy for signed position math.
    pub const fn sign(self) -> i8 {
        match self {
            Self::Buy => 1,
            Self::Sell => -1,
        }
    }
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum TimeInForce {
    /// Good till canceled.
    #[default]
    Gtc,
    /// Immediate or cancel.
    Ioc,
    /// Fill or kill.
    Fok,
}

/// What kind of order, together with the prices that kind needs. Unlike a
/// flat struct with optional price fields, a limit order here cannot lack a
/// price and a market order cannot carry one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum OrderKind {
    Market,
    Limit {
        price: Price,
        #[serde(default)]
        time_in_force: TimeInForce,
        /// Reject instead of taking liquidity (LIMIT_MAKER / post-only).
        #[serde(default)]
        post_only: bool,
    },
    StopMarket {
        stop_price: Price,
    },
    StopLimit {
        stop_price: Price,
        price: Price,
        #[serde(default)]
        time_in_force: TimeInForce,
    },
    TakeProfitMarket {
        stop_price: Price,
    },
    TakeProfitLimit {
        stop_price: Price,
        price: Price,
        #[serde(default)]
        time_in_force: TimeInForce,
    },
}

impl OrderKind {
    /// The limit price, if this kind has one.
    pub const fn price(&self) -> Option<Price> {
        match *self {
            Self::Limit { price, .. }
            | Self::StopLimit { price, .. }
            | Self::TakeProfitLimit { price, .. } => Some(price),
            Self::Market | Self::StopMarket { .. } | Self::TakeProfitMarket { .. } => None,
        }
    }

    /// The trigger price, if this kind has one.
    pub const fn stop_price(&self) -> Option<Price> {
        match *self {
            Self::StopMarket { stop_price }
            | Self::StopLimit { stop_price, .. }
            | Self::TakeProfitMarket { stop_price }
            | Self::TakeProfitLimit { stop_price, .. } => Some(stop_price),
            Self::Market | Self::Limit { .. } => None,
        }
    }

    pub const fn is_conditional(&self) -> bool {
        self.stop_price().is_some()
    }
}

/// Borrowing behaviour of a margin order. Ignored outside margin sessions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarginSideEffect {
    #[default]
    None,
    /// Borrow what the order needs.
    Borrow,
    /// Repay debt with what the order returns.
    Repay,
    /// Borrow on open, repay on close.
    BorrowRepay,
}

/// An order request, before the exchange has accepted it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitOrder {
    pub symbol: Symbol,
    pub side: Side,
    pub kind: OrderKind,
    pub quantity: Quantity,
    /// Assigned by the order executor when left empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<ClientOrderId>,
    /// Futures only: never increase the position.
    #[serde(default)]
    pub reduce_only: bool,
    #[serde(default)]
    pub margin_side_effect: MarginSideEffect,
    /// Free-form label for logs and reports.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<SmolStr>,
}

impl SubmitOrder {
    pub fn new(symbol: Symbol, side: Side, kind: OrderKind, quantity: Quantity) -> Self {
        Self {
            symbol,
            side,
            kind,
            quantity,
            client_order_id: None,
            reduce_only: false,
            margin_side_effect: MarginSideEffect::None,
            tag: None,
        }
    }

    pub fn market(symbol: Symbol, side: Side, quantity: Quantity) -> Self {
        Self::new(symbol, side, OrderKind::Market, quantity)
    }

    pub fn limit(symbol: Symbol, side: Side, price: Price, quantity: Quantity) -> Self {
        let kind = OrderKind::Limit {
            price,
            time_in_force: TimeInForce::Gtc,
            post_only: false,
        };
        Self::new(symbol, side, kind, quantity)
    }

    pub fn with_client_order_id(mut self, id: ClientOrderId) -> Self {
        self.client_order_id = Some(id);
        self
    }

    pub fn with_reduce_only(mut self, reduce_only: bool) -> Self {
        self.reduce_only = reduce_only;
        self
    }

    pub fn with_margin_side_effect(mut self, effect: MarginSideEffect) -> Self {
        self.margin_side_effect = effect;
        self
    }

    pub fn with_tag(mut self, tag: impl AsRef<str>) -> Self {
        self.tag = Some(SmolStr::new(tag));
        self
    }
}

/// Exchange-assigned order id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct OrderId(pub u64);

impl fmt::Display for OrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    /// Accepted and resting on the book, or waiting for its trigger.
    New,
    PartiallyFilled,
    Filled,
    Canceled,
    Rejected,
    Expired,
}

impl OrderStatus {
    /// The order can still trade.
    pub const fn is_active(self) -> bool {
        matches!(self, Self::New | Self::PartiallyFilled)
    }

    /// The order will never change again.
    pub const fn is_final(self) -> bool {
        !self.is_active()
    }
}

/// An order as the exchange reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Order {
    pub exchange: ExchangeId,
    pub market_type: MarketType,
    pub order_id: OrderId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<ClientOrderId>,
    pub symbol: Symbol,
    pub side: Side,
    pub kind: OrderKind,
    pub quantity: Quantity,
    pub executed_quantity: Quantity,
    pub status: OrderStatus,
    #[serde(default)]
    pub reduce_only: bool,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

impl Order {
    pub fn remaining_quantity(&self) -> Quantity {
        self.quantity - self.executed_quantity
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn kind_prices() {
        let k = OrderKind::StopLimit {
            stop_price: Price::new(dec!(100)),
            price: Price::new(dec!(99)),
            time_in_force: TimeInForce::Gtc,
        };
        assert_eq!(k.price(), Some(Price::new(dec!(99))));
        assert_eq!(k.stop_price(), Some(Price::new(dec!(100))));
        assert!(k.is_conditional());
        assert_eq!(OrderKind::Market.price(), None);
    }

    #[test]
    fn submit_order_serde() {
        let o = SubmitOrder::limit(
            Symbol::new("BTCUSDT"),
            Side::Buy,
            Price::new(dec!(30000)),
            Quantity::new(dec!(0.01)),
        )
        .with_tag("entry");
        let json = serde_json::to_string(&o).unwrap();
        assert_eq!(serde_json::from_str::<SubmitOrder>(&json).unwrap(), o);
        assert!(
            json.contains(r#""kind":{"type":"limit","price":"30000""#),
            "{json}"
        );
    }

    #[test]
    fn status_lifecycle() {
        assert!(OrderStatus::PartiallyFilled.is_active());
        assert!(OrderStatus::Filled.is_final());
    }
}
