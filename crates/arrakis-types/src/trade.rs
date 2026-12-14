use std::fmt;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    Amount, ClientOrderId, Currency, ExchangeId, MarketType, OrderId, Price, Quantity, Side,
    Symbol, Timestamp,
};

/// Exchange-assigned trade id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TradeId(pub u64);

impl fmt::Display for TradeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// A fill of one of our own orders.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Trade {
    pub exchange: ExchangeId,
    pub market_type: MarketType,
    pub trade_id: TradeId,
    pub order_id: OrderId,
    /// The client id of the order, when the exchange reports it with the
    /// fill. Lets the engine route a fill to its strategy even before it
    /// has learned the exchange order id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<ClientOrderId>,
    pub symbol: Symbol,
    pub side: Side,
    pub price: Price,
    pub quantity: Quantity,
    pub quote_quantity: Amount,
    pub is_maker: bool,
    /// Fee charged, in `fee_currency` (which need not be the quote currency).
    pub fee: Decimal,
    pub fee_currency: Currency,
    pub traded_at: Timestamp,
}

/// A trade from the public market feed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicTrade {
    pub symbol: Symbol,
    pub trade_id: TradeId,
    pub price: Price,
    pub quantity: Quantity,
    /// Side of the taker.
    pub taker_side: Side,
    pub traded_at: Timestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceLevel {
    pub price: Price,
    pub quantity: Quantity,
}

/// Best bid and ask.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookTicker {
    pub symbol: Symbol,
    pub bid: PriceLevel,
    pub ask: PriceLevel,
    pub updated_at: Timestamp,
}

impl BookTicker {
    pub fn mid_price(&self) -> Price {
        (self.bid.price + self.ask.price) / Decimal::TWO
    }

    pub fn spread(&self) -> Price {
        self.ask.price - self.bid.price
    }
}
