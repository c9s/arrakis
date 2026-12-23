use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    Amount, ClientOrderId, Currency, ExchangeId, MarketType, OrderId, Price, Quantity, Side,
    Symbol, Timestamp, TradeId,
};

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

/// Rolling 24-hour statistics of a symbol, as the exchange computes them
/// (the window ends at `updated_at`, not at a day boundary).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ticker {
    pub symbol: Symbol,
    /// The first price in the window.
    pub open: Price,
    pub high: Price,
    pub low: Price,
    /// The last traded price.
    pub last: Price,
    /// Base asset traded in the window.
    pub volume: Quantity,
    /// Quote asset traded in the window; 0 where the exchange does not say (MAX).
    pub quote_volume: Amount,
    /// Trades in the window; 0 where the exchange does not say.
    pub trade_count: u64,
    pub window_start: Timestamp,
    pub updated_at: Timestamp,
}

impl Ticker {
    /// `last - open`.
    pub fn change(&self) -> Price {
        self.last - self.open
    }

    /// The change as a fraction of `open` (0.01 is 1%); `None` when the
    /// window opened at zero.
    pub fn change_ratio(&self) -> Option<Decimal> {
        let open = self.open.get();
        (!open.is_zero()).then(|| (self.last.get() - open) / open)
    }
}
