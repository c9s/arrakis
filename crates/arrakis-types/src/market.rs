use serde::{Deserialize, Serialize};

use crate::{Amount, Currency, ExchangeId, Price, Quantity, Symbol};

/// Which product an account trades. One session is bound to one market type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MarketType {
    Spot,
    /// Cross margin, or isolated margin on a single symbol.
    Margin {
        #[serde(default)]
        isolated: bool,
    },
    /// USDT-margined perpetual and delivery futures.
    UsdtFutures,
}

impl MarketType {
    pub const fn is_spot(self) -> bool {
        matches!(self, Self::Spot)
    }

    pub const fn is_margin(self) -> bool {
        matches!(self, Self::Margin { .. })
    }

    pub const fn is_futures(self) -> bool {
        matches!(self, Self::UsdtFutures)
    }
}

/// Trading rules of one symbol on one exchange, as loaded from the exchange.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Market {
    pub exchange: ExchangeId,
    pub market_type: MarketType,
    /// Normalized symbol, e.g. `BTCUSDT`.
    pub symbol: Symbol,
    /// The symbol as the exchange API spells it.
    pub local_symbol: String,
    pub base_currency: Currency,
    pub quote_currency: Currency,

    /// Price increment. Zero means unrestricted.
    pub tick_size: Price,
    /// Quantity increment. Zero means unrestricted.
    pub step_size: Quantity,
    pub min_price: Price,
    /// Zero means no upper bound.
    pub max_price: Price,
    pub min_quantity: Quantity,
    /// Zero means no upper bound.
    pub max_quantity: Quantity,
    /// Minimum `price * quantity`. Zero means no minimum.
    pub min_notional: Amount,
    /// Contract size for futures; one for spot and margin.
    pub contract_value: Quantity,
}

/// Why an order does not fit a market's trading rules.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MarketRuleViolation {
    #[error("quantity {quantity} is below the minimum {min}")]
    QuantityTooSmall { quantity: Quantity, min: Quantity },
    #[error("quantity {quantity} is above the maximum {max}")]
    QuantityTooLarge { quantity: Quantity, max: Quantity },
    #[error("price {price} is below the minimum {min}")]
    PriceTooLow { price: Price, min: Price },
    #[error("price {price} is above the maximum {max}")]
    PriceTooHigh { price: Price, max: Price },
    #[error("notional {notional} is below the minimum {min}")]
    NotionalTooSmall { notional: Amount, min: Amount },
}

impl Market {
    /// Rounds a price to the nearest tick.
    pub fn round_price(&self, price: Price) -> Price {
        price.round_to_step(self.tick_size)
    }

    /// Rounds a quantity down to the step size, so an order never asks for
    /// more than the caller intended (or holds).
    pub fn trunc_quantity(&self, quantity: Quantity) -> Quantity {
        quantity.trunc_to_step(self.step_size)
    }

    /// Checks an already-rounded price and quantity against the rules.
    pub fn check(&self, price: Price, quantity: Quantity) -> Result<(), MarketRuleViolation> {
        if quantity < self.min_quantity {
            return Err(MarketRuleViolation::QuantityTooSmall {
                quantity,
                min: self.min_quantity,
            });
        }
        if !self.max_quantity.is_zero() && quantity > self.max_quantity {
            return Err(MarketRuleViolation::QuantityTooLarge {
                quantity,
                max: self.max_quantity,
            });
        }
        if price < self.min_price {
            return Err(MarketRuleViolation::PriceTooLow {
                price,
                min: self.min_price,
            });
        }
        if !self.max_price.is_zero() && price > self.max_price {
            return Err(MarketRuleViolation::PriceTooHigh {
                price,
                max: self.max_price,
            });
        }
        let notional = price * quantity;
        if notional < self.min_notional {
            return Err(MarketRuleViolation::NotionalTooSmall {
                notional,
                min: self.min_notional,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    pub(crate) fn btcusdt() -> Market {
        Market {
            exchange: ExchangeId::Binance,
            market_type: MarketType::Spot,
            symbol: Symbol::new("BTCUSDT"),
            local_symbol: "BTCUSDT".into(),
            base_currency: Currency::new("BTC"),
            quote_currency: Currency::new("USDT"),
            tick_size: Price::new(dec!(0.01)),
            step_size: Quantity::new(dec!(0.00001)),
            min_price: Price::new(dec!(0.01)),
            max_price: Price::new(dec!(1000000)),
            min_quantity: Quantity::new(dec!(0.00001)),
            max_quantity: Quantity::new(dec!(9000)),
            min_notional: Amount::new(dec!(5)),
            contract_value: Quantity::new(dec!(1)),
        }
    }

    #[test]
    fn rounding_and_rules() {
        let m = btcusdt();
        assert_eq!(
            m.round_price(Price::new(dec!(30000.126))),
            Price::new(dec!(30000.13))
        );
        assert_eq!(
            m.trunc_quantity(Quantity::new(dec!(0.123456))),
            Quantity::new(dec!(0.12345))
        );
        assert!(
            m.check(Price::new(dec!(30000)), Quantity::new(dec!(0.001)))
                .is_ok()
        );
        assert!(matches!(
            m.check(Price::new(dec!(30000)), Quantity::new(dec!(0.0001))),
            Err(MarketRuleViolation::NotionalTooSmall { .. })
        ));
    }

    #[test]
    fn market_type_serde() {
        let t: MarketType = serde_json::from_str(r#"{"type":"margin","isolated":true}"#).unwrap();
        assert_eq!(t, MarketType::Margin { isolated: true });
        let t: MarketType = serde_json::from_str(r#"{"type":"usdt_futures"}"#).unwrap();
        assert!(t.is_futures());
    }
}
