use serde::{Deserialize, Serialize};

use rust_decimal::Decimal;

use crate::{Amount, Currency, ExchangeId, Price, Quantity, Side, Symbol};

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

    pub const fn is_isolated_margin(self) -> bool {
        matches!(self, Self::Margin { isolated: true })
    }

    pub const fn is_futures(self) -> bool {
        matches!(self, Self::UsdtFutures)
    }
}

/// How far from a reference price (usually a recent average) a limit
/// order's price may be, as multipliers of the reference, per side.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceBand {
    pub bid_up: Decimal,
    pub bid_down: Decimal,
    pub ask_up: Decimal,
    pub ask_down: Decimal,
}

impl PriceBand {
    /// Allowed `(min, max)` price for `side` around `reference`.
    pub fn limits(&self, side: Side, reference: Price) -> (Price, Price) {
        let (down, up) = match side {
            Side::Buy => (self.bid_down, self.bid_up),
            Side::Sell => (self.ask_down, self.ask_up),
        };
        (reference * down, reference * up)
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
    /// Limit price band around the recent average price, if the exchange
    /// enforces one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price_band: Option<PriceBand>,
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
    #[error("price {price} is outside the allowed band {min}..{max} around the market price")]
    PriceOutOfBand {
        price: Price,
        min: Price,
        max: Price,
    },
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

    /// Checks a limit price against the price band around `reference`.
    /// Exchanges measure from their own average, so this is a close guard,
    /// not a guarantee.
    pub fn check_price_band(
        &self,
        side: Side,
        price: Price,
        reference: Price,
    ) -> Result<(), MarketRuleViolation> {
        let Some(band) = self.price_band else {
            return Ok(());
        };
        let (min, max) = band.limits(side, reference);
        if price < min || price > max {
            return Err(MarketRuleViolation::PriceOutOfBand { price, min, max });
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
            price_band: Some(PriceBand {
                bid_up: dec!(1.2),
                bid_down: dec!(0.5),
                ask_up: dec!(2),
                ask_down: dec!(0.8),
            }),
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
    fn price_band_per_side() {
        let m = btcusdt();
        let reference = Price::new(dec!(100));
        assert!(
            m.check_price_band(Side::Buy, Price::new(dec!(50)), reference)
                .is_ok()
        );
        assert!(matches!(
            m.check_price_band(Side::Buy, Price::new(dec!(49.99)), reference),
            Err(MarketRuleViolation::PriceOutOfBand { .. })
        ));
        assert!(
            m.check_price_band(Side::Sell, Price::new(dec!(200)), reference)
                .is_ok()
        );
        assert!(
            m.check_price_band(Side::Sell, Price::new(dec!(79)), reference)
                .is_err()
        );
    }

    #[test]
    fn market_type_serde() {
        let t: MarketType = serde_json::from_str(r#"{"type":"margin","isolated":true}"#).unwrap();
        assert_eq!(t, MarketType::Margin { isolated: true });
        let t: MarketType = serde_json::from_str(r#"{"type":"usdt_futures"}"#).unwrap();
        assert!(t.is_futures());
    }
}
