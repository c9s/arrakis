use std::collections::BTreeMap;

use arrakis_types::{Amount, Currency, Decimal, Market, Price, Quantity, Side, Symbol, Trade};

/// A strategy's net position in one symbol, built from its own fills.
///
/// Quantity is signed: positive is long, negative is short. Average cost
/// follows the usual rules: adding to a position blends the cost, reducing
/// it realizes PnL against the average, and flipping sides starts a new
/// average at the fill price.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Position {
    pub symbol: Symbol,
    pub base_currency: Currency,
    pub quote_currency: Currency,
    quantity: Quantity,
    average_cost: Price,
    realized_pnl: Amount,
    fees: BTreeMap<Currency, Decimal>,
    trade_count: u64,
}

impl Position {
    pub fn new(market: &Market) -> Self {
        Self {
            symbol: market.symbol.clone(),
            base_currency: market.base_currency.clone(),
            quote_currency: market.quote_currency.clone(),
            quantity: Quantity::ZERO,
            average_cost: Price::ZERO,
            realized_pnl: Amount::ZERO,
            fees: BTreeMap::new(),
            trade_count: 0,
        }
    }

    pub fn quantity(&self) -> Quantity {
        self.quantity
    }

    pub fn average_cost(&self) -> Price {
        self.average_cost
    }

    /// Realized PnL in quote currency, net of fees paid in quote currency.
    pub fn realized_pnl(&self) -> Amount {
        self.realized_pnl
    }

    /// Unrealized PnL in quote currency at `mark`.
    pub fn unrealized_pnl(&self, mark: Price) -> Amount {
        (mark - self.average_cost) * self.quantity
    }

    /// Total fees paid, per currency.
    pub fn fees(&self) -> &BTreeMap<Currency, Decimal> {
        &self.fees
    }

    pub fn trade_count(&self) -> u64 {
        self.trade_count
    }

    pub fn is_flat(&self) -> bool {
        self.quantity.is_zero()
    }

    pub fn is_long(&self) -> bool {
        self.quantity.is_positive()
    }

    pub fn is_short(&self) -> bool {
        self.quantity.is_negative()
    }

    pub fn apply_trade(&mut self, trade: &Trade) {
        let mut delta = match trade.side {
            Side::Buy => trade.quantity,
            Side::Sell => -trade.quantity,
        };
        // A fee taken in the base currency leaves us with that much less.
        if trade.fee_currency == self.base_currency {
            delta -= Quantity::new(trade.fee);
        }
        if trade.fee_currency == self.quote_currency {
            self.realized_pnl -= Amount::new(trade.fee);
        }
        if !trade.fee.is_zero() {
            *self.fees.entry(trade.fee_currency.clone()).or_default() += trade.fee;
        }
        self.trade_count += 1;

        let price = trade.price;
        let old = self.quantity;
        let new = old + delta;
        let same_direction = old.is_zero() || (old.is_positive() == delta.is_positive());
        if same_direction {
            if !new.is_zero() {
                let cost = self.average_cost * old.abs() + price * delta.abs();
                self.average_cost = cost / new.abs();
            }
        } else {
            let closed = old.abs().min(delta.abs());
            let pnl = (price - self.average_cost) * closed;
            self.realized_pnl += if old.is_positive() { pnl } else { -pnl };
            if new.is_zero() {
                self.average_cost = Price::ZERO;
            } else if new.is_positive() != old.is_positive() {
                // Flipped sides: the remainder was opened at this price.
                self.average_cost = price;
            }
        }
        self.quantity = new;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{ExchangeId, MarketType, OrderId, Timestamp, TradeId};
    use rust_decimal_macros::dec;

    fn market() -> Market {
        Market {
            exchange: ExchangeId::Binance,
            market_type: MarketType::Spot,
            symbol: Symbol::new("BTCUSDT"),
            local_symbol: "BTCUSDT".into(),
            base_currency: Currency::new("BTC"),
            quote_currency: Currency::new("USDT"),
            tick_size: Price::ZERO,
            step_size: Quantity::ZERO,
            min_price: Price::ZERO,
            max_price: Price::ZERO,
            min_quantity: Quantity::ZERO,
            max_quantity: Quantity::ZERO,
            min_notional: Amount::ZERO,
            contract_value: Quantity::new(dec!(1)),
            price_band: None,
        }
    }

    fn trade(side: Side, qty: Decimal, price: Decimal, fee: Decimal, fee_ccy: &str) -> Trade {
        Trade {
            exchange: ExchangeId::Binance,
            market_type: MarketType::Spot,
            trade_id: TradeId::from(1),
            order_id: OrderId::from(1),
            client_order_id: None,
            symbol: Symbol::new("BTCUSDT"),
            side,
            price: Price::new(price),
            quantity: Quantity::new(qty),
            quote_quantity: Price::new(price) * Quantity::new(qty),
            is_maker: false,
            fee,
            fee_currency: Currency::new(fee_ccy),
            traded_at: Timestamp::default(),
        }
    }

    #[test]
    fn average_cost_realized_pnl_and_flip() {
        let mut p = Position::new(&market());
        p.apply_trade(&trade(Side::Buy, dec!(1), dec!(100), dec!(0), "BNB"));
        p.apply_trade(&trade(Side::Buy, dec!(1), dec!(200), dec!(0), "BNB"));
        assert_eq!(p.average_cost(), Price::new(dec!(150)));

        p.apply_trade(&trade(Side::Sell, dec!(1), dec!(300), dec!(0), "BNB"));
        assert_eq!(p.realized_pnl(), Amount::new(dec!(150)));
        assert_eq!(p.quantity(), Quantity::new(dec!(1)));
        assert_eq!(p.average_cost(), Price::new(dec!(150)));

        // Sell 2 at 100: closes 1 (−50 PnL), opens a 1 short at 100.
        p.apply_trade(&trade(Side::Sell, dec!(2), dec!(100), dec!(0), "BNB"));
        assert_eq!(p.realized_pnl(), Amount::new(dec!(100)));
        assert_eq!(p.quantity(), Quantity::new(dec!(-1)));
        assert_eq!(p.average_cost(), Price::new(dec!(100)));
        assert_eq!(
            p.unrealized_pnl(Price::new(dec!(90))),
            Amount::new(dec!(10))
        );

        // Cover the short at 80: +20.
        p.apply_trade(&trade(Side::Buy, dec!(1), dec!(80), dec!(0), "BNB"));
        assert!(p.is_flat());
        assert_eq!(p.realized_pnl(), Amount::new(dec!(120)));
        assert_eq!(p.average_cost(), Price::ZERO);
    }

    #[test]
    fn fees_by_currency() {
        let mut p = Position::new(&market());
        p.apply_trade(&trade(Side::Buy, dec!(1), dec!(100), dec!(0.001), "BTC"));
        assert_eq!(p.quantity(), Quantity::new(dec!(0.999)));
        p.apply_trade(&trade(
            Side::Sell,
            dec!(0.999),
            dec!(100),
            dec!(0.1),
            "USDT",
        ));
        assert!(p.is_flat());
        assert_eq!(p.realized_pnl(), Amount::new(dec!(-0.1)));
        assert_eq!(p.fees()[&Currency::new("BTC")], dec!(0.001));
        assert_eq!(p.fees()[&Currency::new("USDT")], dec!(0.1));
    }
}
