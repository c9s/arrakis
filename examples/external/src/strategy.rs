//! `buy_once`: a market buy on the first order book, then nothing.

use arrakis_engine::{BoxError, Context, HookResult, OrderBook, Strategy};
use arrakis_strategy::StrategyFactory;
use arrakis_types::{Quantity, Side, SubmitOrder, Subscription, Symbol, Trade};
use serde::Deserialize;
use tracing::info;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    symbol: Symbol,
    quantity: Quantity,
}

struct BuyOnce {
    id: String,
    config: Config,
    bought: bool,
}

impl StrategyFactory for BuyOnce {
    const NAME: &'static str = "buy_once";
    const DESCRIPTION: &'static str = "Buys once at market, on the first order book";
    type Config = Config;

    fn from_config(id: String, config: Config) -> Result<Self, BoxError> {
        Ok(Self {
            id,
            config,
            bought: false,
        })
    }
}

impl Strategy for BuyOnce {
    fn id(&self) -> &str {
        &self.id
    }

    fn subscriptions(&self) -> Vec<Subscription> {
        vec![Subscription::Depth {
            symbol: self.config.symbol.clone(),
        }]
    }

    fn on_order_book(&mut self, ctx: &mut Context<'_>, _: &OrderBook) -> HookResult {
        if !self.bought {
            self.bought = true;
            ctx.submit_order(SubmitOrder::market(
                self.config.symbol.clone(),
                Side::Buy,
                self.config.quantity,
            ))?;
        }
        Ok(())
    }

    fn on_trade(&mut self, ctx: &mut Context<'_>, trade: &Trade) -> HookResult {
        let position = ctx.position(&trade.symbol).map(|p| p.quantity());
        info!(price = %trade.price, position = %position.unwrap_or_default(), "bought");
        Ok(())
    }
}

arrakis_strategy::register_strategy!(BuyOnce);
