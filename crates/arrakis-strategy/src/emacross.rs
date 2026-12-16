//! EMA crossover: buy when a fast EMA of closes crosses above a slow one,
//! sell what was bought when it crosses back below. Long only.
//!
//! ```toml
//! [[strategies]]
//! id = "btc-emacross"
//! strategy = "emacross"
//! session = "binance"
//! symbol = "BTCUSDC"
//! interval = "15m"
//! fast = 9                  # default 9
//! slow = 21                 # default 21
//! size = { quote = "20" }   # or { base = "0.0003" }
//! ```
//!
//! The strategy only sells what its own fills bought (net of fees paid in
//! the base currency), never other holdings of the account. Its position
//! is not persisted yet: after a restart it starts flat and leaves
//! whatever an earlier run bought untouched.

use arrakis_engine::{BoxError, Context, HookResult, Strategy};
use arrakis_indicator::{Cross, CrossDetector, Ema, Indicator, to_f64};
use arrakis_types::{
    Amount, ClientOrderId, ExchangeError, Interval, KLine, Order, Price, Quantity, Side,
    SubmitOrder, Subscription, Symbol,
};
use serde::Deserialize;
use tracing::{info, warn};

use crate::StrategyFactory;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmaCrossConfig {
    pub symbol: Symbol,
    pub interval: Interval,
    #[serde(default = "default_fast")]
    pub fast: usize,
    #[serde(default = "default_slow")]
    pub slow: usize,
    pub size: OrderSize,
}

fn default_fast() -> usize {
    9
}

fn default_slow() -> usize {
    21
}

/// How much to buy on each entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum OrderSize {
    /// Spend this much quote currency (e.g. USDC), at the last close.
    Quote(Amount),
    /// Buy this much base currency (e.g. BTC).
    Base(Quantity),
}

pub struct EmaCross {
    id: String,
    config: EmaCrossConfig,
    fast: Ema,
    slow: Ema,
    cross: CrossDetector,
    /// Our order on the exchange, if one is in flight. No new signal is
    /// acted on until it is final.
    in_flight: Option<ClientOrderId>,
}

impl StrategyFactory for EmaCross {
    const NAME: &'static str = "emacross";
    const DESCRIPTION: &'static str =
        "Long-only EMA crossover: buy on fast-over-slow, sell the position on fast-under-slow";
    type Config = EmaCrossConfig;

    fn from_config(id: String, config: EmaCrossConfig) -> Result<Self, BoxError> {
        if config.fast == 0 || config.fast >= config.slow {
            return Err(format!(
                "need 0 < fast < slow, got fast = {}, slow = {}",
                config.fast, config.slow
            )
            .into());
        }
        let size_ok = match config.size {
            OrderSize::Quote(a) => a.is_positive(),
            OrderSize::Base(q) => q.is_positive(),
        };
        if !size_ok {
            return Err("size must be positive".into());
        }
        Ok(Self {
            id,
            fast: Ema::new(config.fast),
            slow: Ema::new(config.slow),
            cross: CrossDetector::new(),
            in_flight: None,
            config,
        })
    }
}

crate::register_strategy!(EmaCross);

impl EmaCross {
    /// What this strategy holds and may sell: its position (already net
    /// of fees paid in the base currency), capped by the available balance.
    fn sellable(&self, ctx: &Context<'_>) -> Quantity {
        let Some(position) = ctx.position(&self.config.symbol) else {
            return Quantity::ZERO;
        };
        let mut quantity = position.quantity();
        if let Some(balance) = ctx.balance(&position.base_currency) {
            quantity = quantity.min(Quantity::new(balance.available));
        }
        quantity.max(Quantity::ZERO)
    }

    /// Whether `quantity` at `price` is large enough to trade.
    fn tradable(ctx: &Context<'_>, symbol: &Symbol, quantity: Quantity, price: Price) -> bool {
        ctx.market(symbol).is_some_and(|m| {
            let q = m.trunc_quantity(quantity);
            !q.is_zero() && q >= m.min_quantity && price * q >= m.min_notional
        })
    }

    fn enter(&mut self, ctx: &mut Context<'_>, price: Price) {
        let symbol = self.config.symbol.clone();
        let held = self.sellable(ctx);
        if Self::tradable(ctx, &symbol, held, price) {
            info!(strategy = %self.id, %held, "cross over, already long");
            return;
        }
        let quantity = match self.config.size {
            OrderSize::Base(q) => q,
            OrderSize::Quote(a) => Quantity::new(a.get() / price.get()),
        };
        let order = SubmitOrder::market(symbol, Side::Buy, quantity).with_tag("emacross-enter");
        self.submit(ctx, order, price);
    }

    fn exit(&mut self, ctx: &mut Context<'_>, price: Price) {
        let symbol = self.config.symbol.clone();
        let quantity = self.sellable(ctx);
        if !Self::tradable(ctx, &symbol, quantity, price) {
            info!(strategy = %self.id, %quantity, "cross under, nothing to sell");
            return;
        }
        let order = SubmitOrder::market(symbol, Side::Sell, quantity).with_tag("emacross-exit");
        self.submit(ctx, order, price);
    }

    fn submit(&mut self, ctx: &mut Context<'_>, order: SubmitOrder, price: Price) {
        let (side, quantity) = (order.side, order.quantity);
        match ctx.submit_order(order) {
            Ok(id) => {
                info!(strategy = %self.id, %side, %quantity, last = %price, client_order_id = %id, "market order sent");
                self.in_flight = Some(id);
            }
            Err(error) => warn!(strategy = %self.id, %side, %quantity, %error, "order refused"),
        }
    }
}

impl Strategy for EmaCross {
    fn id(&self) -> &str {
        &self.id
    }

    fn subscriptions(&self) -> Vec<Subscription> {
        vec![Subscription::KLine {
            symbol: self.config.symbol.clone(),
            interval: self.config.interval,
        }]
    }

    /// Enough history for the slow EMA to settle: its SMA seed fades to
    /// under 1% weight after about 2.3 × window more bars.
    fn kline_warmup(&self) -> usize {
        self.config.slow * 4
    }

    fn on_start(&mut self, ctx: &mut Context<'_>) -> HookResult {
        if ctx.market(&self.config.symbol).is_none() {
            return Err(format!("{} is not traded on this session", self.config.symbol).into());
        }
        info!(
            strategy = %self.id,
            symbol = %self.config.symbol,
            interval = %self.config.interval,
            fast = ?self.fast.value(),
            slow = ?self.slow.value(),
            "emacross started",
        );
        Ok(())
    }

    fn on_kline_closed(&mut self, ctx: &mut Context<'_>, kline: &KLine) -> HookResult {
        if kline.symbol != self.config.symbol || kline.interval != self.config.interval {
            return Ok(());
        }
        let close = to_f64(kline.close);
        let (Some(fast), Some(slow)) = (self.fast.update(close), self.slow.update(close)) else {
            return Ok(());
        };
        let Some(cross) = self.cross.update(fast, slow) else {
            return Ok(());
        };
        if !ctx.is_live() {
            // Warmup only builds the indicators.
            return Ok(());
        }
        if let Some(id) = &self.in_flight {
            warn!(strategy = %self.id, ?cross, client_order_id = %id, "signal ignored: order still in flight");
            return Ok(());
        }
        info!(strategy = %self.id, ?cross, fast, slow, close = %kline.close, "ema cross");
        match cross {
            Cross::Over => self.enter(ctx, kline.close),
            Cross::Under => self.exit(ctx, kline.close),
        }
        Ok(())
    }

    fn on_order_update(&mut self, _ctx: &mut Context<'_>, order: &Order) -> HookResult {
        if order.status.is_final() && order.client_order_id == self.in_flight {
            info!(
                strategy = %self.id,
                side = %order.side,
                status = ?order.status,
                executed = %order.executed_quantity,
                "order done",
            );
            self.in_flight = None;
        }
        Ok(())
    }

    fn on_order_rejected(
        &mut self,
        _ctx: &mut Context<'_>,
        request: &SubmitOrder,
        error: &ExchangeError,
    ) -> HookResult {
        if request.client_order_id == self.in_flight {
            warn!(strategy = %self.id, side = %request.side, %error, "order rejected");
            self.in_flight = None;
        }
        Ok(())
    }

    fn on_shutdown(&mut self, ctx: &mut Context<'_>) -> HookResult {
        let held = self.sellable(ctx);
        info!(strategy = %self.id, %held, "emacross stopped; position left as is");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_engine::{Engine, ManualClock, SessionState, StrategyId};
    use arrakis_types::{
        AccountEvent, Balance, Command, CommandOutput, Currency, Event, ExchangeId, Market,
        MarketEvent, MarketType, OrderId, OrderStatus, SessionId, Timestamp, Trade, TradeId,
    };
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn symbol() -> Symbol {
        Symbol::new("BTCUSDC")
    }

    fn session() -> SessionId {
        SessionId::new("binance")
    }

    fn market() -> Market {
        Market {
            exchange: ExchangeId::Binance,
            market_type: MarketType::Spot,
            symbol: symbol(),
            local_symbol: "BTCUSDC".into(),
            base_currency: Currency::new("BTC"),
            quote_currency: Currency::new("USDC"),
            tick_size: Price::new(dec!(0.01)),
            step_size: Quantity::new(dec!(0.00001)),
            min_price: Price::new(dec!(0.01)),
            max_price: Price::new(dec!(1000000)),
            min_quantity: Quantity::new(dec!(0.00001)),
            max_quantity: Quantity::new(dec!(9000)),
            min_notional: Amount::new(dec!(5)),
            contract_value: Quantity::new(dec!(1)),
            price_band: None,
        }
    }

    fn params(text: &str) -> toml::Table {
        toml::from_str(text).unwrap()
    }

    const CONFIG: &str = r#"
        symbol = "BTCUSDC"
        interval = "1m"
        fast = 2
        slow = 4
        size = { quote = "20" }
    "#;

    fn kline_event(minute: i64, close: Decimal) -> Event {
        let start = 1_700_000_000_000 + minute * 60_000;
        let close = Price::new(close);
        Event::Market {
            session: session(),
            event: MarketEvent::KLine(KLine {
                exchange: ExchangeId::Binance,
                symbol: symbol(),
                interval: Interval::M1,
                start_time: Timestamp::from_millis(start),
                end_time: Timestamp::from_millis(start + 59_999),
                open: close,
                high: close,
                low: close,
                close,
                volume: Quantity::new(dec!(1)),
                quote_volume: Amount::new(dec!(1)),
                trade_count: 1,
                closed: true,
            }),
        }
    }

    fn account(event: AccountEvent) -> Event {
        Event::Account {
            session: session(),
            event,
        }
    }

    fn setup() -> (Engine<ManualClock>, StrategyId) {
        let mut e = Engine::new(ManualClock::new(Timestamp::from_millis(1_700_000_000_000)));
        e.add_session(SessionState::new(
            session(),
            ExchangeId::Binance,
            MarketType::Spot,
            [market()],
        ))
        .unwrap();
        let strategy = crate::build("emacross", "t".into(), params(CONFIG)).unwrap();
        let id = e.add_strategy(session(), strategy).unwrap();
        e.start().unwrap();
        e.handle(account(AccountEvent::Balances(vec![
            Balance::new(Currency::new("USDC"), dec!(100)),
            Balance::new(Currency::new("BTC"), dec!(0.5)),
        ])));
        (e, id)
    }

    fn submitted(e: &mut Engine<ManualClock>) -> Vec<(arrakis_types::RequestId, SubmitOrder)> {
        e.take_commands()
            .into_iter()
            .filter_map(|c| match c {
                Command::SubmitOrder {
                    request_id, order, ..
                } => Some((request_id, order)),
                _ => None,
            })
            .collect()
    }

    /// Acknowledges and fills `request` completely at `price`, with the
    /// fee in base currency.
    fn fill(
        e: &mut Engine<ManualClock>,
        request_id: arrakis_types::RequestId,
        request: &SubmitOrder,
        order_id: u64,
        price: Decimal,
        fee: Decimal,
    ) {
        let order = |status, executed| Order {
            exchange: ExchangeId::Binance,
            market_type: MarketType::Spot,
            order_id: OrderId::from(order_id),
            client_order_id: request.client_order_id.clone(),
            symbol: request.symbol.clone(),
            side: request.side,
            kind: request.kind,
            quantity: request.quantity,
            executed_quantity: executed,
            status,
            reduce_only: false,
            created_at: Timestamp::from_millis(1),
            updated_at: Timestamp::from_millis(1),
        };
        e.handle(Event::CommandResult {
            request_id,
            result: Ok(CommandOutput::OrderSubmitted(order(
                OrderStatus::New,
                Quantity::ZERO,
            ))),
        });
        e.handle(account(AccountEvent::Trade(Trade {
            exchange: ExchangeId::Binance,
            market_type: MarketType::Spot,
            trade_id: TradeId::from(order_id),
            order_id: OrderId::from(order_id),
            client_order_id: request.client_order_id.clone(),
            symbol: request.symbol.clone(),
            side: request.side,
            price: Price::new(price),
            quantity: request.quantity,
            quote_quantity: Price::new(price) * request.quantity,
            is_maker: false,
            fee,
            fee_currency: Currency::new("BTC"),
            traded_at: Timestamp::from_millis(1),
        })));
        e.handle(account(AccountEvent::Order(order(
            OrderStatus::Filled,
            request.quantity,
        ))));
    }

    #[test]
    fn config_is_validated() {
        let bad = |text: &str| {
            crate::build("emacross", "t".into(), params(text))
                .err()
                .unwrap()
                .to_string()
        };
        assert!(bad(&CONFIG.replace("fast = 2", "fast = 5")).contains("fast < slow"));
        assert!(bad(&CONFIG.replace("\"20\"", "\"0\"")).contains("positive"));
        assert!(bad(&format!("{CONFIG}\nfoo = 1")).contains("foo"));
        assert!(bad(&CONFIG.replace("quote", "usd")).contains("usd"));
        let base = CONFIG.replace("{ quote = \"20\" }", "{ base = 0.001 }");
        assert!(crate::build("emacross", "t".into(), params(&base)).is_ok());
    }

    #[test]
    fn buys_on_cross_over_and_sells_only_its_position_on_cross_under() {
        let (mut e, id) = setup();
        // Falling, then a sharp rise: fast EMA crosses above slow.
        for (i, close) in [100, 99, 98, 97, 96, 95].into_iter().enumerate() {
            e.handle(kline_event(i as i64, Decimal::from(close)));
        }
        assert!(submitted(&mut e).is_empty(), "no cross yet");
        e.handle(kline_event(6, dec!(120)));
        let orders = submitted(&mut e);
        assert_eq!(orders.len(), 1);
        let (request_id, buy) = &orders[0];
        assert_eq!(buy.side, Side::Buy);
        // 20 USDC at 120, truncated to the step.
        assert_eq!(buy.quantity, Quantity::new(dec!(0.16666)));

        // A second signal while the order is in flight is ignored.
        e.handle(kline_event(7, dec!(50)));
        assert!(submitted(&mut e).is_empty());

        fill(&mut e, *request_id, buy, 1, dec!(120), dec!(0.00016));
        // The position is net of the fee paid in BTC.
        assert_eq!(
            e.position(id, &symbol()).unwrap().quantity(),
            Quantity::new(dec!(0.1665))
        );

        // Back up, then down hard: cross under sells the position net of
        // the base fee, not the account's other 0.5 BTC.
        for (i, close) in [130, 140, 150].into_iter().enumerate() {
            e.handle(kline_event(8 + i as i64, Decimal::from(close)));
        }
        let _ = submitted(&mut e);
        e.handle(kline_event(11, dec!(60)));
        let orders = submitted(&mut e);
        assert_eq!(orders.len(), 1, "{orders:?}");
        let (request_id, sell) = &orders[0];
        assert_eq!(sell.side, Side::Sell);
        assert_eq!(sell.quantity, Quantity::new(dec!(0.1665)));

        fill(&mut e, *request_id, sell, 2, dec!(60), Decimal::ZERO);
        // Only dust is left, so the next cross under has nothing to sell.
        for (i, close) in [100, 110, 120, 10].into_iter().enumerate() {
            e.handle(kline_event(12 + i as i64, Decimal::from(close)));
        }
        let sells: Vec<_> = submitted(&mut e)
            .into_iter()
            .filter(|(_, o)| o.side == Side::Sell)
            .collect();
        assert!(sells.is_empty(), "{sells:?}");
    }

    #[test]
    fn warmup_crosses_do_not_trade() {
        let mut e = Engine::new(ManualClock::new(Timestamp::from_millis(1_700_000_000_000)));
        e.add_session(SessionState::new(
            session(),
            ExchangeId::Binance,
            MarketType::Spot,
            [market()],
        ))
        .unwrap();
        e.add_strategy(
            session(),
            crate::build("emacross", "t".into(), params(CONFIG)).unwrap(),
        )
        .unwrap();
        let requests = e.warmup_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].limit, 16);
        let history: Vec<KLine> = [100, 99, 98, 97, 96, 95, 120]
            .into_iter()
            .enumerate()
            .map(|(i, c)| match kline_event(i as i64, Decimal::from(c)) {
                Event::Market {
                    event: MarketEvent::KLine(k),
                    ..
                } => k,
                _ => unreachable!(),
            })
            .collect();
        e.warmup(vec![(requests[0].clone(), history)]);
        e.start().unwrap();
        assert!(submitted(&mut e).is_empty());
    }
}
