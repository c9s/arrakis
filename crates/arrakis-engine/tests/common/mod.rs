//! Shared fixtures for engine tests.
#![allow(dead_code)]

use std::sync::{Arc, Mutex};

use arrakis_engine::{Context, HookResult, OrderBook, Strategy};
use arrakis_types::{
    Amount, Currency, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Order,
    OrderId, OrderKind, OrderStatus, Price, Quantity, Side, SubmitOrder, Subscription, Symbol,
    Timestamp, Trade, TradeId,
};
use rust_decimal_macros::dec;

pub fn btcusdt() -> Symbol {
    Symbol::new("BTCUSDT")
}

pub fn market() -> Market {
    Market {
        exchange: ExchangeId::Binance,
        market_type: MarketType::Spot,
        symbol: btcusdt(),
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
        price_band: None,
    }
}

pub fn kline(minute: i64, close: Price, closed: bool) -> KLine {
    let start = 1_700_000_000_000 + minute * 60_000;
    KLine {
        exchange: ExchangeId::Binance,
        symbol: btcusdt(),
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
        closed,
    }
}

/// The exchange's view of `request` after acceptance.
pub fn accepted(
    request: &SubmitOrder,
    order_id: u64,
    status: OrderStatus,
    executed: Quantity,
    at: i64,
) -> Order {
    Order {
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
        created_at: Timestamp::from_millis(at),
        updated_at: Timestamp::from_millis(at),
    }
}

pub fn fill(order: &Order, trade_id: u64, price: Price, quantity: Quantity) -> Trade {
    Trade {
        exchange: ExchangeId::Binance,
        market_type: MarketType::Spot,
        trade_id: TradeId::from(trade_id),
        order_id: order.order_id.clone(),
        client_order_id: order.client_order_id.clone(),
        symbol: order.symbol.clone(),
        side: order.side,
        price,
        quantity,
        quote_quantity: price * quantity,
        is_maker: false,
        fee: dec!(0),
        fee_currency: Currency::new("BNB"),
        traded_at: order.updated_at,
    }
}

pub type Log = Arc<Mutex<Vec<String>>>;
type KLineAction = Box<dyn FnMut(&mut Context<'_>, &KLine) -> HookResult + Send>;

/// Records every hook call in a shared log; optionally acts on klines.
pub struct Recorder {
    pub id: String,
    pub subscriptions: Vec<Subscription>,
    pub warmup: usize,
    pub log: Log,
    pub on_kline: Option<KLineAction>,
}

impl Recorder {
    pub fn new(id: &str, log: &Log) -> Self {
        Self {
            id: id.into(),
            subscriptions: vec![Subscription::KLine {
                symbol: btcusdt(),
                interval: Interval::M1,
            }],
            warmup: 0,
            log: Arc::clone(log),
            on_kline: None,
        }
    }

    pub fn on_kline(
        mut self,
        f: impl FnMut(&mut Context<'_>, &KLine) -> HookResult + Send + 'static,
    ) -> Self {
        self.on_kline = Some(Box::new(f));
        self
    }

    fn push(&self, entry: String) {
        self.log.lock().unwrap().push(entry);
    }
}

impl Strategy for Recorder {
    fn id(&self) -> &str {
        &self.id
    }

    fn subscriptions(&self) -> Vec<Subscription> {
        self.subscriptions.clone()
    }

    fn kline_warmup(&self) -> usize {
        self.warmup
    }

    fn on_start(&mut self, _ctx: &mut Context<'_>) -> HookResult {
        self.push(format!("{}:start", self.id));
        Ok(())
    }

    fn on_kline_closed(&mut self, ctx: &mut Context<'_>, kline: &KLine) -> HookResult {
        let mode = if ctx.is_live() { "live" } else { "warmup" };
        self.push(format!("{}:kline:{}:{mode}", self.id, kline.close));
        match &mut self.on_kline {
            Some(f) => f(ctx, kline),
            None => Ok(()),
        }
    }

    fn on_order_book(&mut self, ctx: &mut Context<'_>, book: &OrderBook) -> HookResult {
        let mode = if ctx.is_live() { "live" } else { "warmup" };
        let bid = book
            .best_bid()
            .map(|l| l.price.to_string())
            .unwrap_or_default();
        self.push(format!("{}:book:{bid}:{mode}", self.id));
        Ok(())
    }

    fn on_order_update(&mut self, _ctx: &mut Context<'_>, order: &Order) -> HookResult {
        self.push(format!(
            "{}:order:{}:{:?}",
            self.id, order.order_id, order.status
        ));
        Ok(())
    }

    fn on_order_rejected(
        &mut self,
        _ctx: &mut Context<'_>,
        request: &SubmitOrder,
        error: &ExchangeError,
    ) -> HookResult {
        let id = request
            .client_order_id
            .as_ref()
            .map(|c| c.to_string())
            .unwrap_or_default();
        self.push(format!("{}:rejected:{id}:{error}", self.id));
        Ok(())
    }

    fn on_trade(&mut self, ctx: &mut Context<'_>, trade: &Trade) -> HookResult {
        let qty = ctx
            .position(&trade.symbol)
            .map(|p| p.quantity())
            .unwrap_or_default();
        self.push(format!(
            "{}:trade:{}:position={qty}",
            self.id, trade.trade_id
        ));
        Ok(())
    }

    fn on_shutdown(&mut self, _ctx: &mut Context<'_>) -> HookResult {
        self.push(format!("{}:shutdown", self.id));
        Ok(())
    }
}

pub fn market_buy(qty: Quantity) -> SubmitOrder {
    SubmitOrder::new(btcusdt(), Side::Buy, OrderKind::Market, qty)
}
