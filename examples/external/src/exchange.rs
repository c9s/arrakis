//! `demo`: an exchange that exists only in this process. Prices follow the
//! clock, and market orders fill at once against a pretend account.

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use arrakis::exchange::{BoxError, ExchangeFactory, Session};
use arrakis_exchange::{
    EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result, TradingApi,
    UserStreamApi,
};
use arrakis_types::{
    AccountEvent, Amount, Balance, BalanceMap, BookLevels, BookUpdate, ConnectionState, Currency,
    Decimal, ExchangeError, ExchangeId, Interval, KLine, Market, MarketEvent, MarketType, Order,
    OrderId, OrderKind, OrderStatus, Price, PriceLevel, PublicTrade, Quantity, Side, SubmitOrder,
    Subscription, Symbol, Timestamp, Trade,
};
use serde::Deserialize;
use tokio::sync::broadcast;

const DEMO: ExchangeId = ExchangeId::custom("demo");
const SYMBOL: &str = "BTCUSDT";
const KLINES_PER_QUERY: i64 = 500;

/// `[sessions.<name>.options]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DemoOptions {
    /// The price moves within 1% above this.
    #[serde(default = "default_base_price")]
    base_price: u32,
    /// How often the book changes and a trade happens.
    #[serde(default = "default_tick_ms")]
    tick_ms: u64,
}

fn default_base_price() -> u32 {
    50_000
}

fn default_tick_ms() -> u64 {
    250
}

struct DemoFactory;

impl ExchangeFactory for DemoFactory {
    const ID: ExchangeId = DEMO;
    /// An exchange whose market data takes a login. The keys come from the
    /// environment (`DEMO_API_KEY`, `DEMO_API_SECRET`), also for feeds.
    const FEED_NEEDS_KEYS: bool = true;
    type Adapter = Demo;
    type Options = DemoOptions;

    fn build(session: &Session<'_>, options: DemoOptions) -> Result<Demo, BoxError> {
        if session.testnet() || !session.market_type().is_spot() {
            return Err("demo is a spot exchange without a testnet".into());
        }
        if options.base_price == 0 || options.tick_ms == 0 {
            return Err("base_price and tick_ms must be above 0".into());
        }
        // A real adapter would sign its requests with these.
        let _credentials = session.credentials()?;
        Ok(Demo::new(options))
    }
}

arrakis::register_exchange!(DemoFactory, trading);

pub struct Demo {
    options: DemoOptions,
    account: Mutex<Account>,
    /// To the user stream. Orders placed while it is not running are only
    /// seen in the answer to `submit_order`.
    updates: broadcast::Sender<AccountEvent>,
}

struct Account {
    usdt: Decimal,
    btc: Decimal,
    orders: u64,
}

impl Account {
    fn balances(&self) -> [Balance; 2] {
        [
            Balance::new(Currency::new("USDT"), self.usdt),
            Balance::new(Currency::new("BTC"), self.btc),
        ]
    }
}

impl Demo {
    fn new(options: DemoOptions) -> Self {
        Self {
            options,
            account: Mutex::new(Account {
                usdt: Decimal::from(100_000),
                btc: Decimal::ZERO,
                orders: 0,
            }),
            updates: broadcast::channel(64).0,
        }
    }

    /// The mid price at `at`: up and down by 1% over ten minutes.
    fn mid(&self, at: Timestamp) -> Decimal {
        let second = at.as_millis().div_euclid(1000).rem_euclid(600);
        let base = Decimal::from(self.options.base_price);
        base + base * Decimal::from(second.min(600 - second)) / Decimal::from(30_000)
    }

    /// Five levels a side, 0.01% apart.
    fn book(&self, at: Timestamp) -> BookLevels {
        let mid = self.mid(at);
        let side = |sign: i64| {
            (1..=5)
                .map(|i| PriceLevel {
                    price: Price::new((mid + mid * Decimal::new(sign * i, 4)).round_dp(2)),
                    quantity: Quantity::new(Decimal::from(i)),
                })
                .collect()
        };
        BookLevels {
            symbol: Symbol::new(SYMBOL),
            bids: side(-1),
            asks: side(1),
            update_id: at.as_millis().unsigned_abs(),
            event_time: at,
        }
    }

    fn kline(&self, interval: Interval, start: Timestamp, now: Timestamp) -> KLine {
        let step = interval.duration().as_millis() as i64;
        let end = Timestamp::from_millis(start.as_millis() + step - 1);
        let prices: Vec<Decimal> = (0..=20)
            .map(|i| Timestamp::from_millis(start.as_millis() + (step - 1) * i / 20))
            .take_while(|at| *at <= now)
            .map(|at| self.mid(at).round_dp(2))
            .collect();
        let price = |p: Option<&Decimal>| Price::new(*p.expect("start is not after now"));
        let volume = Decimal::from(prices.len());
        KLine {
            exchange: DEMO,
            symbol: Symbol::new(SYMBOL),
            interval,
            start_time: start,
            end_time: end,
            open: price(prices.first()),
            high: price(prices.iter().max()),
            low: price(prices.iter().min()),
            close: price(prices.last()),
            volume: Quantity::new(volume),
            quote_volume: Amount::new(prices.iter().sum()),
            trade_count: prices.len() as u64,
            closed: end < now,
        }
    }
}

fn known(symbol: &Symbol) -> Result<()> {
    if symbol.as_str() == SYMBOL {
        return Ok(());
    }
    Err(ExchangeError::Rejected {
        code: None,
        message: format!("no market {symbol}"),
    })
}

impl Exchange for Demo {
    fn exchange(&self) -> ExchangeId {
        DEMO
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }
}

impl MarketDataApi for Demo {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        Ok(vec![Market {
            exchange: DEMO,
            market_type: MarketType::Spot,
            symbol: Symbol::new(SYMBOL),
            local_symbol: SYMBOL.to_owned(),
            base_currency: Currency::new("BTC"),
            quote_currency: Currency::new("USDT"),
            tick_size: Price::new(Decimal::new(1, 2)),
            step_size: Quantity::new(Decimal::new(1, 5)),
            min_price: Price::ZERO,
            max_price: Price::ZERO,
            min_quantity: Quantity::new(Decimal::new(1, 5)),
            max_quantity: Quantity::ZERO,
            min_notional: Amount::ZERO,
            contract_value: Quantity::new(Decimal::ONE),
            price_band: None,
        }])
    }

    async fn query_klines(
        &self,
        symbol: &Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>> {
        known(symbol)?;
        let now = Timestamp::now();
        let step = interval.duration().as_millis() as i64;
        let limit = query.limit.map_or(KLINES_PER_QUERY, i64::from);
        let last = interval.truncate(query.end.map_or(now, |end| end.min(now)));
        let mut first = last.as_millis() - (limit - 1).max(0) * step;
        if let Some(start) = query.start {
            // From the start on, so that a caller can page forward.
            first = interval.truncate(start).as_millis();
            if first < start.as_millis() {
                first += step;
            }
        }
        Ok((0..limit)
            .map(|i| Timestamp::from_millis(first + i * step))
            .take_while(|start| *start <= last)
            .map(|start| self.kline(interval, start, now))
            .collect())
    }
}

impl MarketStreamApi for Demo {
    /// Says what it does not stream, so that a config asking for it is
    /// refused at startup.
    fn check_subscription(&self, subscription: &Subscription) -> Result<()> {
        known(subscription.symbol())?;
        match subscription {
            Subscription::Depth { .. }
            | Subscription::Trade { .. }
            | Subscription::KLine { .. } => Ok(()),
            other => Err(ExchangeError::Unsupported(format!("demo has no {other:?}"))),
        }
    }

    /// A real adapter runs its connection in `reconnect_loop` or
    /// `reconnect_books`.
    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        if sink.connection(ConnectionState::Connected).await.is_err() {
            return;
        }
        let mut tick = tokio::time::interval(Duration::from_millis(self.options.tick_ms));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last = Timestamp::now();
        loop {
            tokio::select! {
                () = sink.closed() => return,
                _ = tick.tick() => {}
            }
            let now = Timestamp::now();
            for subscription in &subscriptions {
                let mut events = Vec::new();
                match subscription {
                    // So small a book is sent whole each time.
                    Subscription::Depth { .. } => {
                        events.push(MarketEvent::Book(BookUpdate::Snapshot(self.book(now))));
                    }
                    Subscription::Trade { symbol } => {
                        let ask = self.book(now).asks[0];
                        events.push(MarketEvent::Trade(PublicTrade {
                            symbol: symbol.clone(),
                            trade_id: now.as_millis().unsigned_abs().into(),
                            price: ask.price,
                            quantity: Quantity::new(Decimal::new(1, 2)),
                            taker_side: Side::Buy,
                            traded_at: now,
                        }));
                    }
                    Subscription::KLine { interval, .. } => {
                        let (before, start) = (interval.truncate(last), interval.truncate(now));
                        if before < start {
                            events.push(MarketEvent::KLine(self.kline(*interval, before, now)));
                        }
                        events.push(MarketEvent::KLine(self.kline(*interval, start, now)));
                    }
                    // Refused by check_subscription.
                    _ => {}
                }
                for event in events {
                    if sink.market(event).await.is_err() {
                        return;
                    }
                }
            }
            last = now;
        }
    }
}

impl TradingApi for Demo {
    async fn query_balances(&self) -> Result<BalanceMap> {
        let account = self.account.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(account
            .balances()
            .into_iter()
            .filter(|b| !b.total().is_zero())
            .map(|b| (b.currency.clone(), b))
            .collect())
    }

    /// Every order fills at once: none is ever open.
    async fn query_open_orders(&self, _: &Symbol) -> Result<Vec<Order>> {
        Ok(vec![])
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        known(&order.symbol)?;
        // Refuse what is not supported; never approximate it.
        if order.kind != OrderKind::Market {
            return Err(ExchangeError::Unsupported(
                "demo takes market orders only".into(),
            ));
        }
        let now = Timestamp::now();
        let book = self.book(now);
        let (price, sign) = match order.side {
            Side::Buy => (book.asks[0].price, Decimal::ONE),
            Side::Sell => (book.bids[0].price, Decimal::NEGATIVE_ONE),
        };
        let value = price.get() * order.quantity.get();
        let (id, balances) = {
            let mut account = self.account.lock().unwrap_or_else(PoisonError::into_inner);
            let (usdt, btc) = (
                account.usdt - sign * value,
                account.btc + sign * order.quantity.get(),
            );
            if usdt.is_sign_negative() || btc.is_sign_negative() {
                return Err(ExchangeError::Rejected {
                    code: None,
                    message: "insufficient balance".into(),
                });
            }
            account.usdt = usdt;
            account.btc = btc;
            account.orders += 1;
            (account.orders, account.balances())
        };
        let filled = Order {
            exchange: DEMO,
            market_type: MarketType::Spot,
            order_id: id.into(),
            client_order_id: order.client_order_id.clone(),
            symbol: order.symbol.clone(),
            side: order.side,
            kind: order.kind,
            quantity: order.quantity,
            executed_quantity: order.quantity,
            status: OrderStatus::Filled,
            reduce_only: order.reduce_only,
            created_at: now,
            updated_at: now,
        };
        let trade = Trade {
            exchange: DEMO,
            market_type: MarketType::Spot,
            trade_id: id.into(),
            order_id: filled.order_id.clone(),
            client_order_id: order.client_order_id.clone(),
            symbol: order.symbol.clone(),
            side: order.side,
            price,
            quantity: order.quantity,
            quote_quantity: Amount::new(value),
            is_maker: false,
            fee: Decimal::ZERO,
            fee_currency: Currency::new("USDT"),
            traded_at: now,
        };
        for event in [
            AccountEvent::Trade(trade),
            AccountEvent::Order(filled.clone()),
            AccountEvent::Balances(balances.to_vec()),
        ] {
            let _ = self.updates.send(event);
        }
        Ok(filled)
    }

    async fn cancel_order(&self, _: &Symbol, id: &OrderId) -> Result<()> {
        Err(ExchangeError::Rejected {
            code: None,
            message: format!("order {id} is not open"),
        })
    }

    async fn cancel_all_orders(&self, _: &Symbol) -> Result<Vec<OrderId>> {
        Ok(vec![])
    }
}

impl UserStreamApi for Demo {
    async fn run_user_stream(&self, sink: EventSink) {
        let mut updates = self.updates.subscribe();
        if sink.connection(ConnectionState::Connected).await.is_err() {
            return;
        }
        loop {
            let event = tokio::select! {
                () = sink.closed() => return,
                event = updates.recv() => event,
            };
            let sent = match event {
                Ok(event) => sink.account(event).await,
                // Missed some: a reconnect makes the engine read the account again.
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    match sink.connection(ConnectionState::Disconnected).await {
                        Ok(()) => sink.connection(ConnectionState::Connected).await,
                        closed => closed,
                    }
                }
                Err(broadcast::error::RecvError::Closed) => return,
            };
            if sent.is_err() {
                return;
            }
        }
    }
}
