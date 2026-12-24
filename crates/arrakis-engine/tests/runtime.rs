//! The runtime end to end against an in-memory exchange.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrakis_engine::Runtime;
use arrakis_exchange::{
    EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi, Result, TradingApi,
    UserStreamApi,
};
use arrakis_types::{
    AccountEvent, BalanceMap, ConnectionState, ExchangeId, Interval, KLine, Market, MarketEvent,
    MarketType, Order, OrderId, OrderStatus, Price, Quantity, SessionId, SubmitOrder, Subscription,
    Symbol,
};
use common::*;
use rust_decimal_macros::dec;
use tokio::sync::{mpsc, oneshot};

/// Fills every order immediately at 30000 and reports it on the user
/// stream. Market data comes from whatever the test pushes in.
#[derive(Clone, Default)]
struct FakeExchange {
    submitted: Arc<Mutex<Vec<SubmitOrder>>>,
    market_rx: Arc<Mutex<Option<mpsc::Receiver<MarketEvent>>>>,
    user_tx: Arc<Mutex<Option<mpsc::Sender<AccountEvent>>>>,
}

impl Exchange for FakeExchange {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Binance
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }
}

impl MarketDataApi for FakeExchange {
    async fn query_markets(&self) -> Result<Vec<Market>> {
        Ok(vec![market()])
    }

    async fn query_klines(&self, _: &Symbol, _: Interval, q: KLineQuery) -> Result<Vec<KLine>> {
        // The newest one is still forming and must not be replayed.
        let n = i64::from(q.limit.unwrap_or(10));
        Ok((0..n)
            .map(|i| kline(i, Price::new((100 + i).into()), i < n - 1))
            .collect())
    }
}

impl MarketStreamApi for FakeExchange {
    async fn run_market_stream(&self, _: Vec<Subscription>, sink: EventSink) {
        let mut rx = self
            .market_rx
            .lock()
            .unwrap()
            .take()
            .expect("one market stream");
        if sink.connection(ConnectionState::Connected).await.is_err() {
            return;
        }
        loop {
            tokio::select! {
                () = sink.closed() => return,
                ev = rx.recv() => match ev {
                    Some(ev) => if sink.market(ev).await.is_err() { return },
                    None => { sink.closed().await; return; }
                },
            }
        }
    }
}

impl TradingApi for FakeExchange {
    async fn query_balances(&self) -> Result<BalanceMap> {
        Ok(BalanceMap::new())
    }

    async fn query_open_orders(&self, _: &Symbol) -> Result<Vec<Order>> {
        Ok(vec![])
    }

    async fn submit_order(&self, order: &SubmitOrder) -> Result<Order> {
        self.submitted.lock().unwrap().push(order.clone());
        let new = accepted(order, 1, OrderStatus::New, Quantity::ZERO, 1);
        let filled = accepted(order, 1, OrderStatus::Filled, order.quantity, 2);
        let trade = fill(&filled, 100, Price::new(dec!(30000)), order.quantity);
        let tx = self
            .user_tx
            .lock()
            .unwrap()
            .clone()
            .expect("user stream running");
        tokio::spawn(async move {
            tx.send(AccountEvent::Trade(trade)).await.ok();
            tx.send(AccountEvent::Order(filled)).await.ok();
        });
        Ok(new)
    }

    async fn cancel_order(&self, _: &Symbol, _: &OrderId) -> Result<()> {
        Ok(())
    }

    async fn cancel_all_orders(&self, _: &Symbol) -> Result<Vec<OrderId>> {
        Ok(vec![])
    }
}

impl UserStreamApi for FakeExchange {
    async fn run_user_stream(&self, sink: EventSink) {
        let (tx, mut rx) = mpsc::channel(16);
        *self.user_tx.lock().unwrap() = Some(tx);
        if sink.connection(ConnectionState::Connected).await.is_err() {
            return;
        }
        loop {
            tokio::select! {
                () = sink.closed() => return,
                Some(ev) = rx.recv() => if sink.account(ev).await.is_err() { return },
            }
        }
    }
}

async fn wait_until(log: &Log, what: &str, pred: impl Fn(&[String]) -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !pred(&log.lock().unwrap()) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}: {:?}",
            log.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn bootstrap_warmup_trade_and_shutdown() {
    let fake = FakeExchange::default();
    let (market_tx, market_rx) = mpsc::channel(16);
    *fake.market_rx.lock().unwrap() = Some(market_rx);

    let log: Log = Arc::default();
    let mut bought = false;
    let mut strategy = Recorder::new("s", &log).on_kline(move |ctx, _| {
        if ctx.is_live() && !bought {
            bought = true;
            ctx.submit_order(market_buy(Quantity::new(dec!(0.001))))?;
        }
        Ok(())
    });
    strategy.warmup = 3;

    let session = SessionId::new("fake");
    let mut rt = Runtime::new().with_shutdown_timeout(Duration::from_secs(2));
    rt.add_session(session.clone(), fake.clone());
    rt.add_strategy(session, Box::new(strategy));

    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let run = tokio::spawn(rt.run(async move {
        stop_rx.await.ok();
    }));

    wait_until(&log, "start", |l| l.iter().any(|e| e == "s:start")).await;
    market_tx
        // Minute 3 was still forming during warmup; now it closes.
        .send(MarketEvent::KLine(kline(3, Price::new(dec!(30000)), true)))
        .await
        .unwrap();
    wait_until(&log, "filled order", |l| {
        l.iter().any(|e| e.ends_with(":Filled"))
    })
    .await;

    stop_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .expect("runtime stops")
        .unwrap()
        .unwrap();

    let entries = log.lock().unwrap().clone();
    assert_eq!(
        entries,
        [
            // Warmup asked for 3 + 1; the forming one was dropped.
            "s:kline:100:warmup",
            "s:kline:101:warmup",
            "s:kline:102:warmup",
            "s:start",
            "s:kline:30000:live",
            "s:order:1:New",
            "s:trade:100:position=0.001",
            "s:order:1:Filled",
            "s:shutdown",
        ]
    );
    let submitted = fake.submitted.lock().unwrap();
    assert_eq!(submitted.len(), 1);
    assert!(submitted[0].client_order_id.is_some());
}
