//! End-to-end live test: a strategy trading through Engine + Runtime +
//! Binance, with fills coming back over the user data stream.
//!
//! Places real orders, so it only runs with `ARRAKIS_LIVE_FILLS=1` (or
//! `BINANCE_TESTNET=true`):
//!
//! ```sh
//! ARRAKIS_LIVE_FILLS=1 cargo test -p arrakis --test live -- --ignored --nocapture
//! ```
//!
//! It market-buys about 1.2× the minimum notional of `ARRAKIS_LIVE_SYMBOL`
//! (default BTCUSDT) and sells the position back. If anything goes wrong
//! midway, the strategy's shutdown hook sells whatever it still holds.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrakis_engine::{Context, HookResult, Runtime, Strategy};
use arrakis_exchange::Credentials;
use arrakis_exchange_binance::{Binance, BinanceConfig};
use arrakis_types::{
    BookTicker, ExchangeError, MarketType, Order, OrderStatus, Quantity, SessionId, Side,
    SubmitOrder, Subscription, Symbol, Trade,
};
use rust_decimal::Decimal;
use tokio::sync::oneshot;

#[derive(Debug, Default)]
struct Report {
    bought: Quantity,
    sold: Quantity,
    fills: usize,
    errors: Vec<String>,
}

enum Stage {
    Idle,
    Buying,
    Selling,
    Done,
}

struct RoundTrip {
    symbol: Symbol,
    stage: Stage,
    report: Arc<Mutex<Report>>,
    done: Option<oneshot::Sender<()>>,
}

impl RoundTrip {
    fn finish(&mut self) {
        self.stage = Stage::Done;
        if let Some(done) = self.done.take() {
            let _ = done.send(());
        }
    }

    fn fail(&mut self, error: String) {
        eprintln!("roundtrip error: {error}");
        self.report.lock().unwrap().errors.push(error);
        self.finish();
    }

    /// Sells the whole position, if it is large enough to trade.
    fn sell_position(&mut self, ctx: &mut Context<'_>) -> bool {
        let Some(quantity) = ctx.position(&self.symbol).map(|p| p.quantity()) else {
            return false;
        };
        let market = ctx.market(&self.symbol).unwrap();
        let quantity = market.trunc_quantity(quantity);
        if quantity < market.min_quantity || quantity.is_zero() {
            return false;
        }
        let order = SubmitOrder::market(self.symbol.clone(), Side::Sell, quantity);
        match ctx.submit_order(order) {
            Ok(_) => true,
            Err(e) => {
                self.report
                    .lock()
                    .unwrap()
                    .errors
                    .push(format!("sell refused: {e}"));
                false
            }
        }
    }
}

impl Strategy for RoundTrip {
    fn id(&self) -> &str {
        "live-roundtrip"
    }

    fn subscriptions(&self) -> Vec<Subscription> {
        vec![Subscription::BookTicker {
            symbol: self.symbol.clone(),
        }]
    }

    fn on_book_ticker(&mut self, ctx: &mut Context<'_>, ticker: &BookTicker) -> HookResult {
        if !matches!(self.stage, Stage::Idle) || !ctx.is_live() {
            return Ok(());
        }
        let market = ctx.market(&self.symbol).unwrap();
        let notional = market.min_notional.get() * Decimal::new(12, 1);
        let quantity = Quantity::new(notional / ticker.ask.price.get());
        println!("buying {quantity} at ~{}", ticker.ask.price);
        match ctx.submit_order(SubmitOrder::market(
            self.symbol.clone(),
            Side::Buy,
            quantity,
        )) {
            Ok(_) => self.stage = Stage::Buying,
            Err(e) => self.fail(format!("buy refused: {e}")),
        }
        Ok(())
    }

    fn on_trade(&mut self, ctx: &mut Context<'_>, trade: &Trade) -> HookResult {
        let mut report = self.report.lock().unwrap();
        report.fills += 1;
        match trade.side {
            Side::Buy => report.bought += trade.quantity,
            Side::Sell => report.sold += trade.quantity,
        }
        let position = ctx.position(&self.symbol).map(|p| p.quantity());
        println!(
            "fill {} {} @ {} fee {} {} -> position {position:?}",
            trade.side, trade.quantity, trade.price, trade.fee, trade.fee_currency
        );
        Ok(())
    }

    fn on_order_update(&mut self, ctx: &mut Context<'_>, order: &Order) -> HookResult {
        println!(
            "order {} {:?} executed {}",
            order.side, order.status, order.executed_quantity
        );
        if order.status != OrderStatus::Filled {
            if order.status.is_final() {
                self.fail(format!("order ended {:?}", order.status));
            }
            return Ok(());
        }
        match (&self.stage, order.side) {
            (Stage::Buying, Side::Buy) => {
                if self.sell_position(ctx) {
                    self.stage = Stage::Selling;
                } else {
                    self.fail("nothing to sell after the buy filled".into());
                }
            }
            (Stage::Selling, Side::Sell) => self.finish(),
            _ => {}
        }
        Ok(())
    }

    fn on_order_rejected(
        &mut self,
        _ctx: &mut Context<'_>,
        request: &SubmitOrder,
        error: &ExchangeError,
    ) -> HookResult {
        self.fail(format!("{} rejected: {error}", request.side));
        Ok(())
    }

    fn on_shutdown(&mut self, ctx: &mut Context<'_>) -> HookResult {
        // Safety net: never leave a position behind.
        if !matches!(self.stage, Stage::Done) && self.sell_position(ctx) {
            eprintln!("shutdown: selling the remaining position");
        }
        Ok(())
    }
}

#[tokio::test]
#[ignore = "places real orders; needs ARRAKIS_LIVE_FILLS=1 and credentials"]
async fn strategy_roundtrip_through_runtime() {
    let env = std::env::var("ARRAKIS_ENV_FILE")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.env.local")
        });
    let _ = dotenvy::from_path(env);
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    let testnet = std::env::var("BINANCE_TESTNET").is_ok_and(|v| v == "true" || v == "1");
    if !testnet && std::env::var("ARRAKIS_LIVE_FILLS").as_deref() != Ok("1") {
        eprintln!("skipped: set ARRAKIS_LIVE_FILLS=1 to place real orders");
        return;
    }
    let prefix = if testnet {
        "BINANCE_TESTNET"
    } else {
        "BINANCE"
    };
    let credentials = Credentials::from_env(prefix).expect("credentials in the environment");
    let exchange = Binance::new(BinanceConfig {
        market_type: MarketType::Spot,
        testnet,
        credentials: Some(credentials),
        isolated_symbol: None,
    })
    .unwrap();
    let symbol = Symbol::new(
        std::env::var("ARRAKIS_LIVE_SYMBOL")
            .as_deref()
            .unwrap_or("BTCUSDT"),
    );

    let report = Arc::new(Mutex::new(Report::default()));
    let (done_tx, done_rx) = oneshot::channel();
    let session = SessionId::new("binance");
    let mut runtime = Runtime::new();
    runtime.add_session(session.clone(), exchange);
    runtime.add_strategy(
        session,
        Box::new(RoundTrip {
            symbol,
            stage: Stage::Idle,
            report: Arc::clone(&report),
            done: Some(done_tx),
        }),
    );
    let shutdown = async {
        tokio::select! {
            _ = done_rx => {}
            _ = tokio::time::sleep(Duration::from_secs(60)) => eprintln!("timed out"),
        }
    };
    runtime.run(shutdown).await.unwrap();

    let report = report.lock().unwrap();
    println!("{report:?}");
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert!(report.bought.is_positive(), "bought something");
    assert!(report.sold.is_positive(), "sold it back");
    assert!(report.sold <= report.bought);
}
