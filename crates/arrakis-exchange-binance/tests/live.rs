//! Integration tests against the real Binance API. They are `#[ignore]`d so
//! `cargo test` stays offline; run them with
//!
//! ```sh
//! cargo test -p arrakis-exchange-binance --test live -- --ignored --test-threads=1
//! ```
//!
//! Credentials come from the environment, loaded first from the file named
//! by `ARRAKIS_ENV_FILE`, else from `.env.local` at the workspace root:
//! `BINANCE_API_KEY`, `BINANCE_API_SECRET`, and optionally
//! `BINANCE_TESTNET=true`.
//!
//! Safety: by default these tests never place an order on production.
//! `validate_order_checks_filters` uses Binance's test endpoint, and
//! `cancel_unknown_order_is_rejected` cancels an id that is never ours.
//! Real orders need an explicit opt-in (or `BINANCE_TESTNET=true`):
//!
//! - `ARRAKIS_LIVE_ORDERS=1`: post-only order far from the market, then
//!   canceled (`order_roundtrip`)
//! - `ARRAKIS_LIVE_FILLS=1`: market buy of ~1.2× the minimum notional, sold
//!   back right away (`fill_roundtrip`); costs fees and spread
//!
//! `ARRAKIS_LIVE_SYMBOL` picks the symbol (default BTCUSDT).
//!
//! USDT-M futures tests use `ARRAKIS_LIVE_FUTURES_SYMBOL` (default
//! BTCUSDT) and the futures wallet in one-way mode; the same two opt-ins
//! gate `futures_order_roundtrip` and `futures_fill_roundtrip`. With
//! `BINANCE_TESTNET=true` they go to the futures testnet, whose keys differ
//! from the spot testnet's.

use std::path::PathBuf;
use std::time::Duration;

use arrakis_exchange::{Credentials, EventSink, ExchangeApi, KLineQuery};
use arrakis_exchange_binance::{Binance, BinanceConfig};
use arrakis_marketdata::{BookApplied, OrderBook};
use arrakis_types::{
    AccountEvent, BookUpdate, ConnectionState, Currency, Decimal, Event, ExchangeError, Interval,
    Market, MarketEvent, MarketType, OrderId, OrderKind, OrderStatus, Price, Quantity, SessionId,
    Side, StreamKind, SubmitOrder, Subscription, Symbol, TimeInForce,
};
use tokio::sync::mpsc;
use tokio::time::timeout;

fn load_env() {
    let path = std::env::var_os("ARRAKIS_ENV_FILE")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.env.local"));
    // A missing file is fine: variables may already be in the environment.
    let _ = dotenvy::from_path(path);
    let _ = tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .with_test_writer()
        .try_init();
}

fn testnet() -> bool {
    std::env::var("BINANCE_TESTNET").is_ok_and(|v| v == "true" || v == "1")
}

fn exchange(credentials: Option<Credentials>) -> Binance {
    exchange_for(MarketType::Spot, credentials)
}

fn exchange_for(market_type: MarketType, credentials: Option<Credentials>) -> Binance {
    let isolated_symbol = market_type.is_isolated_margin().then(isolated_symbol);
    Binance::new(BinanceConfig {
        testnet: testnet(),
        isolated_symbol,
        ..BinanceConfig::new(market_type, credentials)
    })
    .unwrap()
}

/// `ARRAKIS_LIVE_ISOLATED_SYMBOL`, default BTCUSDT: an isolated margin
/// pair the account has enabled.
fn isolated_symbol() -> Symbol {
    Symbol::new(
        std::env::var("ARRAKIS_LIVE_ISOLATED_SYMBOL")
            .as_deref()
            .unwrap_or("BTCUSDT"),
    )
}

const CROSS_MARGIN: MarketType = MarketType::Margin { isolated: false };

fn private_exchange() -> Option<Binance> {
    private_exchange_for(MarketType::Spot)
}

/// `None` (test skipped) without credentials, or for margin on testnet,
/// which has no margin trading.
fn private_exchange_for(market_type: MarketType) -> Option<Binance> {
    load_env();
    if market_type.is_margin() && testnet() {
        eprintln!("skipped: binance testnet has no margin trading");
        return None;
    }
    match Credentials::from_env("BINANCE") {
        Some(c) => Some(exchange_for(market_type, Some(c))),
        None => {
            eprintln!("skipped: BINANCE_API_KEY / BINANCE_API_SECRET not set");
            None
        }
    }
}

fn btcusdt() -> Symbol {
    Symbol::new("BTCUSDT")
}

/// Receives events until `pred` matches one, or fails after `secs`.
async fn wait_for(
    rx: &mut mpsc::Receiver<Event>,
    secs: u64,
    what: &str,
    mut pred: impl FnMut(&Event) -> bool,
) -> Event {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    loop {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(ev)) if pred(&ev) => return ev,
            Ok(Some(_)) => {}
            Ok(None) => panic!("channel closed while waiting for {what}"),
            Err(_) => panic!("timed out after {secs}s waiting for {what}"),
        }
    }
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    load_env();
    let ex = exchange(None);

    let markets = ex.query_markets().await.unwrap();
    let m = markets
        .iter()
        .find(|m| m.symbol == btcusdt())
        .expect("BTCUSDT listed");
    assert!(
        m.tick_size.is_positive() && m.step_size.is_positive() && m.min_notional.is_positive(),
        "{m:?}"
    );
    assert_eq!(m.base_currency.as_str(), "BTC");

    let klines = ex
        .query_klines(
            &btcusdt(),
            Interval::M1,
            KLineQuery {
                limit: Some(5),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(klines.len(), 5);
    for pair in klines.windows(2) {
        assert_eq!(
            pair[1].start_time.as_millis() - pair[0].start_time.as_millis(),
            60_000
        );
        assert!(pair[0].closed);
    }
    let k = klines.last().unwrap();
    assert!(
        k.low <= k.open && k.open <= k.high && k.low <= k.close && k.close <= k.high,
        "{k:?}"
    );
}

#[tokio::test]
#[ignore = "network"]
async fn market_stream_delivers_data() {
    load_env();
    let ex = exchange(None);
    let (tx, mut rx) = mpsc::channel(1024);
    let sink = EventSink::new(SessionId::new("binance"), StreamKind::Market, tx);
    let subs = vec![
        Subscription::KLine {
            symbol: btcusdt(),
            interval: Interval::M1,
        },
        Subscription::BookTicker { symbol: btcusdt() },
        Subscription::Trade { symbol: btcusdt() },
    ];
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });

    wait_for(&mut rx, 15, "Connected", |e| {
        matches!(
            e,
            Event::Connection {
                state: ConnectionState::Connected,
                ..
            }
        )
    })
    .await;
    let mut seen = (false, false, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while seen != (true, true, true) {
        let ev = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out; seen (kline, book, trade) = {seen:?}"))
            .unwrap();
        match ev {
            Event::Market {
                event: MarketEvent::KLine(k),
                ..
            } => {
                assert_eq!((k.symbol.as_str(), k.interval), ("BTCUSDT", Interval::M1));
                seen.0 = true;
            }
            Event::Market {
                event: MarketEvent::BookTicker(b),
                ..
            } => {
                assert!(b.bid.price < b.ask.price, "{b:?}");
                seen.1 = true;
            }
            Event::Market {
                event: MarketEvent::Trade(t),
                ..
            } => {
                assert!(t.price.is_positive());
                seen.2 = true;
            }
            _ => {}
        }
    }

    // Dropping the receiver must stop the stream task.
    drop(rx);
    timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops when sink closes")
        .unwrap();
}

/// Streams `symbol`'s depth until the book has had a snapshot and `deltas`
/// deltas, checking it stays sane throughout.
async fn run_depth_sync(ex: Binance, symbol: Symbol, deltas: usize) {
    let (tx, mut rx) = mpsc::channel(4096);
    let sink = EventSink::new(SessionId::new("binance"), StreamKind::Market, tx);
    ex.check_subscription(&Subscription::Depth {
        symbol: symbol.clone(),
    })
    .unwrap();
    let subs = vec![Subscription::Depth {
        symbol: symbol.clone(),
    }];
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });

    let mut book = OrderBook::new(symbol);
    let (mut snapshots, mut applied) = (0, 0);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while applied < deltas {
        let ev = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out: {snapshots} snapshots, {applied} deltas"))
            .unwrap();
        let Event::Market {
            event: MarketEvent::Book(update),
            ..
        } = ev
        else {
            continue;
        };
        match &update {
            BookUpdate::Snapshot(_) => snapshots += 1,
            BookUpdate::Delta(_) => assert!(book.is_synced(), "delta before snapshot"),
            BookUpdate::Stale { .. } => panic!("book went stale: {update:?}"),
        }
        if book.apply(&update) == BookApplied::Updated && matches!(update, BookUpdate::Delta(_)) {
            applied += 1;
        }
        let (bid, ask) = (book.best_bid().unwrap(), book.best_ask().unwrap());
        assert!(bid.price < ask.price, "crossed book: {bid:?} / {ask:?}");
    }
    assert_eq!(snapshots, 1);
    let (bids, asks) = book.depth();
    assert!(bids >= 100 && asks >= 100, "depth {bids}/{asks}");

    drop(rx);
    timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops when sink closes")
        .unwrap();
}

#[tokio::test]
#[ignore = "network"]
async fn depth_stream_keeps_a_book_in_sync() {
    load_env();
    run_depth_sync(exchange(None), btcusdt(), 20).await;
}

#[tokio::test]
#[ignore = "network, credentials"]
async fn private_balances_and_open_orders() {
    let Some(ex) = private_exchange() else { return };
    let balances = ex.query_balances().await.unwrap();
    for b in balances.values() {
        assert!(!b.total().is_sign_negative(), "{b:?}");
    }
    println!("{} non-zero balances", balances.len());
    let orders = ex.query_open_orders(&btcusdt()).await.unwrap();
    for o in &orders {
        assert!(o.status.is_active(), "{o:?}");
    }
    println!("{} open BTCUSDT orders", orders.len());
}

#[tokio::test]
#[ignore = "network, credentials"]
async fn user_stream_subscribes() {
    let Some(ex) = private_exchange() else { return };
    let (tx, mut rx) = mpsc::channel(64);
    let sink = EventSink::new(SessionId::new("binance"), StreamKind::User, tx);
    let task = tokio::spawn(async move { ex.run_user_stream(sink).await });
    wait_for(&mut rx, 15, "user stream Connected", |e| {
        matches!(
            e,
            Event::Connection {
                state: ConnectionState::Connected,
                ..
            }
        )
    })
    .await;
    drop(rx);
    timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops when sink closes")
        .unwrap();
}

#[tokio::test]
#[ignore = "network, credentials"]
async fn margin_balances_markets_and_open_orders() {
    let Some(ex) = private_exchange_for(CROSS_MARGIN) else {
        return;
    };
    let balances = ex.query_balances().await.unwrap();
    for b in balances.values() {
        println!(
            "margin {}: available {} locked {} borrowed {} interest {}",
            b.currency, b.available, b.locked, b.borrowed, b.interest
        );
    }
    let markets = ex.query_markets().await.unwrap();
    let m = markets
        .iter()
        .find(|m| m.symbol == margin_symbol())
        .expect("margin symbol listed");
    assert_eq!(m.market_type, CROSS_MARGIN);
    let orders = ex.query_open_orders(&margin_symbol()).await.unwrap();
    assert!(
        orders
            .iter()
            .all(|o| o.market_type == CROSS_MARGIN && o.status.is_active())
    );
    println!("{} open {} margin orders", orders.len(), margin_symbol());
}

#[tokio::test]
#[ignore = "network, credentials"]
async fn margin_user_stream_subscribes() {
    let Some(ex) = private_exchange_for(CROSS_MARGIN) else {
        return;
    };
    let (rx, task) = start_user_stream(&ex).await;
    drop(rx);
    timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops when sink closes")
        .unwrap();
}

const ISOLATED_MARGIN: MarketType = MarketType::Margin { isolated: true };

#[tokio::test]
#[ignore = "network, credentials"]
async fn isolated_margin_balances_markets_and_open_orders() {
    let Some(ex) = private_exchange_for(ISOLATED_MARGIN) else {
        return;
    };
    let pair = isolated_symbol();
    let balances = ex.query_balances().await.unwrap();
    for b in balances.values() {
        println!(
            "isolated {pair} {}: available {} locked {} borrowed {} interest {}",
            b.currency, b.available, b.locked, b.borrowed, b.interest
        );
    }
    // Only the pair's two assets can appear.
    let markets = ex.query_markets().await.unwrap();
    assert_eq!(markets.len(), 1, "an isolated session sees its pair only");
    let m = &markets[0];
    assert_eq!((&m.symbol, m.market_type), (&pair, ISOLATED_MARGIN));
    assert!(
        balances
            .keys()
            .all(|c| *c == m.base_currency || *c == m.quote_currency)
    );
    let orders = ex.query_open_orders(&pair).await.unwrap();
    assert!(orders.iter().all(|o| o.market_type == ISOLATED_MARGIN));
    println!("{} open isolated {pair} orders", orders.len());

    // Other pairs are refused before anything is sent.
    let other = Symbol::new(if pair.as_str() == "ETHUSDT" {
        "BNBUSDT"
    } else {
        "ETHUSDT"
    });
    assert!(matches!(
        ex.query_open_orders(&other).await,
        Err(ExchangeError::Unsupported(_))
    ));
}

#[tokio::test]
#[ignore = "network, credentials"]
async fn isolated_margin_user_stream_subscribes() {
    let Some(ex) = private_exchange_for(ISOLATED_MARGIN) else {
        return;
    };
    let (rx, task) = start_user_stream(&ex).await;
    drop(rx);
    timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops when sink closes")
        .unwrap();
}

/// Symbol for the order tests: `ARRAKIS_LIVE_SYMBOL`, default BTCUSDT.
fn live_symbol() -> Symbol {
    Symbol::new(std::env::var("ARRAKIS_LIVE_SYMBOL").unwrap_or_else(|_| "BTCUSDT".into()))
}

/// Symbol for the margin order tests: `ARRAKIS_LIVE_MARGIN_SYMBOL`, default
/// BTCUSDC.
fn margin_symbol() -> Symbol {
    Symbol::new(std::env::var("ARRAKIS_LIVE_MARGIN_SYMBOL").unwrap_or_else(|_| "BTCUSDC".into()))
}

fn opted_in(var: &str) -> bool {
    testnet() || std::env::var(var).is_ok_and(|v| v == "1" || v == "true")
}

/// The market and its latest close.
async fn market_and_price(ex: &Binance, symbol: &Symbol) -> (Market, Price) {
    let market = ex
        .query_markets()
        .await
        .unwrap()
        .into_iter()
        .find(|m| &m.symbol == symbol)
        .unwrap_or_else(|| panic!("{symbol} is not trading"));
    let query = KLineQuery {
        limit: Some(1),
        ..Default::default()
    };
    let last = ex
        .query_klines(symbol, Interval::M1, query)
        .await
        .unwrap()
        .pop()
        .unwrap()
        .close;
    (market, last)
}

/// A post-only buy far below the market (never fills) but inside the
/// exchange's price band, worth 1.1× the minimum notional.
fn resting_buy(market: &Market, last: Price) -> SubmitOrder {
    // 50% below, or 10 points inside the band's lower edge if that is higher.
    let factor = market.price_band.map_or(Decimal::new(5, 1), |b| {
        (b.bid_down + Decimal::new(1, 1)).max(Decimal::new(5, 1))
    });
    let price = market.round_price(last * factor);
    let quantity = market
        .trunc_quantity((market.min_notional * Decimal::new(11, 1)) / price + market.step_size);
    market.check(price, quantity).unwrap();
    SubmitOrder::new(
        market.symbol.clone(),
        Side::Buy,
        OrderKind::Limit {
            price,
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        },
        quantity,
    )
    .with_client_order_id(format!("arrakis-it-{}", std::process::id()).as_str().into())
}

async fn free_balance(ex: &Binance, currency: &Currency) -> Decimal {
    ex.query_balances()
        .await
        .unwrap()
        .get(currency)
        .map(|b| b.available)
        .unwrap_or_default()
}

async fn start_user_stream(ex: &Binance) -> (mpsc::Receiver<Event>, tokio::task::JoinHandle<()>) {
    let (tx, mut rx) = mpsc::channel(64);
    let sink = EventSink::new(SessionId::new("binance"), StreamKind::User, tx);
    let streamer = ex.clone();
    let task = tokio::spawn(async move { streamer.run_user_stream(sink).await });
    wait_for(&mut rx, 15, "user stream Connected", |e| {
        matches!(
            e,
            Event::Connection {
                state: ConnectionState::Connected,
                ..
            }
        )
    })
    .await;
    (rx, task)
}

/// Exercises the signed POST path and the exchange's filters without
/// placing anything. Safe on production.
#[tokio::test]
#[ignore = "network, credentials"]
async fn validate_order_checks_filters() {
    let Some(ex) = private_exchange() else { return };
    let symbol = live_symbol();
    let (market, last) = market_and_price(&ex, &symbol).await;
    let order = resting_buy(&market, last);
    ex.validate_order(&order)
        .await
        .expect("a valid order passes the test endpoint");

    let mut bad = order;
    bad.quantity = market.step_size / Decimal::TEN;
    match ex.validate_order(&bad).await {
        Err(ExchangeError::Rejected {
            code: Some(-1013),
            message,
        }) => println!("filter rejection: {message}"),
        other => panic!("expected a -1013 filter failure, got {other:?}"),
    }
}

/// Exercises the signed DELETE path. Safe on production: order id 1 is
/// never one of ours.
#[tokio::test]
#[ignore = "network, credentials"]
async fn cancel_unknown_order_is_rejected() {
    let Some(ex) = private_exchange() else { return };
    match ex.cancel_order(&live_symbol(), &OrderId::from(1)).await {
        Err(ExchangeError::Rejected {
            code: Some(-2011), ..
        }) => {}
        other => panic!("expected -2011 unknown order, got {other:?}"),
    }
}

/// Places a post-only buy far below the market, watches it on the user
/// stream, then cancels it. Runs on testnet, or on production with
/// `ARRAKIS_LIVE_ORDERS=1`. Without enough quote balance it checks that the
/// exchange refuses the order instead.
#[tokio::test]
#[ignore = "network, credentials, places orders"]
async fn order_roundtrip() {
    let Some(ex) = private_exchange() else { return };
    run_order_roundtrip(ex, live_symbol()).await;
}

/// `order_roundtrip` on the cross margin account, with `NO_SIDE_EFFECT`
/// (nothing is borrowed). Symbol: `ARRAKIS_LIVE_MARGIN_SYMBOL`, default
/// BTCUSDC.
#[tokio::test]
#[ignore = "network, credentials, places orders"]
async fn margin_order_roundtrip() {
    let Some(ex) = private_exchange_for(CROSS_MARGIN) else {
        return;
    };
    run_order_roundtrip(ex, margin_symbol()).await;
}

async fn run_order_roundtrip(ex: Binance, symbol: Symbol) {
    if !opted_in("ARRAKIS_LIVE_ORDERS") {
        eprintln!("skipped: places orders; set ARRAKIS_LIVE_ORDERS=1 (or BINANCE_TESTNET=true)");
        return;
    }
    let (market, last) = market_and_price(&ex, &symbol).await;
    let request = resting_buy(&market, last);
    let price = request.kind.price().unwrap();
    let notional = price * request.quantity;

    let free = free_balance(&ex, &market.quote_currency).await;
    if free < notional.get() {
        match ex.submit_order(&request).await {
            Err(ExchangeError::Rejected {
                code: Some(-2010),
                message,
            }) => {
                println!(
                    "{} {free} < {notional} needed: exchange refused the order as expected ({message}); \
                     fund the account to run the full roundtrip",
                    market.quote_currency
                );
                return;
            }
            other => panic!("expected -2010 insufficient balance, got {other:?}"),
        }
    }

    let preexisting = ex.query_open_orders(&symbol).await.unwrap();
    let (mut rx, stream_task) = start_user_stream(&ex).await;
    let order = ex.submit_order(&request).await.unwrap();
    assert_eq!(order.status, OrderStatus::New);
    assert_eq!(order.kind.price(), Some(price));
    assert_eq!(order.client_order_id, request.client_order_id);

    let id = order.order_id;
    let open = ex.query_open_orders(&symbol).await.unwrap();
    assert!(
        open.iter().any(|o| o.order_id == id),
        "new order is listed as open"
    );
    wait_for(&mut rx, 10, "order New on user stream", |e| {
        matches!(e, Event::Account { event: AccountEvent::Order(o), .. } if o.order_id == id && o.status == OrderStatus::New)
    })
    .await;

    ex.cancel_order(&symbol, &id).await.unwrap();
    wait_for(&mut rx, 10, "order Canceled on user stream", |e| {
        matches!(e, Event::Account { event: AccountEvent::Order(o), .. } if o.order_id == id && o.status == OrderStatus::Canceled)
    })
    .await;
    // Only safe to cancel-all when the account had no other open orders.
    if preexisting.is_empty() {
        assert!(ex.cancel_all_orders(&symbol).await.unwrap().is_empty());
    }

    drop(rx);
    timeout(Duration::from_secs(5), stream_task)
        .await
        .expect("stream stops")
        .unwrap();
}

/// Market-buys about 1.2× the minimum notional, then sells it back, and
/// checks fills arrive on the user stream with their client order id.
/// Costs two taker fees plus the spread. Runs on testnet, or on production
/// with `ARRAKIS_LIVE_FILLS=1`; skipped without enough quote balance.
#[tokio::test]
#[ignore = "network, credentials, trades real funds"]
async fn fill_roundtrip() {
    let Some(ex) = private_exchange() else { return };
    run_fill_roundtrip(ex, live_symbol()).await;
}

/// `fill_roundtrip` on the cross margin account, with `NO_SIDE_EFFECT`
/// (nothing is borrowed).
#[tokio::test]
#[ignore = "network, credentials, trades real funds"]
async fn margin_fill_roundtrip() {
    let Some(ex) = private_exchange_for(CROSS_MARGIN) else {
        return;
    };
    run_fill_roundtrip(ex, margin_symbol()).await;
}

async fn run_fill_roundtrip(ex: Binance, symbol: Symbol) {
    if !opted_in("ARRAKIS_LIVE_FILLS") {
        eprintln!("skipped: trades real funds; set ARRAKIS_LIVE_FILLS=1 (or BINANCE_TESTNET=true)");
        return;
    }
    let (market, last) = market_and_price(&ex, &symbol).await;
    let quantity = market
        .trunc_quantity((market.min_notional * Decimal::new(12, 1)) / last + market.step_size);
    let needed = (last * quantity).get() * Decimal::new(11, 1);
    let free = free_balance(&ex, &market.quote_currency).await;
    if free < needed {
        eprintln!(
            "skipped: needs about {needed} {quote} free, have {free} {quote}",
            quote = market.quote_currency
        );
        return;
    }

    let (mut rx, stream_task) = start_user_stream(&ex).await;
    let buy = SubmitOrder::market(symbol.clone(), Side::Buy, quantity).with_client_order_id(
        format!("arrakis-it-buy-{}", std::process::id())
            .as_str()
            .into(),
    );
    let buy_id = ex.submit_order(&buy).await.unwrap().order_id;

    // Collect fills and the final order state. Nothing is asserted until
    // the position has been sold back, so a failed check never leaves
    // funds behind.
    let mut fills: Vec<(Quantity, Option<arrakis_types::ClientOrderId>)> = Vec::new();
    let mut base_fees = Decimal::ZERO;
    let mut filled: Option<Quantity> = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while filled.is_none_or(|executed| fills.iter().map(|(q, _)| *q).sum::<Quantity>() < executed) {
        let Ok(Some(ev)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            break;
        };
        match ev {
            Event::Account {
                event: AccountEvent::Trade(t),
                ..
            } if t.order_id == buy_id => {
                println!(
                    "buy fill {} @ {} fee {} {}",
                    t.quantity, t.price, t.fee, t.fee_currency
                );
                if t.fee_currency == market.base_currency {
                    base_fees += t.fee;
                }
                fills.push((t.quantity, t.client_order_id));
            }
            Event::Account {
                event: AccountEvent::Order(o),
                ..
            } if o.order_id == buy_id => {
                println!(
                    "buy order {:?}: executed {} of {}",
                    o.status, o.executed_quantity, o.quantity
                );
                if o.status == OrderStatus::Filled {
                    filled = Some(o.executed_quantity);
                }
            }
            _ => {}
        }
    }
    let bought: Quantity = fills.iter().map(|(q, _)| *q).sum();
    // Sell back whatever we hold from this buy, by the best count we have.
    let held = filled.unwrap_or(bought).max(bought);
    let sell_qty = market.trunc_quantity(held - Quantity::new(base_fees));
    if sell_qty >= market.min_quantity && !sell_qty.is_zero() {
        let sell = SubmitOrder::market(symbol.clone(), Side::Sell, sell_qty).with_client_order_id(
            format!("arrakis-it-sell-{}", std::process::id())
                .as_str()
                .into(),
        );
        let sell_id = ex.submit_order(&sell).await.unwrap().order_id;
        wait_for(&mut rx, 15, "sell Filled", |e| {
            matches!(e, Event::Account { event: AccountEvent::Order(o), .. } if o.order_id == sell_id && o.status == OrderStatus::Filled)
        })
        .await;
        println!(
            "sold back {sell_qty}; dust left: {}",
            held - sell_qty - Quantity::new(base_fees)
        );
    }

    let executed = filled.expect("buy order reported Filled");
    if executed != quantity {
        // Seen on cross margin: Binance occasionally books a market order
        // one step smaller than requested. arrakis tracks what the exchange
        // reports, so this is not an adapter error.
        println!("note: requested {quantity}, exchange executed {executed}");
    }
    assert_eq!(bought, executed, "fills add up to the executed quantity");
    assert!(
        fills.iter().all(|(_, id)| *id == buy.client_order_id),
        "every fill carries the client order id: {fills:?}"
    );

    drop(rx);
    timeout(Duration::from_secs(5), stream_task)
        .await
        .expect("stream stops")
        .unwrap();
}

// USDT-M futures. Read-only unless opted in; the opt-in tests place
// orders on the futures account (one-way mode).

const FUTURES: MarketType = MarketType::UsdtFutures;

/// `ARRAKIS_LIVE_FUTURES_SYMBOL`, default BTCUSDT.
fn futures_symbol() -> Symbol {
    Symbol::new(std::env::var("ARRAKIS_LIVE_FUTURES_SYMBOL").unwrap_or_else(|_| "BTCUSDT".into()))
}

/// A post-only (GTX) buy below the market but inside futures'
/// PERCENT_PRICE band (usually ±5%), worth 1.1× the minimum notional.
fn futures_resting_buy(market: &Market, last: Price) -> SubmitOrder {
    let factor = market
        .price_band
        .map_or(Decimal::new(96, 2), |b| b.bid_down + Decimal::new(1, 2));
    assert!(factor < Decimal::ONE, "band {:?}", market.price_band);
    let price = market.round_price(last * factor);
    let quantity = market
        .trunc_quantity((market.min_notional * Decimal::new(11, 1)) / price + market.step_size)
        .max(market.min_quantity);
    SubmitOrder::new(
        market.symbol.clone(),
        Side::Buy,
        OrderKind::Limit {
            price,
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        },
        quantity,
    )
    .with_client_order_id(
        format!("arrakis-itf-{}", std::process::id())
            .as_str()
            .into(),
    )
}

#[tokio::test]
#[ignore = "network"]
async fn futures_markets_klines_and_market_stream() {
    load_env();
    let ex = exchange_for(FUTURES, None);
    let symbol = futures_symbol();
    let (market, last) = market_and_price(&ex, &symbol).await;
    println!(
        "futures {symbol}: tick {} step {} min qty {} min notional {} band {:?}; last {last}",
        market.tick_size,
        market.step_size,
        market.min_quantity,
        market.min_notional,
        market.price_band
    );
    assert_eq!(market.market_type, FUTURES);

    let (tx, mut rx) = mpsc::channel(256);
    let sink = EventSink::new(SessionId::new("binance-futures"), StreamKind::Market, tx);
    let subs = vec![
        Subscription::BookTicker {
            symbol: symbol.clone(),
        },
        Subscription::Trade {
            symbol: symbol.clone(),
        },
        Subscription::KLine {
            symbol: symbol.clone(),
            interval: Interval::M1,
        },
    ];
    let streamer = ex.clone();
    let task = tokio::spawn(async move { streamer.run_market_stream(subs, sink).await });
    for (what, pred) in [
        (
            "book ticker",
            (|e: &Event| {
                matches!(
                    e,
                    Event::Market {
                        event: MarketEvent::BookTicker(_),
                        ..
                    }
                )
            }) as fn(&Event) -> bool,
        ),
        ("trade", |e: &Event| {
            matches!(
                e,
                Event::Market {
                    event: MarketEvent::Trade(_),
                    ..
                }
            )
        }),
        ("kline", |e: &Event| {
            matches!(
                e,
                Event::Market {
                    event: MarketEvent::KLine(_),
                    ..
                }
            )
        }),
    ] {
        wait_for(&mut rx, 20, what, pred).await;
    }
    drop(rx);
    timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops when sink closes")
        .unwrap();
}

#[tokio::test]
#[ignore = "network"]
async fn futures_depth_stream_keeps_a_book_in_sync() {
    load_env();
    run_depth_sync(
        exchange_for(MarketType::UsdtFutures, None),
        futures_symbol(),
        20,
    )
    .await;
}

#[tokio::test]
#[ignore = "network, credentials"]
async fn futures_balances_open_orders_and_validate() {
    let Some(ex) = private_exchange_for(FUTURES) else {
        return;
    };
    for b in ex.query_balances().await.unwrap().values() {
        println!(
            "futures {}: available {} locked {}",
            b.currency, b.available, b.locked
        );
    }
    let symbol = futures_symbol();
    let orders = ex.query_open_orders(&symbol).await.unwrap();
    assert!(orders.iter().all(|o| o.market_type == FUTURES));
    println!("{} open futures {symbol} orders", orders.len());

    // The futures test endpoint: signed POST and filters, nothing placed.
    let (market, last) = market_and_price(&ex, &symbol).await;
    let order = futures_resting_buy(&market, last);
    ex.validate_order(&order)
        .await
        .expect("a valid order passes the futures test endpoint");
    let mut bad = order;
    bad.quantity = market.step_size / Decimal::TEN;
    match ex.validate_order(&bad).await {
        Err(ExchangeError::Rejected { code, message }) => {
            println!("filter rejection {code:?}: {message}")
        }
        other => panic!("expected a rejection, got {other:?}"),
    }

    // Signed DELETE: order id 1 is never ours.
    match ex.cancel_order(&symbol, &OrderId::from(1)).await {
        Err(ExchangeError::Rejected {
            code: Some(-2011), ..
        }) => {}
        other => panic!("expected -2011 unknown order, got {other:?}"),
    }
}

#[tokio::test]
#[ignore = "network, credentials"]
async fn futures_user_stream_subscribes() {
    let Some(ex) = private_exchange_for(FUTURES) else {
        return;
    };
    let (mut rx, task) = start_user_stream(&ex).await;
    // Binance ends a /private stream at once (listenKeyExpired) when the
    // request is wrong; make sure it stays up.
    let quiet = timeout(Duration::from_secs(5), async {
        loop {
            match rx.recv().await {
                Some(Event::Connection { state, .. }) if state != ConnectionState::Connected => {
                    return state;
                }
                Some(_) => {}
                None => return ConnectionState::Disconnected,
            }
        }
    })
    .await;
    assert!(quiet.is_err(), "user stream dropped: {quiet:?}");
    drop(rx);
    timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops when sink closes")
        .unwrap();
}

/// A post-only (GTX) buy a few percent below the market, seen on the user
/// stream, then canceled. Needs `ARRAKIS_LIVE_ORDERS=1`. Without enough
/// margin it checks that Binance refuses the order instead.
#[tokio::test]
#[ignore = "network, credentials, places orders"]
async fn futures_order_roundtrip() {
    let Some(ex) = private_exchange_for(FUTURES) else {
        return;
    };
    if !opted_in("ARRAKIS_LIVE_ORDERS") {
        eprintln!("skipped: places orders; set ARRAKIS_LIVE_ORDERS=1");
        return;
    }
    let symbol = futures_symbol();
    let (market, last) = market_and_price(&ex, &symbol).await;
    let request = futures_resting_buy(&market, last);
    let (mut rx, stream_task) = start_user_stream(&ex).await;
    let order = match ex.submit_order(&request).await {
        Ok(order) => order,
        // -2019: margin is insufficient.
        Err(ExchangeError::Rejected {
            code: Some(-2019),
            message,
        }) => {
            println!("refused for margin as expected ({message}); fund the futures wallet");
            return;
        }
        Err(e) => panic!("submit: {e:?}"),
    };
    assert_eq!(order.status, OrderStatus::New);
    assert_eq!(order.client_order_id, request.client_order_id);
    let id = order.order_id;
    wait_for(&mut rx, 10, "order New on user stream", |e| {
        matches!(e, Event::Account { event: AccountEvent::Order(o), .. } if o.order_id == id && o.status == OrderStatus::New)
    })
    .await;
    assert!(
        ex.query_open_orders(&symbol)
            .await
            .unwrap()
            .iter()
            .any(|o| o.order_id == id)
    );
    ex.cancel_order(&symbol, &id).await.unwrap();
    wait_for(&mut rx, 10, "order Canceled on user stream", |e| {
        matches!(e, Event::Account { event: AccountEvent::Order(o), .. } if o.order_id == id && o.status == OrderStatus::Canceled)
    })
    .await;
    drop(rx);
    timeout(Duration::from_secs(5), stream_task)
        .await
        .expect("stream stops")
        .unwrap();
}

/// Market-buys the minimum size, then closes it with a reduce-only market
/// sell, checking fills on the user stream. Costs two taker fees plus the
/// spread. Needs `ARRAKIS_LIVE_FILLS=1`. Run it on a symbol where the
/// account holds no short position: the buy would reduce that short and
/// the reduce-only sell would then be refused.
#[tokio::test]
#[ignore = "network, credentials, trades real funds"]
async fn futures_fill_roundtrip() {
    let Some(ex) = private_exchange_for(FUTURES) else {
        return;
    };
    if !opted_in("ARRAKIS_LIVE_FILLS") {
        eprintln!("skipped: trades real funds; set ARRAKIS_LIVE_FILLS=1");
        return;
    }
    let symbol = futures_symbol();
    let (market, last) = market_and_price(&ex, &symbol).await;
    let quantity = market
        .trunc_quantity((market.min_notional * Decimal::new(11, 1)) / last + market.step_size)
        .max(market.min_quantity);
    let (mut rx, stream_task) = start_user_stream(&ex).await;
    let buy = SubmitOrder::market(symbol.clone(), Side::Buy, quantity).with_client_order_id(
        format!("arrakis-itf-buy-{}", std::process::id())
            .as_str()
            .into(),
    );
    let buy_id = match ex.submit_order(&buy).await {
        Ok(o) => o.order_id,
        Err(ExchangeError::Rejected {
            code: Some(-2019),
            message,
        }) => {
            eprintln!("skipped: margin insufficient ({message})");
            return;
        }
        Err(e) => panic!("submit: {e:?}"),
    };
    // Collect, then close before asserting anything.
    let mut bought = Quantity::ZERO;
    let mut filled = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while filled.is_none_or(|executed| bought < executed) {
        let Ok(Some(ev)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            break;
        };
        match ev {
            Event::Account {
                event: AccountEvent::Trade(t),
                ..
            } if t.order_id == buy_id => {
                println!(
                    "buy fill {} @ {} fee {} {}",
                    t.quantity, t.price, t.fee, t.fee_currency
                );
                bought += t.quantity;
            }
            Event::Account {
                event: AccountEvent::Order(o),
                ..
            } if o.order_id == buy_id && o.status == OrderStatus::Filled => {
                filled = Some(o.executed_quantity);
            }
            _ => {}
        }
    }
    let held = filled.unwrap_or(bought).max(bought);
    if !held.is_zero() {
        let close = SubmitOrder::market(symbol.clone(), Side::Sell, held).with_reduce_only(true);
        let close_id = ex.submit_order(&close).await.unwrap().order_id;
        wait_for(&mut rx, 15, "close Filled", |e| {
            matches!(e, Event::Account { event: AccountEvent::Order(o), .. } if o.order_id == close_id && o.status == OrderStatus::Filled && o.reduce_only)
        })
        .await;
        println!("closed {held} reduce-only");
    }
    assert_eq!(
        Some(bought),
        filled,
        "fills add up to the executed quantity"
    );
    drop(rx);
    timeout(Duration::from_secs(5), stream_task)
        .await
        .expect("stream stops")
        .unwrap();
}
