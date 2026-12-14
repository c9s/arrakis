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
//! Safety: against production these tests are read-only. Tests that place
//! orders run only when `BINANCE_TESTNET=true`.

use std::path::PathBuf;
use std::time::Duration;

use arrakis_exchange::{Credentials, EventSink, ExchangeApi, KLineQuery};
use arrakis_exchange_binance::{Binance, BinanceConfig};
use arrakis_types::{
    AccountEvent, ConnectionState, Decimal, Event, Interval, MarketEvent, MarketType, OrderKind,
    OrderStatus, SessionId, Side, SubmitOrder, Subscription, Symbol, TimeInForce,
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
        .with_env_filter("info")
        .with_test_writer()
        .try_init();
}

fn testnet() -> bool {
    std::env::var("BINANCE_TESTNET").is_ok_and(|v| v == "true" || v == "1")
}

fn exchange(credentials: Option<Credentials>) -> Binance {
    Binance::new(BinanceConfig {
        market_type: MarketType::Spot,
        testnet: testnet(),
        credentials,
    })
    .unwrap()
}

fn private_exchange() -> Option<Binance> {
    load_env();
    match Credentials::from_env("BINANCE") {
        Some(c) => Some(exchange(Some(c))),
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
    let sink = EventSink::new(SessionId::new("binance"), tx);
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
    let sink = EventSink::new(SessionId::new("binance"), tx);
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

/// Places a post-only buy far below the market, watches it arrive on the
/// user stream, then cancels it. Testnet only.
#[tokio::test]
#[ignore = "network, credentials, testnet"]
async fn testnet_order_roundtrip() {
    let Some(ex) = private_exchange() else { return };
    if !testnet() {
        eprintln!("skipped: places orders, set BINANCE_TESTNET=true with testnet keys");
        return;
    }
    let symbol = btcusdt();
    let market = ex
        .query_markets()
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.symbol == symbol)
        .unwrap();
    let last = ex
        .query_klines(
            &symbol,
            Interval::M1,
            KLineQuery {
                limit: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .pop()
        .unwrap()
        .close;
    // Half the market price: never fills. Quantity: twice the minimum notional.
    let price = market.round_price(last * Decimal::new(5, 1));
    let quantity =
        market.trunc_quantity((market.min_notional * Decimal::TWO) / price + market.step_size);
    market.check(price, quantity).unwrap();

    let (tx, mut rx) = mpsc::channel(64);
    let sink = EventSink::new(SessionId::new("binance"), tx);
    let streamer = ex.clone();
    let stream_task = tokio::spawn(async move { streamer.run_user_stream(sink).await });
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

    let request = SubmitOrder::new(
        symbol.clone(),
        Side::Buy,
        OrderKind::Limit {
            price,
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        },
        quantity,
    )
    .with_client_order_id(format!("arrakis-it-{}", std::process::id()).as_str().into());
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

    ex.cancel_order(&symbol, id).await.unwrap();
    wait_for(&mut rx, 10, "order Canceled on user stream", |e| {
        matches!(e, Event::Account { event: AccountEvent::Order(o), .. } if o.order_id == id && o.status == OrderStatus::Canceled)
    })
    .await;
    // Nothing left to cancel: must succeed with an empty list, not error.
    let leftover = ex.cancel_all_orders(&symbol).await.unwrap();
    assert!(!leftover.contains(&id), "{leftover:?}");

    drop(rx);
    timeout(Duration::from_secs(5), stream_task)
        .await
        .expect("stream stops when sink closes")
        .unwrap();
}
