//! Live tests against OKX production. Public endpoints and the market
//! stream always; private ones only with `OKX_API_KEY`, `OKX_API_SECRET`
//! and `OKX_API_PASSPHRASE`. Never places orders.
//!
//! ```sh
//! cargo test -p arrakis-exchange-okx --test live -- --ignored --nocapture
//! ```

use std::path::PathBuf;
use std::time::Duration;

use arrakis_exchange::{Credentials, EventSink, ExchangeApi, KLineQuery};
use arrakis_exchange_okx::{Okx, OkxConfig};
use arrakis_types::{
    Event, Interval, MarketEvent, MarketType, SessionId, StreamKind, Subscription, Symbol,
    Timestamp,
};
use tokio::sync::mpsc;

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

fn okx(market_type: MarketType) -> Okx {
    load_env();
    let credentials = Credentials::from_env("OKX");
    let passphrase = credentials
        .as_ref()
        .and_then(|_| std::env::var("OKX_API_PASSPHRASE").ok());
    Okx::new(OkxConfig::new(market_type, credentials, passphrase)).unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = okx(MarketType::Spot);
    let markets = ex.query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDT")
        .expect("BTCUSDT listed");
    println!(
        "{} spot markets; BTCUSDT tick {} step {} min qty {}",
        markets.len(),
        btc.tick_size,
        btc.step_size,
        btc.min_quantity
    );
    let margin = okx(MarketType::Margin { isolated: false })
        .query_markets()
        .await
        .unwrap();
    println!("{} margin markets", margin.len());
    assert!(margin.iter().any(|m| m.symbol.as_str() == "BTCUSDT"));

    let klines = ex
        .query_klines(
            &btc.symbol,
            Interval::M1,
            KLineQuery {
                limit: Some(10),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(klines.len(), 10);
    assert!(klines.windows(2).all(|w| w[0].start_time < w[1].start_time));
    let last = klines.last().unwrap();
    println!("last 1m kline {} close {}", last.start_time, last.close);
    let age = Timestamp::now().saturating_since(last.start_time);
    assert!(
        age < Duration::from_secs(5 * 60),
        "recent klines, last is {age:?} old"
    );

    // Beyond the 1440-bar recent window: the archive.
    let start = Timestamp::now() - Duration::from_secs(3 * 24 * 3600);
    let old = ex
        .query_klines(
            &btc.symbol,
            Interval::M1,
            KLineQuery {
                start: Some(start),
                limit: Some(150),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    println!(
        "{} archived 1m klines from {}",
        old.len(),
        old[0].start_time
    );
    assert_eq!(old.len(), 150);
    assert!(
        old[0].start_time >= start
            && old[0].start_time.saturating_since(start) < Duration::from_secs(60)
    );
    assert!(
        old.windows(2)
            .all(|w| w[1].start_time.saturating_since(w[0].start_time) == Duration::from_secs(60))
    );
}

#[tokio::test]
#[ignore = "network"]
async fn market_stream_delivers_book_trades_and_klines() {
    let ex = okx(MarketType::Spot);
    let symbol = Symbol::new("BTCUSDT");
    let (tx, mut rx) = mpsc::channel(1024);
    let sink = EventSink::new(SessionId::new("okx"), StreamKind::Market, tx);
    let subs = vec![
        Subscription::BookTicker {
            symbol: symbol.clone(),
        },
        Subscription::KLine {
            symbol: symbol.clone(),
            interval: Interval::M1,
        },
        Subscription::Trade { symbol },
    ];
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });
    let (mut connected, mut ticker, mut kline, mut trade) = (0, false, false, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    while !(connected >= 2 && ticker && kline && trade) {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("timed out: connected={connected} ticker={ticker} kline={kline} trade={trade}");
        };
        match event {
            Event::Connection { .. } => connected += 1,
            Event::Market {
                event: MarketEvent::BookTicker(t),
                ..
            } if !ticker => {
                println!("book ticker bid {} ask {}", t.bid.price, t.ask.price);
                assert!(t.bid.price < t.ask.price);
                ticker = true;
            }
            Event::Market {
                event: MarketEvent::KLine(k),
                ..
            } if !kline => {
                println!("kline {} {} close {}", k.interval, k.start_time, k.close);
                kline = true;
            }
            Event::Market {
                event: MarketEvent::Trade(t),
                ..
            } if !trade => {
                println!(
                    "trade {} {:?} {} @ {}",
                    t.trade_id, t.taker_side, t.quantity, t.price
                );
                trade = true;
            }
            _ => {}
        }
    }
    println!("both endpoints (public, business) connected");
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops")
        .unwrap();
}

#[tokio::test]
#[ignore = "network, needs OKX_API_KEY"]
async fn private_balances_orders_and_user_stream() {
    load_env();
    if Credentials::from_env("OKX").is_none() || std::env::var("OKX_API_PASSPHRASE").is_err() {
        eprintln!("skipped: OKX_API_KEY / OKX_API_SECRET / OKX_API_PASSPHRASE not set");
        return;
    }
    let ex = okx(MarketType::Spot);
    let balances = ex.query_balances().await.unwrap();
    println!("{} non-zero balances", balances.len());
    let open = ex.query_open_orders(&Symbol::new("BTCUSDT")).await.unwrap();
    println!("{} open BTCUSDT orders", open.len());
    let (tx, mut rx) = mpsc::channel(64);
    let sink = EventSink::new(SessionId::new("okx"), StreamKind::User, tx);
    let task = tokio::spawn(async move { ex.run_user_stream(sink).await });
    let event = tokio::time::timeout(Duration::from_secs(15), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(event, Event::Connection { .. }), "{event:?}");
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops")
        .unwrap();
}
