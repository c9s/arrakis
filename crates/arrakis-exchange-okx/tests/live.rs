//! Live tests against OKX production. Public endpoints and the market
//! stream always; private ones only with `OKX_API_KEY`, `OKX_API_SECRET`
//! and `OKX_API_PASSPHRASE`. Never places orders.
//!
//! ```sh
//! cargo test -p arrakis-exchange-okx --test live -- --ignored --nocapture
//! ```

use std::path::PathBuf;
use std::time::Duration;

use arrakis_exchange::{Credentials, EventSink, KLineQuery, prelude::*};
use arrakis_exchange_okx::{Okx, OkxConfig};
use std::cmp::Reverse;
use std::collections::BTreeMap;

use arrakis_types::{
    BookUpdate, Event, Interval, MarketEvent, MarketType, SessionId, StreamKind, Subscription,
    Symbol, Timestamp,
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
#[ignore = "network"]
async fn market_stream_depth_and_ticker() {
    let ex = okx(MarketType::Spot);
    let symbol = Symbol::new("BTCUSDT");
    let subs = vec![
        Subscription::Depth {
            symbol: symbol.clone(),
        },
        Subscription::Ticker { symbol },
    ];
    for sub in &subs {
        ex.check_subscription(sub).unwrap();
    }
    let (tx, mut rx) = mpsc::channel(4096);
    let sink = EventSink::new(SessionId::new("okx"), StreamKind::Market, tx);
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });

    // The book as a consumer keeps it, to check it stays crossed-free.
    let mut bids: BTreeMap<Reverse<_>, _> = BTreeMap::new();
    let mut asks = BTreeMap::new();
    let (mut snapshots, mut deltas, mut stale, mut tickers) = (0, 0, 0, 0);
    let mut max_depth = (0, 0);
    let mut last_id = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while deltas < 100 || tickers == 0 {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("timed out: snapshots={snapshots} deltas={deltas} tickers={tickers}");
        };
        let Event::Market { event, .. } = event else {
            continue;
        };
        match event {
            MarketEvent::Book(BookUpdate::Snapshot(b)) => {
                snapshots += 1;
                println!(
                    "snapshot: {} bids, {} asks, id {}, best {} / {}",
                    b.bids.len(),
                    b.asks.len(),
                    b.update_id,
                    b.bids[0].price,
                    b.asks[0].price
                );
                bids = b
                    .bids
                    .iter()
                    .map(|l| (Reverse(l.price), l.quantity))
                    .collect();
                asks = b.asks.iter().map(|l| (l.price, l.quantity)).collect();
                last_id = b.update_id;
            }
            MarketEvent::Book(BookUpdate::Delta(d)) => {
                assert!(snapshots > 0, "a delta before the snapshot");
                assert!(d.update_id > last_id, "ids increase");
                last_id = d.update_id;
                deltas += 1;
                for l in &d.bids {
                    if l.quantity.is_zero() {
                        bids.remove(&Reverse(l.price));
                    } else {
                        bids.insert(Reverse(l.price), l.quantity);
                    }
                }
                for l in &d.asks {
                    if l.quantity.is_zero() {
                        asks.remove(&l.price);
                    } else {
                        asks.insert(l.price, l.quantity);
                    }
                }
                let (Reverse(bid), ask) =
                    (bids.keys().next().unwrap(), asks.keys().next().unwrap());
                assert!(bid < ask, "crossed book: {bid} >= {ask}");
                max_depth = (max_depth.0.max(bids.len()), max_depth.1.max(asks.len()));
            }
            MarketEvent::Book(BookUpdate::Stale { .. }) => stale += 1,
            MarketEvent::Ticker(t) => {
                if tickers == 0 {
                    println!(
                        "ticker: open {} high {} low {} last {} volume {} quote volume {} at {}",
                        t.open, t.high, t.low, t.last, t.volume, t.quote_volume, t.updated_at
                    );
                    assert!(t.low <= t.last && t.last <= t.high);
                    assert!(!t.volume.is_zero() && !t.quote_volume.is_zero());
                }
                tickers += 1;
            }
            _ => {}
        }
    }
    println!(
        "{snapshots} snapshot(s), {deltas} deltas, {stale} stale, {tickers} tickers; \
         largest book {} bids / {} asks",
        max_depth.0, max_depth.1
    );
    assert_eq!((snapshots, stale), (1, 0));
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
