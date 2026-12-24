//! Live tests against Bitfinex production. Public endpoints only unless
//! `BITFINEX_API_KEY` / `BITFINEX_API_SECRET` are set (from the environment,
//! `$ARRAKIS_ENV_FILE`, or `.env.local` at the workspace root); never places
//! orders.
//!
//! ```sh
//! cargo test -p arrakis-exchange-bitfinex --test live -- --ignored --nocapture
//! ```

use std::time::Duration;

use arrakis_exchange::{Credentials, EventSink, ExchangeApi, KLineQuery};
use arrakis_exchange_bitfinex::{Bitfinex, BitfinexConfig};
use arrakis_types::{
    Event, Interval, MarketEvent, MarketType, SessionId, StreamKind, Subscription, Symbol,
    Timestamp,
};
use tokio::sync::mpsc;

/// Loads `$ARRAKIS_ENV_FILE`, else `.env.local` at the workspace root.
fn load_env() {
    let path = std::env::var_os("ARRAKIS_ENV_FILE")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| concat!(env!("CARGO_MANIFEST_DIR"), "/../../.env.local").into());
    let _ = dotenvy::from_path(path);
}

fn credentials() -> Option<Credentials> {
    load_env();
    Credentials::from_env("BITFINEX")
}

fn bitfinex() -> Bitfinex {
    Bitfinex::new(BitfinexConfig::new(MarketType::Spot, credentials())).unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = bitfinex();
    let markets = ex.query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDT")
        .expect("BTCUSDT listed");
    println!(
        "{} markets; BTCUSDT is {} with min {} max {}",
        markets.len(),
        btc.local_symbol,
        btc.min_quantity,
        btc.max_quantity
    );
    assert_eq!(btc.local_symbol, "tBTCUST");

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
    assert!(!klines.is_empty() && klines.len() <= 10, "{}", klines.len());
    assert!(klines.windows(2).all(|w| w[0].start_time < w[1].start_time));
    let last = klines.last().unwrap();
    println!("last 1m kline {} close {}", last.start_time, last.close);
    let age = Timestamp::now().saturating_since(last.start_time);
    assert!(
        age < Duration::from_secs(15 * 60),
        "recent klines, last is {age:?} old"
    );

    let start = Timestamp::now() - Duration::from_secs(24 * 3600);
    let hourly = ex
        .query_klines(
            &btc.symbol,
            Interval::H1,
            KLineQuery {
                start: Some(start),
                limit: Some(5),
                end: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(hourly.len(), 5);
    assert!(hourly[0].start_time >= start - Duration::from_secs(3600));
    assert!(hourly.iter().all(|k| k.closed));
    println!(
        "hourly from {}: first {} last {}",
        start, hourly[0].start_time, hourly[4].start_time
    );
}

#[tokio::test]
#[ignore = "network"]
async fn market_stream_delivers_book_trades_and_klines() {
    let ex = bitfinex();
    let symbol = Symbol::new("BTCUSD");
    let (tx, mut rx) = mpsc::channel(256);
    let sink = EventSink::new(SessionId::new("bitfinex"), StreamKind::Market, tx);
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
    let (mut connected, mut ticker, mut kline) = (false, false, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    while !(connected && ticker && kline) {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("timed out: connected={connected} ticker={ticker} kline={kline}");
        };
        match event {
            Event::Connection { .. } => connected = true,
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
                println!(
                    "kline {} {} close {} closed {}",
                    k.interval, k.start_time, k.close, k.closed
                );
                kline = true;
            }
            Event::Market {
                event: MarketEvent::Trade(t),
                ..
            } => {
                println!(
                    "trade {} {} {} @ {}",
                    t.trade_id, t.taker_side, t.quantity, t.price
                );
            }
            _ => {}
        }
    }
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops")
        .unwrap();
}

#[tokio::test]
#[ignore = "network, needs BITFINEX_API_KEY"]
async fn private_balances_and_user_stream() {
    if credentials().is_none() {
        eprintln!("skipped: BITFINEX_API_KEY / BITFINEX_API_SECRET not set");
        return;
    }
    let ex = bitfinex();
    let balances = ex.query_balances().await.unwrap();
    println!("{} non-zero balances", balances.len());
    let (tx, mut rx) = mpsc::channel(64);
    let sink = EventSink::new(SessionId::new("bitfinex"), StreamKind::User, tx);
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

/// Order book depth (with the top of book on the same channel) and the 24h
/// ticker. Every book update is checked against Bitfinex's checksum; a
/// mismatch would show here as a stale book.
#[tokio::test]
#[ignore = "network"]
async fn market_stream_delivers_checked_depth_and_tickers() {
    use arrakis_types::BookUpdate;
    let ex = bitfinex();
    let symbol = Symbol::new("BTCUSDT");
    ex.check_subscription(&Subscription::Depth {
        symbol: symbol.clone(),
    })
    .unwrap();
    let (tx, mut rx) = mpsc::channel(4096);
    let sink = EventSink::new(SessionId::new("bitfinex"), StreamKind::Market, tx);
    let subs = vec![
        Subscription::Depth {
            symbol: symbol.clone(),
        },
        Subscription::BookTicker {
            symbol: symbol.clone(),
        },
        Subscription::Ticker { symbol },
    ];
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });
    let (mut snapshot, mut deltas, mut stale, mut tops, mut ticker) = (None, 0, 0, 0, false);
    let end = tokio::time::Instant::now() + Duration::from_secs(45);
    while let Ok(Some(event)) = tokio::time::timeout_at(end, rx.recv()).await {
        let Event::Market { event, .. } = event else {
            continue;
        };
        match event {
            MarketEvent::Book(BookUpdate::Snapshot(b)) => {
                println!(
                    "snapshot {} bids {} asks, best {} / {}",
                    b.bids.len(),
                    b.asks.len(),
                    b.bids[0].price,
                    b.asks[0].price
                );
                assert!(b.bids[0].price < b.asks[0].price);
                snapshot = Some((b.bids.len(), b.asks.len()));
            }
            MarketEvent::Book(BookUpdate::Delta(_)) => deltas += 1,
            MarketEvent::Book(BookUpdate::Stale { .. }) => stale += 1,
            MarketEvent::BookTicker(_) => tops += 1,
            MarketEvent::Ticker(t) if !ticker => {
                println!(
                    "ticker open {} last {} high {} low {} volume {}",
                    t.open, t.last, t.high, t.low, t.volume
                );
                assert!(t.low <= t.last && t.last <= t.high);
                ticker = true;
            }
            _ => {}
        }
    }
    task.abort();
    println!("{deltas} deltas, {tops} top-of-book changes, {stale} stale");
    let (bids, asks) = snapshot.expect("a snapshot");
    assert!(bids > 100 && asks > 100, "deep book: {bids} / {asks}");
    assert!(deltas > 0 && tops > 0 && ticker);
    assert_eq!(stale, 0, "every checksum matched");
}
