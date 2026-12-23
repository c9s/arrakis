//! Live tests against MAX production. Public endpoints only unless
//! `MAX_API_KEY` / `MAX_API_SECRET` are set (from the environment,
//! `$ARRAKIS_ENV_FILE`, or `.env.local` at the workspace root); never places
//! orders.
//!
//! ```sh
//! cargo test -p arrakis-exchange-max --test live -- --ignored --nocapture
//! ```

use std::time::Duration;

use arrakis_exchange::{Credentials, EventSink, ExchangeApi, KLineQuery};
use arrakis_exchange_max::{Max, MaxConfig};
use arrakis_types::{
    Event, Interval, MarketEvent, MarketType, SessionId, StreamKind, Subscription, Symbol,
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
    Credentials::from_env("MAX")
}

fn max(market_type: MarketType) -> Max {
    Max::new(MaxConfig::new(market_type, credentials())).unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = max(MarketType::Spot);
    let markets = ex.query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDT")
        .expect("BTCUSDT listed");
    println!(
        "{} markets; BTCUSDT tick {} step {} min notional {}",
        markets.len(),
        btc.tick_size,
        btc.step_size,
        btc.min_notional
    );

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
    assert!(!klines.is_empty() && klines.len() <= 11, "{}", klines.len());
    let last = klines.last().unwrap();
    println!("last 1m kline {} close {}", last.start_time, last.close);
    assert!(last.start_time.saturating_since(klines[0].start_time) <= Duration::from_secs(11 * 60));
    let age = arrakis_types::Timestamp::now().saturating_since(last.start_time);
    assert!(
        age < Duration::from_secs(5 * 60),
        "recent klines, last is {age:?} old"
    );
}

#[tokio::test]
#[ignore = "network"]
async fn market_stream_delivers_book_trades_klines_and_tickers() {
    let ex = max(MarketType::Spot);
    let symbol = Symbol::new("BTCUSDT");
    let (tx, mut rx) = mpsc::channel(256);
    let sink = EventSink::new(SessionId::new("max"), StreamKind::Market, tx);
    let subs = vec![
        Subscription::BookTicker {
            symbol: symbol.clone(),
        },
        Subscription::KLine {
            symbol: symbol.clone(),
            interval: Interval::M1,
        },
        Subscription::Ticker {
            symbol: symbol.clone(),
        },
        Subscription::Trade { symbol },
    ];
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });
    let (mut connected, mut ticker, mut kline, mut day) = (false, false, false, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !(connected && ticker && kline && day) {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("timed out: connected={connected} ticker={ticker} kline={kline} day={day}");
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
                println!("kline {} {} close {}", k.interval, k.start_time, k.close);
                kline = true;
            }
            Event::Market {
                event: MarketEvent::Ticker(t),
                ..
            } if !day => {
                println!(
                    "24h ticker last {} high {} low {} volume {}",
                    t.last, t.high, t.low, t.volume
                );
                assert_eq!(t.symbol.as_str(), "BTCUSDT");
                assert!(t.low <= t.last && t.last <= t.high);
                day = true;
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
#[ignore = "network, needs MAX_API_KEY"]
async fn private_balances_and_user_stream() {
    if credentials().is_none() {
        eprintln!("skipped: MAX_API_KEY / MAX_API_SECRET not set");
        return;
    }
    let ex = max(MarketType::Spot);
    let balances = ex.query_balances().await.unwrap();
    println!("{} non-zero balances", balances.len());
    let (tx, mut rx) = mpsc::channel(64);
    let sink = EventSink::new(SessionId::new("max"), StreamKind::User, tx);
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
