//! Live tests against Bybit production. Public endpoints only unless
//! `BYBIT_API_KEY` / `BYBIT_API_SECRET` are set; never places orders.
//!
//! ```sh
//! cargo test -p arrakis-exchange-bybit --test live -- --ignored --nocapture
//! ```

use std::time::Duration;

use arrakis_exchange::{Credentials, EventSink, KLineQuery, prelude::*};
use arrakis_exchange_bybit::{Bybit, BybitConfig};
use arrakis_types::{
    BookUpdate, Event, Interval, MarketEvent, MarketType, SessionId, StreamKind, Subscription,
    Symbol,
};
use tokio::sync::mpsc;

fn bybit(market_type: MarketType) -> Bybit {
    Bybit::new(BybitConfig::new(
        market_type,
        Credentials::from_env("BYBIT"),
    ))
    .unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = bybit(MarketType::Spot);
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
async fn market_stream_delivers_book_trades_and_klines() {
    let ex = bybit(MarketType::Spot);
    let symbol = Symbol::new("BTCUSDT");
    let (tx, mut rx) = mpsc::channel(256);
    let sink = EventSink::new(SessionId::new("bybit"), StreamKind::Market, tx);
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
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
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
                println!("kline {} {} close {}", k.interval, k.start_time, k.close);
                kline = true;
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
#[ignore = "network"]
async fn market_stream_delivers_depth_and_tickers() {
    let ex = bybit(MarketType::Spot);
    let symbol = Symbol::new("BTCUSDT");
    let subs = vec![
        Subscription::Depth {
            symbol: symbol.clone(),
        },
        Subscription::Ticker {
            symbol: symbol.clone(),
        },
        // The top of book on its own topic, to check both stay correct.
        Subscription::BookTicker { symbol },
    ];
    for sub in &subs {
        ex.check_subscription(sub).unwrap();
    }
    let (tx, mut rx) = mpsc::channel(1024);
    let sink = EventSink::new(SessionId::new("bybit"), StreamKind::Market, tx);
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });
    let (mut snapshot, mut deltas, mut stale, mut tickers, mut tops) = (0, 0, 0, 0, 0);
    let mut last_id = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while snapshot == 0 || deltas < 100 || tickers == 0 {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("timed out: snapshot={snapshot} deltas={deltas} tickers={tickers}");
        };
        let Event::Market { event, .. } = event else {
            continue;
        };
        match event {
            MarketEvent::Book(BookUpdate::Snapshot(b)) => {
                println!(
                    "snapshot: {} bids, {} asks, best {} / {}, update id {}",
                    b.bids.len(),
                    b.asks.len(),
                    b.bids[0].price,
                    b.asks[0].price,
                    b.update_id
                );
                assert!(b.bids[0].price < b.asks[0].price);
                assert!(b.bids.len() > 100 && b.asks.len() > 100);
                last_id = b.update_id;
                snapshot += 1;
            }
            MarketEvent::Book(BookUpdate::Delta(b)) => {
                assert!(snapshot > 0, "delta before the snapshot");
                assert!(b.update_id > last_id, "{} after {last_id}", b.update_id);
                last_id = b.update_id;
                deltas += 1;
            }
            MarketEvent::Book(BookUpdate::Stale { .. }) => stale += 1,
            MarketEvent::Ticker(t) => {
                if tickers == 0 {
                    println!(
                        "ticker: open {} high {} low {} last {} volume {} quote {}",
                        t.open, t.high, t.low, t.last, t.volume, t.quote_volume
                    );
                    assert!(t.low <= t.last && t.last <= t.high);
                    assert!(!t.volume.is_zero() && !t.quote_volume.is_zero());
                }
                tickers += 1;
            }
            MarketEvent::BookTicker(t) => {
                assert!(t.bid.price < t.ask.price);
                tops += 1;
            }
            _ => {}
        }
    }
    println!(
        "{snapshot} snapshot, {deltas} deltas, {stale} stale, {tickers} tickers, {tops} book tickers"
    );
    assert_eq!((snapshot, stale), (1, 0));
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops")
        .unwrap();
}

#[tokio::test]
#[ignore = "network, needs BYBIT_API_KEY"]
async fn private_balances_and_user_stream() {
    if Credentials::from_env("BYBIT").is_none() {
        eprintln!("skipped: BYBIT_API_KEY / BYBIT_API_SECRET not set");
        return;
    }
    let ex = bybit(MarketType::Spot);
    let balances = ex.query_balances().await.unwrap();
    println!("{} non-zero balances", balances.len());
    let (tx, mut rx) = mpsc::channel(64);
    let sink = EventSink::new(SessionId::new("bybit"), StreamKind::User, tx);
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
