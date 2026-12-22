//! Live tests against Backpack production. Public endpoints only unless
//! `BACKPACK_API_KEY` / `BACKPACK_API_SECRET` are set (from the environment,
//! `$ARRAKIS_ENV_FILE`, or `.env.local` at the workspace root); never places
//! orders.
//!
//! ```sh
//! cargo test -p arrakis-exchange-backpack --test live -- --ignored --nocapture
//! ```

use std::time::Duration;

use arrakis_exchange::{Credentials, EventSink, ExchangeApi, KLineQuery};
use arrakis_exchange_backpack::{Backpack, BackpackConfig};
use arrakis_types::{
    BookUpdate, Event, ExchangeError, Interval, MarketEvent, MarketType, OrderId, SessionId,
    StreamKind, Subscription, Symbol, Timestamp,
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
    Credentials::from_env("BACKPACK")
}

fn backpack() -> Backpack {
    Backpack::new(BackpackConfig::new(MarketType::Spot, credentials())).unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = backpack();
    let markets = ex.query_markets().await.unwrap();
    let sol = markets
        .iter()
        .find(|m| m.symbol.as_str() == "SOLUSDC")
        .expect("SOLUSDC listed");
    println!(
        "{} markets; SOLUSDC ({}) tick {} step {} min qty {}",
        markets.len(),
        sol.local_symbol,
        sol.tick_size,
        sol.step_size,
        sol.min_quantity
    );

    let recent = ex
        .query_klines(
            &sol.symbol,
            Interval::M1,
            KLineQuery {
                limit: Some(10),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!recent.is_empty() && recent.len() <= 10, "{}", recent.len());
    let last = recent.last().unwrap();
    println!(
        "last 1m kline {} close {} closed {}",
        last.start_time, last.close, last.closed
    );
    let age = Timestamp::now().saturating_since(last.start_time);
    assert!(
        age < Duration::from_secs(10 * 60),
        "recent klines, last is {age:?} old"
    );

    // A forward page from a day ago starts there.
    let start = Timestamp::now() - Duration::from_secs(24 * 3600);
    let page = ex
        .query_klines(
            &sol.symbol,
            Interval::H1,
            KLineQuery {
                start: Some(start),
                end: None,
                limit: Some(5),
            },
        )
        .await
        .unwrap();
    assert_eq!(page.len(), 5);
    assert!(page[0].start_time.saturating_since(start) < Duration::from_secs(3600));
    assert!(page.iter().all(|k| k.closed));
    println!(
        "hourly page from {}: first {} last {}",
        start, page[0].start_time, page[4].start_time
    );
}

#[tokio::test]
#[ignore = "network"]
async fn market_stream_keeps_order_books_and_tickers() {
    let ex = backpack();
    let symbol = Symbol::new("BTCUSDC");
    let (tx, mut rx) = mpsc::channel(1024);
    let sink = EventSink::new(SessionId::new("backpack"), StreamKind::Market, tx);
    let subs = vec![
        Subscription::Depth {
            symbol: symbol.clone(),
        },
        Subscription::Ticker { symbol },
    ];
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });
    let (mut snapshot, mut deltas, mut ticker) = (false, 0, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !(snapshot && deltas >= 20 && ticker) {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("timed out: snapshot={snapshot} deltas={deltas} ticker={ticker}");
        };
        match event {
            Event::Market {
                event: MarketEvent::Book(update),
                ..
            } => match update {
                BookUpdate::Snapshot(l) => {
                    println!(
                        "snapshot id {} bids {} asks {}",
                        l.update_id,
                        l.bids.len(),
                        l.asks.len()
                    );
                    let best_bid = l.bids.iter().map(|b| b.price).max().unwrap();
                    let best_ask = l.asks.iter().map(|a| a.price).min().unwrap();
                    assert!(best_bid < best_ask);
                    snapshot = true;
                }
                BookUpdate::Delta(_) => {
                    assert!(snapshot, "a delta before the snapshot");
                    deltas += 1;
                }
                BookUpdate::Stale { .. } => panic!("order book went stale"),
            },
            Event::Market {
                event: MarketEvent::Ticker(t),
                ..
            } if !ticker => {
                println!(
                    "24h ticker open {} last {} volume {}",
                    t.open, t.last, t.volume
                );
                assert!(t.low <= t.last && t.last <= t.high);
                ticker = true;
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
async fn market_stream_delivers_book_ticker_and_trades() {
    let ex = backpack();
    let symbol = Symbol::new("SOLUSDC");
    let (tx, mut rx) = mpsc::channel(256);
    let sink = EventSink::new(SessionId::new("backpack"), StreamKind::Market, tx);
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
    let (mut connected, mut ticker, mut trade, mut kline) = (false, false, false, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !(connected && ticker && (trade || kline)) {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("timed out: connected={connected} ticker={ticker} trade={trade} kline={kline}");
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
                event: MarketEvent::Trade(t),
                ..
            } if !trade => {
                println!(
                    "trade {} {} @ {} ({:?})",
                    t.trade_id, t.quantity, t.price, t.taker_side
                );
                trade = true;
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
#[ignore = "network, needs BACKPACK_API_KEY"]
async fn private_balances_and_user_stream() {
    if credentials().is_none() {
        eprintln!("skipped: BACKPACK_API_KEY / BACKPACK_API_SECRET not set");
        return;
    }
    let ex = backpack();
    let balances = ex.query_balances().await.unwrap();
    println!("{} non-zero balances", balances.len());
    let (tx, mut rx) = mpsc::channel(64);
    let sink = EventSink::new(SessionId::new("backpack"), StreamKind::User, tx);
    let task = tokio::spawn(async move { ex.run_user_stream(sink).await });
    let event = tokio::time::timeout(Duration::from_secs(15), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(event, Event::Connection { .. }), "{event:?}");
    // A rejected signature arrives as an error frame and drops the
    // connection; give it a moment to show up as a second event.
    if let Ok(Some(next)) = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
        assert!(
            !matches!(next, Event::Connection { .. }),
            "connection dropped: {next:?}"
        );
    }
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops")
        .unwrap();
}

#[tokio::test]
#[ignore = "network, needs BACKPACK_API_KEY"]
async fn private_open_orders_and_unknown_cancel() {
    if credentials().is_none() {
        eprintln!("skipped: BACKPACK_API_KEY / BACKPACK_API_SECRET not set");
        return;
    }
    let ex = backpack();
    let symbol = Symbol::new("SOLUSDC");
    let open = ex.query_open_orders(&symbol).await.unwrap();
    println!("{} open SOLUSDC orders", open.len());
    assert!(open.iter().all(|o| o.symbol == symbol));

    // An id that was never ours: a signed DELETE the exchange refuses.
    let result = ex.cancel_order(&symbol, &OrderId::from(1)).await;
    println!("cancel unknown order: {result:?}");
    assert!(
        matches!(result, Err(ExchangeError::Rejected { .. })),
        "expected a rejection, got {result:?}"
    );
}
