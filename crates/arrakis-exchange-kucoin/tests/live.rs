//! Live tests against KuCoin production. Public endpoints only unless
//! `KUCOIN_API_KEY`, `KUCOIN_API_SECRET` and `KUCOIN_API_PASSPHRASE` are
//! set; never places orders.
//!
//! ```sh
//! cargo test -p arrakis-exchange-kucoin --test live -- --ignored --nocapture
//! ```

use std::time::Duration;

use arrakis_exchange::{Credentials, EventSink, KLineQuery, prelude::*};
use arrakis_exchange_kucoin::{Kucoin, KucoinConfig};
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

fn credentials() -> Option<(Credentials, String)> {
    load_env();
    let credentials = Credentials::from_env("KUCOIN")?;
    let passphrase = std::env::var("KUCOIN_API_PASSPHRASE")
        .ok()
        .filter(|p| !p.is_empty())?;
    Some((credentials, passphrase))
}

fn kucoin() -> Kucoin {
    let (credentials, passphrase) = credentials().unzip();
    Kucoin::new(KucoinConfig::new(MarketType::Spot, credentials, passphrase)).unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = kucoin();
    let markets = ex.query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDT")
        .expect("BTCUSDT listed");
    println!(
        "{} markets; BTCUSDT ({}) tick {} step {} min qty {} min notional {}",
        markets.len(),
        btc.local_symbol,
        btc.tick_size,
        btc.step_size,
        btc.min_quantity,
        btc.min_notional
    );
    assert_eq!(btc.local_symbol, "BTC-USDT");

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
    println!(
        "{} 1m klines, last {} close {} closed {}",
        klines.len(),
        last.start_time,
        last.close,
        last.closed
    );
    let age = Timestamp::now().saturating_since(last.start_time);
    assert!(
        age < Duration::from_secs(5 * 60),
        "recent klines, last is {age:?} old"
    );

    // A window in the past, from a start time.
    let start = Timestamp::now() - Duration::from_secs(24 * 3600);
    let hourly = ex
        .query_klines(
            &btc.symbol,
            Interval::H1,
            KLineQuery {
                start: Some(start),
                end: None,
                limit: Some(5),
            },
        )
        .await
        .unwrap();
    assert_eq!(hourly.len(), 5);
    assert!(
        hourly
            .iter()
            .all(|k| k.closed && k.start_time >= start - Duration::from_secs(3600))
    );
}

#[tokio::test]
#[ignore = "network"]
async fn market_stream_delivers_ticker_trades_and_klines() {
    let ex = kucoin();
    let symbol = Symbol::new("BTCUSDT");
    let (tx, mut rx) = mpsc::channel(256);
    let sink = EventSink::new(SessionId::new("kucoin"), StreamKind::Market, tx);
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
    let (mut connected, mut ticker, mut kline, mut trade) = (false, false, false, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    while !(connected && ticker && kline && trade) {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("timed out: connected={connected} ticker={ticker} kline={kline} trade={trade}");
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
                assert_eq!(k.interval, Interval::M1);
                kline = true;
            }
            Event::Market {
                event: MarketEvent::Trade(t),
                ..
            } if !trade => {
                println!("trade {} {} @ {}", t.taker_side, t.quantity, t.price);
                trade = true;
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
#[ignore = "network, needs KUCOIN_API_KEY"]
async fn private_balances_open_orders_and_user_stream() {
    if credentials().is_none() {
        eprintln!("skipped: KUCOIN_API_KEY / KUCOIN_API_SECRET / KUCOIN_API_PASSPHRASE not set");
        return;
    }
    let ex = kucoin();
    let balances = ex.query_balances().await.unwrap();
    println!("{} non-zero balances", balances.len());
    let open = ex.query_open_orders(&Symbol::new("BTCUSDT")).await.unwrap();
    println!("{} open BTCUSDT orders", open.len());
    let (tx, mut rx) = mpsc::channel(64);
    let sink = EventSink::new(SessionId::new("kucoin"), StreamKind::User, tx);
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

/// KuCoin never marks a candle closed; the adapter closes one when the next
/// starts. Takes up to a minute and a bit.
#[tokio::test]
#[ignore = "network, slow"]
async fn market_stream_closes_klines() {
    let ex = kucoin();
    let (tx, mut rx) = mpsc::channel(256);
    let sink = EventSink::new(SessionId::new("kucoin"), StreamKind::Market, tx);
    let subs = vec![Subscription::KLine {
        symbol: Symbol::new("BTCUSDT"),
        interval: Interval::M1,
    }];
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    loop {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("no closed kline within 90 s");
        };
        if let Event::Market {
            event: MarketEvent::KLine(k),
            ..
        } = event
            && k.closed
        {
            println!("closed kline {} close {}", k.start_time, k.close);
            assert!(k.end_time < Timestamp::now());
            break;
        }
    }
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops")
        .unwrap();
}

/// Order book depth (level2 changes on the top-100 snapshot) and 24h
/// tickers on the public stream, no key. Runs 30 s, or
/// `KUCOIN_LIVE_SECS`; `RUST_LOG=arrakis_exchange=debug,arrakis_exchange_kucoin=debug`
/// shows snapshot fetches, refreshes and gaps.
#[tokio::test]
#[ignore = "network, slow"]
async fn market_stream_depth_and_ticker() {
    use std::collections::{BTreeMap, HashMap};

    use arrakis_types::{BookUpdate, Price, PriceLevel, Quantity};

    #[derive(Default)]
    struct Book {
        bids: BTreeMap<Price, Quantity>,
        asks: BTreeMap<Price, Quantity>,
        last_id: u64,
        snapshots: u32,
        deltas: u32,
        stale: u32,
        crossed: u32,
    }
    fn merge(book: &mut BTreeMap<Price, Quantity>, levels: &[PriceLevel]) {
        for l in levels {
            if l.quantity.is_zero() {
                book.remove(&l.price);
            } else {
                book.insert(l.price, l.quantity);
            }
        }
    }

    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .with_test_writer()
        .try_init();
    let secs: u64 = std::env::var("KUCOIN_LIVE_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(30);
    let ex = kucoin();
    let btc = Symbol::new("BTCUSDT");
    let subs = vec![
        Subscription::Depth {
            symbol: btc.clone(),
        },
        Subscription::Depth {
            symbol: Symbol::new("ETHUSDT"),
        },
        Subscription::Ticker { symbol: btc },
    ];
    for sub in &subs {
        ex.check_subscription(sub).unwrap();
    }
    let (tx, mut rx) = mpsc::channel(4096);
    let sink = EventSink::new(SessionId::new("kucoin"), StreamKind::Market, tx);
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });

    let mut books: HashMap<Symbol, Book> = HashMap::new();
    let mut tickers = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    while let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await {
        let Event::Market { event, .. } = event else {
            continue;
        };
        match event {
            MarketEvent::Book(BookUpdate::Snapshot(levels)) => {
                let book = books.entry(levels.symbol.clone()).or_default();
                println!(
                    "{} snapshot {}: {} bids, {} asks",
                    levels.symbol,
                    levels.update_id,
                    levels.bids.len(),
                    levels.asks.len()
                );
                book.snapshots += 1;
                book.bids.clear();
                book.asks.clear();
                merge(&mut book.bids, &levels.bids);
                merge(&mut book.asks, &levels.asks);
                book.last_id = levels.update_id;
            }
            MarketEvent::Book(BookUpdate::Delta(levels)) => {
                let book = books.entry(levels.symbol.clone()).or_default();
                assert!(book.snapshots > 0, "delta before a snapshot");
                assert!(levels.update_id > book.last_id, "update ids increase");
                book.last_id = levels.update_id;
                book.deltas += 1;
                merge(&mut book.bids, &levels.bids);
                merge(&mut book.asks, &levels.asks);
                if let (Some((bid, _)), Some((ask, _))) =
                    (book.bids.last_key_value(), book.asks.first_key_value())
                    && bid >= ask
                {
                    book.crossed += 1;
                }
            }
            MarketEvent::Book(BookUpdate::Stale { symbol }) => {
                books.entry(symbol).or_default().stale += 1;
            }
            MarketEvent::Ticker(t) => {
                if tickers == 0 {
                    println!(
                        "ticker open {} high {} low {} last {} vol {} quote vol {} window {}..{}",
                        t.open,
                        t.high,
                        t.low,
                        t.last,
                        t.volume,
                        t.quote_volume,
                        t.window_start,
                        t.updated_at
                    );
                    assert!(t.low <= t.last && t.last <= t.high);
                    assert!(!t.volume.is_zero() && !t.quote_volume.is_zero());
                }
                tickers += 1;
            }
            _ => {}
        }
    }
    println!("{tickers} tickers");
    assert!(tickers > 0, "a ticker");
    assert_eq!(books.len(), 2, "both books");
    for (symbol, book) in &books {
        println!(
            "{symbol}: {} snapshots, {} deltas, {} stale, {} crossed; book now {} bids, {} asks",
            book.snapshots,
            book.deltas,
            book.stale,
            book.crossed,
            book.bids.len(),
            book.asks.len()
        );
        assert!(book.snapshots >= 1, "a snapshot");
        assert!(book.deltas > 0, "deltas");
        assert_eq!(book.stale, 0, "no gaps");
        assert_eq!(book.crossed, 0, "never crossed");
    }
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops")
        .unwrap();
}
