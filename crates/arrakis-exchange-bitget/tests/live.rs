//! Live tests against Bitget production. Public endpoints and the market
//! stream always; private reads only with `BITGET_API_KEY`,
//! `BITGET_API_SECRET` and `BITGET_API_PASSPHRASE`. Never places orders.
//!
//! Credentials are read from the environment, or from the file named by
//! `ARRAKIS_ENV_FILE`, else `.env.local` at the workspace root.
//!
//! ```sh
//! cargo test -p arrakis-exchange-bitget --test live -- --ignored --nocapture
//! ```

use std::path::PathBuf;
use std::time::Duration;

use arrakis_exchange::{EventSink, KLineQuery, prelude::*};
use arrakis_exchange_bitget::{Bitget, BitgetConfig};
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

fn config() -> BitgetConfig {
    load_env();
    BitgetConfig::from_env(MarketType::Spot, "BITGET")
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = Bitget::new(BitgetConfig::new(MarketType::Spot, None, None)).unwrap();
    let markets = ex.query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDT")
        .expect("BTCUSDT listed");
    println!(
        "{} markets; BTCUSDT tick {} step {} min qty {} min notional {}",
        markets.len(),
        btc.tick_size,
        btc.step_size,
        btc.min_quantity,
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
    assert_eq!(klines.len(), 10);
    let last = klines.last().unwrap();
    println!("last 1m kline {} close {}", last.start_time, last.close);
    assert!(klines.windows(2).all(|w| w[0].start_time < w[1].start_time));
    let age = Timestamp::now().saturating_since(last.start_time);
    assert!(
        age < Duration::from_secs(3 * 60),
        "recent klines, last is {age:?} old"
    );
    assert!(!last.closed || age >= Duration::from_secs(60));

    // A window in the past, from its start.
    let start = Timestamp::now() - Duration::from_secs(24 * 3600);
    let day_ago = ex
        .query_klines(
            &btc.symbol,
            Interval::H1,
            KLineQuery {
                start: Some(start),
                limit: Some(5),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    println!(
        "5 1h klines from {start}: {:?}",
        day_ago
            .iter()
            .map(|k| k.start_time.to_string())
            .collect::<Vec<_>>()
    );
    assert!(!day_ago.is_empty() && day_ago.len() <= 5);
    assert!(day_ago.iter().all(|k| k.start_time >= start && k.closed));

    // Daily candles are UTC-aligned.
    let daily = ex
        .query_klines(
            &btc.symbol,
            Interval::D1,
            KLineQuery {
                limit: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        daily
            .iter()
            .all(|k| k.start_time.as_millis() % 86_400_000 == 0),
        "{daily:?}"
    );
}

#[tokio::test]
#[ignore = "network"]
async fn market_stream_delivers_book_trades_and_klines() {
    let ex = Bitget::new(BitgetConfig::new(MarketType::Spot, None, None)).unwrap();
    let symbol = Symbol::new("BTCUSDT");
    let (tx, mut rx) = mpsc::channel(256);
    let sink = EventSink::new(SessionId::new("bitget"), StreamKind::Market, tx);
    let subs = vec![
        Subscription::BookTicker {
            symbol: symbol.clone(),
        },
        Subscription::KLine {
            symbol: symbol.clone(),
            interval: Interval::M3,
        },
        Subscription::Trade { symbol },
    ];
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });
    let (mut connected, mut ticker, mut kline, mut trade) = (false, false, false, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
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
                println!(
                    "kline {} {} close {} closed {}",
                    k.interval, k.start_time, k.close, k.closed
                );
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
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops")
        .unwrap();
}

/// Full order book depth (`books`: a snapshot, then changes chained by
/// `pseq`) and 24h tickers for BTCUSDT, for 20 s: no stale book.
#[tokio::test]
#[ignore = "network, 20 s"]
async fn market_stream_depth_and_ticker() {
    load_env();
    let ex = Bitget::new(BitgetConfig::new(MarketType::Spot, None, None)).unwrap();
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
    let (tx, mut rx) = mpsc::channel(1024);
    let sink = EventSink::new(SessionId::new("bitget"), StreamKind::Market, tx);
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });
    let (mut snapshots, mut deltas, mut stale, mut tickers) = (0, 0, 0, 0);
    let mut last_id = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await {
        let Event::Market { event, .. } = event else {
            continue;
        };
        match event {
            MarketEvent::Book(BookUpdate::Snapshot(b)) => {
                println!(
                    "snapshot: {} bids, {} asks, best {} / {}, seq {}",
                    b.bids.len(),
                    b.asks.len(),
                    b.bids[0].price,
                    b.asks[0].price,
                    b.update_id
                );
                assert!(b.bids[0].price < b.asks[0].price);
                snapshots += 1;
                last_id = b.update_id;
            }
            MarketEvent::Book(BookUpdate::Delta(b)) => {
                assert!(b.update_id > last_id, "{} after {last_id}", b.update_id);
                last_id = b.update_id;
                deltas += 1;
            }
            MarketEvent::Book(BookUpdate::Stale { .. }) => stale += 1,
            MarketEvent::Ticker(t) => {
                if tickers == 0 {
                    println!(
                        "ticker: last {} open {} high {} low {} volume {} quote {}",
                        t.last, t.open, t.high, t.low, t.volume, t.quote_volume
                    );
                }
                // Bitget's high and low lag the last price at times (seen
                // with last above high24h during a rally): no range check.
                assert!(t.low <= t.high && !t.last.get().is_zero());
                if t.last > t.high || t.last < t.low {
                    println!("ticker last {} outside {}..{}", t.last, t.low, t.high);
                }
                tickers += 1;
            }
            _ => {}
        }
    }
    println!("{snapshots} snapshots, {deltas} deltas, {stale} stale, {tickers} tickers");
    assert_eq!(snapshots, 1);
    assert_eq!(stale, 0);
    assert!(deltas > 10, "{deltas} deltas");
    assert!(tickers > 0);
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops")
        .unwrap();
}

#[tokio::test]
#[ignore = "network, needs BITGET_API_KEY"]
async fn private_balances_orders_and_user_stream() {
    let config = config();
    if config.credentials.is_none() || config.passphrase.is_none() {
        eprintln!("skipped: BITGET_API_KEY / BITGET_API_SECRET / BITGET_API_PASSPHRASE not set");
        return;
    }
    let ex = Bitget::new(config).unwrap();
    let balances = ex.query_balances().await.unwrap();
    println!("{} non-zero balances", balances.len());
    let open = ex.query_open_orders(&Symbol::new("BTCUSDT")).await.unwrap();
    println!("{} open BTCUSDT orders", open.len());

    let (tx, mut rx) = mpsc::channel(64);
    let sink = EventSink::new(SessionId::new("bitget"), StreamKind::User, tx);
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

/// Bitget never marks a candle closed; the adapter closes it when the next
/// one starts. Waits for one minute boundary.
#[tokio::test]
#[ignore = "network, up to 90 s"]
async fn market_stream_closes_klines() {
    let ex = Bitget::new(BitgetConfig::new(MarketType::Spot, None, None)).unwrap();
    let (tx, mut rx) = mpsc::channel(256);
    let sink = EventSink::new(SessionId::new("bitget"), StreamKind::Market, tx);
    let subs = vec![Subscription::KLine {
        symbol: Symbol::new("BTCUSDT"),
        interval: Interval::M1,
    }];
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let closed = loop {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("no closed kline within 90 s");
        };
        if let Event::Market {
            event: MarketEvent::KLine(k),
            ..
        } = event
            && k.closed
        {
            break k;
        }
    };
    println!(
        "closed {} {} o {} h {} l {} c {} v {}",
        closed.interval,
        closed.start_time,
        closed.open,
        closed.high,
        closed.low,
        closed.close,
        closed.volume
    );
    assert!(Timestamp::now() > closed.end_time);
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops")
        .unwrap();
}
