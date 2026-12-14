//! Live tests against Coinbase Exchange production. Public endpoints only
//! unless `COINBASE_API_KEY`, `COINBASE_API_SECRET` and
//! `COINBASE_API_PASSPHRASE` are set; never places orders.
//!
//! ```sh
//! cargo test -p arrakis-exchange-coinbase --test live -- --ignored --nocapture
//! ```

use std::time::Duration;

use arrakis_exchange::{Credentials, EventSink, ExchangeApi, KLineQuery};
use arrakis_exchange_coinbase::{Coinbase, CoinbaseConfig};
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
    let credentials = Credentials::from_env("COINBASE")?;
    let passphrase = std::env::var("COINBASE_API_PASSPHRASE")
        .ok()
        .filter(|p| !p.is_empty())?;
    Some((credentials, passphrase))
}

fn coinbase() -> Coinbase {
    let (credentials, passphrase) = credentials().unzip();
    let mut config = CoinbaseConfig::new(MarketType::Spot, credentials, passphrase);
    config.user_symbols = vec![Symbol::new("BTCUSD")];
    Coinbase::new(config).unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = coinbase();
    let markets = ex.query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSD")
        .expect("BTCUSD listed");
    println!(
        "{} markets; BTCUSD tick {} step {} min notional {}",
        markets.len(),
        btc.tick_size,
        btc.step_size,
        btc.min_notional
    );

    let symbol = Symbol::new("BTCUSD");
    let latest = ex
        .query_klines(
            &symbol,
            Interval::M1,
            KLineQuery {
                limit: Some(10),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!latest.is_empty() && latest.len() <= 10, "{}", latest.len());
    assert!(latest.windows(2).all(|w| w[0].start_time < w[1].start_time));
    let last = latest.last().unwrap();
    let age = Timestamp::now().saturating_since(last.start_time);
    println!(
        "latest 1m kline {} close {} (closed: {})",
        last.start_time, last.close, last.closed
    );
    assert!(
        age < Duration::from_secs(5 * 60),
        "recent, last is {age:?} old"
    );

    let start = Timestamp::from_millis(Timestamp::now().as_millis() - 24 * 3_600_000);
    let hourly = ex
        .query_klines(
            &symbol,
            Interval::H1,
            KLineQuery {
                start: Some(start),
                limit: Some(12),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(hourly.len(), 12, "a page of 12 from 24h back");
    assert!(hourly[0].start_time >= Interval::H1.truncate(start));
    assert!(hourly.iter().all(|k| k.closed));
    println!(
        "hourly from {} to {}",
        hourly[0].start_time, hourly[11].start_time
    );
}

/// The product id form needs no product-list lookup over REST, so the
/// stream tests exercise the feed alone (and still pass where the REST
/// host is unreachable). Events carry the arrakis symbol, `BTCUSD`.
fn stream_symbol() -> Symbol {
    Symbol::new("BTC-USD")
}

#[tokio::test]
#[ignore = "network"]
async fn market_stream_delivers_book_ticker_and_trades() {
    let ex = coinbase();
    let symbol = stream_symbol();
    let (tx, mut rx) = mpsc::channel(1024);
    let sink = EventSink::new(SessionId::new("coinbase"), StreamKind::Market, tx);
    let subs = vec![
        Subscription::BookTicker {
            symbol: symbol.clone(),
        },
        Subscription::Trade { symbol },
    ];
    let task = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });
    let (mut connected, mut ticker, mut trade) = (false, false, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !(connected && ticker && trade) {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("timed out: connected={connected} ticker={ticker} trade={trade}");
        };
        match event {
            Event::Connection { .. } => connected = true,
            Event::Market {
                event: MarketEvent::BookTicker(t),
                ..
            } if !ticker => {
                println!(
                    "book ticker {} bid {} ask {}",
                    t.symbol, t.bid.price, t.ask.price
                );
                assert_eq!(t.symbol.as_str(), "BTCUSD");
                assert!(t.bid.price < t.ask.price);
                ticker = true;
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

/// Klines are built from trades and the connecting minute is skipped, so
/// the first closed 1m candle takes up to two minutes. It must match the
/// REST candle of the same minute.
#[tokio::test]
#[ignore = "network, slow"]
async fn stream_klines_match_rest_candles() {
    let ex = std::sync::Arc::new(coinbase());
    let symbol = stream_symbol();
    let (tx, mut rx) = mpsc::channel(4096);
    let sink = EventSink::new(SessionId::new("coinbase"), StreamKind::Market, tx);
    let subs = vec![Subscription::KLine {
        symbol: symbol.clone(),
        interval: Interval::M1,
    }];
    let stream_ex = ex.clone();
    let task = tokio::spawn(async move { stream_ex.run_market_stream(subs, sink).await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
    let kline = loop {
        let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            panic!("no closed kline in time");
        };
        if let Event::Market {
            event: MarketEvent::KLine(k),
            ..
        } = event
        {
            assert!(k.closed);
            break k;
        }
    };
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stream stops")
        .unwrap();
    println!(
        "stream kline {} O {} H {} L {} C {} V {} ({} trades)",
        kline.start_time,
        kline.open,
        kline.high,
        kline.low,
        kline.close,
        kline.volume,
        kline.trade_count
    );

    // Coinbase may take a few seconds to settle the REST candle.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let rest = match ex
        .query_klines(
            &symbol,
            Interval::M1,
            KLineQuery {
                start: Some(kline.start_time),
                limit: Some(1),
                ..Default::default()
            },
        )
        .await
    {
        Ok(rest) => rest,
        Err(e) => {
            eprintln!("REST unreachable ({e}): stream kline not compared");
            return;
        }
    };
    let rest = rest.first().expect("REST candle for the minute");
    println!(
        "rest   kline {} O {} H {} L {} C {} V {}",
        rest.start_time, rest.open, rest.high, rest.low, rest.close, rest.volume
    );
    assert_eq!(rest.start_time, kline.start_time);
    assert_eq!(
        (rest.open, rest.high, rest.low, rest.close),
        (kline.open, kline.high, kline.low, kline.close)
    );
    assert_eq!(rest.volume, kline.volume);
}

#[tokio::test]
#[ignore = "network, needs COINBASE_API_KEY"]
async fn private_balances_and_user_stream() {
    if credentials().is_none() {
        eprintln!(
            "skipped: COINBASE_API_KEY / COINBASE_API_SECRET / COINBASE_API_PASSPHRASE not set"
        );
        return;
    }
    let ex = coinbase();
    let balances = ex.query_balances().await.unwrap();
    println!("{} non-zero balances", balances.len());
    let open = ex.query_open_orders(&Symbol::new("BTCUSD")).await.unwrap();
    println!("{} open BTCUSD orders", open.len());
    let (tx, mut rx) = mpsc::channel(64);
    let sink = EventSink::new(SessionId::new("coinbase"), StreamKind::User, tx);
    let task = tokio::spawn(async move { ex.run_user_stream(sink).await });
    let event = tokio::time::timeout(Duration::from_secs(20), rx.recv())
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
