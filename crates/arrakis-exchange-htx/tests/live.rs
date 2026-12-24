//! Live tests against HTX production, public endpoints only (the adapter
//! has no trading).
//!
//! ```sh
//! cargo test -p arrakis-exchange-htx --test live -- --ignored --nocapture
//! ```

use std::time::Duration;

use arrakis_exchange::{EventSink, KLineQuery, prelude::*};
use arrakis_exchange_htx::{Htx, HtxConfig};
use arrakis_types::{
    BookUpdate, Event, Interval, MarketEvent, MarketType, SessionId, StreamKind, Subscription,
    Symbol,
};
use tokio::sync::mpsc;

fn htx() -> Htx {
    Htx::new(HtxConfig::new(MarketType::Spot)).unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = htx();
    let markets = ex.query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDT")
        .expect("BTCUSDT listed");
    assert_eq!(btc.local_symbol, "btcusdt");
    assert_eq!(
        (btc.base_currency.as_str(), btc.quote_currency.as_str()),
        ("BTC", "USDT")
    );
    assert!(!btc.tick_size.get().is_zero() && !btc.min_quantity.get().is_zero());
    println!(
        "{} markets; BTCUSDT tick {} step {} min qty {} min notional {}",
        markets.len(),
        btc.tick_size.get(),
        btc.step_size.get(),
        btc.min_quantity.get(),
        btc.min_notional.get()
    );

    let symbol = Symbol::new("BTCUSDT");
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
    assert_eq!(latest.len(), 10);
    assert!(latest.windows(2).all(|w| w[0].start_time < w[1].start_time));
    assert!(latest[..9].iter().all(|k| k.closed));

    let from = ex
        .query_klines(
            &symbol,
            Interval::M1,
            KLineQuery {
                start: Some(latest[2].start_time),
                limit: Some(3),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        from.iter().map(|k| k.start_time).collect::<Vec<_>>(),
        latest[2..5]
            .iter()
            .map(|k| k.start_time)
            .collect::<Vec<_>>()
    );

    // The most HTX returns, without holes (a quiet pair: many flat minutes).
    let all = ex
        .query_klines(
            &Symbol::new("USDCUSDT"),
            Interval::M1,
            KLineQuery::default(),
        )
        .await
        .unwrap();
    assert_eq!(all.len(), 2000);
    assert!(
        all.windows(2)
            .all(|w| w[1].start_time.as_millis() - w[0].start_time.as_millis() == 60_000)
    );
    let flat = all.iter().filter(|k| k.trade_count == 0).count();
    println!("USDCUSDT: 2000 klines, {flat} without trades");

    let missing = ex
        .query_klines(
            &Symbol::new("NOPENOPE"),
            Interval::M1,
            KLineQuery::default(),
        )
        .await;
    assert!(missing.is_err());
}

#[tokio::test]
#[ignore = "network"]
async fn market_stream() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("arrakis_exchange=info,arrakis_exchange_htx=info")
        .try_init();
    let ex = htx();
    let symbol = Symbol::new("BTCUSDT");
    let (tx, mut rx) = mpsc::channel(10_000);
    let sink = EventSink::new(SessionId::new("htx"), StreamKind::Market, tx);
    let subs = vec![
        Subscription::KLine {
            symbol: symbol.clone(),
            interval: Interval::M1,
        },
        Subscription::Trade {
            symbol: symbol.clone(),
        },
        Subscription::Ticker {
            symbol: symbol.clone(),
        },
        Subscription::Depth {
            symbol: symbol.clone(),
        },
        Subscription::BookTicker {
            symbol: symbol.clone(),
        },
    ];
    let stream = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });

    let (
        mut connected,
        mut klines,
        mut trades,
        mut tickers,
        mut snapshots,
        mut deltas,
        mut tops,
        mut stale,
    ) = (0, 0, 0, 0, 0, 0, 0, 0);
    let mut sizes = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await {
        match event {
            Event::Connection { .. } => connected += 1,
            Event::Market { event, .. } => match event {
                MarketEvent::KLine(_) => klines += 1,
                MarketEvent::Trade(_) => trades += 1,
                MarketEvent::Ticker(t) => {
                    assert!(t.low <= t.last && t.last <= t.high, "{t:?}");
                    tickers += 1;
                }
                MarketEvent::Book(BookUpdate::Snapshot(b)) => {
                    assert!(b.bids[0].price < b.asks[0].price);
                    sizes.push((b.bids.len(), b.asks.len()));
                    snapshots += 1;
                }
                MarketEvent::Book(BookUpdate::Delta(_)) => deltas += 1,
                MarketEvent::Book(BookUpdate::Stale { .. }) => stale += 1,
                MarketEvent::BookTicker(t) => {
                    assert!(t.bid.price < t.ask.price);
                    tops += 1;
                }
            },
            _ => {}
        }
    }
    stream.abort();
    println!(
        "connected {connected} klines {klines} trades {trades} tickers {tickers} snapshots {snapshots} {sizes:?} deltas {deltas} tops {tops} stale {stale}"
    );
    assert_eq!(connected, 2, "both connections (/ws and /feed) connect");
    assert!(klines > 0 && trades > 0 && tickers > 0 && tops > 0);
    // Subscribed at 400 levels, HTX's most.
    assert_eq!(sizes, vec![(400, 400)]);
    assert!(deltas > 50, "about ten a second");
    assert_eq!(stale, 0, "sequence gaps");
}
