//! Live tests against Bullish production, public endpoints only (the
//! adapter has no trading).
//!
//! ```sh
//! cargo test -p arrakis-exchange-bullish --test live -- --ignored --nocapture --test-threads=1
//! ```

use std::time::Duration;

use arrakis_exchange::{EventSink, KLineQuery, prelude::*};
use arrakis_exchange_bullish::{Bullish, BullishConfig};
use arrakis_types::{
    BookUpdate, Event, Interval, MarketEvent, MarketType, SessionId, StreamKind, Subscription,
    Symbol,
};
use tokio::sync::mpsc;

fn bullish() -> Bullish {
    Bullish::new(BullishConfig::new(MarketType::Spot)).unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = bullish();
    let markets = ex.query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDC")
        .expect("BTCUSDC listed");
    assert_eq!(btc.local_symbol, "BTCUSDC");
    assert!(!btc.tick_size.get().is_zero() && !btc.min_quantity.get().is_zero());
    assert!(markets.iter().all(|m| !m.symbol.as_str().contains('-')));
    println!(
        "{} spot markets; BTCUSDC tick {} step {} min qty {}",
        markets.len(),
        btc.tick_size.get(),
        btc.step_size.get(),
        btc.min_quantity.get(),
    );

    let symbol = Symbol::new("BTCUSDC");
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
    assert!(
        latest
            .windows(2)
            .all(|w| w[1].start_time.as_millis() - w[0].start_time.as_millis() == 60_000)
    );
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

    let until = ex
        .query_klines(
            &symbol,
            Interval::M1,
            KLineQuery {
                end: Some(latest[5].start_time),
                limit: Some(4),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        until.iter().map(|k| k.start_time).collect::<Vec<_>>(),
        latest[2..6]
            .iter()
            .map(|k| k.start_time)
            .collect::<Vec<_>>()
    );

    // Several pages (100 a request), oldest first, no holes.
    let pages = ex
        .query_klines(
            &symbol,
            Interval::H1,
            KLineQuery {
                limit: Some(250),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(pages.len(), 250);
    assert!(
        pages
            .windows(2)
            .all(|w| w[1].start_time.as_millis() - w[0].start_time.as_millis() == 3_600_000)
    );

    for missing in ["NOPENOPE", "BTC-USDC-PERP"] {
        let r = ex
            .query_klines(&Symbol::new(missing), Interval::M1, KLineQuery::default())
            .await;
        assert!(r.is_err(), "{missing}");
    }
}

#[tokio::test]
#[ignore = "network"]
async fn market_stream() {
    let ex = bullish();
    let (tx, mut rx) = mpsc::channel(100_000);
    let sink = EventSink::new(SessionId::new("bullish"), StreamKind::Market, tx);
    let mut subs = Vec::new();
    for s in ["BTCUSDC", "ETHUSDC"] {
        let symbol = Symbol::new(s);
        subs.extend([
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
            Subscription::BookTicker { symbol },
        ]);
    }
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
    let mut first_snapshots = 0;
    let mut seen = std::collections::HashSet::new();
    // 20 s, or until 3 s into the next minute: the minute the stream
    // connected in gives no candle (its earlier trades were missed).
    let now = arrakis_types::Timestamp::now().as_millis();
    let into_next_minute = u64::try_from(60_000 - now.rem_euclid(60_000) + 3_000).unwrap();
    let run = Duration::from_millis(into_next_minute).max(Duration::from_secs(20));
    let deadline = tokio::time::Instant::now() + run;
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
                    if seen.insert(b.symbol.clone()) {
                        first_snapshots += 1;
                        println!(
                            "{} snapshot {} bids {} asks, seq {}",
                            b.symbol,
                            b.bids.len(),
                            b.asks.len(),
                            b.update_id
                        );
                        assert!(b.bids.len() <= 200 && b.asks.len() <= 200);
                    }
                    assert!(b.bids[0].price < b.asks[0].price);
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
        "connections {connected} klines {klines} trades {trades} tickers {tickers} snapshots {snapshots} \
         (whole books after the first: {}) deltas {deltas} tops {tops} stale {stale}",
        snapshots - first_snapshots
    );
    assert_eq!(connected, 3, "orderbook, trades and tick connections");
    assert!(trades > 0 && klines > 0 && tickers > 0 && tops > 0);
    assert_eq!(first_snapshots, 2);
    assert!(deltas > 50);
    assert_eq!(stale, 0, "depth gaps");
}
