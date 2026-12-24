//! Live tests against Gate production, public endpoints only (the adapter
//! has no trading).
//!
//! ```sh
//! cargo test -p arrakis-exchange-gate --test live -- --ignored --nocapture --test-threads=1
//! ```

use std::time::Duration;

use arrakis_exchange::{EventSink, KLineQuery, prelude::*};
use arrakis_exchange_gate::{Gate, GateConfig};
use arrakis_types::{
    BookUpdate, Event, Interval, MarketEvent, MarketType, SessionId, StreamKind, Subscription,
    Symbol,
};
use tokio::sync::mpsc;

fn gate() -> Gate {
    Gate::new(GateConfig::new(MarketType::Spot)).unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = gate();
    let markets = ex.query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDT")
        .expect("BTCUSDT listed");
    assert_eq!(btc.local_symbol, "BTC_USDT");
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
    assert!(!latest[9].closed, "the newest is forming");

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

    let a_full_page = ex
        .query_klines(&symbol, Interval::H1, KLineQuery::default())
        .await
        .unwrap();
    assert_eq!(a_full_page.len(), 1000);
    assert!(
        a_full_page
            .windows(2)
            .all(|w| w[1].start_time.as_millis() - w[0].start_time.as_millis() == 3_600_000)
    );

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
    let ex = gate();
    let symbol = Symbol::new("BTCUSDT");
    let (tx, mut rx) = mpsc::channel(10_000);
    let sink = EventSink::new(SessionId::new("gate"), StreamKind::Market, tx);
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
    ) = (false, 0, 0, 0, 0, 0, 0, 0);
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_secs(20);
    while let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await {
        match event {
            Event::Connection { .. } => connected = true,
            Event::Market { event, .. } => match event {
                MarketEvent::KLine(_) => klines += 1,
                MarketEvent::Trade(_) => trades += 1,
                MarketEvent::Ticker(t) => {
                    assert!(t.low <= t.last && t.last <= t.high, "{t:?}");
                    tickers += 1;
                }
                MarketEvent::Book(BookUpdate::Snapshot(b)) => {
                    // The top 100 levels, all the 100 ms diff stream covers.
                    println!(
                        "snapshot {} bids {} asks, id {}",
                        b.bids.len(),
                        b.asks.len(),
                        b.update_id
                    );
                    assert_eq!((b.bids.len(), b.asks.len()), (100, 100));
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
        "klines {klines} trades {trades} tickers {tickers} snapshots {snapshots} deltas {deltas} tops {tops} stale {stale}"
    );
    assert!(connected, "never connected");
    assert!(klines > 0 && tickers > 0 && snapshots > 0 && deltas > 50 && tops > 0);
    assert_eq!(snapshots, 1, "resynced");
    assert_eq!(stale, 0, "depth gaps");
}
