//! Live tests against Crypto.com Exchange production, public endpoints
//! only (the adapter has no trading).
//!
//! ```sh
//! cargo test -p arrakis-exchange-cryptocom --test live -- --ignored --nocapture
//! ```

use std::time::Duration;

use arrakis_exchange::{EventSink, KLineQuery, prelude::*};
use arrakis_exchange_cryptocom::{CryptoCom, CryptoComConfig};
use arrakis_types::{
    BookUpdate, Event, Interval, MarketEvent, MarketType, SessionId, StreamKind, Subscription,
    Symbol, Timestamp,
};
use tokio::sync::mpsc;

fn cryptocom() -> CryptoCom {
    CryptoCom::new(CryptoComConfig::new(MarketType::Spot)).unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = cryptocom();
    let markets = ex.query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDT")
        .expect("BTCUSDT listed");
    assert_eq!(btc.local_symbol, "BTC_USDT");
    assert!(!btc.tick_size.get().is_zero() && !btc.step_size.get().is_zero());
    assert!(markets.iter().all(|m| !m.local_symbol.contains("PERP")));
    println!(
        "{} markets; BTCUSDT tick {} step {}",
        markets.len(),
        btc.tick_size.get(),
        btc.step_size.get()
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

    let start = Timestamp::from_millis(latest[2].start_time.as_millis());
    let from = ex
        .query_klines(
            &symbol,
            Interval::M1,
            KLineQuery {
                start: Some(start),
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

    // A day of hours from a day ago, and the most a page holds.
    for (interval, limit) in [(Interval::H1, 24), (Interval::M1, 300), (Interval::W1, 4)] {
        let klines = ex
            .query_klines(
                &symbol,
                interval,
                KLineQuery {
                    limit: Some(limit),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(klines.len(), usize::from(limit), "{interval:?}");
        let step = interval.duration().as_millis() as i64;
        assert!(
            klines
                .windows(2)
                .all(|w| w[1].start_time.as_millis() - w[0].start_time.as_millis() == step),
            "{interval:?}"
        );
    }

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
    let ex = cryptocom();
    let symbol = Symbol::new("BTCUSDT");
    let (tx, mut rx) = mpsc::channel(10_000);
    let sink = EventSink::new(SessionId::new("cryptocom"), StreamKind::Market, tx);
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
    let mut sizes = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await {
        match event {
            Event::Connection { .. } => connected = true,
            Event::Market { event, .. } => match event {
                MarketEvent::KLine(_) => klines += 1,
                MarketEvent::Trade(_) => trades += 1,
                MarketEvent::Ticker(t) => {
                    assert!(t.low <= t.last && t.last <= t.high, "{t:?}");
                    assert!(t.low <= t.open && t.open <= t.high, "{t:?}");
                    tickers += 1;
                }
                MarketEvent::Book(BookUpdate::Snapshot(b)) => {
                    assert!(b.bids[0].price < b.asks[0].price);
                    sizes = Some((b.bids.len(), b.asks.len()));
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
        "klines {klines} trades {trades} tickers {tickers} snapshots {snapshots} {sizes:?} deltas {deltas} tops {tops} stale {stale}"
    );
    assert!(connected, "never connected");
    assert!(klines > 0 && tickers > 0 && snapshots > 0 && deltas > 0 && tops > 0);
    // Subscribed at depth 50, Crypto.com's most.
    assert_eq!(sizes, Some((50, 50)));
    assert_eq!(stale, 0, "update id gaps");
}
