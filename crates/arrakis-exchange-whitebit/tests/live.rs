//! Live tests against WhiteBIT production, public endpoints only (the
//! adapter has no trading).
//!
//! ```sh
//! cargo test -p arrakis-exchange-whitebit --test live -- --ignored --nocapture --test-threads=1
//! ```

use std::time::Duration;

use arrakis_exchange::{EventSink, KLineQuery, prelude::*};
use arrakis_exchange_whitebit::{Whitebit, WhitebitConfig};
use arrakis_types::{
    BookUpdate, Event, Interval, MarketEvent, MarketType, SessionId, StreamKind, Subscription,
    Symbol,
};
use tokio::sync::mpsc;

fn whitebit() -> Whitebit {
    Whitebit::new(WhitebitConfig::new(MarketType::Spot)).unwrap()
}

#[tokio::test]
#[ignore = "network"]
async fn public_markets_and_klines() {
    let ex = whitebit();
    let markets = ex.query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDT")
        .expect("BTCUSDT listed");
    assert_eq!(btc.local_symbol, "BTC_USDT");
    assert!(!btc.tick_size.get().is_zero() && !btc.min_quantity.get().is_zero());
    assert!(markets.iter().all(|m| !m.local_symbol.ends_with("_PERP")));
    println!(
        "{} markets; BTCUSDT tick {} step {} min notional {}",
        markets.len(),
        btc.tick_size.get(),
        btc.step_size.get(),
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
    assert!(!latest[9].closed, "the newest candle is forming");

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

    let between = ex
        .query_klines(
            &symbol,
            Interval::M1,
            KLineQuery {
                start: Some(latest[1].start_time),
                end: Some(latest[3].start_time),
                limit: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(between.len(), 3);

    let hours = ex
        .query_klines(
            &symbol,
            Interval::H1,
            KLineQuery {
                limit: Some(1439),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(hours.len(), 1439);
    assert!(
        hours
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
    let ex = whitebit();
    let symbol = Symbol::new("BTCUSDT");
    let eth = Symbol::new("ETHUSDT");
    let (tx, mut rx) = mpsc::channel(10_000);
    let sink = EventSink::new(SessionId::new("whitebit"), StreamKind::Market, tx);
    let subs = vec![
        Subscription::KLine {
            symbol: symbol.clone(),
            interval: Interval::M1,
        },
        // A second kline subscription: a second connection.
        Subscription::KLine {
            symbol: eth.clone(),
            interval: Interval::M5,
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
        Subscription::Depth {
            symbol: eth.clone(),
        },
        Subscription::BookTicker {
            symbol: symbol.clone(),
        },
    ];
    let stream = tokio::spawn(async move { ex.run_market_stream(subs, sink).await });

    let (mut connected, mut klines, mut eth_klines, mut trades, mut tickers) = (0, 0, 0, 0, 0);
    let (mut snapshots, mut deltas, mut tops, mut stale) = (0, 0, 0, 0);
    let mut snapshot_sizes = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while let Ok(Some(event)) = tokio::time::timeout_at(deadline, rx.recv()).await {
        match event {
            Event::Connection { .. } => connected += 1,
            Event::Market { event, .. } => match event {
                MarketEvent::KLine(k) if k.symbol == eth => {
                    assert_eq!(k.interval, Interval::M5);
                    eth_klines += 1;
                }
                MarketEvent::KLine(k) => {
                    assert!(k.low <= k.close && k.close <= k.high, "{k:?}");
                    klines += 1;
                }
                MarketEvent::Trade(_) => trades += 1,
                MarketEvent::Ticker(t) => {
                    assert!(t.low <= t.last && t.last <= t.high, "{t:?}");
                    tickers += 1;
                }
                MarketEvent::Book(BookUpdate::Snapshot(b)) => {
                    assert!(b.bids[0].price < b.asks[0].price);
                    assert!(b.bids.len() <= 100 && b.asks.len() <= 100);
                    snapshot_sizes.push((b.symbol.to_string(), b.bids.len(), b.asks.len()));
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
        "connected {connected} klines {klines} eth klines {eth_klines} trades {trades} tickers {tickers} \
         snapshots {snapshots} {snapshot_sizes:?} deltas {deltas} tops {tops} stale {stale}"
    );
    assert_eq!(connected, 2, "one connection per kline subscription");
    assert!(klines > 0 && eth_klines > 0 && tickers > 0 && tops > 0);
    assert!(snapshots >= 2 && deltas > 50);
    assert_eq!(stale, 0, "update id gaps");
}

/// What `depth_unsubscribe` of one market does to the other markets'
/// depth subscriptions on the same connection (multiple subscription flag):
/// counts `depth_update`s per market before and after.
#[tokio::test]
#[ignore = "network"]
async fn depth_unsubscribe_of_one_market() {
    use arrakis_exchange::{Heartbeat, WsConnection, WsOptions};
    use std::collections::BTreeMap;

    let (tx, _rx) = mpsc::channel(1024);
    let sink = EventSink::new(SessionId::new("whitebit"), StreamKind::Market, tx);
    let options = WsOptions::new(Duration::from_secs(30), Heartbeat::Passive);
    let mut ws = WsConnection::connect("wss://wss.whitebit.com/ws", options)
        .await
        .unwrap();
    for (id, market) in [(1, "BTC_USDT"), (2, "ETH_USDT")] {
        ws.send_json(&serde_json::json!({"id": id, "method": "depth_subscribe", "params": [market, 100, "0", true]}))
            .await
            .unwrap();
    }
    async fn count(
        ws: &mut WsConnection,
        sink: &EventSink,
        secs: u64,
    ) -> BTreeMap<String, (usize, usize)> {
        let mut seen: BTreeMap<String, (usize, usize)> = BTreeMap::new();
        let end = tokio::time::Instant::now() + Duration::from_secs(secs);
        while let Ok(Ok(text)) = tokio::time::timeout_at(end, ws.recv(sink)).await {
            let v: serde_json::Value = serde_json::from_str(&text).unwrap();
            if v["method"] == "depth_update" {
                let market = v["params"][2].as_str().unwrap().to_owned();
                let e = seen.entry(market).or_default();
                if v["params"][0] == true {
                    e.0 += 1
                } else {
                    e.1 += 1
                }
            } else {
                println!("other: {text}");
            }
        }
        seen
    }
    println!(
        "both subscribed (snapshots, deltas): {:?}",
        count(&mut ws, &sink, 5).await
    );
    ws.send_json(
        &serde_json::json!({"id": 3, "method": "depth_unsubscribe", "params": ["BTC_USDT"]}),
    )
    .await
    .unwrap();
    println!(
        "after unsubscribing BTC_USDT: {:?}",
        count(&mut ws, &sink, 5).await
    );
    ws.send_json(&serde_json::json!({"id": 4, "method": "depth_subscribe", "params": ["BTC_USDT", 100, "0", true]}))
        .await
        .unwrap();
    println!(
        "after subscribing BTC_USDT again: {:?}",
        count(&mut ws, &sink, 5).await
    );
}

/// Twelve markets resubscribed back to back, as after a gap on all of
/// them at once: which get a snapshot again.
#[tokio::test]
#[ignore = "network"]
async fn depth_resubscribe_burst() {
    use arrakis_exchange::{Heartbeat, WsConnection, WsOptions};
    use std::collections::BTreeMap;

    let markets = [
        "BTC_USDT",
        "ETH_USDT",
        "XRP_USDT",
        "SOL_USDT",
        "USDC_USDT",
        "XAUT_USDT",
        "PAXG_USDT",
        "POL_USDT",
        "ADA_USDT",
        "AVAX_USDT",
        "LINK_USDT",
        "AAVE_USDT",
    ];
    let (tx, _rx) = mpsc::channel(1024);
    let sink = EventSink::new(SessionId::new("whitebit"), StreamKind::Market, tx);
    let options = WsOptions::new(Duration::from_secs(30), Heartbeat::Passive);
    let mut ws = WsConnection::connect("wss://wss.whitebit.com/ws", options)
        .await
        .unwrap();
    let mut id = 0;
    for m in markets {
        id += 1;
        ws.send_json(&serde_json::json!({"id": id, "method": "depth_subscribe", "params": [m, 100, "0", true]}))
            .await
            .unwrap();
    }
    async fn count(
        ws: &mut WsConnection,
        sink: &EventSink,
        secs: u64,
    ) -> BTreeMap<String, (usize, usize)> {
        let mut seen: BTreeMap<String, (usize, usize)> = BTreeMap::new();
        let end = tokio::time::Instant::now() + Duration::from_secs(secs);
        while let Ok(Ok(text)) = tokio::time::timeout_at(end, ws.recv(sink)).await {
            let v: serde_json::Value = serde_json::from_str(&text).unwrap();
            if v["method"] == "depth_update" {
                let e = seen
                    .entry(v["params"][2].as_str().unwrap().to_owned())
                    .or_default();
                if v["params"][0] == true {
                    e.0 += 1
                } else {
                    e.1 += 1
                }
            } else if v["error"] != serde_json::Value::Null {
                println!("error: {text}");
            }
        }
        seen
    }
    println!("subscribed: {:?}", count(&mut ws, &sink, 5).await);
    for m in markets {
        for (method, params) in [
            ("depth_unsubscribe", serde_json::json!([m])),
            ("depth_subscribe", serde_json::json!([m, 100, "0", true])),
        ] {
            id += 1;
            ws.send_json(&serde_json::json!({"id": id, "method": method, "params": params}))
                .await
                .unwrap();
        }
    }
    println!("after the burst: {:?}", count(&mut ws, &sink, 15).await);
}
