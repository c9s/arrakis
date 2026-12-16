//! Klines through the engine's market data: shared per venue, delivered in
//! order, gaps backfilled before later klines reach strategies.

mod common;

use std::sync::{Arc, Mutex};

use arrakis_engine::{Engine, ManualClock, SessionState, Topic};
use arrakis_types::{
    Command, CommandOutput, Event, ExchangeError, ExchangeId, Interval, KLine, MarketEvent,
    MarketType, Network, Price, RequestId, SessionId, Timestamp, Venue,
};
use common::*;
use rust_decimal::Decimal;

fn engine(sessions: &[(&str, Network)]) -> Engine<ManualClock> {
    let mut e = Engine::new(ManualClock::new(Timestamp::from_millis(1_700_000_000_000)));
    for (name, network) in sessions {
        e.add_session(
            SessionState::new(
                SessionId::new(*name),
                ExchangeId::Binance,
                MarketType::Spot,
                [market()],
            )
            .with_network(*network),
        )
        .unwrap();
    }
    e
}

fn k(minute: i64) -> KLine {
    kline(minute, Price::new(Decimal::from(minute)), true)
}

fn from(session: &str, kline: KLine) -> Event {
    Event::Market {
        session: SessionId::new(session),
        event: MarketEvent::KLine(kline),
    }
}

fn log() -> Log {
    Arc::new(Mutex::new(Vec::new()))
}

fn entries(log: &Log) -> Vec<String> {
    std::mem::take(&mut *log.lock().unwrap())
}

/// The one kline query among the commands, with its id and window.
fn kline_query(e: &mut Engine<ManualClock>) -> (RequestId, Timestamp, Timestamp, u16) {
    match e.take_commands().as_slice() {
        [
            Command::QueryKLines {
                request_id,
                start,
                end,
                limit,
                interval: Interval::M1,
                ..
            },
        ] => (*request_id, *start, *end, *limit),
        other => panic!("expected one kline query, got {other:?}"),
    }
}

#[test]
fn gap_is_backfilled_before_later_klines_are_delivered() {
    let mut e = engine(&[("a", Network::Mainnet)]);
    let log = log();
    e.add_strategy(SessionId::new("a"), Box::new(Recorder::new("s", &log)))
        .unwrap();
    e.start().unwrap();
    entries(&log);

    e.handle(from("a", k(0)));
    // Minutes 1 and 2 were lost, say while the stream reconnected.
    e.handle(from("a", k(3)));
    e.handle(from("a", k(4)));
    assert_eq!(entries(&log), ["s:kline:0:live"]);
    let (request_id, start, end, limit) = kline_query(&mut e);
    assert_eq!(start, k(1).start_time);
    assert_eq!(end.as_millis(), k(3).start_time.as_millis() - 1);
    assert_eq!(limit, 2);

    e.handle(Event::CommandResult {
        request_id,
        result: Ok(CommandOutput::KLines(vec![k(1), k(2)])),
    });
    assert_eq!(
        entries(&log),
        [
            "s:kline:1:live",
            "s:kline:2:live",
            "s:kline:3:live",
            "s:kline:4:live"
        ]
    );
    assert!(e.take_commands().is_empty());
}

#[test]
fn failed_backfill_releases_held_klines() {
    let mut e = engine(&[("a", Network::Mainnet)]);
    let log = log();
    e.add_strategy(SessionId::new("a"), Box::new(Recorder::new("s", &log)))
        .unwrap();
    e.start().unwrap();
    entries(&log);

    e.handle(from("a", k(0)));
    e.handle(from("a", k(5)));
    let (request_id, ..) = kline_query(&mut e);
    e.handle(Event::CommandResult {
        request_id,
        result: Err(ExchangeError::Network("timeout".into())),
    });
    assert_eq!(entries(&log), ["s:kline:0:live", "s:kline:5:live"]);
}

#[test]
fn sessions_on_one_venue_share_klines() {
    let mut e = engine(&[("a", Network::Mainnet), ("b", Network::Mainnet)]);
    let log = log();
    e.add_strategy(SessionId::new("a"), Box::new(Recorder::new("x", &log)))
        .unwrap();
    e.add_strategy(SessionId::new("b"), Box::new(Recorder::new("y", &log)))
        .unwrap();
    e.start().unwrap();
    entries(&log);

    // Both sessions stream the channel; each kline reaches each strategy once.
    e.handle(from("a", k(0)));
    e.handle(from("b", k(0)));
    e.handle(from("b", k(1)));
    e.handle(from("a", k(1)));
    assert_eq!(
        entries(&log),
        [
            "x:kline:0:live",
            "y:kline:0:live",
            "x:kline:1:live",
            "y:kline:1:live"
        ]
    );
}

#[test]
fn testnet_and_mainnet_never_mix() {
    let mut e = engine(&[("main", Network::Mainnet), ("test", Network::Testnet)]);
    let log = log();
    e.add_strategy(SessionId::new("main"), Box::new(Recorder::new("m", &log)))
        .unwrap();
    e.add_strategy(SessionId::new("test"), Box::new(Recorder::new("t", &log)))
        .unwrap();
    e.start().unwrap();
    entries(&log);

    e.handle(from("test", k(0)));
    assert_eq!(entries(&log), ["t:kline:0:live"]);
    let mainnet = Venue::new(ExchangeId::Binance, MarketType::Spot, Network::Mainnet);
    let topic = Topic::kline(mainnet, btcusdt(), Interval::M1);
    assert!(e.market_data().klines(&topic).unwrap().is_empty());
}

#[test]
fn warmup_is_fetched_once_per_topic_and_never_shows_the_future() {
    let mut e = engine(&[("a", Network::Mainnet), ("b", Network::Mainnet)]);
    let log = log();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = Arc::clone(&seen);
    let mut long = Recorder::new("long", &log).on_kline(move |ctx, kline| {
        let series = ctx.klines(&kline.symbol, Interval::M1).unwrap();
        // The series ends with the kline being delivered.
        assert_eq!(series.last().unwrap().start_time, kline.start_time);
        s.lock().unwrap().push(series.len());
        Ok(())
    });
    long.warmup = 3;
    let mut short = Recorder::new("short", &log);
    short.warmup = 1;
    e.add_strategy(SessionId::new("a"), Box::new(long)).unwrap();
    e.add_strategy(SessionId::new("b"), Box::new(short))
        .unwrap();

    let requests = e.warmup_requests();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0].limit, 3);
    let mut forming = k(4);
    forming.closed = false;
    e.warmup(vec![(
        requests[0].clone(),
        vec![k(0), k(1), k(2), k(3), forming],
    )]);
    e.start().unwrap();
    assert_eq!(
        entries(&log),
        [
            "long:kline:1:warmup",
            "long:kline:2:warmup",
            "long:kline:3:warmup",
            "short:kline:3:warmup",
            "long:start",
            "short:start"
        ]
    );
    assert_eq!(*seen.lock().unwrap(), [1, 2, 3]);

    // Live klines continue the warmed-up series.
    e.handle(from("a", k(4)));
    assert!(e.take_commands().is_empty());
    assert_eq!(entries(&log), ["long:kline:4:live", "short:kline:4:live"]);
}
