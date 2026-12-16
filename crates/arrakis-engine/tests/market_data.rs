//! Market data through the engine: klines shared per venue, delivered in
//! order, gaps backfilled first; order books streamed by one session per
//! venue and readable only while in sync.

mod common;

use std::sync::{Arc, Mutex};

use arrakis_engine::{Engine, ManualClock, SessionState, Topic};
use arrakis_types::{
    BookLevels, BookUpdate, Command, CommandOutput, ConnectionState, Event, ExchangeError,
    ExchangeId, Interval, KLine, MarketEvent, MarketType, Network, Price, PriceLevel, Quantity,
    RequestId, SessionId, StreamKind, Subscription, Timestamp, Venue,
};
use common::*;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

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

fn depth() -> Subscription {
    Subscription::Depth { symbol: btcusdt() }
}

fn book_levels(id: u64, bid: Decimal, ask: Decimal) -> BookLevels {
    BookLevels {
        symbol: btcusdt(),
        bids: vec![PriceLevel {
            price: Price::new(bid),
            quantity: Quantity::new(Decimal::ONE),
        }],
        asks: vec![PriceLevel {
            price: Price::new(ask),
            quantity: Quantity::new(Decimal::ONE),
        }],
        update_id: id,
        event_time: Timestamp::from_millis(i64::try_from(id).unwrap()),
    }
}

fn book(session: &str, update: BookUpdate) -> Event {
    Event::Market {
        session: SessionId::new(session),
        event: MarketEvent::Book(update),
    }
}

fn depth_recorder(id: &str, log: &Log) -> Recorder {
    let mut r = Recorder::new(id, log);
    r.subscriptions = vec![depth()];
    r
}

#[test]
fn order_book_reaches_strategies_only_while_in_sync() {
    let mut e = engine(&[("a", Network::Mainnet)]);
    let log = log();
    let tops = Arc::new(Mutex::new(Vec::new()));
    let t = Arc::clone(&tops);
    let mut probe = Recorder::new("probe", &log).on_kline(move |ctx, _| {
        t.lock()
            .unwrap()
            .push(ctx.order_book(&btcusdt()).and_then(|b| b.best_bid()));
        Ok(())
    });
    probe.subscriptions = vec![
        depth(),
        Subscription::KLine {
            symbol: btcusdt(),
            interval: Interval::M1,
        },
    ];
    e.add_strategy(SessionId::new("a"), Box::new(probe))
        .unwrap();
    e.start().unwrap();
    entries(&log);

    // Deltas before a snapshot are meaningless.
    e.handle(book(
        "a",
        BookUpdate::Delta(book_levels(1, Decimal::from(90), Decimal::from(91))),
    ));
    assert!(entries(&log).is_empty());
    e.handle(from("a", k(0)));
    assert_eq!(*tops.lock().unwrap(), [None]);
    entries(&log);

    e.handle(book(
        "a",
        BookUpdate::Snapshot(book_levels(10, Decimal::from(100), Decimal::from(101))),
    ));
    e.handle(book(
        "a",
        BookUpdate::Delta(book_levels(11, dec!(100.5), Decimal::from(101))),
    ));
    assert_eq!(
        entries(&log),
        ["probe:book:100:live", "probe:book:100.5:live"]
    );
    // The session's top of book follows the order book.
    let ticker = e
        .session(&SessionId::new("a"))
        .unwrap()
        .book_ticker(&btcusdt())
        .unwrap();
    assert_eq!(ticker.bid.price, Price::new(dec!(100.5)));

    e.handle(book("a", BookUpdate::Stale { symbol: btcusdt() }));
    e.handle(from("a", k(1)));
    entries(&log);
    let tops = tops.lock().unwrap();
    assert_eq!(tops[1], None, "a stale book is not readable");
}

#[test]
fn market_stream_drop_invalidates_its_books() {
    let mut e = engine(&[("a", Network::Mainnet)]);
    let log = log();
    e.add_strategy(SessionId::new("a"), Box::new(depth_recorder("s", &log)))
        .unwrap();
    e.start().unwrap();
    e.handle(book(
        "a",
        BookUpdate::Snapshot(book_levels(10, Decimal::from(100), Decimal::from(101))),
    ));
    entries(&log);
    e.handle(Event::Connection {
        session: SessionId::new("a"),
        stream: StreamKind::Market,
        state: ConnectionState::Disconnected,
    });
    // Deltas stay ignored until the reconnected stream sends a snapshot.
    e.handle(book(
        "a",
        BookUpdate::Delta(book_levels(11, Decimal::from(99), Decimal::from(101))),
    ));
    assert!(entries(&log).is_empty());
    e.handle(book(
        "a",
        BookUpdate::Snapshot(book_levels(20, Decimal::from(98), Decimal::from(101))),
    ));
    assert_eq!(entries(&log), ["s:book:98:live"]);
}

#[test]
fn one_session_per_venue_streams_a_book() {
    let mut e = engine(&[("a", Network::Mainnet), ("b", Network::Mainnet)]);
    let log = log();
    e.add_strategy(SessionId::new("a"), Box::new(depth_recorder("x", &log)))
        .unwrap();
    e.add_strategy(SessionId::new("b"), Box::new(depth_recorder("y", &log)))
        .unwrap();
    e.start().unwrap();
    entries(&log);
    assert!(e.subscriptions(&SessionId::new("a")).contains(&depth()));
    assert!(
        !e.subscriptions(&SessionId::new("b")).contains(&depth()),
        "b reads a's book instead of streaming its own"
    );

    e.handle(book(
        "b",
        BookUpdate::Snapshot(book_levels(10, Decimal::from(1), Decimal::from(2))),
    ));
    assert!(entries(&log).is_empty(), "not the owner's stream");
    e.handle(book(
        "a",
        BookUpdate::Snapshot(book_levels(10, Decimal::from(100), Decimal::from(101))),
    ));
    assert_eq!(entries(&log), ["x:book:100:live", "y:book:100:live"]);
}
