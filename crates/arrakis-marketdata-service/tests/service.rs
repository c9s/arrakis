//! The service end to end: a scripted exchange in, real gRPC and WebSocket
//! clients out.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrakis_exchange::{EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi};
use arrakis_marketdata::Topic;
use arrakis_marketdata_proto::v1 as pb;
use arrakis_marketdata_proto::v1::market_data_client::MarketDataClient;
use arrakis_marketdata_service::stats::Stats;
use arrakis_marketdata_service::{MarketDataService, ServiceError, ServiceOptions};
use arrakis_types::{
    Amount, BookLevels, BookUpdate, ConnectionState, Decimal, ExchangeError, ExchangeId, Interval,
    KLine, Market, MarketEvent, MarketType, Price, PriceLevel, PublicTrade, Quantity, SessionId,
    Side, Subscription, Symbol, Ticker, Timestamp, TradeId,
};
use futures_util::{SinkExt as _, StreamExt as _};
use pb::update::Payload;
use rust_decimal_macros::dec;
use serde_json::json;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tonic::transport::Channel;

const T0: i64 = 1_700_000_040_000; // a minute boundary
const KLINE: &str = "binance:spot:kline:BTCUSDT:1m";
const DEPTH: &str = "binance:spot:depth:BTCUSDT";
const TRADE: &str = "binance:spot:trade:BTCUSDT";
const TICKER: &str = "binance:spot:ticker:BTCUSDT";

enum Feed {
    Market(MarketEvent),
    /// The connection with the books dropped: `Disconnected`, then each
    /// book stale, as `reconnect_books` reports it.
    Disconnect,
    /// Another connection of the session, without books, dropped.
    DisconnectOther,
}

/// An exchange whose market stream plays what the test sends, and whose
/// REST klines come from two fixed lists.
struct Scripted {
    feed: Mutex<Option<mpsc::UnboundedReceiver<Feed>>>,
    /// Returned for queries without a start time (warm-up).
    recent: Vec<KLine>,
    /// Queries with a start time (backfills) get the ones in range.
    history: Vec<KLine>,
    queries: Arc<Mutex<Vec<KLineQuery>>>,
    /// Refuses every REST query, as an exchange that bans our region does.
    refuse: bool,
}

impl Exchange for Scripted {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Binance
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }
}

impl MarketDataApi for Scripted {
    async fn query_markets(&self) -> Result<Vec<Market>, ExchangeError> {
        Ok(Vec::new())
    }

    async fn query_klines(
        &self,
        _symbol: &Symbol,
        _interval: Interval,
        query: KLineQuery,
    ) -> Result<Vec<KLine>, ExchangeError> {
        self.queries.lock().unwrap().push(query);
        if self.refuse {
            return Err(ExchangeError::Auth("HTTP 403".into()));
        }
        Ok(match (query.start, query.end) {
            (Some(start), Some(end)) => self
                .history
                .iter()
                .filter(|k| k.start_time >= start && k.start_time <= end)
                .cloned()
                .collect(),
            _ => self.recent.clone(),
        })
    }
}

impl MarketStreamApi for Scripted {
    fn check_subscription(&self, _subscription: &Subscription) -> Result<(), ExchangeError> {
        Ok(())
    }

    async fn run_market_stream(&self, subscriptions: Vec<Subscription>, sink: EventSink) {
        let books = arrakis_exchange::depth_symbols(&subscriptions);
        let mut feed = self.feed.lock().unwrap().take().expect("one market stream");
        if sink.connection(ConnectionState::Connected).await.is_err() {
            return;
        }
        loop {
            tokio::select! {
                () = sink.closed() => return,
                item = feed.recv() => {
                    let sent = match item {
                        Some(Feed::Market(event)) => sink.market(event).await,
                        Some(Feed::Disconnect) => {
                            let mut sent = sink.connection(ConnectionState::Disconnected).await;
                            for symbol in &books {
                                if sent.is_ok() {
                                    let stale = BookUpdate::Stale { symbol: symbol.clone() };
                                    sent = sink.market(MarketEvent::Book(stale)).await;
                                }
                            }
                            sent
                        }
                        Some(Feed::DisconnectOther) => sink.connection(ConnectionState::Disconnected).await,
                        None => return sink.closed().await,
                    };
                    if sent.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

fn kline(minute: i64, closed: bool) -> KLine {
    let start = T0 + minute * 60_000;
    let close = Price::new(dec!(100) + Decimal::from(minute));
    KLine {
        exchange: ExchangeId::Binance,
        symbol: Symbol::new("BTCUSDT"),
        interval: Interval::M1,
        start_time: Timestamp::from_millis(start),
        end_time: Timestamp::from_millis(start + 59_999),
        open: close,
        high: close,
        low: close,
        close,
        volume: Quantity::new(dec!(1)),
        quote_volume: Amount::new(dec!(1)),
        trade_count: 1,
        closed,
    }
}

fn level(price: Decimal, quantity: Decimal) -> PriceLevel {
    PriceLevel {
        price: Price::new(price),
        quantity: Quantity::new(quantity),
    }
}

fn levels(update_id: u64, bids: Vec<PriceLevel>, asks: Vec<PriceLevel>) -> BookLevels {
    BookLevels {
        symbol: Symbol::new("BTCUSDT"),
        bids,
        asks,
        update_id,
        event_time: Timestamp::from_millis(T0),
    }
}

fn trade(id: u64, symbol: &str, side: Side) -> PublicTrade {
    PublicTrade {
        symbol: Symbol::new(symbol),
        trade_id: TradeId::from(id),
        price: Price::new(dec!(100) + Decimal::from(id)),
        quantity: Quantity::new(dec!(0.5)),
        taker_side: side,
        traded_at: Timestamp::from_millis(T0 + i64::try_from(id).unwrap()),
    }
}

fn ticker(at: i64, last: Decimal) -> Ticker {
    Ticker {
        symbol: Symbol::new("BTCUSDT"),
        open: Price::new(dec!(100)),
        high: Price::new(dec!(110)),
        low: Price::new(dec!(90)),
        last: Price::new(last),
        volume: Quantity::new(dec!(12.5)),
        quote_volume: Amount::new(dec!(1250)),
        trade_count: 40,
        window_start: Timestamp::from_millis(at - 86_400_000),
        updated_at: Timestamp::from_millis(at),
    }
}

struct Harness {
    client: MarketDataClient<Channel>,
    addr: std::net::SocketAddr,
    feed: mpsc::UnboundedSender<Feed>,
    queries: Arc<Mutex<Vec<KLineQuery>>>,
    stop: Option<oneshot::Sender<()>>,
    server: JoinHandle<Result<(), ServiceError>>,
}

impl Harness {
    async fn start(topics: &[&str], options: ServiceOptions) -> Self {
        let (feed, rx) = mpsc::unbounded_channel();
        let queries = Arc::new(Mutex::new(Vec::new()));
        let exchange = Scripted {
            feed: Mutex::new(Some(rx)),
            // Minutes 0..=5 closed, 6 still forming.
            recent: (0..=6).map(|m| kline(m, m < 6)).collect(),
            history: (0..20).map(|m| kline(m, true)).collect(),
            queries: Arc::clone(&queries),
            refuse: false,
        };
        let session = SessionId::new("binance");
        let mut service = MarketDataService::with_options(options);
        service.add_source(session.clone(), exchange);
        for t in topics {
            service.publish(session.clone(), t.parse::<Topic>().unwrap().channel);
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(service.serve_with_listener(listener, async {
            let _ = stopped.await;
        }));
        let client = Self::connect(addr).await;
        Self {
            client,
            addr,
            feed,
            queries,
            stop: Some(stop),
            server,
        }
    }

    /// A client on its own connection.
    async fn connect(addr: std::net::SocketAddr) -> MarketDataClient<Channel> {
        for _ in 0..50 {
            if let Ok(c) = MarketDataClient::connect(format!("http://{addr}")).await {
                return c;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("server did not come up");
    }

    fn send(&self, event: MarketEvent) {
        self.feed.send(Feed::Market(event)).unwrap();
    }

    async fn subscribe(&mut self, topics: &[&str], history: u32) -> tonic::Streaming<pb::Update> {
        let topics = topics.iter().map(|t| wire(t)).collect();
        self.client
            .subscribe(pb::SubscribeRequest {
                topics,
                kline_history: history,
            })
            .await
            .unwrap()
            .into_inner()
    }

    async fn book(&mut self) -> pb::OrderBook {
        self.client
            .get_order_book(pb::GetOrderBookRequest {
                topic: Some(wire(DEPTH)),
                depth: 0,
            })
            .await
            .unwrap()
            .into_inner()
    }

    async fn stop(mut self) {
        self.stop.take().unwrap().send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), self.server)
            .await
            .expect("server stops")
            .unwrap()
            .unwrap();
    }
}

fn wire(topic: &str) -> pb::Topic {
    pb::Topic::try_from(&topic.parse::<Topic>().unwrap()).unwrap()
}

async fn next(stream: &mut tonic::Streaming<pb::Update>) -> pb::Update {
    tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .expect("an update in time")
        .unwrap()
        .expect("stream still open")
}

fn minutes(klines: &[pb::KLine]) -> Vec<i64> {
    klines
        .iter()
        .map(|k| (k.start_time_ms - T0) / 60_000)
        .collect()
}

fn prices(side: &[pb::PriceLevel]) -> Vec<(&str, &str)> {
    side.iter()
        .map(|l| (l.price.as_str(), l.quantity.as_str()))
        .collect()
}

#[tokio::test]
async fn lists_its_topics() {
    let mut h = Harness::start(&[KLINE, DEPTH], ServiceOptions::default()).await;
    let topics = h
        .client
        .list_topics(pb::ListTopicsRequest {})
        .await
        .unwrap()
        .into_inner()
        .topics;
    let keys: Vec<&str> = topics.iter().map(|t| t.key.as_str()).collect();
    assert_eq!(keys, [KLINE, DEPTH], "in topic order");
    assert_eq!(topics[0].topic, Some(wire(KLINE)));
    h.stop().await;
}

#[tokio::test]
async fn klines_snapshot_then_updates_with_gaps_backfilled() {
    let mut h = Harness::start(&[KLINE], ServiceOptions::default()).await;
    let mut stream = h.subscribe(&[KLINE], 3).await;

    // Warm-up loaded the closed klines; the forming one was left out (no
    // live update for it yet).
    let first = next(&mut stream).await;
    assert_eq!(first.topic, Some(wire(KLINE)));
    assert_eq!(first.seq, 0);
    let Some(Payload::KlineSnapshot(snapshot)) = first.payload else {
        panic!("snapshot first: {first:?}")
    };
    assert_eq!(minutes(&snapshot.klines), [3, 4, 5]);

    // The forming candle is published as it changes, then closed. One
    // older than the newest closed kline is dropped.
    h.send(MarketEvent::KLine(kline(5, false)));
    h.send(MarketEvent::KLine(kline(6, false)));
    let update = next(&mut stream).await;
    assert_eq!(update.seq, 1);
    assert!(matches!(&update.payload, Some(Payload::Kline(k)) if k.close == "106" && !k.closed));

    // A subscriber joining now gets it at the end of its snapshot.
    let mut late = h.subscribe(&[KLINE], 2).await;
    let Some(Payload::KlineSnapshot(snapshot)) = next(&mut late).await.payload else {
        panic!("snapshot first")
    };
    assert_eq!(minutes(&snapshot.klines), [4, 5, 6]);
    assert!(!snapshot.klines[2].closed);

    h.send(MarketEvent::KLine(kline(6, true)));
    let update = next(&mut stream).await;
    assert_eq!(update.seq, 2);
    assert!(matches!(&update.payload, Some(Payload::Kline(k)) if k.close == "106" && k.closed));
    drop(late);

    // Minutes 7 and 8 never arrive live: they are fetched, in order.
    h.send(MarketEvent::KLine(kline(9, true)));
    let mut got = Vec::new();
    for seq in 3..=5 {
        let u = next(&mut stream).await;
        assert_eq!(u.seq, seq);
        let Some(Payload::Kline(k)) = u.payload else {
            panic!("{u:?}")
        };
        got.push(k);
    }
    assert_eq!(minutes(&got), [7, 8, 9]);
    let backfill = *h.queries.lock().unwrap().last().unwrap();
    assert_eq!(
        backfill.start,
        Some(Timestamp::from_millis(T0 + 7 * 60_000))
    );
    assert_eq!(
        backfill.end,
        Some(Timestamp::from_millis(T0 + 9 * 60_000 - 1))
    );

    let recent = h
        .client
        .get_k_lines(pb::GetKLinesRequest {
            topic: Some(wire(KLINE)),
            limit: 2,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(minutes(&recent.klines), [8, 9]);
    assert_eq!(recent.seq, 5);
    h.stop().await;
}

#[tokio::test]
async fn books_snapshot_deltas_and_staleness() {
    let mut h = Harness::start(&[DEPTH], ServiceOptions::default()).await;
    let mut stream = h.subscribe(&[DEPTH], 0).await;

    let first = next(&mut stream).await;
    assert!(
        matches!(first.payload, Some(Payload::BookStale(_))),
        "no book yet: {first:?}"
    );
    assert_eq!(first.seq, 0);

    h.send(MarketEvent::Book(BookUpdate::Snapshot(levels(
        10,
        vec![level(dec!(99), dec!(2)), level(dec!(100), dec!(1))],
        vec![level(dec!(101), dec!(1))],
    ))));
    let snap = next(&mut stream).await;
    assert_eq!(snap.seq, 1);
    let Some(Payload::BookSnapshot(book)) = snap.payload else {
        panic!("{snap:?}")
    };
    assert_eq!(
        prices(&book.bids),
        [("100", "1"), ("99", "2")],
        "best first"
    );
    assert_eq!(book.update_id, 10);

    let delta = levels(
        11,
        vec![level(dec!(100), dec!(0))],
        vec![level(dec!(102), dec!(3))],
    );
    h.send(MarketEvent::Book(BookUpdate::Delta(delta.clone())));
    // Already applied: dropped, not published again.
    h.send(MarketEvent::Book(BookUpdate::Delta(delta)));
    let d = next(&mut stream).await;
    assert_eq!(d.seq, 2);
    let Some(Payload::BookDelta(levels)) = d.payload else {
        panic!("{d:?}")
    };
    assert_eq!(
        prices(&levels.bids),
        [("100", "0")],
        "removals are forwarded"
    );

    let book = h.book().await;
    assert!(book.synced);
    assert_eq!(book.seq, 2);
    let l = book.levels.unwrap();
    assert_eq!(prices(&l.bids), [("99", "2")]);
    assert_eq!(prices(&l.asks), [("101", "1"), ("102", "3")]);

    // A drop of another connection of the session leaves the book alone.
    h.feed.send(Feed::DisconnectOther).unwrap();
    assert!(h.book().await.synced);

    h.feed.send(Feed::Disconnect).unwrap();
    let stale = next(&mut stream).await;
    assert_eq!(stale.seq, 3, "the duplicate delta took no seq");
    assert!(matches!(stale.payload, Some(Payload::BookStale(_))));
    assert!(!h.book().await.synced);
    h.stop().await;
}

/// `/stats` counts what the goal of zero resyncs is measured by: book
/// gaps and drops per topic, connects and disconnects per source.
#[tokio::test]
async fn stats_count_updates_resyncs_and_reconnects() {
    let mut h = Harness::start(&[DEPTH, TRADE], ServiceOptions::default()).await;
    let mut stream = h.subscribe(&[DEPTH], 0).await;
    next(&mut stream).await; // no book yet

    let snapshot = || {
        MarketEvent::Book(BookUpdate::Snapshot(levels(
            10,
            vec![level(dec!(99), dec!(2))],
            vec![level(dec!(101), dec!(1))],
        )))
    };
    h.send(snapshot());
    h.send(MarketEvent::Book(BookUpdate::Stale {
        symbol: Symbol::new("BTCUSDT"),
    }));
    h.send(snapshot());
    h.feed.send(Feed::Disconnect).unwrap();
    for seq in 1..=4 {
        assert_eq!(next(&mut stream).await.seq, seq);
    }

    let stats = get_stats(h.addr).await;
    assert!(stats.started_at > 0 && stats.now >= stats.started_at);
    assert_eq!(stats.sessions.len(), 1);
    let s = &stats.sessions[0];
    assert_eq!(
        (s.session.as_str(), s.connects, s.disconnects),
        ("binance", 1, 1)
    );
    assert!(s.last_connected.is_some() && s.last_disconnected.is_some());

    let topics: Vec<&str> = stats.topics.iter().map(|t| t.topic.as_str()).collect();
    assert_eq!(topics, [DEPTH, TRADE], "sorted");
    let depth = &stats.topics[0];
    assert_eq!(
        (depth.updates, depth.gaps, depth.drops, depth.resyncs()),
        (4, 1, 1, 2)
    );
    assert!(depth.last_update.is_some() && depth.last_stale.is_some());
    let trade = &stats.topics[1];
    assert_eq!((trade.updates, trade.resyncs()), (0, 0));
    assert_eq!(trade.last_update, None);
    h.stop().await;
}

async fn get_stats(addr: std::net::SocketAddr) -> Stats {
    let mut http = tokio::net::TcpStream::connect(addr).await.unwrap();
    http.write_all(b"GET /stats HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    http.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.contains("content-type: application/json"),
        "{response}"
    );
    let (_, body) = response.split_once("\r\n\r\n").unwrap();
    serde_json::from_str(body).unwrap()
}

#[tokio::test]
async fn bad_requests_get_grpc_errors() {
    let mut h = Harness::start(&[DEPTH], ServiceOptions::default()).await;
    let not_published = h
        .client
        .subscribe(pb::SubscribeRequest {
            topics: vec![wire(DEPTH), wire("binance:spot:depth:ETHUSDT")],
            kline_history: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(not_published.code(), tonic::Code::NotFound);
    assert!(not_published.message().contains("ETHUSDT"));

    let mut invalid = wire(DEPTH);
    invalid.venue.as_mut().unwrap().product = pb::Product::Unspecified.into();
    let err = h
        .client
        .subscribe(pb::SubscribeRequest {
            topics: vec![invalid],
            kline_history: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    let err = h
        .client
        .get_k_lines(pb::GetKLinesRequest {
            topic: Some(wire(DEPTH)),
            limit: 1,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err:?}");
    h.stop().await;
}

/// A client that stops reading must not hold the hub back, and when it
/// reads again it must end up with exactly the server's book: it gets a
/// fresh snapshot in place of what it missed, and every delta after a
/// snapshot follows on in seq order.
#[tokio::test]
async fn a_slow_subscriber_is_resynced_with_a_snapshot() {
    const DELTAS: u64 = 20_000;
    let options = ServiceOptions {
        broadcast_capacity: 16,
        subscriber_buffer: 1,
        ..ServiceOptions::default()
    };
    let mut h = Harness::start(&[DEPTH], options).await;
    let mut stream = h.subscribe(&[DEPTH], 0).await;
    let first = next(&mut stream).await;
    assert!(matches!(first.payload, Some(Payload::BookStale(_))));

    h.send(MarketEvent::Book(BookUpdate::Snapshot(levels(
        1,
        vec![level(dec!(100), dec!(1))],
        vec![level(dec!(200), dec!(1))],
    ))));
    for i in 0..DELTAS {
        // Walk a bid level up and down so the book keeps changing.
        let price = dec!(50) + Decimal::from(i % 40);
        let qty = Decimal::from(i % 7);
        h.send(MarketEvent::Book(BookUpdate::Delta(levels(
            2 + i,
            vec![level(price, qty)],
            vec![],
        ))));
    }

    // Wait, on another connection, until the hub has applied everything.
    let mut probe = Harness::connect(h.addr).await;
    let last_seq = 1 + DELTAS;
    let server_book = loop {
        let book = probe
            .get_order_book(pb::GetOrderBookRequest {
                topic: Some(wire(DEPTH)),
                depth: 0,
            })
            .await
            .unwrap()
            .into_inner();
        if book.seq == last_seq {
            break book;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    // Now read everything and rebuild the book client-side.
    let mut bids: BTreeMap<Decimal, Decimal> = BTreeMap::new();
    let mut asks: BTreeMap<Decimal, Decimal> = BTreeMap::new();
    let (mut seq, mut snapshots) = (0, 0);
    let apply = |side: &mut BTreeMap<Decimal, Decimal>, levels: &[pb::PriceLevel]| {
        for l in levels {
            let (p, q): (Decimal, Decimal) =
                (l.price.parse().unwrap(), l.quantity.parse().unwrap());
            if q.is_zero() {
                side.remove(&p);
            } else {
                side.insert(p, q);
            }
        }
    };
    while seq < last_seq {
        let u = next(&mut stream).await;
        match u.payload.unwrap() {
            Payload::BookSnapshot(b) => {
                assert!(
                    u.seq >= seq,
                    "snapshots move forward: {} after {seq}",
                    u.seq
                );
                snapshots += 1;
                bids.clear();
                asks.clear();
                apply(&mut bids, &b.bids);
                apply(&mut asks, &b.asks);
            }
            Payload::BookDelta(d) => {
                assert_eq!(u.seq, seq + 1, "deltas follow on without holes");
                apply(&mut bids, &d.bids);
                apply(&mut asks, &d.asks);
            }
            other => panic!("unexpected {other:?}"),
        }
        seq = u.seq;
    }
    assert!(
        snapshots >= 2,
        "the stalled subscriber was resynced at least once (snapshots: {snapshots})"
    );
    let mut want_bids = BTreeMap::new();
    let levels = server_book.levels.unwrap();
    apply(&mut want_bids, &levels.bids);
    assert_eq!(bids, want_bids);
    assert_eq!(asks.len(), levels.asks.len());
    h.stop().await;
}

#[tokio::test]
async fn refuses_to_start_with_a_broken_plan() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut service = MarketDataService::new();
    service.publish(
        SessionId::new("nope"),
        Subscription::Depth {
            symbol: Symbol::new("BTCUSDT"),
        },
    );
    let err = service
        .serve_with_listener(listener, std::future::pending())
        .await
        .unwrap_err();
    assert!(matches!(err, ServiceError::UnknownSession(_)), "{err}");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let err = MarketDataService::new()
        .serve_with_listener(listener, std::future::pending())
        .await
        .unwrap_err();
    assert!(matches!(err, ServiceError::NoTopics), "{err}");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_feed, rx) = mpsc::unbounded_channel();
    let mut service = MarketDataService::new();
    service.add_source(
        SessionId::new("binance"),
        Scripted {
            feed: Mutex::new(Some(rx)),
            recent: Vec::new(),
            history: Vec::new(),
            queries: Arc::default(),
            refuse: false,
        },
    );
    service.publish(
        SessionId::new("binance"),
        Subscription::BookTicker {
            symbol: Symbol::new("BTCUSDT"),
        },
    );
    let err = service
        .serve_with_listener(listener, std::future::pending())
        .await
        .unwrap_err();
    assert!(matches!(err, ServiceError::UnsupportedChannel(_)), "{err}");
}

#[tokio::test]
async fn trades_and_tickers_keep_what_snapshots_need() {
    let options = ServiceOptions {
        trade_history: 2,
        ..ServiceOptions::default()
    };
    let mut h = Harness::start(&[TRADE, TICKER], options).await;
    let mut stream = h.subscribe(&[TRADE, TICKER], 0).await;
    let first = next(&mut stream).await;
    let Some(Payload::TradeSnapshot(s)) = first.payload else {
        panic!("{first:?}")
    };
    assert!(s.trades.is_empty());
    let first = next(&mut stream).await;
    assert!(
        matches!(
            first.payload,
            Some(Payload::TickerSnapshot(pb::TickerSnapshot { ticker: None }))
        ),
        "no ticker yet: {first:?}"
    );

    h.send(MarketEvent::Trade(trade(1, "BTCUSDT", Side::Buy)));
    // Not published here: ignored.
    h.send(MarketEvent::Trade(trade(9, "ETHUSDT", Side::Buy)));
    h.send(MarketEvent::Trade(trade(2, "BTCUSDT", Side::Sell)));
    h.send(MarketEvent::Trade(trade(3, "BTCUSDT", Side::Buy)));
    for (seq, id) in [(1, "1"), (2, "2"), (3, "3")] {
        let u = next(&mut stream).await;
        let Some(Payload::Trade(t)) = &u.payload else {
            panic!("{u:?}")
        };
        assert_eq!((u.seq, t.trade_id.as_str()), (seq, id));
    }

    h.send(MarketEvent::Ticker(ticker(T0 + 2_000, dec!(105))));
    // Older than the one held: dropped.
    h.send(MarketEvent::Ticker(ticker(T0 + 1_000, dec!(104))));
    h.send(MarketEvent::Ticker(ticker(T0 + 3_000, dec!(106))));
    for (seq, last) in [(1, "105"), (2, "106")] {
        let u = next(&mut stream).await;
        let Some(Payload::Ticker(t)) = &u.payload else {
            panic!("{u:?}")
        };
        assert_eq!((u.seq, t.last.as_str()), (seq, last));
    }

    // A late subscriber starts from the newest two trades and the last ticker.
    let mut ws = ws_connect(h.addr).await;
    ws_send(
        &mut ws,
        json!({"op": "subscribe", "topics": [TRADE, TICKER]}),
    )
    .await;
    assert_eq!(ws_next(&mut ws).await["type"], "subscribed");
    let trades = ws_next(&mut ws).await;
    assert_eq!(
        trades,
        json!({"type": "trade_snapshot", "topic": TRADE, "seq": 3, "trades": [
            {"id": "2", "price": "102", "quantity": "0.5", "side": "sell", "time": T0 + 2},
            {"id": "3", "price": "103", "quantity": "0.5", "side": "buy", "time": T0 + 3},
        ]})
    );
    assert_eq!(
        ws_next(&mut ws).await,
        json!({"type": "ticker_snapshot", "topic": TICKER, "seq": 2, "ticker": {
            "open": "100", "high": "110", "low": "90", "last": "106", "volume": "12.5",
            "quote_volume": "1250", "trade_count": 40,
            "window_start": T0 + 3_000 - 86_400_000, "event_time": T0 + 3_000,
        }})
    );
    h.send(MarketEvent::Trade(trade(4, "BTCUSDT", Side::Sell)));
    let t = ws_next(&mut ws).await;
    assert_eq!(
        (t["type"].clone(), t["seq"].clone()),
        (json!("trade"), json!(4))
    );
    assert_eq!(t["trade"]["side"], "sell");
    h.stop().await;
}

// --- WebSocket (JSON at /ws, same port) ---

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn ws_connect(addr: std::net::SocketAddr) -> Ws {
    let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
        .await
        .expect("websocket handshake");
    ws
}

async fn ws_send(ws: &mut Ws, request: serde_json::Value) {
    ws.send(WsMessage::text(request.to_string())).await.unwrap();
}

/// The next JSON message (pings skipped).
async fn ws_next(ws: &mut Ws) -> serde_json::Value {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("a message in time")
            .expect("socket still open")
            .unwrap();
        match message {
            WsMessage::Text(text) => return serde_json::from_str(text.as_str()).unwrap(),
            WsMessage::Ping(_) | WsMessage::Pong(_) => {}
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[tokio::test]
async fn websocket_snapshots_updates_and_unsubscribe() {
    let h = Harness::start(&[KLINE, DEPTH], ServiceOptions::default()).await;
    let mut ws = ws_connect(h.addr).await;

    ws_send(
        &mut ws,
        json!({"op": "subscribe", "id": 1, "topics": [DEPTH, KLINE, DEPTH], "kline_history": 2}),
    )
    .await;
    assert_eq!(
        ws_next(&mut ws).await,
        json!({"type": "subscribed", "id": 1, "topics": [KLINE, DEPTH]})
    );
    let klines = ws_next(&mut ws).await;
    assert_eq!(klines["type"], "kline_snapshot");
    assert_eq!(klines["topic"], KLINE);
    assert_eq!(klines["seq"], 0);
    let starts: Vec<i64> = klines["klines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| (k["start_time"].as_i64().unwrap() - T0) / 60_000)
        .collect();
    assert_eq!(starts, [4, 5], "the newest two closed klines");
    assert_eq!(klines["klines"][1]["close"], "105");
    assert_eq!(
        ws_next(&mut ws).await,
        json!({"type": "book_stale", "topic": DEPTH, "seq": 0})
    );

    h.send(MarketEvent::Book(BookUpdate::Snapshot(levels(
        10,
        vec![level(dec!(99), dec!(2)), level(dec!(100), dec!(1))],
        vec![level(dec!(101), dec!(1))],
    ))));
    assert_eq!(
        ws_next(&mut ws).await,
        json!({
            "type": "book_snapshot", "topic": DEPTH, "seq": 1,
            "bids": [["100", "1"], ["99", "2"]], "asks": [["101", "1"]],
            "update_id": 10, "event_time": T0,
        })
    );
    h.send(MarketEvent::Book(BookUpdate::Delta(levels(
        11,
        vec![level(dec!(100), dec!(0))],
        vec![],
    ))));
    let delta = ws_next(&mut ws).await;
    assert_eq!(delta["type"], "book_delta");
    assert_eq!(delta["seq"], 2);
    assert_eq!(delta["bids"], json!([["100", "0"]]));

    h.send(MarketEvent::KLine(kline(6, true)));
    let k = ws_next(&mut ws).await;
    assert_eq!(k["type"], "kline");
    assert_eq!(
        (k["topic"].clone(), k["seq"].clone()),
        (json!(KLINE), json!(1))
    );
    assert_eq!(k["kline"]["closed"], true);

    ws_send(
        &mut ws,
        json!({"op": "unsubscribe", "id": 2, "topics": [DEPTH, "binance:spot:depth:ETHUSDT"]}),
    )
    .await;
    assert_eq!(
        ws_next(&mut ws).await,
        json!({"type": "unsubscribed", "id": 2, "topics": [DEPTH]}),
        "only what was subscribed"
    );
    h.send(MarketEvent::Book(BookUpdate::Delta(levels(
        12,
        vec![level(dec!(98), dec!(1))],
        vec![],
    ))));
    ws_send(&mut ws, json!({"op": "ping", "id": 3})).await;
    assert_eq!(
        ws_next(&mut ws).await,
        json!({"type": "pong", "id": 3}),
        "no more depth updates"
    );

    // Shutting down closes the socket with "going away".
    h.stop().await;
    let close = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                Some(Ok(WsMessage::Close(frame))) => return frame,
                Some(Ok(_)) => {}
                other => panic!("expected a close frame, got {other:?}"),
            }
        }
    })
    .await
    .expect("closed in time");
    assert_eq!(close.unwrap().code, CloseCode::Away);
}

#[tokio::test]
async fn websocket_requests_and_errors() {
    let options = ServiceOptions {
        ws_max_topics: 1,
        ..ServiceOptions::default()
    };
    let h = Harness::start(&[KLINE, DEPTH], options).await;
    let mut ws = ws_connect(h.addr).await;
    let mut ask = async |request: serde_json::Value| {
        ws_send(&mut ws, request).await;
        ws_next(&mut ws).await
    };

    assert_eq!(
        ask(json!({"op": "topics", "id": "t"})).await,
        json!({"type": "topics", "id": "t", "topics": [KLINE, DEPTH]})
    );
    let klines = ask(json!({"op": "klines", "topic": KLINE, "limit": 2})).await;
    assert_eq!(klines["type"], "klines");
    assert!(klines.get("id").is_none(), "no id asked, none echoed");
    assert_eq!(klines["klines"].as_array().unwrap().len(), 2);
    assert_eq!(
        ask(json!({"op": "book", "id": 1, "topic": DEPTH})).await,
        json!({"type": "book", "id": 1, "topic": DEPTH, "seq": 0, "synced": false})
    );

    let code = |reply: serde_json::Value| {
        (
            reply["type"].clone(),
            reply["code"].clone(),
            reply["id"].clone(),
        )
    };
    let error = |c: &str, id: serde_json::Value| (json!("error"), json!(c), id);
    assert_eq!(
        code(ask(json!({"op": "subscribe", "id": 5, "topic": [DEPTH]})).await),
        error("invalid_request", json!(5)),
        "a typo is refused"
    );
    assert_eq!(
        code(
            ask(json!({"op": "subscribe", "id": 6, "topics": ["binance:spot:depth:ETHUSDT"]}))
                .await
        ),
        error("not_found", json!(6))
    );
    assert_eq!(
        code(ask(json!({"op": "subscribe", "id": 7, "topics": ["bogus"]})).await),
        error("invalid_request", json!(7))
    );
    assert_eq!(
        code(ask(json!({"op": "subscribe", "id": 8, "topics": [KLINE, DEPTH]})).await),
        error("too_many_topics", json!(8))
    );
    assert_eq!(
        code(ask(json!({"op": "klines", "id": 9, "topic": DEPTH})).await),
        error("invalid_request", json!(9))
    );
    drop(ask);
    ws.send(WsMessage::text("not json")).await.unwrap();
    assert_eq!(
        code(ws_next(&mut ws).await),
        error("invalid_request", json!(null))
    );
    ws.send(WsMessage::binary(vec![1, 2, 3])).await.unwrap();
    assert_eq!(
        code(ws_next(&mut ws).await),
        error("invalid_request", json!(null))
    );

    // Errors leave the connection usable.
    ws_send(&mut ws, json!({"op": "ping"})).await;
    assert_eq!(ws_next(&mut ws).await, json!({"type": "pong"}));

    // Plain HTTP on the same port.
    let mut http = tokio::net::TcpStream::connect(h.addr).await.unwrap();
    http.write_all(b"GET /healthz HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    http.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.ends_with("ok"), "{response}");
    h.stop().await;
}

/// Like the gRPC case: a client that stops reading is resynced with a
/// snapshot and ends up with exactly the server's book. The deltas add up
/// to well over what socket buffers hold, so the server's sends block.
#[tokio::test]
async fn a_slow_websocket_client_is_resynced_with_a_snapshot() {
    const DELTAS: u64 = 40_000;
    const LEVELS: u64 = 20;
    let options = ServiceOptions {
        broadcast_capacity: 16,
        ws_send_timeout: Duration::from_secs(120),
        ..ServiceOptions::default()
    };
    let mut h = Harness::start(&[DEPTH], options).await;
    let mut ws = ws_connect(h.addr).await;
    ws_send(&mut ws, json!({"op": "subscribe", "topics": [DEPTH]})).await;
    assert_eq!(ws_next(&mut ws).await["type"], "subscribed");
    assert_eq!(ws_next(&mut ws).await["type"], "book_stale");

    h.send(MarketEvent::Book(BookUpdate::Snapshot(levels(
        1,
        vec![level(dec!(10000), dec!(1))],
        vec![level(dec!(20000), dec!(1))],
    ))));
    for i in 0..DELTAS {
        let bids = (0..LEVELS)
            .map(|j| {
                let n = i * LEVELS + j;
                level(dec!(5000) + Decimal::from(n % 400), Decimal::from(n % 7))
            })
            .collect();
        h.send(MarketEvent::Book(BookUpdate::Delta(levels(
            2 + i,
            bids,
            vec![],
        ))));
    }
    let last_seq = 1 + DELTAS;
    let server_book = loop {
        let book = h.book().await;
        if book.seq == last_seq {
            break book;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let mut bids: BTreeMap<Decimal, Decimal> = BTreeMap::new();
    let apply = |side: &mut BTreeMap<Decimal, Decimal>, levels: &serde_json::Value| {
        for l in levels.as_array().unwrap() {
            let p: Decimal = l[0].as_str().unwrap().parse().unwrap();
            let q: Decimal = l[1].as_str().unwrap().parse().unwrap();
            if q.is_zero() {
                side.remove(&p);
            } else {
                side.insert(p, q);
            }
        }
    };
    let (mut seq, mut snapshots) = (0, 0);
    while seq < last_seq {
        let u = ws_next(&mut ws).await;
        let useq = u["seq"].as_u64().unwrap();
        match u["type"].as_str().unwrap() {
            "book_snapshot" => {
                assert!(useq >= seq, "snapshots move forward: {useq} after {seq}");
                snapshots += 1;
                bids.clear();
                apply(&mut bids, &u["bids"]);
            }
            "book_delta" => {
                assert_eq!(useq, seq + 1, "deltas follow on without holes");
                apply(&mut bids, &u["bids"]);
            }
            other => panic!("unexpected {other}"),
        }
        seq = useq;
    }
    assert!(
        snapshots >= 2,
        "the stalled client was resynced at least once (snapshots: {snapshots})"
    );
    let mut want = BTreeMap::new();
    for l in &server_book.levels.unwrap().bids {
        want.insert(l.price.parse().unwrap(), l.quantity.parse().unwrap());
    }
    assert_eq!(bids, want);
    h.stop().await;
}

#[tokio::test]
async fn the_rust_client_feeds_books_and_trades_and_says_when_it_drops() {
    use arrakis_marketdata_service::client::{FeedEvent, run_feed};

    let h = Harness::start(&[DEPTH, TRADE], ServiceOptions::default()).await;
    let (tx, mut rx) = mpsc::channel(64);
    let topics = vec![DEPTH.parse().unwrap(), TRADE.parse().unwrap()];
    let feed = tokio::spawn(run_feed(format!("http://{}", h.addr), topics, 0, tx));
    let next = async |rx: &mut mpsc::Receiver<FeedEvent>| {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("an event")
            .expect("the feed runs")
    };

    let book = levels(
        7,
        vec![level(dec!(99), dec!(2))],
        vec![level(dec!(101), dec!(1))],
    );
    // Wait until the subscription is in place: connected, then the first
    // snapshot (no book yet) arrives.
    assert_eq!(next(&mut rx).await, FeedEvent::Connected);
    let first = next(&mut rx).await;
    assert!(matches!(first, FeedEvent::Book { .. }), "{first:?}");
    h.send(MarketEvent::Book(BookUpdate::Snapshot(book.clone())));
    h.send(MarketEvent::Trade(trade(1, "BTCUSDT", Side::Buy)));
    let (mut got_book, mut got_trade) = (false, false);
    while !(got_book && got_trade) {
        match next(&mut rx).await {
            FeedEvent::Book {
                update: BookUpdate::Snapshot(levels),
                ..
            } if levels.update_id == 7 => {
                assert_eq!(levels.bids, book.bids);
                got_book = true;
            }
            FeedEvent::Trade { topic, trade } => {
                assert_eq!(topic.to_string(), TRADE);
                assert_eq!(trade.trade_id.as_str(), "1");
                got_trade = true;
            }
            _ => {}
        }
    }

    h.stop().await;
    loop {
        if next(&mut rx).await == FeedEvent::Disconnected {
            break;
        }
    }
    drop(rx);
    feed.abort();
}

#[tokio::test]
async fn serves_a_source_whose_warm_up_fails() {
    let (feed, rx) = mpsc::unbounded_channel();
    let queries = Arc::new(Mutex::new(Vec::new()));
    let mut service = MarketDataService::new();
    let session = SessionId::new("binance");
    service.add_source(
        session.clone(),
        Scripted {
            feed: Mutex::new(Some(rx)),
            recent: Vec::new(),
            history: Vec::new(),
            queries: Arc::clone(&queries),
            refuse: true,
        },
    );
    for t in [KLINE, "binance:spot:kline:BTCUSDT:5m", TRADE] {
        service.publish(session.clone(), t.parse::<Topic>().unwrap().channel);
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(service.serve_with_listener(listener, async {
        let _ = stopped.await;
    }));
    let mut client = Harness::connect(addr).await;
    assert_eq!(
        queries.lock().unwrap().len(),
        1,
        "the source's other kline topics are not asked after its first failure"
    );

    let mut stream = client
        .subscribe(pb::SubscribeRequest {
            topics: vec![wire(KLINE)],
            kline_history: 10,
        })
        .await
        .unwrap()
        .into_inner();
    let first = next(&mut stream).await;
    let Some(Payload::KlineSnapshot(s)) = first.payload else {
        panic!("{first:?}")
    };
    assert!(s.klines.is_empty(), "no history yet");
    // The stream still flows.
    feed.send(Feed::Market(MarketEvent::KLine(kline(0, true))))
        .unwrap();
    let update = next(&mut stream).await;
    let Some(Payload::Kline(k)) = update.payload else {
        panic!("{update:?}")
    };
    assert_eq!(minutes(&[k]), [0]);

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("server stops")
        .unwrap()
        .unwrap();
}
