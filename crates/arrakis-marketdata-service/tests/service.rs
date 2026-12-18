//! The service end to end: a scripted exchange in, a real gRPC client out.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrakis_exchange::{EventSink, ExchangeApi, KLineQuery};
use arrakis_marketdata::Topic;
use arrakis_marketdata_proto::v1 as pb;
use arrakis_marketdata_proto::v1::market_data_client::MarketDataClient;
use arrakis_marketdata_service::{MarketDataService, ServiceError, ServiceOptions};
use arrakis_types::{
    Amount, BalanceMap, BookLevels, BookUpdate, ConnectionState, Decimal, ExchangeError,
    ExchangeId, Interval, KLine, Market, MarketEvent, MarketType, Order, OrderId, Price,
    PriceLevel, Quantity, SessionId, SubmitOrder, Subscription, Symbol, Timestamp,
};
use pb::update::Payload;
use rust_decimal_macros::dec;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::transport::Channel;

const T0: i64 = 1_700_000_040_000; // a minute boundary
const KLINE: &str = "binance:spot:kline:BTCUSDT:1m";
const DEPTH: &str = "binance:spot:depth:BTCUSDT";

enum Feed {
    Market(MarketEvent),
    Disconnect,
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
}

impl ExchangeApi for Scripted {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Binance
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }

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

    async fn query_balances(&self) -> Result<BalanceMap, ExchangeError> {
        Ok(BalanceMap::new())
    }

    async fn query_open_orders(&self, _symbol: &Symbol) -> Result<Vec<Order>, ExchangeError> {
        Ok(Vec::new())
    }

    async fn submit_order(&self, _order: &SubmitOrder) -> Result<Order, ExchangeError> {
        Err(ExchangeError::Unsupported("market data only".into()))
    }

    async fn cancel_order(&self, _symbol: &Symbol, _id: &OrderId) -> Result<(), ExchangeError> {
        Err(ExchangeError::Unsupported("market data only".into()))
    }

    async fn cancel_all_orders(&self, _symbol: &Symbol) -> Result<Vec<OrderId>, ExchangeError> {
        Err(ExchangeError::Unsupported("market data only".into()))
    }

    fn check_subscription(&self, _subscription: &Subscription) -> Result<(), ExchangeError> {
        Ok(())
    }

    async fn run_market_stream(&self, _subscriptions: Vec<Subscription>, sink: EventSink) {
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
                        Some(Feed::Disconnect) => sink.connection(ConnectionState::Disconnected).await,
                        None => return sink.closed().await,
                    };
                    if sent.is_err() {
                        return;
                    }
                }
            }
        }
    }

    async fn run_user_stream(&self, _sink: EventSink) {}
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

    // Warm-up loaded the closed klines; the forming one was left out.
    let first = next(&mut stream).await;
    assert_eq!(first.topic, Some(wire(KLINE)));
    assert_eq!(first.seq, 0);
    let Some(Payload::KlineSnapshot(snapshot)) = first.payload else {
        panic!("snapshot first: {first:?}")
    };
    assert_eq!(minutes(&snapshot.klines), [3, 4, 5]);

    h.send(MarketEvent::KLine(kline(6, false)));
    h.send(MarketEvent::KLine(kline(6, true)));
    let update = next(&mut stream).await;
    assert_eq!(update.seq, 1, "the forming kline is not published");
    assert!(matches!(&update.payload, Some(Payload::Kline(k)) if k.close == "106" && k.closed));

    // Minutes 7 and 8 never arrive live: they are fetched, in order.
    h.send(MarketEvent::KLine(kline(9, true)));
    let mut got = Vec::new();
    for seq in 2..=4 {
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
    assert_eq!(recent.seq, 4);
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

    h.feed.send(Feed::Disconnect).unwrap();
    let stale = next(&mut stream).await;
    assert_eq!(stale.seq, 3, "the duplicate delta took no seq");
    assert!(matches!(stale.payload, Some(Payload::BookStale(_))));
    assert!(!h.book().await.synced);
    h.stop().await;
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
}
