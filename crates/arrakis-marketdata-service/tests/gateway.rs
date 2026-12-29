//! The gateway end to end: two market data services with scripted exchanges
//! behind it, real clients in front.

use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::Duration;

use arrakis_exchange::{EventSink, Exchange, KLineQuery, MarketDataApi, MarketStreamApi};
use arrakis_marketdata::Topic;
use arrakis_marketdata_proto::v1 as pb;
use arrakis_marketdata_proto::v1::market_data_client::MarketDataClient;
use arrakis_marketdata_service::gateway::{Gateway, GatewayConfig, UpstreamConfig};
use arrakis_marketdata_service::{MarketDataService, ServiceError};
use arrakis_types::{
    Amount, BookLevels, BookUpdate, ConnectionState, Decimal, ExchangeError, ExchangeId, Interval,
    KLine, Market, MarketEvent, MarketType, Price, PriceLevel, PublicTrade, Quantity, SessionId,
    Side, Subscription, Symbol, Timestamp, TradeId,
};
use futures_util::{SinkExt as _, StreamExt as _};
use pb::update::Payload;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::Streaming;
use tonic::transport::Channel;

const BINANCE: &str = "binance:spot:depth:BTCUSDT";
const KRAKEN: &str = "kraken:spot:depth:BTCUSDT";

struct Scripted {
    id: ExchangeId,
    events: Mutex<Option<mpsc::UnboundedReceiver<MarketEvent>>>,
    history: Vec<KLine>,
}

impl Exchange for Scripted {
    fn exchange(&self) -> ExchangeId {
        self.id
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
        _query: KLineQuery,
    ) -> Result<Vec<KLine>, ExchangeError> {
        Ok(self.history.clone())
    }
}

impl MarketStreamApi for Scripted {
    fn check_subscription(&self, _subscription: &Subscription) -> Result<(), ExchangeError> {
        Ok(())
    }
    async fn run_market_stream(&self, _subscriptions: Vec<Subscription>, sink: EventSink) {
        let mut events = self.events.lock().unwrap().take().expect("one stream");
        let _ = sink.connection(ConnectionState::Connected).await;
        loop {
            tokio::select! {
                () = sink.closed() => return,
                Some(event) = events.recv() => {
                    if sink.market(event).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

fn kline(id: ExchangeId, minute: i64, closed: bool) -> KLine {
    let start = 1_700_000_040_000 + minute * 60_000;
    let price = Price::new(Decimal::from(100 + minute));
    KLine {
        exchange: id,
        symbol: Symbol::new("BTCUSDT"),
        interval: Interval::M1,
        start_time: Timestamp::from_millis(start),
        end_time: Timestamp::from_millis(start + 59_999),
        open: price,
        high: price,
        low: price,
        close: price,
        volume: Quantity::new(Decimal::ONE),
        quote_volume: Amount::new(Decimal::ONE),
        trade_count: 1,
        closed,
    }
}

fn levels(id: u64, bids: &[(i64, i64)], asks: &[(i64, i64)]) -> BookLevels {
    let side = |l: &[(i64, i64)]| {
        l.iter()
            .map(|&(p, q)| PriceLevel {
                price: Price::new(Decimal::from(p)),
                quantity: Quantity::new(Decimal::from(q)),
            })
            .collect()
    };
    BookLevels {
        symbol: Symbol::new("BTCUSDT"),
        bids: side(bids),
        asks: side(asks),
        update_id: id,
        event_time: Timestamp::from_millis(1),
    }
}

fn trade(id: u64) -> MarketEvent {
    MarketEvent::Trade(PublicTrade {
        symbol: Symbol::new("BTCUSDT"),
        trade_id: TradeId::new(id.to_string()),
        price: Price::new(Decimal::from(100)),
        quantity: Quantity::new(Decimal::ONE),
        taker_side: Side::Buy,
        traded_at: Timestamp::from_millis(id as i64),
    })
}

struct Server {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), ServiceError>>,
}

impl Server {
    async fn stop(self) {
        let _ = self.stop.send(());
        self.task.await.unwrap().unwrap();
    }
}

/// A market data service on `addr` with one scripted exchange, `minutes` closed klines in its history.
async fn upstream(
    addr: &str,
    id: ExchangeId,
    minutes: i64,
) -> (Server, mpsc::UnboundedSender<MarketEvent>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let mut service = MarketDataService::new();
    let session = SessionId::new("x");
    service.add_source(
        session.clone(),
        Scripted {
            id,
            events: Mutex::new(Some(rx)),
            history: (0..minutes).map(|m| kline(id, m, true)).collect(),
        },
    );
    let symbol = Symbol::new("BTCUSDT");
    for channel in [
        Subscription::Depth {
            symbol: symbol.clone(),
        },
        Subscription::Trade {
            symbol: symbol.clone(),
        },
        Subscription::KLine {
            symbol,
            interval: Interval::M1,
        },
    ] {
        service.publish(session.clone(), channel);
    }
    let listener = TcpListener::bind(addr).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(service.serve_with_listener(listener, async {
        let _ = stopped.await;
    }));
    (Server { addr, stop, task }, tx)
}

async fn gateway(upstreams: &[SocketAddr], wait: u64) -> Server {
    let config = GatewayConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        upstreams: upstreams
            .iter()
            .enumerate()
            .map(|(i, addr)| UpstreamConfig {
                name: format!("up{i}"),
                url: format!("http://{addr}"),
            })
            .collect(),
        kline_capacity: 100,
        trade_history: 10,
        broadcast_capacity: 100,
        startup_wait_secs: wait,
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(
        Gateway::new(config)
            .unwrap()
            .serve_with_listener(listener, async {
                let _ = stopped.await;
            }),
    );
    Server { addr, stop, task }
}

async fn client(addr: SocketAddr) -> MarketDataClient<Channel> {
    MarketDataClient::connect(format!("http://{addr}"))
        .await
        .unwrap()
}

async fn topics(client: &mut MarketDataClient<Channel>) -> Vec<String> {
    let answer = client.list_topics(pb::ListTopicsRequest {}).await.unwrap();
    answer
        .into_inner()
        .topics
        .into_iter()
        .map(|t| t.key)
        .collect()
}

async fn subscribe(client: &mut MarketDataClient<Channel>, topic: &str) -> Streaming<pb::Update> {
    let topic: Topic = topic.parse().unwrap();
    client
        .subscribe(pb::SubscribeRequest {
            topics: vec![pb::Topic::try_from(&topic).unwrap()],
            kline_history: 3,
        })
        .await
        .unwrap()
        .into_inner()
}

async fn next(stream: &mut Streaming<pb::Update>) -> (u64, Payload) {
    let update = tokio::time::timeout(Duration::from_secs(15), stream.message())
        .await
        .expect("an update in time")
        .unwrap()
        .expect("the stream goes on");
    (update.seq, update.payload.unwrap())
}

/// Reads until `wanted`, checking that seqs are consecutive; returns its seq.
async fn until(
    stream: &mut Streaming<pb::Update>,
    last: &mut u64,
    wanted: impl Fn(&Payload) -> bool,
) -> Payload {
    loop {
        let (seq, payload) = next(stream).await;
        assert_eq!(seq, *last + 1, "{payload:?}");
        *last = seq;
        if wanted(&payload) {
            return payload;
        }
    }
}

fn best_bid(b: &pb::BookLevels) -> &str {
    &b.bids[0].price
}

#[tokio::test]
async fn serves_both_upstreams_and_survives_one_restarting() {
    let (a, a_feed) = upstream("127.0.0.1:0", ExchangeId::Binance, 5).await;
    let (b, b_feed) = upstream("127.0.0.1:0", ExchangeId::Kraken, 5).await;
    let gw = gateway(&[a.addr, b.addr], 30).await;
    let mut c = client(gw.addr).await;
    let all = topics(&mut c).await;
    assert_eq!(all.len(), 6, "{all:?}");

    let (mut ba, mut kr) = (
        subscribe(&mut c, BINANCE).await,
        subscribe(&mut c, KRAKEN).await,
    );
    let mut tr = subscribe(&mut c, "binance:spot:trade:BTCUSDT").await;
    let mut kl = subscribe(&mut c, "binance:spot:kline:BTCUSDT:1m").await;
    let (mut ba_seq, first) = next(&mut ba).await;
    assert!(matches!(first, Payload::BookStale(_)));
    let (mut kr_seq, _) = next(&mut kr).await;
    let (mut tr_seq, _) = next(&mut tr).await;
    let (mut kl_seq, first) = next(&mut kl).await;
    // The gateway may still have been loading: its snapshot then follows.
    let klines = match first {
        Payload::KlineSnapshot(s) if !s.klines.is_empty() => s.klines,
        _ => match until(&mut kl, &mut kl_seq, |_| true).await {
            Payload::KlineSnapshot(s) => s.klines,
            other => panic!("{other:?}"),
        },
    };
    assert_eq!(klines.last().unwrap().close, "104");

    let snapshot =
        |bid| MarketEvent::Book(BookUpdate::Snapshot(levels(10, &[(bid, 1)], &[(200, 1)])));
    a_feed.send(snapshot(100)).unwrap();
    b_feed.send(snapshot(90)).unwrap();
    until(
        &mut ba,
        &mut ba_seq,
        |p| matches!(p, Payload::BookSnapshot(b) if best_bid(b) == "100"),
    )
    .await;
    until(
        &mut kr,
        &mut kr_seq,
        |p| matches!(p, Payload::BookSnapshot(b) if best_bid(b) == "90"),
    )
    .await;
    a_feed
        .send(MarketEvent::Book(BookUpdate::Delta(levels(
            11,
            &[(101, 2), (100, 0)],
            &[],
        ))))
        .unwrap();
    until(
        &mut ba,
        &mut ba_seq,
        |p| matches!(p, Payload::BookDelta(b) if b.bids.len() == 2),
    )
    .await;
    for id in 1..=3 {
        a_feed.send(trade(id)).unwrap();
    }
    until(
        &mut tr,
        &mut tr_seq,
        |p| matches!(p, Payload::Trade(t) if t.trade_id == "3"),
    )
    .await;

    // A late subscriber starts from the gateway's own state.
    let mut late = subscribe(&mut c, BINANCE).await;
    let (_, first) = next(&mut late).await;
    assert!(
        matches!(first, Payload::BookSnapshot(b) if b.bids.len() == 1 && best_bid(&b) == "101")
    );

    // One upstream goes: only its book is stale.
    let addr = a.addr.to_string();
    a.stop().await;
    until(&mut ba, &mut ba_seq, |p| matches!(p, Payload::BookStale(_))).await;
    b_feed
        .send(MarketEvent::Book(BookUpdate::Delta(levels(
            11,
            &[(91, 1)],
            &[],
        ))))
        .unwrap();
    let after = until(&mut kr, &mut kr_seq, |_| true).await;
    assert!(matches!(after, Payload::BookDelta(_)), "{after:?}");
    assert_eq!(topics(&mut c).await.len(), 6);

    // It returns, two candles on: clients keep their streams and catch up.
    let (a, a_feed) = upstream(&addr, ExchangeId::Binance, 7).await;
    a_feed.send(snapshot(105)).unwrap();
    until(
        &mut ba,
        &mut ba_seq,
        |p| matches!(p, Payload::BookSnapshot(b) if best_bid(b) == "105"),
    )
    .await;
    for close in ["105", "106"] {
        let next = until(&mut kl, &mut kl_seq, |_| true).await;
        assert!(
            matches!(&next, Payload::Kline(k) if k.close == close && k.closed),
            "{next:?}"
        );
    }

    drop((c, ba, kr, tr, kl, late));
    gw.stop().await;
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn a_topic_comes_from_the_first_upstream_that_has_it() {
    let (first, first_feed) = upstream("127.0.0.1:0", ExchangeId::Binance, 0).await;
    let (second, second_feed) = upstream("127.0.0.1:0", ExchangeId::Binance, 0).await;
    let gw = gateway(&[first.addr, second.addr], 30).await;
    let mut c = client(gw.addr).await;
    assert_eq!(topics(&mut c).await.len(), 3);
    let mut stream = subscribe(&mut c, BINANCE).await;
    let (mut seq, _) = next(&mut stream).await;
    let book = |bid| MarketEvent::Book(BookUpdate::Snapshot(levels(1, &[(bid, 1)], &[(200, 1)])));
    second_feed.send(book(50)).unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    first_feed.send(book(60)).unwrap();
    let got = until(&mut stream, &mut seq, |p| {
        matches!(p, Payload::BookSnapshot(_))
    })
    .await;
    assert!(matches!(got, Payload::BookSnapshot(b) if best_bid(&b) == "60"));
    drop((c, stream));
    gw.stop().await;
    first.stop().await;
    second.stop().await;
}

#[tokio::test]
async fn an_upstream_that_comes_later_adds_its_topics_and_websocket_works() {
    let (a, a_feed) = upstream("127.0.0.1:0", ExchangeId::Binance, 1).await;
    // An address nobody listens on yet.
    let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let late_addr = free.local_addr().unwrap();
    drop(free);
    let gw = gateway(&[a.addr, late_addr], 1).await;
    let mut c = client(gw.addr).await;
    assert_eq!(topics(&mut c).await.len(), 3);
    let (b, _b_feed) = upstream(&late_addr.to_string(), ExchangeId::Kraken, 1).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while topics(&mut c).await.len() < 6 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the late upstream joins");

    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/ws", gw.addr))
        .await
        .unwrap();
    let request = serde_json::json!({"op": "subscribe", "id": 1, "topics": [BINANCE, KRAKEN]});
    ws.send(request.to_string().into()).await.unwrap();
    a_feed
        .send(MarketEvent::Book(BookUpdate::Snapshot(levels(
            1,
            &[(70, 1)],
            &[(80, 1)],
        ))))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let frame: serde_json::Value = serde_json::from_str(&text).unwrap();
            if frame["type"] == "book_snapshot" {
                assert_eq!(frame["topic"], BINANCE);
                assert_eq!(frame["bids"][0][0], "70");
                break;
            }
        }
    })
    .await
    .unwrap();
    drop((ws, c));
    gw.stop().await;
    a.stop().await;
    b.stop().await;
}
