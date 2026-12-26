//! The feature service end to end: a scripted market data server in, real
//! gRPC, WebSocket and Rust clients out, and a reload in between.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrakis_feature::{FeatureConfig, Plan, Schema};
use arrakis_feature_service::client::{ClientEvent, run_subscription};
use arrakis_feature_service::hub::Stats;
use arrakis_feature_service::proto::v1 as pb;
use arrakis_feature_service::{FeatureService, ServiceOptions};
use arrakis_marketdata_proto::v1 as md;
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tokio_tungstenite::tungstenite::Message;
use tonic::{Request, Response, Status};

/// Spreads on two venues, depth within 10 bps.
const BEFORE: &str = r#"
    min_interval_ms = 0
    [[features]]
    name = "spread"
    kind = "spread_bps"
    venues = ["binance:spot", "kraken:spot"]
    symbols = ["BTCUSDT"]
    [[features]]
    name = "depth"
    kind = "book_depth"
    venues = ["binance:spot"]
    symbols = ["BTCUSDT"]
    bands_bps = [10]
"#;

/// Kraken's spread removed, depth rebuilt with another band (new fields),
/// a microprice added; Binance's spread kept.
const AFTER: &str = r#"
    min_interval_ms = 0
    [[features]]
    name = "spread"
    kind = "spread_bps"
    venues = ["binance:spot"]
    symbols = ["BTCUSDT"]
    [[features]]
    name = "depth"
    kind = "book_depth"
    venues = ["binance:spot"]
    symbols = ["BTCUSDT"]
    bands_bps = [10, 50]
    [[features]]
    name = "micro"
    kind = "microprice"
    venues = ["binance:spot"]
    symbols = ["BTCUSDT"]
"#;

const KRAKEN: &str = "feature:spread:kraken:spot:BTCUSDT";
const BINANCE: &str = "feature:spread:binance:spot:BTCUSDT";
const DEPTH: &str = "feature:depth:binance:spot:BTCUSDT";
const MICRO: &str = "feature:micro:binance:spot:BTCUSDT";

fn plan(text: &str) -> Plan {
    toml::from_str::<FeatureConfig>(text)
        .unwrap()
        .plan()
        .unwrap()
}

type Streams = Arc<Mutex<Vec<mpsc::Sender<Result<md::Update, Status>>>>>;

/// A market data server whose subscriptions start with a book snapshot per
/// depth topic (bid 99, ask 101) and stay open.
struct FakeMarketData {
    streams: Streams,
}

#[tonic::async_trait]
impl md::market_data_server::MarketData for FakeMarketData {
    type SubscribeStream = ReceiverStream<Result<md::Update, Status>>;

    async fn list_topics(
        &self,
        _: Request<md::ListTopicsRequest>,
    ) -> Result<Response<md::ListTopicsResponse>, Status> {
        Ok(Response::new(md::ListTopicsResponse { topics: vec![] }))
    }

    async fn subscribe(
        &self,
        request: Request<md::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let (tx, rx) = mpsc::channel(64);
        for wire in request.into_inner().topics {
            let level = |price: &str| md::PriceLevel {
                price: price.into(),
                quantity: "10".into(),
            };
            tx.send(Ok(md::Update {
                topic: Some(wire),
                seq: 1,
                payload: Some(md::update::Payload::BookSnapshot(md::BookLevels {
                    bids: vec![level("99")],
                    asks: vec![level("101")],
                    update_id: 1,
                    event_time_ms: 1,
                })),
            }))
            .await
            .unwrap();
        }
        self.streams.lock().unwrap().push(tx);
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn get_k_lines(
        &self,
        _: Request<md::GetKLinesRequest>,
    ) -> Result<Response<md::KLineSnapshot>, Status> {
        Err(Status::unimplemented("test"))
    }

    async fn get_order_book(
        &self,
        _: Request<md::GetOrderBookRequest>,
    ) -> Result<Response<md::OrderBook>, Status> {
        Err(Status::unimplemented("test"))
    }
}

struct Harness {
    addr: std::net::SocketAddr,
    reload: mpsc::Sender<Plan>,
    stop: oneshot::Sender<()>,
    server: tokio::task::JoinHandle<()>,
}

impl Harness {
    async fn stop(self) {
        self.stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), self.server)
            .await
            .expect("stops")
            .unwrap();
    }
}

async fn start() -> Harness {
    let md_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let md_addr = md_listener.local_addr().unwrap();
    let fake = FakeMarketData {
        streams: Streams::default(),
    };
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(md::market_data_server::MarketDataServer::new(fake))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(md_listener)),
    );

    let service = FeatureService::new(
        plan(BEFORE),
        format!("http://{md_addr}"),
        ServiceOptions::default(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (reload, reloads) = mpsc::channel(1);
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        service
            .serve_with_listener(listener, reloads, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    Harness {
        addr,
        reload,
        stop,
        server,
    }
}

async fn client(
    addr: std::net::SocketAddr,
) -> pb::feature_client::FeatureClient<tonic::transport::Channel> {
    for _ in 0..50 {
        if let Ok(c) = pb::feature_client::FeatureClient::connect(format!("http://{addr}")).await {
            return c;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("feature service did not come up");
}

async fn next(stream: &mut tonic::Streaming<pb::Update>) -> pb::Update {
    tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .expect("an update in time")
        .unwrap()
        .expect("the stream stays open")
}

async fn get_stats(addr: std::net::SocketAddr) -> Stats {
    let mut http = tokio::net::TcpStream::connect(addr).await.unwrap();
    http.write_all(b"GET /stats HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    http.read_to_string(&mut response).await.unwrap();
    let body = response.split("\r\n\r\n").nth(1).unwrap();
    serde_json::from_str(body).unwrap()
}

#[tokio::test]
async fn grpc_streams_every_topic_and_follows_a_reload() {
    let h = start().await;
    let mut c = client(h.addr).await;
    let topics = c
        .list_topics(pb::ListTopicsRequest {})
        .await
        .unwrap()
        .into_inner()
        .topics;
    let names: Vec<&str> = topics.iter().map(|t| t.topic.as_str()).collect();
    assert_eq!(names, [DEPTH, BINANCE, KRAKEN]);
    assert_eq!(topics[0].kind, "book_depth");
    assert_eq!(
        topics[0].fields,
        ["bid_10bps", "ask_10bps", "imbalance_10bps"]
    );
    assert!(topics[1].fields.is_empty(), "a scalar");

    let err = c
        .subscribe(pb::SubscribeRequest {
            topics: vec!["feature:nope:BTCUSDT".into()],
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);

    // Every topic: a snapshot each, then values with seq + 1.
    let mut stream = c
        .subscribe(pb::SubscribeRequest { topics: vec![] })
        .await
        .unwrap()
        .into_inner();
    // Binance's spread is ready in its snapshot (computed before) or a
    // later update.
    let binance_ready = |u: &pb::Update| {
        if u.topic != BINANCE || u.status != pb::Status::Ready as i32 {
            return false;
        }
        let Some(pb::update::Value::Scalar(bps)) = u.value else {
            panic!("{u:?}")
        };
        assert!((bps - 200.0).abs() < 1e-9, "{bps}");
        assert!(u.at_ms > 0);
        true
    };
    let mut seqs = std::collections::HashMap::new();
    let mut ready = false;
    for _ in 0..3 {
        let s = next(&mut stream).await;
        assert!(s.snapshot, "{s:?}");
        ready |= binance_ready(&s);
        seqs.insert(s.topic.clone(), s.seq);
    }
    assert_eq!(seqs.len(), 3);
    while !ready {
        let u = next(&mut stream).await;
        assert!(!u.snapshot);
        let last = seqs.get_mut(&u.topic).unwrap();
        assert_eq!(u.seq, *last + 1, "seq + 1 per topic");
        *last = u.seq;
        ready = binance_ready(&u);
    }

    // Reload: Kraken's spread ends, depth starts again with its new
    // fields, the microprice starts and then gets values.
    h.reload.send(plan(AFTER)).await.unwrap();
    let (mut removed, mut rebuilt, mut added, mut micro_value) = (false, false, false, false);
    while !(removed && rebuilt && added && micro_value) {
        let u = next(&mut stream).await;
        match u.topic.as_str() {
            KRAKEN if u.removed => {
                assert!(u.value.is_none(), "{u:?}");
                removed = true;
            }
            // A value from before the reload.
            KRAKEN => assert!(!removed, "nothing after its removal: {u:?}"),
            DEPTH if u.snapshot => {
                assert_eq!(u.fields.len(), 6, "{u:?}");
                assert!(u.value.is_none(), "warming again");
                rebuilt = true;
            }
            MICRO if u.snapshot => {
                assert_eq!(u.fields, ["mid", "microprice", "imbalance"]);
                added = true;
            }
            MICRO => {
                assert!(added, "a snapshot first");
                if let Some(pb::update::Value::Record(r)) = &u.value {
                    assert_eq!(r.values[0], 100.0, "mid");
                    micro_value = true;
                }
            }
            _ => {}
        }
    }
    let topics = c
        .list_topics(pb::ListTopicsRequest {})
        .await
        .unwrap()
        .into_inner()
        .topics;
    let names: Vec<&str> = topics.iter().map(|t| t.topic.as_str()).collect();
    assert_eq!(names, [DEPTH, MICRO, BINANCE]);
    let stats = get_stats(h.addr).await;
    assert_eq!(stats.reloads, 1);
    assert!(stats.feed_connects >= 1, "{stats:?}");
    assert!(
        stats
            .topics
            .iter()
            .any(|t| t.topic == BINANCE && t.status == Some(arrakis_feature::Status::Ready))
    );
    h.stop().await;
}

#[tokio::test]
async fn websocket_subscribes_and_hears_a_removal() {
    let h = start().await;
    client(h.addr).await; // up
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/ws", h.addr))
        .await
        .unwrap();
    let send = |v: serde_json::Value| Message::Text(v.to_string().into());

    ws.send(send(serde_json::json!({"op": "topics", "id": 1})))
        .await
        .unwrap();
    let reply = next_json(&mut ws).await;
    assert_eq!(reply["type"], "topics");
    assert_eq!(reply["id"], 1);
    assert_eq!(reply["topics"][0]["kind"], "book_depth");

    ws.send(send(
        serde_json::json!({"op": "subscribe", "topics": ["feature:nope:X"], "id": 2}),
    ))
    .await
    .unwrap();
    let reply = next_json(&mut ws).await;
    assert_eq!(
        (reply["type"].as_str(), reply["code"].as_str()),
        (Some("error"), Some("not_found"))
    );

    ws.send(send(
        serde_json::json!({"op": "subscribe", "topics": [KRAKEN, DEPTH], "id": 3}),
    ))
    .await
    .unwrap();
    let reply = next_json(&mut ws).await;
    assert_eq!(
        (reply["type"].as_str(), reply["id"].as_u64()),
        (Some("subscribed"), Some(3))
    );
    let mut ready = false;
    while !ready {
        let v = next_json(&mut ws).await;
        assert!(v["type"] == "snapshot" || v["type"] == "update", "{v}");
        if v["topic"] == KRAKEN && v["status"] == "ready" {
            assert!((v["value"].as_f64().unwrap() - 200.0).abs() < 1e-9);
            assert!(v["seq"].as_u64().unwrap() >= 1 && v["at"].as_i64().unwrap() > 0);
            ready = true;
        }
        if v["topic"] == DEPTH && v["status"] == "ready" {
            assert!(v["value"]["bid_10bps"].is_number(), "{v}");
        }
    }

    h.reload.send(plan(AFTER)).await.unwrap();
    loop {
        let v = next_json(&mut ws).await;
        assert_ne!(v["topic"], MICRO, "not subscribed: {v}");
        if v["type"] == "removed" {
            assert_eq!(v["topic"], KRAKEN);
            break;
        }
    }
    h.stop().await;
}

#[tokio::test]
async fn the_rust_client_hands_out_feature_updates() {
    let h = start().await;
    client(h.addr).await; // up
    let (tx, mut rx) = mpsc::channel(64);
    let task = tokio::spawn(run_subscription(
        format!("http://{}", h.addr),
        vec![DEPTH.into()],
        tx,
    ));
    let recv = async |rx: &mut mpsc::Receiver<ClientEvent>| {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
    };
    assert!(matches!(recv(&mut rx).await, ClientEvent::Connected));
    let ClientEvent::Snapshot(s) = recv(&mut rx).await else {
        panic!("a snapshot first")
    };
    assert_eq!(&*s.topic, DEPTH);
    assert_eq!(
        s.schema,
        Schema::record(["bid_10bps", "ask_10bps", "imbalance_10bps"])
    );
    // The value: in the snapshot if computed before, else in an update.
    let mut u = s;
    while u.value.is_none() {
        if let ClientEvent::Update(next) = recv(&mut rx).await {
            u = next;
        }
    }
    // Serialized as recorded: fields by name.
    let line = serde_json::to_string(&u).unwrap();
    assert!(line.contains(r#""bid_10bps":"#), "{line}");
    task.abort();
    h.stop().await;
}

async fn next_json(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> serde_json::Value {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Text(t) = msg {
            return serde_json::from_str(t.as_str()).unwrap();
        }
    }
}
