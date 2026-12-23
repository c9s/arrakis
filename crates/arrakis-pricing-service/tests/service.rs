//! The pricing service end to end: a scripted market data server in, real
//! gRPC and WebSocket clients out.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrakis_marketdata::Topic;
use arrakis_marketdata_proto::v1 as md;
use arrakis_pricing::PricingConfig;
use arrakis_pricing_service::hub::Stats;
use arrakis_pricing_service::proto::v1 as pb;
use arrakis_pricing_service::{PricingService, ServiceOptions};
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tokio_tungstenite::tungstenite::Message;
use tonic::{Request, Response, Status};

const CONFIG: &str = r#"
    min_interval_ms = 0
    [[indexes]]
    name = "BTCUSDT"
    quote = "USDT"
    sources = ["binance:spot:depth:BTCUSDT", "kraken:spot:depth:BTCUSDT"]
"#;

type Streams = Arc<Mutex<Vec<mpsc::Sender<Result<md::Update, Status>>>>>;

/// A market data server whose subscriptions start with a book snapshot per
/// depth topic (mid 100 on Binance, 102 on Kraken) and stay open until the
/// test drops them.
struct FakeMarketData {
    streams: Streams,
}

fn book(mid: i64) -> md::BookLevels {
    md::BookLevels {
        bids: vec![md::PriceLevel {
            price: (mid - 1).to_string(),
            quantity: "10".into(),
        }],
        asks: vec![md::PriceLevel {
            price: (mid + 1).to_string(),
            quantity: "10".into(),
        }],
        update_id: 1,
        event_time_ms: 1,
    }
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
            let topic = Topic::try_from(&wire).unwrap();
            let mid = if topic.venue.exchange.as_str() == "kraken" {
                102
            } else {
                100
            };
            tx.send(Ok(md::Update {
                topic: Some(wire),
                seq: 1,
                payload: Some(md::update::Payload::BookSnapshot(book(mid))),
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
    streams: Streams,
    stop: oneshot::Sender<()>,
    server: tokio::task::JoinHandle<()>,
}

async fn start() -> Harness {
    let streams: Streams = Arc::default();
    let md_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let md_addr = md_listener.local_addr().unwrap();
    let fake = FakeMarketData {
        streams: Arc::clone(&streams),
    };
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(md::market_data_server::MarketDataServer::new(fake))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(md_listener)),
    );

    let cfg: PricingConfig = toml::from_str(CONFIG).unwrap();
    let service = PricingService::new(
        cfg.plan().unwrap(),
        format!("http://{md_addr}"),
        ServiceOptions::default(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        service
            .serve_with_listener(listener, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    Harness {
        addr,
        streams,
        stop,
        server,
    }
}

async fn client(
    addr: std::net::SocketAddr,
) -> pb::pricing_client::PricingClient<tonic::transport::Channel> {
    for _ in 0..50 {
        if let Ok(c) = pb::pricing_client::PricingClient::connect(format!("http://{addr}")).await {
            return c;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("pricing service did not come up");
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
async fn grpc_lists_topics_and_streams_snapshot_then_updates() {
    let h = start().await;
    let mut c = client(h.addr).await;
    let topics = c
        .list_topics(pb::ListTopicsRequest {})
        .await
        .unwrap()
        .into_inner()
        .topics;
    assert_eq!(
        topics,
        [
            "index:BTCUSDT",
            "quote:binance:spot:BTCUSDT",
            "quote:kraken:spot:BTCUSDT"
        ]
    );

    let err = c
        .subscribe(pb::SubscribeRequest {
            topics: vec!["index:NOPE".into()],
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);

    let mut stream = c
        .subscribe(pb::SubscribeRequest {
            topics: vec!["index:BTCUSDT".into()],
        })
        .await
        .unwrap()
        .into_inner();
    let first = next(&mut stream).await;
    assert!(first.snapshot);
    assert_eq!(first.topic, "index:BTCUSDT");
    // Wait for both books to be in: the mean of 100 and 102.
    let mut update = first;
    let mut seq = update.seq;
    loop {
        if let Some(pb::update::Value::Index(i)) = &update.value
            && i.index == "101"
        {
            assert_eq!(i.median, "101");
            assert_eq!(i.sources.len(), 2);
            assert!(
                i.sources
                    .iter()
                    .all(|s| s.status == pb::SourceStatus::Included as i32)
            );
            break;
        }
        update = next(&mut stream).await;
        assert!(!update.snapshot);
        assert_eq!(update.seq, seq + 1, "seq + 1 per update");
        seq = update.seq;
    }

    // The market data stream drops: the books are out of sync, so no index.
    h.streams.lock().unwrap().clear();
    loop {
        let u = next(&mut stream).await;
        if let Some(pb::update::Value::Index(i)) = &u.value
            && i.index.is_empty()
        {
            assert!(
                i.sources
                    .iter()
                    .all(|s| s.status == pb::SourceStatus::NoBook as i32)
            );
            break;
        }
    }
    let stats = get_stats(h.addr).await;
    assert!(
        stats.feed_connects >= 1 && stats.feed_disconnects >= 1,
        "{stats:?}"
    );
    assert!(
        stats
            .topics
            .iter()
            .any(|t| t.topic == "index:BTCUSDT" && t.updates >= 2)
    );

    h.stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), h.server)
        .await
        .expect("stops")
        .unwrap();
}

#[tokio::test]
async fn websocket_subscribes_and_gets_json_prices() {
    let h = start().await;
    client(h.addr).await; // up
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/ws", h.addr))
        .await
        .unwrap();

    let send = |v: serde_json::Value| Message::Text(v.to_string().into());
    ws.send(send(
        serde_json::json!({"op": "subscribe", "topics": ["index:NOPE"], "id": 1}),
    ))
    .await
    .unwrap();
    let reply = next_json(&mut ws).await;
    assert_eq!(
        (
            reply["type"].as_str(),
            reply["code"].as_str(),
            reply["id"].as_u64()
        ),
        (Some("error"), Some("not_found"), Some(1))
    );

    ws.send(send(
        serde_json::json!({"op": "subscribe", "topics": ["quote:kraken:spot:BTCUSDT"], "id": 2}),
    ))
    .await
    .unwrap();
    let reply = next_json(&mut ws).await;
    assert_eq!(
        (reply["type"].as_str(), reply["id"].as_u64()),
        (Some("subscribed"), Some(2))
    );
    let snapshot = next_json(&mut ws).await;
    assert_eq!(snapshot["type"], "snapshot");
    assert_eq!(snapshot["topic"], "quote:kraken:spot:BTCUSDT");
    let mut v = snapshot;
    while v["value"].is_null() || v["value"]["mid"].is_null() {
        v = next_json(&mut ws).await;
        assert_eq!(v["type"], "update");
    }
    assert_eq!(v["value"]["type"], "book");
    assert_eq!(v["value"]["mid"], "102");
    assert_eq!(v["value"]["bid"], "101");

    ws.send(send(serde_json::json!({"op": "ping", "id": 3})))
        .await
        .unwrap();
    loop {
        let r = next_json(&mut ws).await;
        if r["type"] == "pong" {
            assert_eq!(r["id"], 3);
            break;
        }
    }
    h.stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), h.server)
        .await
        .expect("stops")
        .unwrap();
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
