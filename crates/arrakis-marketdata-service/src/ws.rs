//! The WebSocket face of the hub, at `/ws` on the gRPC port.
//!
//! JSON text frames. A client sends requests with an `op` and an optional
//! `id`, which the reply echoes:
//!
//! ```json
//! {"op": "subscribe", "id": 1, "topics": ["binance:spot:depth:BTCUSDT"], "kline_history": 10}
//! {"op": "unsubscribe", "id": 2, "topics": ["binance:spot:depth:BTCUSDT"]}
//! {"op": "topics", "id": 3}
//! {"op": "klines", "id": 4, "topic": "binance:spot:kline:BTCUSDT:1m", "limit": 100}
//! {"op": "book", "id": 5, "topic": "binance:spot:depth:BTCUSDT", "depth": 20}
//! {"op": "ping", "id": 6}
//! ```
//!
//! Replies have a `type` of `subscribed`, `unsubscribed`, `topics`,
//! `klines`, `book`, `pong` or `error` (with a `code`: `invalid_request`,
//! `not_found`, `too_many_topics`, `unavailable`). Updates carry their
//! `topic` and `seq`, and a `type` of `kline_snapshot`, `kline`,
//! `book_snapshot`, `book_delta`, `book_stale`, `trade_snapshot`, `trade`,
//! `ticker_snapshot` or `ticker`. A `subscribed` reply is followed by one
//! snapshot per topic, then updates. Subscribing to a topic again restarts
//! it with a new snapshot.
//!
//! A kline topic publishes the candle still forming (`"closed": false`)
//! each time it changes, then the same candle closed; a snapshot holds the
//! closed klines asked for, then the forming one if there is one.
//!
//! A trade topic (`binance:spot:trade:BTCUSDT`) sends one `trade` per public
//! trade, `{"id", "price", "quantity", "side", "time"}` with `side` the
//! taker's (`buy` lifted an ask); its snapshot holds the newest trades the
//! server keeps, oldest first. A ticker topic (`binance:spot:ticker:BTCUSDT`)
//! sends rolling 24h statistics, each `ticker` replacing the last:
//! `{"open", "high", "low", "last", "volume", "quote_volume", "trade_count",
//! "window_start", "event_time"}`; its snapshot's `ticker` is `null` until
//! the exchange has sent one.
//!
//! Prices and quantities are decimal strings, times milliseconds since the
//! epoch, book levels `[price, quantity]` pairs (quantity `"0"` in a delta
//! removes the level). As over gRPC, a client that reads too slowly gets a
//! fresh snapshot (its `seq` jumps) instead of slowing anyone down; one
//! that cannot take a frame for `ServiceOptions::ws_send_timeout` is
//! disconnected.

use std::collections::BTreeSet;
use std::time::Duration;

use arrakis_marketdata::Topic;
use arrakis_marketdata_proto::v1 as pb;
use axum::extract::State;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket, WebSocketUpgrade, close_code};
use axum::response::Response;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use crate::hub::{HubError, HubHandle, Published};
use crate::subscriptions::{Next, Subscriptions};

/// A JSON text frame, cheap to clone.
pub(crate) type Frame = Utf8Bytes;

/// The server pings this often...
const PING_EVERY: Duration = Duration::from_secs(20);
/// ...and disconnects a client it has not heard from (pongs count) for this long.
const IDLE_LIMIT: Duration = Duration::from_secs(60);
/// Requests are small; anything bigger is refused.
const MAX_REQUEST: usize = 64 * 1024;

#[derive(Clone)]
pub(crate) struct WsState {
    pub hub: HubHandle,
    pub max_topics: usize,
    pub send_timeout: Duration,
    /// Changes (its sender drops) when the server shuts down.
    pub shutdown: watch::Receiver<()>,
    /// Held by every connection, so the server can wait for them to close.
    pub alive: mpsc::Sender<()>,
}

pub(crate) async fn upgrade(ws: WebSocketUpgrade, State(state): State<WsState>) -> Response {
    ws.max_message_size(MAX_REQUEST)
        .max_frame_size(MAX_REQUEST)
        .on_upgrade(move |socket| Connection::new(socket, state).run())
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Subscribe {
        /// Echoed by the reply; read from the raw request.
        #[serde(rename = "id", default)]
        _id: IgnoredAny,
        topics: Vec<String>,
        /// Klines in a kline topic's snapshot; 0 (the default) means all.
        #[serde(default)]
        kline_history: u32,
    },
    Unsubscribe {
        /// Echoed by the reply; read from the raw request.
        #[serde(rename = "id", default)]
        _id: IgnoredAny,
        topics: Vec<String>,
    },
    Topics {
        /// Echoed by the reply; read from the raw request.
        #[serde(rename = "id", default)]
        _id: IgnoredAny,
    },
    Klines {
        /// Echoed by the reply; read from the raw request.
        #[serde(rename = "id", default)]
        _id: IgnoredAny,
        topic: String,
        /// 0 (the default) means all.
        #[serde(default)]
        limit: u32,
    },
    Book {
        /// Echoed by the reply; read from the raw request.
        #[serde(rename = "id", default)]
        _id: IgnoredAny,
        topic: String,
        /// Levels per side; 0 (the default) means all.
        #[serde(default)]
        depth: u32,
    },
    Ping {
        /// Echoed by the reply; read from the raw request.
        #[serde(rename = "id", default)]
        _id: IgnoredAny,
    },
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Reply<'a> {
    Subscribed {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<&'a Value>,
        topics: Vec<String>,
    },
    Unsubscribed {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<&'a Value>,
        topics: Vec<String>,
    },
    Topics {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<&'a Value>,
        topics: Vec<String>,
    },
    Klines {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<&'a Value>,
        topic: &'a str,
        seq: u64,
        klines: Vec<KLineJson<'a>>,
    },
    Book {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<&'a Value>,
        topic: &'a str,
        seq: u64,
        synced: bool,
        #[serde(flatten, skip_serializing_if = "Option::is_none")]
        levels: Option<LevelsJson<'a>>,
    },
    Pong {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<&'a Value>,
    },
    Error {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<&'a Value>,
        code: &'static str,
        message: String,
    },
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum UpdateJson<'a> {
    KlineSnapshot {
        topic: &'a str,
        seq: u64,
        klines: Vec<KLineJson<'a>>,
    },
    Kline {
        topic: &'a str,
        seq: u64,
        kline: KLineJson<'a>,
    },
    BookSnapshot {
        topic: &'a str,
        seq: u64,
        #[serde(flatten)]
        levels: LevelsJson<'a>,
    },
    BookDelta {
        topic: &'a str,
        seq: u64,
        #[serde(flatten)]
        levels: LevelsJson<'a>,
    },
    BookStale {
        topic: &'a str,
        seq: u64,
    },
    TradeSnapshot {
        topic: &'a str,
        seq: u64,
        trades: Vec<TradeJson<'a>>,
    },
    Trade {
        topic: &'a str,
        seq: u64,
        trade: TradeJson<'a>,
    },
    TickerSnapshot {
        topic: &'a str,
        seq: u64,
        ticker: Option<TickerJson<'a>>,
    },
    Ticker {
        topic: &'a str,
        seq: u64,
        ticker: TickerJson<'a>,
    },
}

#[derive(Serialize)]
struct TradeJson<'a> {
    id: &'a str,
    price: &'a str,
    quantity: &'a str,
    side: &'static str,
    time: i64,
}

impl<'a> From<&'a pb::PublicTrade> for TradeJson<'a> {
    fn from(t: &'a pb::PublicTrade) -> Self {
        Self {
            id: &t.trade_id,
            price: &t.price,
            quantity: &t.quantity,
            side: match pb::Side::try_from(t.taker_side) {
                Ok(pb::Side::Sell) => "sell",
                // Trades are built from arrakis trades, which always have a side.
                _ => "buy",
            },
            time: t.traded_at_ms,
        }
    }
}

#[derive(Serialize)]
struct TickerJson<'a> {
    open: &'a str,
    high: &'a str,
    low: &'a str,
    last: &'a str,
    volume: &'a str,
    quote_volume: &'a str,
    trade_count: u64,
    window_start: i64,
    event_time: i64,
}

impl<'a> From<&'a pb::Ticker> for TickerJson<'a> {
    fn from(t: &'a pb::Ticker) -> Self {
        Self {
            open: &t.open,
            high: &t.high,
            low: &t.low,
            last: &t.last,
            volume: &t.volume,
            quote_volume: &t.quote_volume,
            trade_count: t.trade_count,
            window_start: t.window_start_ms,
            event_time: t.event_time_ms,
        }
    }
}

#[derive(Serialize)]
struct KLineJson<'a> {
    start_time: i64,
    end_time: i64,
    open: &'a str,
    high: &'a str,
    low: &'a str,
    close: &'a str,
    volume: &'a str,
    quote_volume: &'a str,
    trade_count: u64,
    closed: bool,
}

impl<'a> From<&'a pb::KLine> for KLineJson<'a> {
    fn from(k: &'a pb::KLine) -> Self {
        Self {
            start_time: k.start_time_ms,
            end_time: k.end_time_ms,
            open: &k.open,
            high: &k.high,
            low: &k.low,
            close: &k.close,
            volume: &k.volume,
            quote_volume: &k.quote_volume,
            trade_count: k.trade_count,
            closed: k.closed,
        }
    }
}

#[derive(Serialize)]
struct LevelsJson<'a> {
    bids: Vec<[&'a str; 2]>,
    asks: Vec<[&'a str; 2]>,
    update_id: u64,
    event_time: i64,
}

impl<'a> From<&'a pb::BookLevels> for LevelsJson<'a> {
    fn from(b: &'a pb::BookLevels) -> Self {
        let side = |levels: &'a [pb::PriceLevel]| {
            levels
                .iter()
                .map(|l| [l.price.as_str(), l.quantity.as_str()])
                .collect()
        };
        Self {
            bids: side(&b.bids),
            asks: side(&b.asks),
            update_id: b.update_id,
            event_time: b.event_time_ms,
        }
    }
}

fn to_frame(value: &impl Serialize) -> Frame {
    serde_json::to_string(value)
        .expect("plain structs of strings and numbers serialize")
        .into()
}

/// One update as a JSON frame.
fn encode(topic: &str, update: &pb::Update) -> Frame {
    use pb::update::Payload;
    let seq = update.seq;
    let json = match &update.payload {
        Some(Payload::KlineSnapshot(s)) => UpdateJson::KlineSnapshot {
            topic,
            seq,
            klines: s.klines.iter().map(Into::into).collect(),
        },
        Some(Payload::Kline(k)) => UpdateJson::Kline {
            topic,
            seq,
            kline: k.into(),
        },
        Some(Payload::BookSnapshot(b)) => UpdateJson::BookSnapshot {
            topic,
            seq,
            levels: b.into(),
        },
        Some(Payload::BookDelta(b)) => UpdateJson::BookDelta {
            topic,
            seq,
            levels: b.into(),
        },
        Some(Payload::TradeSnapshot(s)) => UpdateJson::TradeSnapshot {
            topic,
            seq,
            trades: s.trades.iter().map(Into::into).collect(),
        },
        Some(Payload::Trade(t)) => UpdateJson::Trade {
            topic,
            seq,
            trade: t.into(),
        },
        Some(Payload::TickerSnapshot(s)) => UpdateJson::TickerSnapshot {
            topic,
            seq,
            ticker: s.ticker.as_ref().map(Into::into),
        },
        Some(Payload::Ticker(t)) => UpdateJson::Ticker {
            topic,
            seq,
            ticker: t.into(),
        },
        Some(Payload::BookStale(_)) | None => UpdateJson::BookStale { topic, seq },
    };
    to_frame(&json)
}

impl Published {
    /// This update as a JSON frame, encoded once for all subscribers.
    pub(crate) fn frame(&self) -> Frame {
        self.json
            .get_or_init(|| encode(&self.key, &self.update))
            .clone()
    }
}

fn error_code(error: &HubError) -> &'static str {
    match error {
        HubError::UnknownTopic(_) => "not_found",
        HubError::WrongKind(..) => "invalid_request",
        HubError::Stopped => "unavailable",
    }
}

fn parse_topic(key: &str) -> Result<Topic, String> {
    key.parse().map_err(|e| format!("invalid topic: {e}"))
}

fn size(n: u32) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

/// The client went away, timed out, or the server is closing: stop.
struct Gone;

/// What woke the connection up.
enum Step {
    Shutdown,
    Received(Option<Result<Message, axum::Error>>),
    Next(Option<Next>),
    Tick,
}

struct Connection {
    socket: WebSocket,
    hub: HubHandle,
    max_topics: usize,
    send_timeout: Duration,
    shutdown: watch::Receiver<()>,
    subscriptions: Subscriptions,
    last_heard: Instant,
    _alive: mpsc::Sender<()>,
}

impl Connection {
    fn new(socket: WebSocket, state: WsState) -> Self {
        Self {
            socket,
            subscriptions: Subscriptions::new(state.hub.clone(), 0),
            hub: state.hub,
            max_topics: state.max_topics,
            send_timeout: state.send_timeout,
            shutdown: state.shutdown,
            last_heard: Instant::now(),
            _alive: state.alive,
        }
    }

    async fn run(mut self) {
        let mut ping = tokio::time::interval_at(Instant::now() + PING_EVERY, PING_EVERY);
        loop {
            let step = tokio::select! {
                biased;
                _ = self.shutdown.changed() => Step::Shutdown,
                received = self.socket.recv() => Step::Received(received),
                next = self.subscriptions.next(), if !self.subscriptions.is_empty() => Step::Next(next),
                _ = ping.tick() => Step::Tick,
            };
            let handled = match step {
                Step::Shutdown => {
                    self.close(close_code::AWAY, "server shutting down").await;
                    return;
                }
                Step::Received(None | Some(Err(_))) => return,
                Step::Received(Some(Ok(message))) => {
                    self.last_heard = Instant::now();
                    self.on_message(message).await
                }
                Step::Next(next) => self.on_next(next).await,
                Step::Tick => self.on_tick().await,
            };
            if handled.is_err() {
                return;
            }
        }
    }

    async fn send(&mut self, frame: Frame) -> Result<(), Gone> {
        match tokio::time::timeout(self.send_timeout, self.socket.send(Message::Text(frame))).await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err(Gone),
            Err(_) => {
                tracing::debug!("websocket client too slow to take a frame; disconnecting");
                Err(Gone)
            }
        }
    }

    async fn close(&mut self, code: u16, reason: &'static str) {
        let frame = CloseFrame {
            code,
            reason: reason.into(),
        };
        let _ = tokio::time::timeout(
            Duration::from_secs(1),
            self.socket.send(Message::Close(Some(frame))),
        )
        .await;
    }

    async fn reply(&mut self, reply: &Reply<'_>) -> Result<(), Gone> {
        self.send(to_frame(reply)).await
    }

    async fn error(
        &mut self,
        id: Option<&Value>,
        code: &'static str,
        message: String,
    ) -> Result<(), Gone> {
        self.reply(&Reply::Error { id, code, message }).await
    }

    async fn on_message(&mut self, message: Message) -> Result<(), Gone> {
        match message {
            Message::Text(text) => self.on_request(text.as_str()).await,
            Message::Binary(_) => {
                self.error(None, "invalid_request", "send JSON text frames".into())
                    .await
            }
            // Pings are answered by the socket itself; a close is answered
            // on the next read, which then ends the connection.
            Message::Ping(_) | Message::Pong(_) | Message::Close(_) => Ok(()),
        }
    }

    async fn on_request(&mut self, text: &str) -> Result<(), Gone> {
        let value: Value = match serde_json::from_str(text) {
            Ok(value) => value,
            Err(e) => {
                return self
                    .error(None, "invalid_request", format!("not JSON: {e}"))
                    .await;
            }
        };
        let id = value.get("id").cloned();
        let id = id.as_ref();
        let request = match Request::deserialize(&value) {
            Ok(request) => request,
            Err(e) => return self.error(id, "invalid_request", e.to_string()).await,
        };
        match request {
            Request::Subscribe {
                topics,
                kline_history,
                ..
            } => self.subscribe(id, &topics, size(kline_history)).await,
            Request::Unsubscribe { topics, .. } => self.unsubscribe(id, &topics).await,
            Request::Topics { .. } => match self.hub.topics().await {
                Ok(topics) => {
                    let topics = topics.iter().map(ToString::to_string).collect();
                    self.reply(&Reply::Topics { id, topics }).await
                }
                Err(e) => self.error(id, error_code(&e), e.to_string()).await,
            },
            Request::Klines { topic, limit, .. } => {
                let parsed = match parse_topic(&topic) {
                    Ok(t) => t,
                    Err(message) => return self.error(id, "invalid_request", message).await,
                };
                match self.hub.klines(parsed, size(limit)).await {
                    Ok(snapshot) => {
                        let reply = Reply::Klines {
                            id,
                            topic: &topic,
                            seq: snapshot.seq,
                            klines: snapshot.klines.iter().map(Into::into).collect(),
                        };
                        self.reply(&reply).await
                    }
                    Err(e) => self.error(id, error_code(&e), e.to_string()).await,
                }
            }
            Request::Book { topic, depth, .. } => {
                let parsed = match parse_topic(&topic) {
                    Ok(t) => t,
                    Err(message) => return self.error(id, "invalid_request", message).await,
                };
                match self.hub.book(parsed, size(depth)).await {
                    Ok(book) => {
                        let reply = Reply::Book {
                            id,
                            topic: &topic,
                            seq: book.seq,
                            synced: book.synced,
                            // An unsynced book has no levels to show.
                            levels: book.levels.as_ref().filter(|_| book.synced).map(Into::into),
                        };
                        self.reply(&reply).await
                    }
                    Err(e) => self.error(id, error_code(&e), e.to_string()).await,
                }
            }
            Request::Ping { .. } => self.reply(&Reply::Pong { id }).await,
        }
    }

    async fn subscribe(
        &mut self,
        id: Option<&Value>,
        keys: &[String],
        kline_history: usize,
    ) -> Result<(), Gone> {
        if keys.is_empty() {
            return self
                .error(id, "invalid_request", "no topics to subscribe to".into())
                .await;
        }
        // A topic listed twice is subscribed once.
        let topics = match keys
            .iter()
            .map(|k| parse_topic(k))
            .collect::<Result<BTreeSet<Topic>, _>>()
        {
            Ok(topics) => topics,
            Err(message) => return self.error(id, "invalid_request", message).await,
        };
        let added = topics
            .iter()
            .filter(|t| !self.subscriptions.contains(t))
            .count();
        if self.subscriptions.len() + added > self.max_topics {
            let message = format!("at most {} topics per connection", self.max_topics);
            return self.error(id, "too_many_topics", message).await;
        }
        let subscribed = match self
            .hub
            .subscribe(topics.into_iter().collect(), kline_history)
            .await
        {
            Ok(subscribed) => subscribed,
            Err(e) => return self.error(id, error_code(&e), e.to_string()).await,
        };
        self.subscriptions.set_kline_history(kline_history);
        let keys: Vec<String> = subscribed.iter().map(|s| s.topic.to_string()).collect();
        self.reply(&Reply::Subscribed {
            id,
            topics: keys.clone(),
        })
        .await?;
        for (s, key) in subscribed.into_iter().zip(&keys) {
            let snapshot = self.subscriptions.insert(s);
            self.send(encode(key, &snapshot)).await?;
        }
        Ok(())
    }

    async fn unsubscribe(&mut self, id: Option<&Value>, keys: &[String]) -> Result<(), Gone> {
        let topics = match keys
            .iter()
            .map(|k| parse_topic(k))
            .collect::<Result<BTreeSet<Topic>, _>>()
        {
            Ok(topics) => topics,
            Err(message) => return self.error(id, "invalid_request", message).await,
        };
        // Only the ones that were subscribed.
        let topics = topics
            .into_iter()
            .filter(|t| self.subscriptions.remove(t))
            .map(|t| t.to_string())
            .collect();
        self.reply(&Reply::Unsubscribed { id, topics }).await
    }

    async fn on_next(&mut self, next: Option<Next>) -> Result<(), Gone> {
        match next {
            Some(Next::Update(published)) => self.send(published.frame()).await,
            Some(Next::Lagged(topic)) => {
                let key = topic.to_string();
                match self.subscriptions.resync(topic).await {
                    Ok(snapshot) => self.send(encode(&key, &snapshot)).await,
                    Err(_) => Err(Gone),
                }
            }
            // The hub stopped; the shutdown signal closes the connection.
            None => Ok(()),
        }
    }

    async fn on_tick(&mut self) -> Result<(), Gone> {
        if self.last_heard.elapsed() > IDLE_LIMIT {
            self.close(close_code::AWAY, "idle").await;
            return Err(Gone);
        }
        match tokio::time::timeout(
            self.send_timeout,
            self.socket.send(Message::Ping(Vec::new().into())),
        )
        .await
        {
            Ok(Ok(())) => Ok(()),
            _ => Err(Gone),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn update(payload: pb::update::Payload) -> pb::Update {
        pb::Update {
            topic: None,
            seq: 7,
            payload: Some(payload),
        }
    }

    fn json(frame: &Frame) -> Value {
        serde_json::from_str(frame.as_str()).unwrap()
    }

    #[test]
    fn encodes_updates_as_flat_json() {
        use pb::update::Payload;
        let delta = update(Payload::BookDelta(pb::BookLevels {
            bids: vec![pb::PriceLevel {
                price: "100.5".into(),
                quantity: "0".into(),
            }],
            asks: vec![],
            update_id: 9,
            event_time_ms: 1_700_000_000_000,
        }));
        assert_eq!(
            json(&encode("binance:spot:depth:BTCUSDT", &delta)),
            serde_json::json!({
                "type": "book_delta",
                "topic": "binance:spot:depth:BTCUSDT",
                "seq": 7,
                "bids": [["100.5", "0"]],
                "asks": [],
                "update_id": 9,
                "event_time": 1_700_000_000_000_i64,
            })
        );
        let kline = update(Payload::Kline(pb::KLine {
            symbol: "BTCUSDT".into(),
            interval: "1m".into(),
            start_time_ms: 60_000,
            end_time_ms: 119_999,
            open: "1".into(),
            high: "2".into(),
            low: "0.5".into(),
            close: "1.5".into(),
            volume: "10".into(),
            quote_volume: "15".into(),
            trade_count: 3,
            closed: true,
        }));
        assert_eq!(
            json(&encode("binance:spot:kline:BTCUSDT:1m", &kline)),
            serde_json::json!({
                "type": "kline",
                "topic": "binance:spot:kline:BTCUSDT:1m",
                "seq": 7,
                "kline": {
                    "start_time": 60_000, "end_time": 119_999,
                    "open": "1", "high": "2", "low": "0.5", "close": "1.5",
                    "volume": "10", "quote_volume": "15", "trade_count": 3, "closed": true,
                },
            })
        );
        let stale = update(Payload::BookStale(pb::BookStale {}));
        assert_eq!(
            json(&encode("binance:spot:depth:BTCUSDT", &stale)),
            serde_json::json!({"type": "book_stale", "topic": "binance:spot:depth:BTCUSDT", "seq": 7})
        );
    }

    #[test]
    fn parses_requests_and_refuses_typos() {
        let parse = |s: &str| Request::deserialize(&serde_json::from_str::<Value>(s).unwrap());
        assert!(matches!(
            parse(r#"{"op":"subscribe","id":"a","topics":["x"],"kline_history":5}"#),
            Ok(Request::Subscribe {
                kline_history: 5,
                ..
            })
        ));
        assert!(matches!(
            parse(r#"{"op":"book","topic":"x"}"#),
            Ok(Request::Book { depth: 0, .. })
        ));
        assert!(matches!(
            parse(r#"{"op":"ping"}"#),
            Ok(Request::Ping { .. })
        ));
        assert!(parse(r#"{"op":"subscribe","topic":["x"]}"#).is_err());
        assert!(parse(r#"{"op":"subscribe","topics":["x"],"history":5}"#).is_err());
        assert!(parse(r#"{"op":"shout"}"#).is_err());
        assert!(parse(r#"{"topics":["x"]}"#).is_err());
    }
}
