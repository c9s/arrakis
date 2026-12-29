//! One address for several market data servers.
//!
//! A gateway speaks the market data protocol on both sides: it subscribes to
//! every topic of its upstream servers (gRPC, once per topic) and serves them
//! all like a market data service does, so clients only change their URL.
//!
//! It keeps each topic's state (book, klines, trades, ticker) and numbers
//! updates itself: new subscribers get their snapshot from the gateway, and
//! an upstream that restarts shows as a stale book and a fresh snapshot, not
//! as a lost connection. Upstreams fail apart: one going away makes only its
//! own books stale.
//!
//! A topic has one source, the first upstream (in config order) that
//! publishes it. There is no failover yet: while that upstream is down the
//! topic waits for it.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use arrakis_marketdata::{BookApplied, OrderBook, Topic};
use arrakis_marketdata_proto::v1::market_data_client::MarketDataClient;
use arrakis_marketdata_proto::v1::{self as pb, update::Payload};
use arrakis_marketdata_proto::{ConvertError, book_levels_from_proto, kline_from_proto};
use arrakis_types::{BookUpdate, KLine, Subscription};
use futures_util::StreamExt as _;
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tonic::transport::{Channel, Endpoint};

use crate::client::{Accept, FeedError, Kind, SeqCheck};
use crate::hub::{HubError, HubHandle, Published, Request, Subscribed, book_levels, nonzero, now};
use crate::stats::{SessionStats, StaleCause, Stats, TopicStats};
use crate::{ServiceError, ServiceOptions, serve_hub};

/// The gateway's TOML.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayConfig {
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    /// In order of preference: a topic several publish comes from the first.
    pub upstreams: Vec<UpstreamConfig>,
    /// Closed klines kept per kline topic.
    #[serde(default = "default_kline_capacity")]
    pub kline_capacity: usize,
    /// Trades kept per trade topic, for snapshots.
    #[serde(default = "default_trade_history")]
    pub trade_history: usize,
    /// Updates buffered per topic for subscribers.
    #[serde(default = "default_broadcast_capacity")]
    pub broadcast_capacity: usize,
    /// Longest wait at start for every upstream's topics and kline history.
    /// Clients that look at them once would otherwise miss some.
    #[serde(default = "default_startup_wait_secs")]
    pub startup_wait_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpstreamConfig {
    /// Its name in logs and `/stats`.
    pub name: String,
    /// A market data server's (or another gateway's) gRPC address, `http://host:50051`.
    pub url: String,
}

fn default_listen() -> SocketAddr {
    ([127, 0, 0, 1], 50050).into()
}
fn default_kline_capacity() -> usize {
    ServiceOptions::default().kline_capacity
}
fn default_trade_history() -> usize {
    ServiceOptions::default().trade_history
}
fn default_broadcast_capacity() -> usize {
    ServiceOptions::default().broadcast_capacity
}
fn default_startup_wait_secs() -> u64 {
    30
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GatewayConfigError {
    #[error("no upstreams")]
    NoUpstreams,
    #[error("two upstreams are named {0:?}")]
    DuplicateName(String),
    #[error("upstreams {0:?} and {1:?} have the same url")]
    DuplicateUrl(String, String),
    #[error("upstream {0:?}: the url must be http://host:port, not {1:?}")]
    Url(String, String),
}

impl GatewayConfig {
    pub fn check(&self) -> Result<(), GatewayConfigError> {
        if self.upstreams.is_empty() {
            return Err(GatewayConfigError::NoUpstreams);
        }
        for (i, u) in self.upstreams.iter().enumerate() {
            // No TLS client is built in: https would fail at every connect.
            if !u.url.starts_with("http://") || Endpoint::from_shared(u.url.clone()).is_err() {
                return Err(GatewayConfigError::Url(u.name.clone(), u.url.clone()));
            }
            for other in &self.upstreams[..i] {
                if other.name == u.name {
                    return Err(GatewayConfigError::DuplicateName(u.name.clone()));
                }
                if other.url.trim_end_matches('/') == u.url.trim_end_matches('/') {
                    return Err(GatewayConfigError::DuplicateUrl(
                        other.name.clone(),
                        u.name.clone(),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Serves the topics of several market data servers as one.
pub struct Gateway {
    config: GatewayConfig,
}

impl Gateway {
    pub fn new(config: GatewayConfig) -> Result<Self, GatewayConfigError> {
        config.check()?;
        Ok(Self { config })
    }

    pub async fn serve(
        self,
        addr: SocketAddr,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServiceError> {
        let listener = TcpListener::bind(addr).await?;
        self.serve_with_listener(listener, shutdown).await
    }

    /// Like [`Self::serve`] on a listener the caller bound. Requests are
    /// answered once every upstream's topics and kline history are loaded, or after
    /// `startup_wait_secs` without those still missing (their topics join
    /// when they appear).
    pub async fn serve_with_listener(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServiceError> {
        let config = self.config;
        let options = ServiceOptions {
            kline_capacity: config.kline_capacity.max(1),
            trade_history: config.trade_history,
            broadcast_capacity: config.broadcast_capacity.max(1),
            ..ServiceOptions::default()
        };
        let mut shutdown = Box::pin(shutdown);

        let (event_tx, event_rx) = mpsc::channel(options.event_buffer.max(1));
        // Dropped on return, which ends the upstream tasks.
        let mut feeds = JoinSet::new();
        let mut upstreams = Vec::new();
        for (index, upstream) in config.upstreams.into_iter().enumerate() {
            let (assign, assigned) = watch::channel(Arc::new(BTreeSet::new()));
            upstreams.push(Upstream {
                stats: SessionStats::new(upstream.name.clone()),
                offered: None,
                loaded: false,
                assign,
            });
            let feed = Feed {
                index,
                upstream,
                kline_history: u32::try_from(options.kline_capacity).unwrap_or(u32::MAX),
                events: event_tx.clone(),
                assigned,
            };
            feeds.spawn(feed.run());
        }
        drop(event_tx);

        let (ready_tx, ready_rx) = oneshot::channel();
        let (request_tx, request_rx) = mpsc::channel(256);
        let (stop_tx, stop_rx) = oneshot::channel();
        let hub = GatewayHub {
            upstreams,
            topics: HashMap::new(),
            options: options.clone(),
            started_at: now(),
            ready: Some(ready_tx),
        };
        let hub_task = tokio::spawn(hub.run(event_rx, request_rx, stop_rx));

        tokio::select! {
            _ = ready_rx => {}
            () = tokio::time::sleep(Duration::from_secs(config.startup_wait_secs)) => {
                tracing::warn!("not every upstream has answered; serving without the missing ones until they do");
            }
            () = &mut shutdown => {
                let _ = stop_tx.send(());
                let _ = hub_task.await;
                return Ok(());
            }
        }
        serve_hub(
            listener,
            &options,
            HubHandle::new(request_tx),
            hub_task,
            stop_tx,
            shutdown,
        )
        .await
        .map_err(ServiceError::Serve)
    }
}

/// Klines asked for with the subscription: what a short outage misses. The
/// rest of the history is fetched a few topics at a time ([`fill_history`]);
/// every topic's whole history at once is a burst of 100 MB on both sides.
const CATCH_UP_KLINES: u32 = 60;

/// Topics whose history is fetched at the same time.
const HISTORY_CONCURRENCY: usize = 4;

/// What an upstream's task tells the hub, in order.
#[allow(clippy::large_enum_variant)] // nearly all are the largest: updates
enum FromUpstream {
    /// Everything it publishes. Answered once the hub has reassigned topics.
    Offer {
        topics: BTreeSet<Topic>,
        done: oneshot::Sender<()>,
    },
    /// Subscribed: snapshots follow.
    Connected,
    Update {
        topic: Topic,
        payload: Payload,
        typed: Typed,
    },
    /// It has been asked for all the kline history it has.
    Loaded,
    /// Which of its kline topics hold less history than they could.
    ShortHistory(oneshot::Sender<Vec<Topic>>),
    History {
        topic: Topic,
        klines: Vec<KLine>,
    },
    Disconnected,
}

/// What of a payload the hub keeps in arrakis types: books, and klines (a
/// wire kline, all strings, takes several times the memory).
enum Typed {
    Book(BookUpdate),
    /// Of a snapshot, or the one of an update.
    KLines(Vec<KLine>),
    /// Trades and tickers are kept as they came.
    Wire,
}

impl Typed {
    fn of(topic: &Topic, payload: &Payload) -> Result<Self, ConvertError> {
        let symbol = topic.symbol().clone();
        Ok(match payload {
            Payload::BookSnapshot(b) => {
                Self::Book(BookUpdate::Snapshot(book_levels_from_proto(symbol, b)?))
            }
            Payload::BookDelta(b) => {
                Self::Book(BookUpdate::Delta(book_levels_from_proto(symbol, b)?))
            }
            Payload::BookStale(_) => Self::Book(BookUpdate::Stale { symbol }),
            Payload::KlineSnapshot(s) => Self::KLines(klines(topic, &s.klines)?),
            Payload::Kline(k) => Self::KLines(klines(topic, std::slice::from_ref(k))?),
            _ => Self::Wire,
        })
    }
}

fn klines(topic: &Topic, wire: &[pb::KLine]) -> Result<Vec<KLine>, ConvertError> {
    wire.iter()
        .map(|k| kline_from_proto(topic.venue.exchange, k))
        .collect()
}

/// Keeps one upstream subscribed.
struct Feed {
    index: usize,
    upstream: UpstreamConfig,
    kline_history: u32,
    events: mpsc::Sender<(usize, FromUpstream)>,
    /// The topics the hub takes from this upstream.
    assigned: watch::Receiver<Arc<BTreeSet<Topic>>>,
}

#[derive(Default)]
struct Progress {
    connected: bool,
    delivered: bool,
}

impl Feed {
    async fn run(mut self) {
        const FIRST: Duration = Duration::from_secs(1);
        let name = self.upstream.name.clone();
        let mut backoff = FIRST;
        loop {
            let mut progress = Progress::default();
            let result = self.session(&mut progress).await;
            if progress.connected && self.tell(FromUpstream::Disconnected).await.is_err() {
                return;
            }
            if progress.delivered {
                backoff = FIRST;
            }
            match result {
                Err(FeedError::Closed) => return,
                // Its topics changed: subscribe again at once.
                Ok(()) => continue,
                Err(error) => {
                    tracing::warn!(upstream = %name, %error, ?backoff, "upstream lost; retrying");
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    }

    async fn tell(&self, event: FromUpstream) -> Result<(), FeedError> {
        self.events
            .send((self.index, event))
            .await
            .map_err(|_| FeedError::Closed)
    }

    async fn connect(&self) -> Result<MarketDataClient<Channel>, FeedError> {
        let channel = Endpoint::from_shared(self.upstream.url.clone())?
            .connect_timeout(Duration::from_secs(10))
            .tcp_nodelay(true)
            // An upstream that vanished without closing is noticed within 20 s.
            .http2_keep_alive_interval(Duration::from_secs(10))
            .keep_alive_timeout(Duration::from_secs(10))
            // Every topic shares one stream; the default 64 KB window would
            // hold it back over a long round trip.
            .initial_stream_window_size(4 << 20)
            .initial_connection_window_size(8 << 20)
            .connect()
            .await?;
        Ok(MarketDataClient::new(channel).max_decoding_message_size(64 << 20))
    }

    /// One connection. `Ok` when the hub changed what it wants from here.
    async fn session(&mut self, progress: &mut Progress) -> Result<(), FeedError> {
        let mut client = self.connect().await?;
        let listed = client
            .list_topics(pb::ListTopicsRequest {})
            .await?
            .into_inner();
        let topics = listed
            .topics
            .iter()
            .filter_map(|t| {
                let topic = t.topic.as_ref().and_then(|t| Topic::try_from(t).ok());
                if topic.is_none() {
                    tracing::warn!(upstream = %self.upstream.name, topic = t.key, "topic not understood; left out");
                }
                topic
            })
            .collect();
        let (done, offered) = oneshot::channel();
        self.tell(FromUpstream::Offer { topics, done }).await?;
        offered.await.map_err(|_| FeedError::Closed)?;

        let wanted = Arc::clone(&self.assigned.borrow_and_update());
        if wanted.is_empty() {
            // Everything it has comes from others. Look again now and then.
            self.tell(FromUpstream::Loaded).await?;
            let _ = tokio::time::timeout(Duration::from_secs(60), self.assigned.changed()).await;
            return Ok(());
        }
        let wire = wanted
            .iter()
            .map(pb::Topic::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        let mut stream = client
            .subscribe(pb::SubscribeRequest {
                topics: wire,
                kline_history: self.kline_history.min(CATCH_UP_KLINES),
            })
            .await?
            .into_inner();
        tracing::info!(upstream = %self.upstream.name, topics = wanted.len(), "upstream subscribed");
        self.tell(FromUpstream::Connected).await?;
        progress.connected = true;

        // Aborted when this connection ends.
        let mut history = JoinSet::new();
        history.spawn(fill_history(
            client,
            self.index,
            self.kline_history,
            self.events.clone(),
        ));
        let mut seqs = SeqCheck::default();
        loop {
            let update = tokio::select! {
                changed = self.assigned.changed() => {
                    return changed.map_err(|_| FeedError::Closed);
                }
                update = stream.message() => update?.ok_or(FeedError::Ended)?,
            };
            let (Some(wire), Some(payload)) = (update.topic, update.payload) else {
                continue;
            };
            let topic = Topic::try_from(&wire)?;
            match seqs.accept(&topic, update.seq, Kind::of(&payload)) {
                Accept::Apply => {}
                Accept::Ignore => continue,
                Accept::Gap { expected, got } => {
                    return Err(FeedError::Gap {
                        topic,
                        expected,
                        got,
                    });
                }
            }
            let typed = Typed::of(&topic, &payload)?;
            self.tell(FromUpstream::Update {
                topic,
                payload,
                typed,
            })
            .await?;
            progress.delivered = true;
        }
    }
}

/// Fetches the kline history a topic is short of: at once after connecting,
/// again soon after, and then hourly, because an upstream whose own warm-up
/// failed gets its history later without publishing it.
async fn fill_history(
    client: MarketDataClient<Channel>,
    index: usize,
    limit: u32,
    events: mpsc::Sender<(usize, FromUpstream)>,
) {
    for minutes in [0, 1, 4, 10].into_iter().chain(std::iter::repeat(60)) {
        tokio::time::sleep(Duration::from_secs(minutes * 60)).await;
        let (reply, short) = oneshot::channel();
        if events
            .send((index, FromUpstream::ShortHistory(reply)))
            .await
            .is_err()
        {
            return;
        }
        futures_util::stream::iter(short.await.unwrap_or_default())
            .for_each_concurrent(HISTORY_CONCURRENCY, |topic| {
                let (client, events) = (client.clone(), events.clone());
                async move {
                    match history(client, &topic, limit).await {
                        Ok(klines) => {
                            let _ = events
                                .send((index, FromUpstream::History { topic, klines }))
                                .await;
                        }
                        Err(error) => tracing::debug!(%topic, %error, "kline history not fetched"),
                    }
                }
            })
            .await;
        if minutes == 0 {
            let _ = events.send((index, FromUpstream::Loaded)).await;
        }
    }
}

async fn history(
    mut client: MarketDataClient<Channel>,
    topic: &Topic,
    limit: u32,
) -> Result<Vec<KLine>, FeedError> {
    let request = pb::GetKLinesRequest {
        topic: Some(pb::Topic::try_from(topic)?),
        limit,
    };
    let answer = client.get_k_lines(request).await?.into_inner();
    Ok(klines(topic, &answer.klines)?)
}

struct Upstream {
    stats: SessionStats,
    /// What it last said it publishes, kept while it is away.
    offered: Option<BTreeSet<Topic>>,
    /// Its topics have had their first history: clients can start on them.
    loaded: bool,
    assign: watch::Sender<Arc<BTreeSet<Topic>>>,
}

/// One topic as the gateway serves it.
struct Entry {
    wire: pb::Topic,
    key: Arc<str>,
    seq: u64,
    tx: broadcast::Sender<Arc<Published>>,
    /// Index of the upstream it comes from.
    owner: usize,
    state: State,
    stats: TopicStats,
}

enum State {
    KLines(Candles),
    Book(OrderBook),
    Trades(Tape),
    Ticker(Option<pb::Ticker>),
}

impl Entry {
    fn new(topic: &Topic, owner: usize, options: &ServiceOptions) -> Option<Self> {
        let state = match &topic.channel {
            Subscription::KLine { .. } => State::KLines(Candles::new(options.kline_capacity)),
            Subscription::Depth { .. } => State::Book(OrderBook::new(topic.symbol().clone())),
            Subscription::Trade { .. } => State::Trades(Tape::new(options.trade_history)),
            Subscription::Ticker { .. } => State::Ticker(None),
            Subscription::BookTicker { .. } => return None,
        };
        let key = topic.to_string();
        Some(Self {
            wire: pb::Topic::try_from(topic).ok()?,
            key: key.as_str().into(),
            seq: 0,
            tx: broadcast::channel(options.broadcast_capacity).0,
            owner,
            state,
            stats: TopicStats::new(key),
        })
    }

    fn publish(&mut self, payload: Payload) {
        self.seq += 1;
        self.stats.updated(now());
        if self.tx.receiver_count() == 0 {
            return;
        }
        let update = pb::Update {
            topic: Some(self.wire.clone()),
            seq: self.seq,
            payload: Some(payload),
        };
        let _ = self
            .tx
            .send(Arc::new(Published::new(update, Arc::clone(&self.key))));
    }

    fn snapshot(&self, kline_history: usize) -> pb::Update {
        let payload = match &self.state {
            State::KLines(candles) => {
                let mut klines = candles.recent(kline_history);
                klines.extend(candles.forming.as_ref().map(Into::into));
                Payload::KlineSnapshot(pb::KLineSnapshot {
                    klines,
                    seq: self.seq,
                })
            }
            State::Book(book) if book.is_synced() => {
                Payload::BookSnapshot(book_levels(book, usize::MAX))
            }
            State::Book(_) => Payload::BookStale(pb::BookStale {}),
            State::Trades(tape) => Payload::TradeSnapshot(tape.snapshot()),
            State::Ticker(last) => Payload::TickerSnapshot(pb::TickerSnapshot {
                ticker: last.clone(),
            }),
        };
        pb::Update {
            topic: Some(self.wire.clone()),
            seq: self.seq,
            payload: Some(payload),
        }
    }

    /// The upstream is gone (or another takes over): what a book says is out of date.
    fn lost(&mut self) {
        if let State::Book(book) = &mut self.state
            && book.invalidate() == BookApplied::Stale
        {
            self.stats.stale(StaleCause::Drop, now());
            self.publish(Payload::BookStale(pb::BookStale {}));
        }
    }

    fn apply(&mut self, payload: Payload, typed: Typed) {
        match (&mut self.state, payload, typed) {
            (State::Book(book), payload, Typed::Book(update)) => {
                match book.apply(&update) {
                    BookApplied::Ignored => return,
                    BookApplied::Stale => self.stats.stale(StaleCause::Gap, now()),
                    BookApplied::Updated => {}
                }
                self.publish(payload);
            }
            (State::KLines(candles), Payload::Kline(wire), Typed::KLines(klines)) => {
                if klines.into_iter().any(|k| candles.push(k)) {
                    self.publish(Payload::Kline(wire));
                }
            }
            (State::KLines(candles), _, Typed::KLines(klines)) => match candles.catch_up(klines) {
                CaughtUp::New(klines) => {
                    for kline in &klines {
                        self.publish(Payload::Kline(kline.into()));
                    }
                }
                CaughtUp::Replaced => {
                    let snapshot = self.snapshot(usize::MAX).payload;
                    self.publish_snapshot(snapshot);
                }
            },
            (State::Trades(tape), Payload::Trade(trade), _) => {
                tape.push(trade.clone());
                self.publish(Payload::Trade(trade));
            }
            (State::Trades(tape), Payload::TradeSnapshot(snapshot), _) => {
                match tape.catch_up(snapshot.trades) {
                    CaughtUp::New(trades) => {
                        for trade in trades {
                            self.publish(Payload::Trade(trade));
                        }
                    }
                    CaughtUp::Replaced => {
                        let snapshot = self.snapshot(usize::MAX).payload;
                        self.publish_snapshot(snapshot);
                    }
                }
            }
            (
                State::Ticker(last),
                Payload::Ticker(ticker)
                | Payload::TickerSnapshot(pb::TickerSnapshot {
                    ticker: Some(ticker),
                }),
                _,
            ) => {
                if last
                    .as_ref()
                    .is_some_and(|l| ticker.event_time_ms < l.event_time_ms || ticker == *l)
                {
                    return;
                }
                *last = Some(ticker.clone());
                self.publish(Payload::Ticker(ticker));
            }
            _ => {}
        }
    }

    /// Publishes the topic's whole state in place of the updates subscribers
    /// missed. A kline snapshot repeats the update's seq.
    fn publish_snapshot(&mut self, payload: Option<Payload>) {
        let Some(mut payload) = payload else { return };
        if let Payload::KlineSnapshot(s) = &mut payload {
            s.seq = self.seq + 1;
        }
        self.publish(payload);
    }
}

/// How a topic's record goes on from an upstream's snapshot.
#[derive(Debug, PartialEq)]
enum CaughtUp<T> {
    /// It follows on: these were missing.
    New(Vec<T>),
    /// Too much was missed: the snapshot took the record's place.
    Replaced,
}

/// Closed klines, oldest first, and the one forming.
#[derive(Debug, Default)]
struct Candles {
    closed: VecDeque<KLine>,
    forming: Option<KLine>,
    capacity: usize,
}

impl Candles {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            ..Self::default()
        }
    }

    fn recent(&self, n: usize) -> Vec<pb::KLine> {
        let skip = self.closed.len().saturating_sub(n);
        self.closed.iter().skip(skip).map(Into::into).collect()
    }

    /// A live kline. False when it is not newer than what is held.
    fn push(&mut self, kline: KLine) -> bool {
        let start = kline.start_time;
        if self.closed.back().is_some_and(|l| start <= l.start_time) {
            return false;
        }
        if !kline.closed {
            if self
                .forming
                .as_ref()
                .is_some_and(|f| start < f.start_time || kline == *f)
            {
                return false;
            }
            self.forming = Some(kline);
            return true;
        }
        if self.forming.as_ref().is_some_and(|f| f.start_time <= start) {
            self.forming = None;
        }
        if self.closed.len() == self.capacity {
            self.closed.pop_front();
        }
        self.closed.push_back(kline);
        true
    }

    /// An upstream's snapshot, after a reconnect or a resync.
    fn catch_up(&mut self, klines: Vec<KLine>) -> CaughtUp<KLine> {
        let follows = match self.closed.back() {
            None => klines.is_empty(),
            Some(last) => klines
                .iter()
                .find(|k| k.closed && k.start_time > last.start_time)
                .is_none_or(|next| next.start_time.as_millis() <= last.end_time.as_millis() + 1),
        };
        if !follows {
            self.closed.clear();
            self.forming = None;
            for kline in klines {
                self.push(kline);
            }
            return CaughtUp::Replaced;
        }
        self.fill(&klines);
        CaughtUp::New(
            klines
                .into_iter()
                .filter(|k| self.push(k.clone()))
                .collect(),
        )
    }

    /// Adds the closed klines missing before the newest held (all of them
    /// if none is held). Returns how many.
    fn fill(&mut self, klines: &[KLine]) -> usize {
        let newest = self.closed.back().map(|l| l.start_time);
        let mut added = 0;
        let mut merged: Vec<KLine> = Vec::with_capacity(self.closed.len());
        let mut held = std::mem::take(&mut self.closed).into_iter().peekable();
        for k in klines
            .iter()
            .filter(|k| k.closed && newest.is_none_or(|n| k.start_time < n))
        {
            while let Some(h) = held.next_if(|h| h.start_time < k.start_time) {
                merged.push(h);
            }
            if held.peek().is_none_or(|h| h.start_time != k.start_time) {
                merged.push(k.clone());
                added += 1;
            }
        }
        merged.extend(held);
        let excess = merged.len().saturating_sub(self.capacity);
        self.closed = merged.into_iter().skip(excess).collect();
        // Collecting keeps the merge's buffer, up to twice what is held.
        self.closed.shrink_to(self.capacity);
        added
    }

    /// Less than `capacity`, or a hole in it: the upstream may have more.
    fn is_short(&self) -> bool {
        self.closed.len() < self.capacity
            || self
                .closed
                .iter()
                .zip(self.closed.iter().skip(1))
                .any(|(a, b)| b.start_time.as_millis() > a.end_time.as_millis() + 1)
    }
}

/// The newest trades, oldest first.
#[derive(Debug, Default)]
struct Tape {
    recent: VecDeque<pb::PublicTrade>,
    capacity: usize,
}

impl Tape {
    fn new(capacity: usize) -> Self {
        Self {
            recent: VecDeque::new(),
            capacity,
        }
    }

    fn snapshot(&self) -> pb::TradeSnapshot {
        pb::TradeSnapshot {
            trades: self.recent.iter().cloned().collect(),
        }
    }

    fn push(&mut self, trade: pb::PublicTrade) {
        if self.capacity == 0 {
            return;
        }
        if self.recent.len() == self.capacity {
            self.recent.pop_front();
        }
        self.recent.push_back(trade);
    }

    fn catch_up(&mut self, trades: Vec<pb::PublicTrade>) -> CaughtUp<pb::PublicTrade> {
        let seen = match self.recent.back() {
            None if trades.is_empty() => Some(0),
            None => None,
            Some(last) => trades.iter().rposition(|t| t == last).map(|i| i + 1),
        };
        let Some(seen) = seen else {
            // Trades were missed in between: a tape that hides that would lie.
            self.recent.clear();
            for trade in trades {
                self.push(trade);
            }
            return CaughtUp::Replaced;
        };
        let new: Vec<_> = trades.into_iter().skip(seen).collect();
        for trade in &new {
            self.push(trade.clone());
        }
        CaughtUp::New(new)
    }
}

/// The single owner of every topic's state, like the market data service's hub.
struct GatewayHub {
    upstreams: Vec<Upstream>,
    topics: HashMap<Topic, Entry>,
    options: ServiceOptions,
    started_at: i64,
    /// Fires once every upstream is loaded.
    ready: Option<oneshot::Sender<()>>,
}

impl GatewayHub {
    async fn run(
        mut self,
        mut events: mpsc::Receiver<(usize, FromUpstream)>,
        mut requests: mpsc::Receiver<Request>,
        mut stop: oneshot::Receiver<()>,
    ) {
        loop {
            tokio::select! {
                biased;
                _ = &mut stop => break,
                Some((index, event)) = events.recv() => self.on_event(index, event),
                request = requests.recv() => match request {
                    Some(request) => self.on_request(request),
                    None => break,
                },
            }
        }
    }

    fn on_event(&mut self, index: usize, event: FromUpstream) {
        match event {
            FromUpstream::Offer { topics, done } => {
                self.upstreams[index].offered = Some(topics);
                self.assign();
                let _ = done.send(());
            }
            FromUpstream::Loaded => {
                self.upstreams[index].loaded = true;
                if self.upstreams.iter().all(|u| u.loaded)
                    && let Some(ready) = self.ready.take()
                {
                    let _ = ready.send(());
                }
            }
            FromUpstream::Connected => self.upstreams[index].stats.connected(now()),
            FromUpstream::Disconnected => {
                self.upstreams[index].stats.disconnected(now());
                for entry in self.topics.values_mut().filter(|e| e.owner == index) {
                    entry.lost();
                }
            }
            FromUpstream::Update {
                topic,
                payload,
                typed,
            } => {
                if let Some(entry) = self.owned(index, &topic) {
                    entry.apply(payload, typed);
                }
            }
            FromUpstream::ShortHistory(reply) => {
                let short = self
                    .topics
                    .iter()
                    .filter(|(_, e)| {
                        e.owner == index && matches!(&e.state, State::KLines(c) if c.is_short())
                    })
                    .map(|(topic, _)| topic.clone())
                    .collect();
                let _ = reply.send(short);
            }
            FromUpstream::History { topic, klines } => {
                // Not published, as upstream: later snapshots include it.
                if let Some(entry) = self.owned(index, &topic)
                    && let State::KLines(candles) = &mut entry.state
                {
                    let added = candles.fill(&klines);
                    if added > 0 {
                        tracing::debug!(%topic, klines = added, "kline history filled in");
                    }
                }
            }
        }
    }

    fn owned(&mut self, index: usize, topic: &Topic) -> Option<&mut Entry> {
        self.topics.get_mut(topic).filter(|e| e.owner == index)
    }

    /// Gives every offered topic to the first upstream offering it, and
    /// tells the upstreams whose topics changed.
    fn assign(&mut self) {
        let mut owners: HashMap<Topic, usize> = HashMap::new();
        for (index, upstream) in self.upstreams.iter().enumerate() {
            for topic in upstream.offered.iter().flatten() {
                owners.entry(topic.clone()).or_insert(index);
            }
        }
        self.topics.retain(|topic, entry| {
            let kept = owners.contains_key(topic);
            if !kept {
                tracing::info!(%topic, "no upstream publishes this topic any more");
                entry.lost();
            }
            kept
        });
        let mut wanted = vec![BTreeSet::new(); self.upstreams.len()];
        for (topic, owner) in owners {
            match self.topics.get_mut(&topic) {
                Some(entry) if entry.owner == owner => {}
                Some(entry) => {
                    entry.lost();
                    entry.owner = owner;
                }
                None => {
                    let Some(entry) = Entry::new(&topic, owner, &self.options) else {
                        continue;
                    };
                    self.topics.insert(topic.clone(), entry);
                }
            }
            wanted[owner].insert(topic);
        }
        for (upstream, wanted) in self.upstreams.iter().zip(wanted) {
            upstream.assign.send_if_modified(|current| {
                let changed = **current != wanted;
                if changed {
                    *current = Arc::new(wanted);
                }
                changed
            });
        }
    }

    fn entry(&self, topic: &Topic) -> Result<&Entry, HubError> {
        self.topics
            .get(topic)
            .ok_or_else(|| HubError::UnknownTopic(topic.clone()))
    }

    fn on_request(&mut self, request: Request) {
        // A dropped reply means the caller went away; nothing to do.
        match request {
            Request::Subscribe {
                topics,
                kline_history,
                reply,
            } => {
                let _ = reply.send(
                    topics
                        .into_iter()
                        .map(|topic| {
                            let entry = self.entry(&topic)?;
                            Ok(Subscribed {
                                snapshot: entry.snapshot(kline_history),
                                updates: entry.tx.subscribe(),
                                topic,
                            })
                        })
                        .collect(),
                );
            }
            Request::KLines {
                topic,
                limit,
                reply,
            } => {
                let _ = reply.send(self.entry(&topic).and_then(|entry| match &entry.state {
                    State::KLines(candles) => Ok(pb::KLineSnapshot {
                        klines: candles.recent(nonzero(limit)),
                        seq: entry.seq,
                    }),
                    _ => Err(HubError::WrongKind(topic.clone(), "kline")),
                }));
            }
            Request::Book {
                topic,
                depth,
                reply,
            } => {
                let _ = reply.send(self.entry(&topic).and_then(|entry| match &entry.state {
                    State::Book(book) => Ok(pb::OrderBook {
                        synced: book.is_synced(),
                        levels: Some(book_levels(book, nonzero(depth))),
                        seq: entry.seq,
                    }),
                    _ => Err(HubError::WrongKind(topic.clone(), "depth")),
                }));
            }
            Request::Topics { reply } => {
                let mut topics: Vec<Topic> = self.topics.keys().cloned().collect();
                topics.sort();
                let _ = reply.send(topics);
            }
            Request::Stats { reply } => {
                let mut topics: Vec<TopicStats> =
                    self.topics.values().map(|e| e.stats.clone()).collect();
                topics.sort_by(|a, b| a.topic.cmp(&b.topic));
                let _ = reply.send(Stats {
                    started_at: self.started_at,
                    now: now(),
                    sessions: self.upstreams.iter().map(|u| u.stats.clone()).collect(),
                    topics,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kline(minute: i64, closed: bool) -> KLine {
        let topic: Topic = "binance:spot:kline:BTCUSDT:1m".parse().unwrap();
        let one = || "1".to_owned();
        let wire = pb::KLine {
            symbol: "BTCUSDT".into(),
            interval: "1m".into(),
            start_time_ms: minute * 60_000,
            end_time_ms: (minute + 1) * 60_000 - 1,
            open: one(),
            high: one(),
            low: one(),
            close: one(),
            volume: one(),
            quote_volume: one(),
            trade_count: 1,
            closed,
        };
        klines(&topic, &[wire]).unwrap().remove(0)
    }

    fn closed(minutes: impl IntoIterator<Item = i64>) -> Vec<KLine> {
        minutes.into_iter().map(|m| kline(m, true)).collect()
    }

    fn minutes(c: &Candles) -> Vec<i64> {
        c.closed
            .iter()
            .map(|k| k.start_time.as_millis() / 60_000)
            .collect()
    }

    fn trade(id: u32) -> pb::PublicTrade {
        pb::PublicTrade {
            trade_id: id.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn candles_go_on_from_a_snapshot_that_overlaps() {
        let mut c = Candles::new(5);
        assert_eq!(c.catch_up(closed(1..=3)), CaughtUp::Replaced);
        assert!(c.push(kline(4, false)));
        let mut snapshot = closed(2..=5);
        snapshot.push(kline(6, false));
        let CaughtUp::New(new) = c.catch_up(snapshot) else {
            panic!("it follows on")
        };
        assert_eq!(
            new.iter()
                .map(|k| (k.start_time.as_millis() / 60_000, k.closed))
                .collect::<Vec<_>>(),
            [(4, true), (5, true), (6, false)]
        );
        assert_eq!(minutes(&c), [1, 2, 3, 4, 5]);
        // An upstream that restarted without history changes nothing.
        assert_eq!(c.catch_up(Vec::new()), CaughtUp::New(vec![]));
        assert_eq!(minutes(&c), [1, 2, 3, 4, 5]);
        // The capacity holds, and old or repeated candles are dropped.
        assert!(c.push(kline(6, true)));
        assert!(!c.push(kline(6, true)) && !c.push(kline(6, false)) && !c.push(kline(5, true)));
        assert_eq!(minutes(&c), [2, 3, 4, 5, 6]);
        assert!(c.forming.is_none() && !c.is_short());
    }

    #[test]
    fn candles_start_over_when_a_snapshot_leaves_a_hole() {
        let mut c = Candles::new(5);
        c.catch_up(closed(1..=3));
        assert_eq!(c.catch_up(closed(8..=9)), CaughtUp::Replaced);
        assert_eq!(minutes(&c), [8, 9]);
    }

    #[test]
    fn filling_history_leaves_no_spare_buffer() {
        let mut c = Candles::new(1000);
        c.catch_up(closed(941..=1000));
        assert_eq!(c.fill(&closed(1..=1000)), 940);
        for minute in 1001..=1100 {
            assert!(c.push(kline(minute, true)));
        }
        assert_eq!(c.closed.len(), 1000);
        assert!(c.closed.capacity() < 1100, "{}", c.closed.capacity());
    }

    #[test]
    fn late_history_fills_holes_and_the_past_only() {
        let mut c = Candles::new(6);
        for m in [5, 8] {
            c.push(kline(m, true));
        }
        assert!(c.is_short());
        assert_eq!(c.fill(&closed(1..=9)), 6);
        assert_eq!(minutes(&c), [3, 4, 5, 6, 7, 8]);
        assert!(!c.is_short());
        let mut empty = Candles::new(3);
        assert_eq!(empty.fill(&closed(1..=5)), 5);
        assert_eq!(minutes(&empty), [3, 4, 5]);
    }

    #[test]
    fn trades_go_on_after_the_last_one_held_or_start_over() {
        let mut t = Tape::new(3);
        assert_eq!(t.catch_up(vec![]), CaughtUp::New(vec![]));
        assert_eq!(t.catch_up(vec![trade(1), trade(2)]), CaughtUp::Replaced);
        assert_eq!(
            t.catch_up((1..=4).map(trade).collect()),
            CaughtUp::New(vec![trade(3), trade(4)])
        );
        assert_eq!(t.snapshot().trades, [trade(2), trade(3), trade(4)]);
        assert_eq!(t.catch_up(vec![trade(9)]), CaughtUp::Replaced);
        assert_eq!(t.snapshot().trades, [trade(9)]);
    }

    #[test]
    fn config_is_checked() {
        let config = |upstreams: &[(&str, &str)]| GatewayConfig {
            listen: default_listen(),
            upstreams: upstreams
                .iter()
                .map(|(name, url)| UpstreamConfig {
                    name: (*name).into(),
                    url: (*url).into(),
                })
                .collect(),
            kline_capacity: 1,
            trade_history: 1,
            broadcast_capacity: 1,
            startup_wait_secs: 1,
        };
        assert_eq!(config(&[]).check(), Err(GatewayConfigError::NoUpstreams));
        assert!(
            config(&[("a", "http://a:1"), ("b", "http://b:1")])
                .check()
                .is_ok()
        );
        assert!(matches!(
            config(&[("a", "http://a:1"), ("a", "http://b:1")]).check(),
            Err(GatewayConfigError::DuplicateName(_))
        ));
        assert!(matches!(
            config(&[("a", "http://a:1"), ("b", "http://a:1/")]).check(),
            Err(GatewayConfigError::DuplicateUrl(..))
        ));
        for url in ["https://a", "a:50051", ""] {
            assert!(matches!(
                config(&[("a", url)]).check(),
                Err(GatewayConfigError::Url(..))
            ));
        }
    }
}
