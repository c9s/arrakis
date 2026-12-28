//! The hub: one task that owns the market data state.
//!
//! Like the engine, it handles one thing at a time: exchange events,
//! finished backfills, and requests from subscribers (gRPC and WebSocket). Being the only
//! writer is what makes a snapshot and the start of a subscriber's updates
//! line up exactly: both are taken in the same step, so nothing is missed
//! or repeated in between.
//!
//! Updates fan out through one bounded broadcast channel per topic. The hub
//! never waits for a subscriber; one that falls more than the channel's
//! capacity behind is resynced with a fresh snapshot instead.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use arrakis_exchange::KLineQuery;
use arrakis_marketdata::{BookApplied, MarketData, OrderBook, Pushed, Topic};
use arrakis_marketdata_proto::v1 as pb;
use arrakis_types::{
    BookUpdate, ConnectionState, Event, ExchangeError, KLine, MarketEvent, PublicTrade, SessionId,
    StreamKind, Subscription, Ticker, Timestamp, Venue,
};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::source::Source;
use crate::stats::{SessionStats, StaleCause, Stats, TopicStats};
use crate::warmup::{self, History, Late};

/// One update as every subscriber of its topic receives it, shared by
/// reference: built once, and encoded for each transport at most once.
pub(crate) struct Published {
    pub update: pb::Update,
    /// The topic's text form, which WebSocket messages name it by.
    pub key: Arc<str>,
    /// The WebSocket (JSON) encoding, made by the first subscriber that
    /// needs it.
    pub(crate) json: std::sync::OnceLock<crate::ws::Frame>,
}

impl Published {
    pub fn new(update: pb::Update, key: Arc<str>) -> Self {
        Self {
            update,
            key,
            json: std::sync::OnceLock::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum HubError {
    #[error("{0} is not published by this server")]
    UnknownTopic(Topic),
    #[error("{0} is not a {1} topic")]
    WrongKind(Topic, &'static str),
    #[error("the market data hub has stopped")]
    Stopped,
}

/// A subscriber's starting point on one topic.
pub(crate) struct Subscribed {
    pub topic: Topic,
    pub snapshot: pb::Update,
    pub updates: broadcast::Receiver<Arc<Published>>,
}

pub(crate) enum Request {
    Subscribe {
        topics: Vec<Topic>,
        kline_history: usize,
        reply: oneshot::Sender<Result<Vec<Subscribed>, HubError>>,
    },
    KLines {
        topic: Topic,
        limit: usize,
        reply: oneshot::Sender<Result<pb::KLineSnapshot, HubError>>,
    },
    Book {
        topic: Topic,
        depth: usize,
        reply: oneshot::Sender<Result<pb::OrderBook, HubError>>,
    },
    Topics {
        reply: oneshot::Sender<Vec<Topic>>,
    },
    Stats {
        reply: oneshot::Sender<Stats>,
    },
}

/// How subscribers (gRPC and WebSocket handlers) talk to the hub.
#[derive(Clone)]
pub(crate) struct HubHandle {
    tx: mpsc::Sender<Request>,
}

impl HubHandle {
    pub(crate) fn new(tx: mpsc::Sender<Request>) -> Self {
        Self { tx }
    }

    async fn call<T>(
        &self,
        request: impl FnOnce(oneshot::Sender<T>) -> Request,
    ) -> Result<T, HubError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(request(reply))
            .await
            .map_err(|_| HubError::Stopped)?;
        rx.await.map_err(|_| HubError::Stopped)
    }

    /// Snapshots of `topics` and their updates from then on. All or
    /// nothing: one unknown topic fails the whole request.
    pub async fn subscribe(
        &self,
        topics: Vec<Topic>,
        kline_history: usize,
    ) -> Result<Vec<Subscribed>, HubError> {
        self.call(|reply| Request::Subscribe {
            topics,
            kline_history,
            reply,
        })
        .await?
    }

    pub async fn klines(&self, topic: Topic, limit: usize) -> Result<pb::KLineSnapshot, HubError> {
        self.call(|reply| Request::KLines {
            topic,
            limit,
            reply,
        })
        .await?
    }

    pub async fn book(&self, topic: Topic, depth: usize) -> Result<pb::OrderBook, HubError> {
        self.call(|reply| Request::Book {
            topic,
            depth,
            reply,
        })
        .await?
    }

    pub async fn topics(&self) -> Result<Vec<Topic>, HubError> {
        self.call(|reply| Request::Topics { reply }).await
    }

    pub async fn stats(&self) -> Result<Stats, HubError> {
        self.call(|reply| Request::Stats { reply }).await
    }
}

/// A published topic's fan-out state.
struct Channel {
    wire: pb::Topic,
    key: Arc<str>,
    /// The seq of the last update published (0: none yet).
    seq: u64,
    tx: broadcast::Sender<Arc<Published>>,
    /// The source streaming this topic. Only its events count: two
    /// sessions on one venue would otherwise publish everything twice, and
    /// book deltas cannot be applied twice.
    owner: SessionId,
    /// What the hub keeps for the topic besides `MarketData`.
    kept: Kept,
    stats: TopicStats,
}

/// Per-topic state that snapshots need and `MarketData` does not hold.
enum Kept {
    /// The candle still forming after the newest closed one, as last
    /// published. Snapshots end with it.
    KLines { forming: Option<KLine> },
    /// The book lives in `MarketData`.
    Book,
    /// The newest trades, oldest first, up to `capacity`.
    Trades {
        recent: VecDeque<pb::PublicTrade>,
        capacity: usize,
    },
    /// The last ticker, once one has arrived.
    Ticker(Option<pb::Ticker>),
}

impl Kept {
    fn new(channel: &Subscription, trade_history: usize) -> Self {
        match channel {
            Subscription::KLine { .. } => Self::KLines { forming: None },
            Subscription::Trade { .. } => Self::Trades {
                recent: VecDeque::new(),
                capacity: trade_history,
            },
            Subscription::Ticker { .. } => Self::Ticker(None),
            Subscription::Depth { .. } | Subscription::BookTicker { .. } => Self::Book,
        }
    }
}

type Backfilled = (Topic, Result<Vec<KLine>, ExchangeError>);

pub(crate) struct Hub {
    md: MarketData,
    channels: HashMap<Topic, Channel>,
    sources: HashMap<SessionId, Arc<dyn Source>>,
    session_stats: HashMap<SessionId, SessionStats>,
    started_at: i64,
    backfill_tx: mpsc::UnboundedSender<Backfilled>,
    backfill_rx: mpsc::UnboundedReceiver<Backfilled>,
    /// Sessions whose market connection just dropped: the stale books
    /// that follow (`reconnect_books` sends them right after
    /// `Disconnected`) count as drops, not gaps, until the session sends
    /// anything else.
    dropping: HashSet<SessionId>,
    /// Kline topics whose warm-up failed, waiting for [`warmup::retry`].
    late: Vec<Late>,
    history_tx: mpsc::UnboundedSender<History>,
    history_rx: mpsc::UnboundedReceiver<History>,
}

impl Hub {
    /// `md` tracks every kline and depth topic in `topics` (with warmed-up
    /// kline history, except for the `late` topics: their history comes
    /// when a retry gets it); each topic is owned by the named source.
    /// Trade topics keep the newest `trade_history` trades for snapshots.
    pub(crate) fn new(
        md: MarketData,
        topics: Vec<(Topic, SessionId)>,
        sources: HashMap<SessionId, Arc<dyn Source>>,
        broadcast_capacity: usize,
        trade_history: usize,
        late: Vec<Late>,
    ) -> Self {
        let channels = topics
            .into_iter()
            .map(|(topic, owner)| {
                let wire = pb::Topic::try_from(&topic).expect("validated: no book tickers");
                let (tx, _) = broadcast::channel(broadcast_capacity.max(1));
                let channel = Channel {
                    wire,
                    key: topic.to_string().into(),
                    seq: 0,
                    tx,
                    owner,
                    kept: Kept::new(&topic.channel, trade_history),
                    stats: TopicStats::new(topic.to_string()),
                };
                (topic, channel)
            })
            .collect();
        let (backfill_tx, backfill_rx) = mpsc::unbounded_channel();
        let (history_tx, history_rx) = mpsc::unbounded_channel();
        let session_stats = sources
            .keys()
            .map(|id| (id.clone(), SessionStats::new(id.to_string())))
            .collect();
        Self {
            md,
            channels,
            sources,
            session_stats,
            started_at: now(),
            backfill_tx,
            backfill_rx,
            dropping: HashSet::new(),
            late,
            history_tx,
            history_rx,
        }
    }

    /// Runs until `stop` fires or every handle is dropped. Returning drops
    /// the broadcast senders, which ends every subscriber's stream, and the
    /// event receiver, which stops the exchange streams.
    pub(crate) async fn run(
        mut self,
        mut events: mpsc::Receiver<Event>,
        mut requests: mpsc::Receiver<Request>,
        mut stop: oneshot::Receiver<()>,
    ) {
        let retries: Vec<_> = std::mem::take(&mut self.late)
            .into_iter()
            .map(|late| warmup::retry(late, self.history_tx.clone()))
            .collect();
        loop {
            tokio::select! {
                biased;
                _ = &mut stop => break,
                Some((topic, result)) = self.backfill_rx.recv() => self.on_backfill(&topic, result),
                Some((topic, klines)) = self.history_rx.recv() => self.on_history(&topic, klines),
                Some(event) = events.recv() => self.on_event(event),
                request = requests.recv() => match request {
                    Some(request) => self.on_request(request),
                    None => break,
                },
            }
        }
        for retry in retries {
            retry.abort();
        }
    }

    fn on_request(&mut self, request: Request) {
        // A dropped reply means the caller went away; nothing to do.
        match request {
            Request::Subscribe {
                topics,
                kline_history,
                reply,
            } => {
                let _ = reply.send(self.subscribe(topics, kline_history));
            }
            Request::KLines {
                topic,
                limit,
                reply,
            } => {
                let result = self.channel(&topic).and_then(|ch| {
                    let series = self
                        .md
                        .klines(&topic)
                        .ok_or_else(|| HubError::WrongKind(topic.clone(), "kline"))?;
                    Ok(kline_snapshot(series.recent(nonzero(limit)), ch.seq))
                });
                let _ = reply.send(result);
            }
            Request::Book {
                topic,
                depth,
                reply,
            } => {
                let result = self.channel(&topic).and_then(|ch| {
                    let book = self
                        .md
                        .book(&topic)
                        .ok_or_else(|| HubError::WrongKind(topic.clone(), "depth"))?;
                    Ok(pb::OrderBook {
                        synced: book.is_synced(),
                        levels: Some(book_levels(book, nonzero(depth))),
                        seq: ch.seq,
                    })
                });
                let _ = reply.send(result);
            }
            Request::Topics { reply } => {
                let mut topics: Vec<Topic> = self.channels.keys().cloned().collect();
                topics.sort();
                let _ = reply.send(topics);
            }
            Request::Stats { reply } => {
                let _ = reply.send(self.stats());
            }
        }
    }

    fn stats(&self) -> Stats {
        let mut sessions: Vec<SessionStats> = self.session_stats.values().cloned().collect();
        sessions.sort_by(|a, b| a.session.cmp(&b.session));
        let mut topics: Vec<TopicStats> =
            self.channels.values().map(|ch| ch.stats.clone()).collect();
        topics.sort_by(|a, b| a.topic.cmp(&b.topic));
        Stats {
            started_at: self.started_at,
            now: now(),
            sessions,
            topics,
        }
    }

    fn channel(&self, topic: &Topic) -> Result<&Channel, HubError> {
        self.channels
            .get(topic)
            .ok_or_else(|| HubError::UnknownTopic(topic.clone()))
    }

    fn subscribe(
        &self,
        topics: Vec<Topic>,
        kline_history: usize,
    ) -> Result<Vec<Subscribed>, HubError> {
        if let Some(unknown) = topics.iter().find(|t| !self.channels.contains_key(*t)) {
            return Err(HubError::UnknownTopic(unknown.clone()));
        }
        Ok(topics
            .into_iter()
            .map(|topic| {
                let ch = &self.channels[&topic];
                Subscribed {
                    snapshot: self.snapshot(&topic, ch, kline_history),
                    updates: ch.tx.subscribe(),
                    topic,
                }
            })
            .collect())
    }

    fn snapshot(&self, topic: &Topic, ch: &Channel, kline_history: usize) -> pb::Update {
        use pb::update::Payload;
        let payload = match &ch.kept {
            Kept::KLines { forming } => {
                let series = self.md.klines(topic).expect("kline topics are tracked");
                let mut snapshot = kline_snapshot(series.recent(kline_history), ch.seq);
                snapshot.klines.extend(forming.as_ref().map(Into::into));
                Payload::KlineSnapshot(snapshot)
            }
            Kept::Book => {
                let book = self.md.book(topic).expect("depth topics are tracked");
                if book.is_synced() {
                    Payload::BookSnapshot(book_levels(book, usize::MAX))
                } else {
                    Payload::BookStale(pb::BookStale {})
                }
            }
            Kept::Trades { recent, .. } => Payload::TradeSnapshot(pb::TradeSnapshot {
                trades: recent.iter().cloned().collect(),
            }),
            Kept::Ticker(last) => Payload::TickerSnapshot(pb::TickerSnapshot {
                ticker: last.clone(),
            }),
        };
        pb::Update {
            topic: Some(ch.wire.clone()),
            seq: ch.seq,
            payload: Some(payload),
        }
    }

    fn publish(&mut self, topic: &Topic, payload: pb::update::Payload) {
        let ch = self
            .channels
            .get_mut(topic)
            .expect("published topics exist");
        ch.seq += 1;
        ch.stats.updated(now());
        let update = pb::Update {
            topic: Some(ch.wire.clone()),
            seq: ch.seq,
            payload: Some(payload),
        };
        let update = Arc::new(Published::new(update, Arc::clone(&ch.key)));
        // An error only means nobody is subscribed right now.
        let _ = ch.tx.send(update);
    }

    fn venue_of(&self, session: &SessionId) -> Option<Venue> {
        self.sources.get(session).map(|s| s.venue())
    }

    /// The topic, if `session` streams it.
    fn owned(&self, session: &SessionId, topic: Topic) -> Option<Topic> {
        let ch = self.channels.get(&topic)?;
        (&ch.owner == session).then_some(topic)
    }

    fn on_event(&mut self, event: Event) {
        match event {
            Event::Market { session, event } => {
                let Some(venue) = self.venue_of(&session) else {
                    return;
                };
                let dropped = matches!(event, MarketEvent::Book(BookUpdate::Stale { .. }))
                    && self.dropping.contains(&session);
                if !dropped {
                    self.dropping.remove(&session);
                }
                match event {
                    MarketEvent::KLine(kline) => {
                        let topic = Topic::kline(venue, kline.symbol.clone(), kline.interval);
                        if let Some(topic) = self.owned(&session, topic) {
                            self.on_kline(&session, topic, kline);
                        }
                    }
                    MarketEvent::Book(update) => {
                        let topic = Topic::depth(venue, update.symbol().clone());
                        if let Some(topic) = self.owned(&session, topic) {
                            let cause = if dropped {
                                StaleCause::Drop
                            } else {
                                StaleCause::Gap
                            };
                            self.on_book(&topic, &update, cause);
                        }
                    }
                    MarketEvent::Trade(trade) => {
                        let topic = Topic::trade(venue, trade.symbol.clone());
                        if let Some(topic) = self.owned(&session, topic) {
                            self.on_trade(&topic, &trade);
                        }
                    }
                    MarketEvent::Ticker(ticker) => {
                        let topic = Topic::ticker(venue, ticker.symbol.clone());
                        if let Some(topic) = self.owned(&session, topic) {
                            self.on_ticker(&topic, &ticker);
                        }
                    }
                    MarketEvent::BookTicker(_) => {}
                }
            }
            Event::Connection {
                session,
                stream: StreamKind::Market,
                state,
            } => {
                let now = now();
                if let Some(stats) = self.session_stats.get_mut(&session) {
                    match state {
                        ConnectionState::Connected => stats.connected(now),
                        ConnectionState::Disconnected => stats.disconnected(now),
                    }
                }
                // The connection's books come stale next, from the adapter:
                // only it knows which books that connection carried (a
                // session may stream over several connections).
                match state {
                    ConnectionState::Disconnected => self.dropping.insert(session),
                    ConnectionState::Connected => self.dropping.remove(&session),
                };
            }
            _ => {}
        }
    }

    fn on_kline(&mut self, session: &SessionId, topic: Topic, kline: KLine) {
        if !kline.closed {
            return self.on_forming(topic, kline);
        }
        let series = self
            .md
            .klines_mut(&topic)
            .expect("kline topics are tracked");
        match series.push(kline.clone()) {
            Pushed::Appended => {
                self.closed(&topic, &kline);
                self.publish(&topic, pb::update::Payload::Kline((&kline).into()));
            }
            Pushed::Ignored | Pushed::Held => {}
            Pushed::Gap(gap) => {
                tracing::info!(%topic, start = %gap.start, end = %gap.end, "kline gap; backfilling");
                let source = Arc::clone(&self.sources[session]);
                let query = KLineQuery {
                    start: Some(gap.start),
                    end: Some(gap.end),
                    limit: Some(gap.limit),
                };
                let fetch = source.query_klines(kline.symbol, kline.interval, query);
                let done = self.backfill_tx.clone();
                tokio::spawn(async move {
                    let _ = done.send((topic, fetch.await));
                });
            }
        }
    }

    /// A candle still forming is published (with `closed` false) when it
    /// follows the newest closed kline; it is not kept in the series. While
    /// a gap is backfilled, forming candles wait like closed ones.
    fn on_forming(&mut self, topic: Topic, kline: KLine) {
        let series = self.md.klines(&topic).expect("kline topics are tracked");
        let follows = series
            .last()
            .is_none_or(|l| kline.start_time > l.start_time);
        if kline.interval != series.interval() || !follows || series.is_backfilling() {
            return;
        }
        let Kept::KLines { forming } = self.kept_mut(&topic) else {
            unreachable!("kline topics keep klines")
        };
        if forming
            .as_ref()
            .is_some_and(|f| kline.start_time < f.start_time)
        {
            return;
        }
        *forming = Some(kline.clone());
        self.publish(&topic, pb::update::Payload::Kline((&kline).into()));
    }

    /// `kline` closed: a forming candle it reaches is done.
    fn closed(&mut self, topic: &Topic, kline: &KLine) {
        if let Kept::KLines { forming } = self.kept_mut(topic)
            && forming
                .as_ref()
                .is_some_and(|f| f.start_time <= kline.start_time)
        {
            *forming = None;
        }
    }

    fn kept_mut(&mut self, topic: &Topic) -> &mut Kept {
        &mut self
            .channels
            .get_mut(topic)
            .expect("owned topics have a channel")
            .kept
    }

    fn on_trade(&mut self, topic: &Topic, trade: &PublicTrade) {
        let wire = pb::PublicTrade::from(trade);
        if let Kept::Trades { recent, capacity } = self.kept_mut(topic)
            && *capacity > 0
        {
            if recent.len() == *capacity {
                recent.pop_front();
            }
            recent.push_back(wire.clone());
        }
        self.publish(topic, pb::update::Payload::Trade(wire));
    }

    /// Each ticker replaces the last; one older than it (a reconnect
    /// replaying) is dropped.
    fn on_ticker(&mut self, topic: &Topic, ticker: &Ticker) {
        let wire = pb::Ticker::from(ticker);
        let Kept::Ticker(last) = self.kept_mut(topic) else {
            unreachable!("ticker topics keep tickers")
        };
        if last
            .as_ref()
            .is_some_and(|l| wire.event_time_ms < l.event_time_ms)
        {
            return;
        }
        *last = Some(wire.clone());
        self.publish(topic, pb::update::Payload::Ticker(wire));
    }

    fn on_backfill(&mut self, topic: &Topic, result: Result<Vec<KLine>, ExchangeError>) {
        let fetched = result.unwrap_or_else(|error| {
            // Accept the gap rather than hold the stream back forever.
            tracing::warn!(%topic, %error, "kline backfill failed; skipping the gap");
            Vec::new()
        });
        let series = self.md.klines_mut(topic).expect("kline topics are tracked");
        for kline in series.fill(fetched) {
            self.closed(topic, &kline);
            self.publish(topic, pb::update::Payload::Kline((&kline).into()));
        }
    }

    /// History a warm-up retry fetched: put before what the stream brought
    /// since. Not published (subscribers have newer klines); snapshots
    /// from now on include it.
    fn on_history(&mut self, topic: &Topic, klines: Vec<KLine>) {
        let series = self.md.klines_mut(topic).expect("kline topics are tracked");
        let kept = series.prepend(klines);
        tracing::info!(%topic, klines = kept, "kline history loaded late");
    }

    /// `cause`: why the book went stale, if `update` makes it so.
    fn on_book(&mut self, topic: &Topic, update: &BookUpdate, cause: StaleCause) {
        use pb::update::Payload;
        let book = self.md.book_mut(topic).expect("depth topics are tracked");
        let payload = match book.apply(update) {
            BookApplied::Ignored => return,
            BookApplied::Stale => {
                self.stale(topic, cause);
                Payload::BookStale(pb::BookStale {})
            }
            BookApplied::Updated => match update {
                // Sent from the book, so levels arrive sorted best first.
                BookUpdate::Snapshot(_) => Payload::BookSnapshot(book_levels(book, usize::MAX)),
                BookUpdate::Delta(levels) => Payload::BookDelta(levels.into()),
                BookUpdate::Stale { .. } => unreachable!("a stale update never updates"),
            },
        };
        self.publish(topic, payload);
    }
}

impl Hub {
    fn stale(&mut self, topic: &Topic, cause: StaleCause) {
        let now = now();
        if let Some(ch) = self.channels.get_mut(topic) {
            ch.stats.stale(cause, now);
        }
    }
}

/// Wall-clock milliseconds, for the stats.
pub(crate) fn now() -> i64 {
    Timestamp::now().as_millis()
}

/// `0` asks for everything.
pub(crate) fn nonzero(n: usize) -> usize {
    if n == 0 { usize::MAX } else { n }
}

fn kline_snapshot<'a>(klines: impl Iterator<Item = &'a KLine>, seq: u64) -> pb::KLineSnapshot {
    pb::KLineSnapshot {
        klines: klines.map(Into::into).collect(),
        seq,
    }
}

pub(crate) fn book_levels(book: &OrderBook, depth: usize) -> pb::BookLevels {
    pb::BookLevels {
        bids: book.bids().take(depth).map(Into::into).collect(),
        asks: book.asks().take(depth).map(Into::into).collect(),
        update_id: book.update_id(),
        event_time_ms: book.updated_at().as_millis(),
    }
}
