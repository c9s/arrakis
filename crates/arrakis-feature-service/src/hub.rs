//! The hub: one task owns the feature engine, its market data feed and
//! every topic's latest value (one writer, as in the market data service),
//! and broadcasts each new value to every subscriber, who keeps the topics
//! it asked for.
//!
//! A reload swaps the engine's plan without stopping: new topics are
//! published as `Restart`s (a subscriber of every topic starts holding
//! them), rebuilt ones as `Restart`s too (their fields may have changed),
//! removed ones as `Removed`. A topic's `seq` keeps counting across a
//! removal, so a topic added back never reuses one.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use arrakis_feature::{FeatureEngine, FeatureUpdate, Plan, Schema, Status, Value};
use arrakis_marketdata_service::client::{FeedEvent, run_feed};
use arrakis_types::Timestamp;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::proto::{self, v1 as pb};

/// A topic as listed: its feature kind and a record's field names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicInfo {
    pub topic: String,
    pub kind: String,
    /// Empty for a scalar.
    pub fields: Vec<String>,
}

impl TopicInfo {
    pub fn to_proto(&self) -> pb::TopicInfo {
        pb::TopicInfo {
            topic: self.topic.clone(),
            kind: self.kind.clone(),
            fields: self.fields.clone(),
        }
    }
}

/// What one published message means to a subscriber.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// A new value of a topic.
    Value,
    /// The topic starts (again): new, or rebuilt by a reload. Sent as a snapshot.
    Restart,
    /// The topic was removed by a reload: its last message.
    Removed,
}

/// One message of one topic, encoded once for every transport.
#[derive(Debug)]
pub struct Published {
    pub topic: Arc<str>,
    pub seq: u64,
    pub event: Event,
    /// When it was computed; 0 if never.
    pub at: i64,
    pub status: Status,
    pub value: Option<Value>,
    pub schema: Schema,
    /// `{"topic", "at", "status", "value"}` (`{"topic"}` once removed), for `/ws`.
    pub json: String,
}

impl Published {
    /// A topic not computed yet.
    fn start(topic: Arc<str>, seq: u64, schema: Schema) -> Self {
        let json = serde_json::json!({
            "topic": &*topic, "at": null, "status": "warming", "value": null,
        })
        .to_string();
        Self {
            topic,
            seq,
            event: Event::Restart,
            at: 0,
            status: Status::Warming,
            value: None,
            schema,
            json,
        }
    }

    fn removed(topic: Arc<str>, seq: u64) -> Self {
        let json = serde_json::json!({ "topic": &*topic }).to_string();
        Self {
            topic,
            seq,
            event: Event::Removed,
            at: 0,
            status: Status::Stale,
            value: None,
            schema: Schema::Scalar,
            json,
        }
    }

    pub fn is_removed(&self) -> bool {
        self.event == Event::Removed
    }

    /// As a gRPC update; a snapshot carries the field names.
    pub fn to_proto(&self, snapshot: bool) -> pb::Update {
        let removed = self.is_removed();
        pb::Update {
            topic: self.topic.to_string(),
            seq: self.seq,
            snapshot: snapshot && !removed,
            removed,
            at_ms: self.at,
            status: if removed {
                pb::Status::Unspecified
            } else {
                proto::status(self.status)
            } as i32,
            fields: if snapshot && !removed {
                proto::fields(&self.schema)
            } else {
                Vec::new()
            },
            value: self.value.as_ref().map(proto::value),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HubError {
    #[error("unknown topic {0:?}")]
    UnknownTopic(String),
    #[error("the feature service is shutting down")]
    Stopped,
}

/// Health counters, served at `/stats`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Stats {
    pub started_at: i64,
    pub now: i64,
    /// Market data streams opened and lost.
    pub feed_connects: u64,
    pub feed_disconnects: u64,
    pub last_disconnected: Option<i64>,
    /// Configs applied since the start.
    pub reloads: u64,
    pub last_reload: Option<i64>,
    pub topics: Vec<TopicStats>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicStats {
    pub topic: String,
    pub updates: u64,
    pub last_update: Option<i64>,
    /// `warming`, `ready` or `stale`; `None` until first computed.
    pub status: Option<Status>,
}

pub(crate) enum Request {
    Topics(oneshot::Sender<Vec<TopicInfo>>),
    Receiver(oneshot::Sender<broadcast::Receiver<Arc<Published>>>),
    Snapshots(
        Vec<String>,
        oneshot::Sender<Result<Vec<Arc<Published>>, HubError>>,
    ),
    Resync {
        held: Vec<Arc<str>>,
        all: bool,
        reply: oneshot::Sender<Vec<Arc<Published>>>,
    },
    Stats(oneshot::Sender<Stats>),
}

/// How the transports talk to the hub.
#[derive(Clone)]
pub struct HubHandle {
    tx: mpsc::Sender<Request>,
}

impl HubHandle {
    async fn ask<T>(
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

    pub async fn topics(&self) -> Result<Vec<TopicInfo>, HubError> {
        self.ask(Request::Topics).await
    }

    /// Every message published from now on. Ask for it before the
    /// snapshots, so nothing falls between them.
    pub async fn receiver(&self) -> Result<broadcast::Receiver<Arc<Published>>, HubError> {
        self.ask(Request::Receiver).await
    }

    /// The latest message of each topic; fails on an unknown one.
    pub async fn snapshots(&self, topics: Vec<String>) -> Result<Vec<Arc<Published>>, HubError> {
        self.ask(|reply| Request::Snapshots(topics, reply)).await?
    }

    /// The latest message of each held topic (every topic with `all`), and
    /// a `Removed` for each held topic that is gone.
    pub async fn resync(
        &self,
        held: Vec<Arc<str>>,
        all: bool,
    ) -> Result<Vec<Arc<Published>>, HubError> {
        self.ask(|reply| Request::Resync { held, all, reply }).await
    }

    pub async fn stats(&self) -> Result<Stats, HubError> {
        self.ask(Request::Stats).await
    }
}

struct Slot {
    info: TopicInfo,
    latest: Arc<Published>,
    updates: u64,
    last_update: Option<i64>,
}

/// The topics of a plan as listed.
fn infos(plan: &Plan) -> Vec<(TopicInfo, Schema)> {
    plan.nodes
        .iter()
        .map(|n| {
            (
                TopicInfo {
                    topic: n.topic.to_string(),
                    kind: n.kind.name.to_owned(),
                    fields: proto::fields(&n.schema),
                },
                n.schema.clone(),
            )
        })
        .collect()
}

pub(crate) struct Hub {
    engine: FeatureEngine,
    /// The market data service.
    source: String,
    feed_tx: mpsc::Sender<FeedEvent>,
    feed_rx: Option<mpsc::Receiver<FeedEvent>>,
    feed: Option<JoinHandle<()>>,
    slots: BTreeMap<Arc<str>, Slot>,
    /// The last `seq` of removed topics, so one added back goes on from it.
    retired: HashMap<Arc<str>, u64>,
    tx: broadcast::Sender<Arc<Published>>,
    stats: Stats,
}

impl Hub {
    pub fn new(
        plan: Plan,
        source: String,
        broadcast_capacity: usize,
    ) -> (Self, HubHandle, mpsc::Receiver<Request>) {
        let topics = infos(&plan);
        let engine = FeatureEngine::new(plan);
        let slots = topics
            .into_iter()
            .map(|(info, schema)| {
                let topic: Arc<str> = info.topic.as_str().into();
                let latest = Arc::new(Published::start(topic.clone(), 0, schema));
                let slot = Slot {
                    info,
                    latest,
                    updates: 0,
                    last_update: None,
                };
                (topic, slot)
            })
            .collect();
        let (tx, _) = broadcast::channel(broadcast_capacity.max(1));
        let (request_tx, request_rx) = mpsc::channel(256);
        let (feed_tx, feed_rx) = mpsc::channel(4096);
        let hub = Self {
            engine,
            source,
            feed_tx,
            feed_rx: Some(feed_rx),
            feed: None,
            slots,
            retired: HashMap::new(),
            tx,
            stats: Stats {
                started_at: Timestamp::now().as_millis(),
                ..Stats::default()
            },
        };
        (hub, HubHandle { tx: request_tx }, request_rx)
    }

    pub fn topic_count(&self) -> usize {
        self.slots.len()
    }

    /// (Re)subscribes to the market data the engine reads.
    fn start_feed(&mut self) {
        if let Some(old) = self.feed.take() {
            old.abort();
        }
        let inputs = self.engine.inputs();
        tracing::info!(source = %self.source, inputs = inputs.len(), history = self.engine.kline_history(), "subscribing to market data");
        self.feed = Some(tokio::spawn(run_feed(
            self.source.clone(),
            inputs,
            self.engine.kline_history(),
            self.feed_tx.clone(),
        )));
    }

    /// Runs until `stop` fires. Each plan from `reloads` replaces the
    /// running one.
    pub async fn run(
        mut self,
        mut requests: mpsc::Receiver<Request>,
        mut reloads: mpsc::Receiver<Plan>,
        mut stop: oneshot::Receiver<()>,
    ) {
        let mut feed = self.feed_rx.take().expect("run once");
        self.start_feed();
        let mut reloading = true;
        loop {
            let wait =
                self.engine.next_due().map(|due| {
                    Duration::from_millis(
                        (due.as_millis() - Timestamp::now().as_millis()).max(0) as u64
                    )
                });
            tokio::select! {
                // The hub holds a sender: never `None`.
                Some(event) = feed.recv() => {
                    self.on_feed(event);
                    while let Ok(event) = feed.try_recv() {
                        self.on_feed(event);
                    }
                }
                _ = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => {
                    for update in self.engine.take_updates(Timestamp::now()) {
                        self.publish(&update);
                    }
                }
                request = requests.recv() => match request {
                    Some(request) => self.on_request(request),
                    None => break,
                },
                plan = reloads.recv(), if reloading => match plan {
                    Some(plan) => self.reload(plan),
                    None => reloading = false,
                },
                _ = &mut stop => break,
            }
        }
        if let Some(feed) = self.feed.take() {
            feed.abort();
        }
    }

    fn on_feed(&mut self, event: FeedEvent) {
        match event {
            FeedEvent::Book { topic, update } => self.engine.apply_book(&topic, &update),
            FeedEvent::Trade { topic, trade } => self.engine.apply_trade(&topic, &trade),
            FeedEvent::KLine { topic, kline } => self.engine.apply_kline(&topic, &kline),
            FeedEvent::Connected => self.stats.feed_connects += 1,
            FeedEvent::Disconnected => {
                self.stats.feed_disconnects += 1;
                self.stats.last_disconnected = Some(Timestamp::now().as_millis());
                self.engine.disconnected();
            }
            FeedEvent::Ticker { .. } => {}
        }
    }

    fn send(&mut self, published: Published) -> Arc<Published> {
        let published = Arc::new(published);
        // No subscribers is fine.
        let _ = self.tx.send(Arc::clone(&published));
        published
    }

    fn publish(&mut self, update: &FeatureUpdate) {
        let Some(slot) = self.slots.get(&update.topic) else {
            tracing::warn!(topic = %update.topic, "a feature for a topic not listed");
            return;
        };
        let published = Published {
            topic: Arc::clone(&update.topic),
            seq: slot.latest.seq + 1,
            event: Event::Value,
            at: update.at.as_millis(),
            status: update.status,
            value: update.value.clone(),
            schema: update.schema.clone(),
            json: serde_json::to_string(update).unwrap_or_else(|_| "{}".into()),
        };
        let published = self.send(published);
        let slot = self.slots.get_mut(&update.topic).expect("listed");
        slot.latest = published;
        slot.updates += 1;
        slot.last_update = Some(Timestamp::now().as_millis());
    }

    fn reload(&mut self, plan: Plan) {
        let topics = infos(&plan);
        let inputs = self.engine.inputs();
        let changes = self.engine.reconfigure(plan);
        tracing::info!(
            added = changes.added.len(),
            rebuilt = changes.rebuilt.len(),
            removed = changes.removed.len(),
            kept = changes.kept,
            "reloaded"
        );
        self.stats.reloads += 1;
        self.stats.last_reload = Some(Timestamp::now().as_millis());
        for topic in &changes.removed {
            if let Some(slot) = self.slots.remove(topic) {
                let seq = slot.latest.seq + 1;
                self.retired.insert(Arc::clone(topic), seq);
                self.send(Published::removed(Arc::clone(topic), seq));
            }
        }
        for (info, schema) in topics {
            let topic: Arc<str> = info.topic.as_str().into();
            if !changes.added.contains(&topic) && !changes.rebuilt.contains(&topic) {
                continue;
            }
            let last = match self.slots.get(&topic) {
                Some(slot) => slot.latest.seq,
                None => self.retired.remove(&topic).unwrap_or(0),
            };
            let latest = self.send(Published::start(topic.clone(), last + 1, schema));
            let (updates, last_update) = self
                .slots
                .get(&topic)
                .map_or((0, None), |s| (s.updates, s.last_update));
            self.slots.insert(
                topic,
                Slot {
                    info,
                    latest,
                    updates,
                    last_update,
                },
            );
        }
        if self.engine.inputs() != inputs {
            self.start_feed();
        }
    }

    fn on_request(&mut self, request: Request) {
        match request {
            Request::Topics(reply) => {
                let _ = reply.send(self.slots.values().map(|s| s.info.clone()).collect());
            }
            Request::Receiver(reply) => {
                let _ = reply.send(self.tx.subscribe());
            }
            Request::Snapshots(topics, reply) => {
                let found = topics
                    .into_iter()
                    .map(|t| {
                        self.slots
                            .get(t.as_str())
                            .map(|s| Arc::clone(&s.latest))
                            .ok_or(HubError::UnknownTopic(t))
                    })
                    .collect();
                let _ = reply.send(found);
            }
            Request::Resync { held, all, reply } => {
                let mut out: Vec<Arc<Published>> = held
                    .iter()
                    .filter(|t| !self.slots.contains_key(*t))
                    .map(|t| {
                        let seq = self.retired.get(t).copied().unwrap_or(0);
                        Arc::new(Published::removed(Arc::clone(t), seq))
                    })
                    .collect();
                if all {
                    out.extend(self.slots.values().map(|s| Arc::clone(&s.latest)));
                } else {
                    out.extend(
                        held.iter()
                            .filter_map(|t| self.slots.get(t))
                            .map(|s| Arc::clone(&s.latest)),
                    );
                }
                let _ = reply.send(out);
            }
            Request::Stats(reply) => {
                let mut stats = self.stats.clone();
                stats.now = Timestamp::now().as_millis();
                stats.topics = self
                    .slots
                    .iter()
                    .map(|(topic, s)| TopicStats {
                        topic: topic.to_string(),
                        updates: s.updates,
                        last_update: s.last_update,
                        status: (s.latest.event == Event::Value).then_some(s.latest.status),
                    })
                    .collect();
                let _ = reply.send(stats);
            }
        }
    }
}
