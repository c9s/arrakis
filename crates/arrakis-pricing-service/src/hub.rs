//! The hub: one task owns the pricing engine and every topic's latest value
//! (one writer, as in the market data service), and broadcasts each new
//! value to every subscriber, who keeps the topics it asked for.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrakis_marketdata_service::client::FeedEvent;
use arrakis_pricing::{PriceUpdate, PricingEngine};
use arrakis_types::Timestamp;
use serde::Serialize;
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::proto::{self, v1 as pb};

/// One value of one topic, encoded once for every transport.
#[derive(Debug)]
pub struct Published {
    pub topic: String,
    pub seq: u64,
    /// `None` until the topic is first computed.
    pub value: Option<pb::update::Value>,
    /// The value as JSON (`null` before the first), for `/ws`.
    pub json: String,
}

impl Published {
    fn empty(topic: String) -> Self {
        Self {
            topic,
            seq: 0,
            value: None,
            json: "null".into(),
        }
    }

    pub fn to_proto(&self, snapshot: bool) -> pb::Update {
        pb::Update {
            topic: self.topic.clone(),
            seq: self.seq,
            snapshot,
            value: self.value.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HubError {
    #[error("unknown topic {0:?}")]
    UnknownTopic(String),
    #[error("the pricing service is shutting down")]
    Stopped,
}

/// Health counters, served at `/stats`.
#[derive(Debug, Clone, Default, Serialize, serde::Deserialize)]
pub struct Stats {
    pub started_at: i64,
    pub now: i64,
    /// Market data streams opened and lost.
    pub feed_connects: u64,
    pub feed_disconnects: u64,
    pub last_disconnected: Option<i64>,
    pub topics: Vec<TopicStats>,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
pub struct TopicStats {
    pub topic: String,
    pub updates: u64,
    pub last_update: Option<i64>,
}

pub(crate) enum Request {
    Topics(oneshot::Sender<Vec<String>>),
    Receiver(oneshot::Sender<broadcast::Receiver<Arc<Published>>>),
    Snapshots(
        Vec<String>,
        oneshot::Sender<Result<Vec<Arc<Published>>, HubError>>,
    ),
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

    pub async fn topics(&self) -> Result<Vec<String>, HubError> {
        self.ask(Request::Topics).await
    }

    /// Every value published from now on. Ask for it before the snapshots,
    /// so nothing falls between them.
    pub async fn receiver(&self) -> Result<broadcast::Receiver<Arc<Published>>, HubError> {
        self.ask(Request::Receiver).await
    }

    /// The latest value of each topic; fails on an unknown one.
    pub async fn snapshots(&self, topics: Vec<String>) -> Result<Vec<Arc<Published>>, HubError> {
        self.ask(|reply| Request::Snapshots(topics, reply)).await?
    }

    pub async fn stats(&self) -> Result<Stats, HubError> {
        self.ask(Request::Stats).await
    }
}

struct Slot {
    latest: Arc<Published>,
    updates: u64,
    last_update: Option<i64>,
}

pub(crate) struct Hub {
    engine: PricingEngine,
    slots: BTreeMap<String, Slot>,
    tx: broadcast::Sender<Arc<Published>>,
    stats: Stats,
}

impl Hub {
    pub fn new(
        engine: PricingEngine,
        broadcast_capacity: usize,
    ) -> (Self, HubHandle, mpsc::Receiver<Request>) {
        let slots = engine
            .topics()
            .into_iter()
            .map(|t| {
                (
                    t.clone(),
                    Slot {
                        latest: Arc::new(Published::empty(t)),
                        updates: 0,
                        last_update: None,
                    },
                )
            })
            .collect();
        let (tx, _) = broadcast::channel(broadcast_capacity.max(1));
        let (request_tx, request_rx) = mpsc::channel(256);
        let hub = Self {
            engine,
            slots,
            tx,
            stats: Stats {
                started_at: Timestamp::now().as_millis(),
                ..Stats::default()
            },
        };
        (hub, HubHandle { tx: request_tx }, request_rx)
    }

    /// Runs until `stop` fires or the market data feed ends for good.
    pub async fn run(
        mut self,
        mut feed: mpsc::Receiver<FeedEvent>,
        mut requests: mpsc::Receiver<Request>,
        mut stop: oneshot::Receiver<()>,
    ) {
        loop {
            let wait =
                self.engine.next_due().map(|due| {
                    Duration::from_millis(
                        (due.as_millis() - Timestamp::now().as_millis()).max(0) as u64
                    )
                });
            tokio::select! {
                event = feed.recv() => {
                    let Some(event) = event else { break };
                    self.on_feed(event);
                    while let Ok(event) = feed.try_recv() {
                        self.on_feed(event);
                    }
                }
                _ = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => {
                    for update in self.engine.take_updates(Timestamp::now()) {
                        self.publish(update);
                    }
                }
                request = requests.recv() => match request {
                    Some(request) => self.on_request(request),
                    None => break,
                },
                _ = &mut stop => break,
            }
        }
    }

    fn on_feed(&mut self, event: FeedEvent) {
        match event {
            FeedEvent::Book { topic, update } => self.engine.apply_book(&topic, &update),
            FeedEvent::Trade { topic, trade } => self.engine.apply_trade(&topic, &trade),
            FeedEvent::Connected => self.stats.feed_connects += 1,
            FeedEvent::Disconnected => {
                self.stats.feed_disconnects += 1;
                self.stats.last_disconnected = Some(Timestamp::now().as_millis());
                self.engine.invalidate_all();
            }
            FeedEvent::KLine { .. } | FeedEvent::Ticker { .. } => {}
        }
    }

    fn publish(&mut self, update: PriceUpdate) {
        let topic = update.topic();
        let Some(slot) = self.slots.get_mut(&topic) else {
            tracing::warn!(%topic, "a price for a topic not listed");
            return;
        };
        let json = serde_json::to_string(&update).unwrap_or_else(|_| "null".into());
        let published = Arc::new(Published {
            topic,
            seq: slot.latest.seq + 1,
            value: Some(proto::value(&update)),
            json,
        });
        slot.latest = Arc::clone(&published);
        slot.updates += 1;
        slot.last_update = Some(Timestamp::now().as_millis());
        // No subscribers is fine.
        let _ = self.tx.send(published);
    }

    fn on_request(&mut self, request: Request) {
        match request {
            Request::Topics(reply) => {
                let _ = reply.send(self.slots.keys().cloned().collect());
            }
            Request::Receiver(reply) => {
                let _ = reply.send(self.tx.subscribe());
            }
            Request::Snapshots(topics, reply) => {
                let found = topics
                    .into_iter()
                    .map(|t| {
                        self.slots
                            .get(&t)
                            .map(|s| Arc::clone(&s.latest))
                            .ok_or(HubError::UnknownTopic(t))
                    })
                    .collect();
                let _ = reply.send(found);
            }
            Request::Stats(reply) => {
                let mut stats = self.stats.clone();
                stats.now = Timestamp::now().as_millis();
                stats.topics = self
                    .slots
                    .iter()
                    .map(|(topic, s)| TopicStats {
                        topic: topic.clone(),
                        updates: s.updates,
                        last_update: s.last_update,
                    })
                    .collect();
                let _ = reply.send(stats);
            }
        }
    }
}
