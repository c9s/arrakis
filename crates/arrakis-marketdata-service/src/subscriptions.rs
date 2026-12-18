//! One subscriber's topics, whatever the transport.
//!
//! Each topic is a broadcast receiver from the hub. When one has lost
//! updates (the subscriber read too slowly) the topic is resubscribed,
//! which hands the subscriber a fresh snapshot in place of what it missed.

use std::collections::HashMap;
use std::sync::Arc;

use arrakis_marketdata::Topic;
use arrakis_marketdata_proto::v1 as pb;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::{StreamExt as _, StreamMap};

use crate::hub::{HubError, HubHandle, Published, Subscribed};

pub(crate) enum Next {
    Update(Arc<Published>),
    /// `topic` lost updates; call [`Subscriptions::resync`].
    Lagged(Topic),
}

pub(crate) struct Subscriptions {
    hub: HubHandle,
    /// Klines a resync snapshot carries (at least one, to carry on from).
    kline_history: usize,
    // Keyed by a number: StreamMap clones the key for every item.
    streams: StreamMap<u64, BroadcastStream<Arc<Published>>>,
    ids: HashMap<Topic, u64>,
    topics: HashMap<u64, Topic>,
    next_id: u64,
}

impl Subscriptions {
    pub fn new(hub: HubHandle, kline_history: usize) -> Self {
        Self {
            hub,
            kline_history: kline_history.max(1),
            streams: StreamMap::new(),
            ids: HashMap::new(),
            topics: HashMap::new(),
            next_id: 0,
        }
    }

    /// Klines in later resync snapshots (the subscriber's latest choice).
    pub fn set_kline_history(&mut self, kline_history: usize) {
        self.kline_history = kline_history.max(1);
    }

    pub fn len(&self) -> usize {
        self.ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    pub fn contains(&self, topic: &Topic) -> bool {
        self.ids.contains_key(topic)
    }

    /// Starts (or restarts) a topic's updates; returns its snapshot, which
    /// goes to the subscriber before any of them.
    pub fn insert(&mut self, subscribed: Subscribed) -> pb::Update {
        let id = match self.ids.get(&subscribed.topic) {
            Some(&id) => id,
            None => {
                let id = self.next_id;
                self.next_id += 1;
                self.ids.insert(subscribed.topic.clone(), id);
                self.topics.insert(id, subscribed.topic);
                id
            }
        };
        self.streams
            .insert(id, BroadcastStream::new(subscribed.updates));
        subscribed.snapshot
    }

    pub fn remove(&mut self, topic: &Topic) -> bool {
        let Some(id) = self.ids.remove(topic) else {
            return false;
        };
        self.topics.remove(&id);
        self.streams.remove(&id);
        true
    }

    /// The next update on any topic. `None` once no topic is left, which
    /// with topics subscribed means the hub stopped.
    ///
    /// Cancel safe: nothing is lost when a `select!` drops it.
    pub async fn next(&mut self) -> Option<Next> {
        loop {
            let (id, item) = self.streams.next().await?;
            match item {
                Ok(update) => return Some(Next::Update(update)),
                Err(BroadcastStreamRecvError::Lagged(missed)) => {
                    let Some(topic) = self.topics.get(&id) else {
                        continue;
                    };
                    tracing::debug!(%topic, missed, "subscriber fell behind; resyncing");
                    return Some(Next::Lagged(topic.clone()));
                }
            }
        }
    }

    /// Resubscribes a topic that lagged; returns the snapshot to send.
    pub async fn resync(&mut self, topic: Topic) -> Result<pb::Update, HubError> {
        let mut fresh = self.hub.subscribe(vec![topic], self.kline_history).await?;
        let subscribed = fresh.pop().expect("one topic asked, one returned");
        Ok(self.insert(subscribed))
    }
}
