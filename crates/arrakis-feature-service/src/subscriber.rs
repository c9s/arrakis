//! One subscriber's topics and the last `seq` it was sent of each, shared
//! by the gRPC and WebSocket transports.
//!
//! A subscriber holds one broadcast receiver of every message, asked for
//! before its snapshots: messages the receiver queued that a snapshot
//! already covers (`seq` not past it) are dropped, newer ones go out. A
//! subscriber of every topic (`all`) also starts holding each topic that
//! starts later.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::hub::{Event, Published};

/// How to send a message, if at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Send {
    Skip,
    Update,
    Snapshot,
    Removed,
}

#[derive(Debug, Default)]
pub(crate) struct Subscriber {
    all: bool,
    last: BTreeMap<Arc<str>, u64>,
}

impl Subscriber {
    pub fn all(&self) -> bool {
        self.all
    }

    /// Hold every topic, now and later.
    pub fn hold_all(&mut self) {
        self.all = true;
    }

    /// A snapshot (or, for a held topic that is gone, its removal) from the hub.
    pub fn snapshot(&mut self, p: &Published) -> Send {
        if p.event == Event::Removed {
            return match self.last.remove(&p.topic) {
                Some(_) => Send::Removed,
                None => Send::Skip,
            };
        }
        self.last.insert(Arc::clone(&p.topic), p.seq);
        Send::Snapshot
    }

    /// How to send a message from the broadcast.
    pub fn wants(&mut self, p: &Published) -> Send {
        let last = self.last.get_mut(&p.topic);
        match (p.event, last) {
            (_, Some(last)) if p.seq <= *last => Send::Skip,
            (Event::Removed, Some(_)) => {
                self.last.remove(&p.topic);
                Send::Removed
            }
            (Event::Restart, Some(last)) => {
                *last = p.seq;
                Send::Snapshot
            }
            (Event::Value, Some(last)) => {
                *last = p.seq;
                Send::Update
            }
            (Event::Restart, None) if self.all => {
                self.last.insert(Arc::clone(&p.topic), p.seq);
                Send::Snapshot
            }
            (_, None) => Send::Skip,
        }
    }

    pub fn remove(&mut self, topic: &str) {
        self.last.remove(topic);
    }

    /// Stop holding anything.
    pub fn clear(&mut self) {
        self.all = false;
        self.last.clear();
    }

    pub fn topics(&self) -> Vec<Arc<str>> {
        self.last.keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use arrakis_feature::{Schema, Status};

    use super::*;

    fn p(topic: &str, seq: u64, event: Event) -> Published {
        Published {
            topic: topic.into(),
            seq,
            event,
            at: 0,
            status: Status::Ready,
            value: None,
            schema: Schema::Scalar,
            json: String::new(),
        }
    }

    const T: &str = "feature:x:BTCUSDT";

    #[test]
    fn values_after_the_snapshot_of_held_topics_only() {
        let mut s = Subscriber::default();
        assert_eq!(s.wants(&p(T, 1, Event::Value)), Send::Skip, "not held");
        assert_eq!(s.wants(&p(T, 1, Event::Restart)), Send::Skip, "not all");
        assert_eq!(s.snapshot(&p(T, 5, Event::Value)), Send::Snapshot);
        // Queued before the snapshot was taken: already in it.
        assert_eq!(s.wants(&p(T, 5, Event::Value)), Send::Skip);
        assert_eq!(s.wants(&p(T, 6, Event::Value)), Send::Update);
        assert_eq!(s.wants(&p(T, 6, Event::Value)), Send::Skip, "once");
        // Rebuilt: a snapshot again.
        assert_eq!(s.wants(&p(T, 7, Event::Restart)), Send::Snapshot);
        assert_eq!(s.wants(&p(T, 8, Event::Removed)), Send::Removed);
        assert!(s.topics().is_empty());
        assert_eq!(s.wants(&p(T, 9, Event::Restart)), Send::Skip, "not all");
    }

    #[test]
    fn a_subscriber_of_everything_takes_new_topics() {
        let mut s = Subscriber::default();
        s.hold_all();
        assert_eq!(
            s.wants(&p(T, 1, Event::Value)),
            Send::Skip,
            "no snapshot yet"
        );
        assert_eq!(s.wants(&p(T, 1, Event::Restart)), Send::Snapshot);
        assert_eq!(s.wants(&p(T, 2, Event::Value)), Send::Update);
        // Removed and added back while the snapshot was taken: the snapshot
        // (seq 4) is newer than both queued messages.
        let mut s = Subscriber::default();
        s.hold_all();
        assert_eq!(s.snapshot(&p(T, 4, Event::Restart)), Send::Snapshot);
        assert_eq!(s.wants(&p(T, 3, Event::Removed)), Send::Skip);
        assert_eq!(s.wants(&p(T, 4, Event::Restart)), Send::Skip);
        assert_eq!(s.wants(&p(T, 5, Event::Value)), Send::Update);
        // A resync names a held topic that is gone.
        assert_eq!(s.snapshot(&p(T, 6, Event::Removed)), Send::Removed);
        assert_eq!(s.snapshot(&p(T, 6, Event::Removed)), Send::Skip);
        s.clear();
        assert!(!s.all());
        assert_eq!(s.wants(&p(T, 7, Event::Restart)), Send::Skip);
    }
}
