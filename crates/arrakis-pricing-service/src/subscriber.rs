//! One subscriber's topics and the last `seq` it was sent of each, shared
//! by the gRPC and WebSocket transports.
//!
//! A subscriber holds one broadcast receiver of every value, asked for
//! before its snapshots: values the receiver queued that a snapshot already
//! covers (`seq` not past it) are dropped, newer ones go out.

use std::collections::BTreeMap;

use crate::hub::Published;

#[derive(Debug, Default)]
pub(crate) struct Subscriber {
    last: BTreeMap<String, u64>,
}

impl Subscriber {
    /// A snapshot went out: the topic is held from its `seq` on.
    pub fn snapshot(&mut self, p: &Published) {
        self.last.insert(p.topic.clone(), p.seq);
    }

    /// Whether to send `p`: a held topic, newer than what was sent.
    pub fn wants(&mut self, p: &Published) -> bool {
        match self.last.get_mut(&p.topic) {
            Some(last) if p.seq > *last => {
                *last = p.seq;
                true
            }
            _ => false,
        }
    }

    pub fn remove(&mut self, topic: &str) {
        self.last.remove(topic);
    }

    pub fn topics(&self) -> Vec<String> {
        self.last.keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(topic: &str, seq: u64) -> Published {
        Published {
            topic: topic.into(),
            seq,
            value: None,
            json: "null".into(),
        }
    }

    #[test]
    fn values_after_the_snapshot_of_held_topics_only() {
        let mut s = Subscriber::default();
        assert!(!s.wants(&p("index:BTCUSDT", 1)), "not held");
        s.snapshot(&p("index:BTCUSDT", 5));
        // Queued before the snapshot was taken: already in it.
        assert!(!s.wants(&p("index:BTCUSDT", 4)));
        assert!(!s.wants(&p("index:BTCUSDT", 5)));
        assert!(s.wants(&p("index:BTCUSDT", 6)));
        assert!(!s.wants(&p("index:BTCUSDT", 6)), "once");
        assert!(!s.wants(&p("mark:BTCUSDT-PERP", 1)));
        assert_eq!(s.topics(), ["index:BTCUSDT"]);
        s.remove("index:BTCUSDT");
        assert!(!s.wants(&p("index:BTCUSDT", 7)));
        assert!(s.topics().is_empty());
    }
}
