//! A Rust client of the feature service: one `Subscribe` stream turned into
//! [`ClientEvent`]s carrying [`FeatureUpdate`]s, `seq` checked per topic,
//! reconnected with backoff.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrakis_feature::{FeatureUpdate, Schema};
use arrakis_types::Timestamp;
use tokio::sync::mpsc;

use crate::proto::{self, v1 as pb};

#[derive(Debug, Clone)]
pub enum ClientEvent {
    /// Subscribed; snapshots follow.
    Connected,
    /// A topic's latest value as it (re)starts: on subscribing, after the
    /// client fell behind, after a reconnect or a rebuild. `at` is 0 if it
    /// was never computed.
    Snapshot(FeatureUpdate),
    Update(FeatureUpdate),
    /// The server's config no longer has the topic.
    Removed(Arc<str>),
    /// The stream was lost; a reconnect follows.
    Disconnected,
}

#[derive(Debug, thiserror::Error)]
enum End {
    #[error("the receiver is gone")]
    Closed,
    #[error("{0}")]
    Lost(String),
}

impl From<tonic::Status> for End {
    fn from(s: tonic::Status) -> Self {
        Self::Lost(s.to_string())
    }
}

impl From<tonic::transport::Error> for End {
    fn from(e: tonic::transport::Error) -> Self {
        Self::Lost(e.to_string())
    }
}

/// Subscribes to `topics` (none: every topic, and topics added later) at
/// `url` and sends what arrives to `tx` until it is closed, reconnecting
/// (1 s, doubling to 30 s) whenever the stream is lost.
pub async fn run_subscription(url: String, topics: Vec<String>, tx: mpsc::Sender<ClientEvent>) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let mut connected = false;
        match stream_once(&url, &topics, &tx, &mut connected).await {
            Err(End::Closed) => return,
            Err(End::Lost(e)) if connected => {
                tracing::warn!(%url, error = %e, "feature stream lost; reconnecting");
            }
            Err(End::Lost(e)) => {
                tracing::warn!(%url, error = %e, ?backoff, "feature service unavailable; retrying");
            }
            Ok(()) => tracing::warn!(%url, "feature stream ended; reconnecting"),
        }
        if connected {
            if tx.send(ClientEvent::Disconnected).await.is_err() {
                return;
            }
            backoff = Duration::from_secs(1);
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

async fn stream_once(
    url: &str,
    topics: &[String],
    tx: &mpsc::Sender<ClientEvent>,
    connected: &mut bool,
) -> Result<(), End> {
    let mut client = pb::feature_client::FeatureClient::connect(url.to_owned()).await?;
    let mut stream = client
        .subscribe(pb::SubscribeRequest {
            topics: topics.to_vec(),
        })
        .await?
        .into_inner();
    *connected = true;
    tx.send(ClientEvent::Connected)
        .await
        .map_err(|_| End::Closed)?;
    let mut held = Topics::default();
    while let Some(update) = stream.message().await? {
        if let Some(event) = held.read(update)? {
            tx.send(event).await.map_err(|_| End::Closed)?;
        }
    }
    Ok(())
}

/// Per topic: the last `seq` and the fields of its last snapshot.
#[derive(Default)]
struct Topics {
    held: HashMap<Arc<str>, (u64, Schema)>,
}

impl Topics {
    fn read(&mut self, u: pb::Update) -> Result<Option<ClientEvent>, End> {
        let topic: Arc<str> = u.topic.as_str().into();
        if u.removed {
            self.held.remove(&topic);
            return Ok(Some(ClientEvent::Removed(topic)));
        }
        let schema = if u.snapshot {
            let schema = proto::schema(&u.fields);
            self.held
                .insert(Arc::clone(&topic), (u.seq, schema.clone()));
            schema
        } else {
            match self.held.get_mut(&topic) {
                Some((last, schema)) if u.seq == *last + 1 => {
                    *last = u.seq;
                    schema.clone()
                }
                Some((last, _)) => {
                    return Err(End::Lost(format!("{topic}: seq {} after {last}", u.seq)));
                }
                None => return Err(End::Lost(format!("{topic}: an update before its snapshot"))),
            }
        };
        let Some(status) = proto::from_status(u.status) else {
            tracing::warn!(%topic, status = u.status, "an update without a known status; skipped");
            return Ok(None);
        };
        let update = FeatureUpdate {
            topic,
            at: Timestamp::from_millis(u.at_ms),
            status,
            value: u.value.as_ref().map(proto::from_value),
            schema,
        };
        Ok(Some(if u.snapshot {
            ClientEvent::Snapshot(update)
        } else {
            ClientEvent::Update(update)
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn u(seq: u64, snapshot: bool) -> pb::Update {
        pb::Update {
            topic: "feature:m:BTCUSDT".into(),
            seq,
            snapshot,
            removed: false,
            at_ms: 7,
            status: pb::Status::Ready as i32,
            fields: if snapshot {
                vec!["a".into(), "b".into()]
            } else {
                vec![]
            },
            value: Some(pb::update::Value::Record(pb::Record {
                values: vec![1.0, 2.0],
            })),
        }
    }

    #[test]
    fn updates_take_the_fields_of_their_snapshot_and_seq_is_checked() {
        let mut t = Topics::default();
        assert!(t.read(u(1, false)).is_err(), "no snapshot yet");
        let Some(ClientEvent::Snapshot(s)) = t.read(u(4, true)).unwrap() else {
            panic!()
        };
        assert_eq!(s.number(Some("b")), Some(2.0));
        let Some(ClientEvent::Update(v)) = t.read(u(5, false)).unwrap() else {
            panic!()
        };
        assert_eq!(v.schema, Schema::record(["a", "b"]));
        assert_eq!(v.at, Timestamp::from_millis(7));
        assert!(t.read(u(7, false)).is_err(), "a gap");
        let mut removed = u(8, false);
        removed.removed = true;
        assert!(matches!(
            t.read(removed).unwrap(),
            Some(ClientEvent::Removed(_))
        ));
    }
}
