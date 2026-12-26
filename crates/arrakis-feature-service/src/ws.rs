//! `/ws`: the feature topics over a WebSocket, as JSON.
//!
//! Requests, each with an optional numeric `id` echoed in its reply:
//! `{"op": "subscribe", "topics": [...]}` (no `topics`, or none: every
//! topic, and topics added later), `{"op": "unsubscribe", "topics": [...]}`
//! (none: everything), `{"op": "topics"}` and `{"op": "ping"}`. Replies have
//! a `type` of `subscribed`, `unsubscribed`, `topics` (`topics`: `[{"topic",
//! "kind", "fields"}]`, `fields` empty for a scalar), `pong` or `error`
//! (with a `code`: `invalid_request`, `not_found`, `unavailable`, and a
//! `message`).
//!
//! Each subscribed topic gets `{"type": "snapshot", "seq", "topic", "at",
//! "status", "value"}` (its latest value; `at` and `value` `null` if never
//! computed), then `{"type": "update", ...}` with `seq` + 1 each. `status`
//! is `warming`, `ready` or `stale`; `value` a number, an object of the
//! record's fields, or `null` (NaN is `null`); `at` milliseconds. After a
//! reload, a rebuilt topic starts again with a snapshot, and a removed one
//! ends with `{"type": "removed", "seq", "topic"}`. A client that reads too
//! slowly gets new snapshots (its `seq` jumps); one that cannot take a frame
//! for the send timeout is disconnected.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::response::Response;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{broadcast, mpsc, watch};

use crate::hub::{HubError, HubHandle, Published};
use crate::subscriber::{Send, Subscriber};

#[derive(Clone)]
pub(crate) struct WsState {
    pub hub: HubHandle,
    pub send_timeout: Duration,
    pub shutdown: watch::Receiver<()>,
    /// Held by every connection, so the server can wait for them to close.
    pub alive: mpsc::Sender<()>,
}

pub(crate) async fn upgrade(State(state): State<WsState>, ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(move |socket| async move {
        let alive = state.alive.clone();
        if let Err(e) = Connection::new(socket, &state).run().await {
            tracing::debug!(error = %e, "websocket connection ended");
        }
        drop(alive);
    })
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Op {
    Subscribe {
        #[serde(default)]
        topics: Vec<String>,
    },
    Unsubscribe {
        #[serde(default)]
        topics: Vec<String>,
    },
    Topics,
    Ping,
}

#[derive(Debug, Deserialize)]
struct RequestJson {
    #[serde(default)]
    id: Option<u64>,
    #[serde(flatten)]
    op: Op,
}

/// A frame: `type` and `seq` put in front of the hub's JSON, as encoded once.
fn frame(p: &Published, send: Send) -> Option<String> {
    let kind = match send {
        Send::Skip => return None,
        Send::Update => "update",
        Send::Snapshot => "snapshot",
        Send::Removed => "removed",
    };
    let body = p.json.strip_prefix('{').unwrap_or("}");
    Some(format!(r#"{{"type":"{kind}","seq":{},{body}"#, p.seq))
}

#[derive(Debug, thiserror::Error)]
enum WsError {
    #[error("socket: {0}")]
    Socket(#[from] axum::Error),
    #[error("client too slow to take a frame")]
    Slow,
    #[error("the feature service stopped")]
    Stopped,
}

struct Connection<'a> {
    socket: WebSocket,
    state: &'a WsState,
    sub: Subscriber,
}

impl<'a> Connection<'a> {
    fn new(socket: WebSocket, state: &'a WsState) -> Self {
        Self {
            socket,
            state,
            sub: Subscriber::default(),
        }
    }

    async fn send(&mut self, text: String) -> Result<(), WsError> {
        match tokio::time::timeout(
            self.state.send_timeout,
            self.socket.send(Message::Text(Utf8Bytes::from(text))),
        )
        .await
        {
            Ok(sent) => Ok(sent?),
            Err(_) => Err(WsError::Slow),
        }
    }

    async fn send_snapshots(&mut self, snapshots: &[Arc<Published>]) -> Result<(), WsError> {
        for p in snapshots {
            let send = self.sub.snapshot(p);
            if let Some(f) = frame(p, send) {
                self.send(f).await?;
            }
        }
        Ok(())
    }

    async fn run(mut self) -> Result<(), WsError> {
        let mut rx = self
            .state
            .hub
            .receiver()
            .await
            .map_err(|_| WsError::Stopped)?;
        let mut shutdown = self.state.shutdown.clone();
        loop {
            tokio::select! {
                message = self.socket.recv() => match message {
                    Some(Ok(Message::Text(text))) => self.request(text.as_str()).await?,
                    Some(Ok(Message::Close(_))) | None => return Ok(()),
                    Some(Ok(_)) => {}
                    Some(Err(e)) => return Err(e.into()),
                },
                published = rx.recv() => match published {
                    Ok(p) => {
                        let send = self.sub.wants(&p);
                        if let Some(f) = frame(&p, send) {
                            self.send(f).await?;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let again = self.state.hub.resync(self.sub.topics(), self.sub.all()).await.map_err(|_| WsError::Stopped)?;
                        self.send_snapshots(&again).await?;
                    }
                    Err(broadcast::error::RecvError::Closed) => return Err(WsError::Stopped),
                },
                _ = shutdown.changed() => {
                    let _ = self.socket.send(Message::Close(None)).await;
                    return Ok(());
                }
            }
        }
    }

    async fn request(&mut self, text: &str) -> Result<(), WsError> {
        let request: RequestJson = match serde_json::from_str(text) {
            Ok(r) => r,
            Err(e) => {
                let reply =
                    json!({"type": "error", "code": "invalid_request", "message": e.to_string()});
                return self.send(reply.to_string()).await;
            }
        };
        let id = request.id;
        let with_id = |mut reply: serde_json::Value| {
            if let Some(id) = id {
                reply["id"] = json!(id);
            }
            reply.to_string()
        };
        match request.op {
            Op::Ping => self.send(with_id(json!({"type": "pong"}))).await,
            Op::Topics => match self.state.hub.topics().await {
                Ok(topics) => {
                    self.send(with_id(json!({"type": "topics", "topics": topics})))
                        .await
                }
                Err(_) => Err(WsError::Stopped),
            },
            Op::Unsubscribe { topics } => {
                if topics.is_empty() {
                    self.sub.clear();
                }
                for t in &topics {
                    self.sub.remove(t);
                }
                self.send(with_id(json!({"type": "unsubscribed", "topics": topics})))
                    .await
            }
            Op::Subscribe { topics } if topics.is_empty() => {
                self.sub.hold_all();
                let all = self
                    .state
                    .hub
                    .resync(Vec::new(), true)
                    .await
                    .map_err(|_| WsError::Stopped)?;
                self.send(with_id(json!({"type": "subscribed", "topics": []})))
                    .await?;
                self.send_snapshots(&all).await
            }
            Op::Subscribe { topics } => match self.state.hub.snapshots(topics.clone()).await {
                Ok(snapshots) => {
                    self.send(with_id(json!({"type": "subscribed", "topics": topics})))
                        .await?;
                    self.send_snapshots(&snapshots).await
                }
                Err(HubError::UnknownTopic(t)) => {
                    let reply = json!({"type": "error", "code": "not_found", "message": format!("unknown topic {t:?}")});
                    self.send(with_id(reply)).await
                }
                Err(HubError::Stopped) => Err(WsError::Stopped),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use arrakis_feature::{Schema, Status};

    use super::*;
    use crate::hub::Event;

    #[test]
    fn frames_put_type_and_seq_in_front() {
        let p = Published {
            topic: "feature:x:BTCUSDT".into(),
            seq: 3,
            event: Event::Value,
            at: 5,
            status: Status::Ready,
            value: None,
            schema: Schema::Scalar,
            json: r#"{"topic":"feature:x:BTCUSDT","at":5,"status":"ready","value":1.5}"#.into(),
        };
        assert_eq!(
            frame(&p, Send::Update).unwrap(),
            r#"{"type":"update","seq":3,"topic":"feature:x:BTCUSDT","at":5,"status":"ready","value":1.5}"#
        );
        assert!(frame(&p, Send::Skip).is_none());
        let v: serde_json::Value =
            serde_json::from_str(&frame(&p, Send::Snapshot).unwrap()).unwrap();
        assert_eq!(v["type"], "snapshot");
    }
}
