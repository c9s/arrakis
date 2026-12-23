//! `/ws`: the pricing topics over a WebSocket, as JSON.
//!
//! Requests, each with an optional numeric `id` echoed in its reply:
//! `{"op": "subscribe", "topics": [...]}`, `{"op": "unsubscribe", "topics":
//! [...]}`, `{"op": "topics"}` and `{"op": "ping"}`. Replies have a `type` of
//! `subscribed`, `unsubscribed`, `topics`, `pong` or `error` (with a `code`:
//! `invalid_request`, `not_found`, `unavailable`, and a `message`).
//!
//! Each subscribed topic gets `{"type": "snapshot", "topic", "seq", "value"}`
//! (its latest value, `null` if never computed), then `{"type": "update",
//! ...}` with `seq` + 1 each. `value` is the price as JSON, tagged by its own
//! `type`: `book` (one venue's book: bid, ask, depth quotes, liquidity, after
//! fees), `index` or `mark`; decimals are strings, times milliseconds. A
//! client that reads too slowly gets new snapshots (its `seq` jumps); one
//! that cannot take a frame for the send timeout is disconnected.

use std::time::Duration;

use axum::extract::State;
use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::response::Response;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{broadcast, mpsc, watch};

use crate::hub::{HubError, HubHandle, Published};
use crate::subscriber::Subscriber;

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
    Subscribe { topics: Vec<String> },
    Unsubscribe { topics: Vec<String> },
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

/// An update frame: the value JSON is spliced in as encoded by the hub.
fn frame(p: &Published, snapshot: bool) -> String {
    format!(
        r#"{{"type":"{}","topic":{},"seq":{},"value":{}}}"#,
        if snapshot { "snapshot" } else { "update" },
        serde_json::Value::String(p.topic.clone()),
        p.seq,
        p.json
    )
}

struct Connection<'a> {
    socket: WebSocket,
    state: &'a WsState,
    sub: Subscriber,
}

#[derive(Debug, thiserror::Error)]
enum WsError {
    #[error("socket: {0}")]
    Socket(#[from] axum::Error),
    #[error("client too slow to take a frame")]
    Slow,
    #[error("the pricing service stopped")]
    Stopped,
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

    async fn send_snapshots(
        &mut self,
        snapshots: &[std::sync::Arc<Published>],
    ) -> Result<(), WsError> {
        for p in snapshots {
            self.sub.snapshot(p);
            self.send(frame(p, true)).await?;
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
                        if self.sub.wants(&p) {
                            self.send(frame(&p, false)).await?;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let snapshots = self.state.hub.snapshots(self.sub.topics()).await.map_err(|_| WsError::Stopped)?;
                        self.send_snapshots(&snapshots).await?;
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
                for t in &topics {
                    self.sub.remove(t);
                }
                self.send(with_id(json!({"type": "unsubscribed", "topics": topics})))
                    .await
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
