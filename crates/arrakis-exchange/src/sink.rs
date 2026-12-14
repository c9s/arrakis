use std::future::Future;

use arrakis_types::{AccountEvent, ConnectionState, Event, MarketEvent, SessionId, StreamKind};
use tokio::sync::mpsc;

use crate::Backoff;

/// The receiving side (the engine) is gone; stream tasks should stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkClosed;

/// Where one of a session's stream tasks sends its events. Cheap to clone;
/// every clone tags events with the same session and stream kind.
#[derive(Debug, Clone)]
pub struct EventSink {
    session: SessionId,
    stream: StreamKind,
    tx: mpsc::Sender<Event>,
}

impl EventSink {
    pub fn new(session: SessionId, stream: StreamKind, tx: mpsc::Sender<Event>) -> Self {
        Self {
            session,
            stream,
            tx,
        }
    }

    pub fn session(&self) -> &SessionId {
        &self.session
    }

    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    /// Completes once the receiving side is gone. Stream tasks should
    /// `select!` on this while waiting for data, since a quiet stream may
    /// never try to send and so never notice the engine left.
    pub async fn closed(&self) {
        self.tx.closed().await;
    }

    pub async fn send(&self, event: Event) -> Result<(), SinkClosed> {
        self.tx.send(event).await.map_err(|_| SinkClosed)
    }

    pub async fn market(&self, event: MarketEvent) -> Result<(), SinkClosed> {
        self.send(Event::Market {
            session: self.session.clone(),
            event,
        })
        .await
    }

    pub async fn account(&self, event: AccountEvent) -> Result<(), SinkClosed> {
        self.send(Event::Account {
            session: self.session.clone(),
            event,
        })
        .await
    }

    pub async fn connection(&self, state: ConnectionState) -> Result<(), SinkClosed> {
        self.send(Event::Connection {
            session: self.session.clone(),
            stream: self.stream,
            state,
        })
        .await
    }
}

/// Why one connection attempt of a stream ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamError {
    /// The engine is gone: stop for good.
    SinkClosed,
    /// The connection failed or dropped. `connected` tells whether it got as
    /// far as sending [`ConnectionState::Connected`].
    Connection { connected: bool, message: String },
}

impl From<SinkClosed> for StreamError {
    fn from(_: SinkClosed) -> Self {
        Self::SinkClosed
    }
}

/// Runs `connect` over and over until the sink closes.
///
/// `connect` should open the connection, send `Connected` through the sink
/// once subscribed, then forward messages until something fails. This loop
/// reports `Disconnected` after a connection that had been up, and waits
/// with exponential backoff between attempts.
pub async fn reconnect_loop<F, Fut>(name: &str, sink: &EventSink, mut connect: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), StreamError>>,
{
    let mut backoff = Backoff::default();
    loop {
        if sink.is_closed() {
            return;
        }
        match connect().await {
            Ok(()) | Err(StreamError::SinkClosed) => return,
            Err(StreamError::Connection { connected, message }) => {
                tracing::warn!(stream = name, session = %sink.session(), %message, "stream disconnected");
                if connected {
                    backoff.reset();
                    if sink
                        .connection(ConnectionState::Disconnected)
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        }
        tokio::time::sleep(backoff.next_delay()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn reconnects_until_sink_closes() {
        let (tx, mut rx) = mpsc::channel(8);
        let sink = EventSink::new(SessionId::new("s"), StreamKind::Market, tx);
        let mut attempts = 0;
        reconnect_loop("test", &sink, || {
            attempts += 1;
            let n = attempts;
            let sink = sink.clone();
            async move {
                if n < 3 {
                    sink.connection(ConnectionState::Connected).await?;
                    Err(StreamError::Connection {
                        connected: true,
                        message: "boom".into(),
                    })
                } else {
                    Err(StreamError::SinkClosed)
                }
            }
        })
        .await;
        assert_eq!(attempts, 3);
        let mut states = Vec::new();
        while let Ok(Event::Connection { state, .. }) = rx.try_recv() {
            states.push(state);
        }
        use ConnectionState::*;
        assert_eq!(states, [Connected, Disconnected, Connected, Disconnected]);
    }
}
