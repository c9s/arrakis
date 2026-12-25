use std::future::Future;

use arrakis_types::{
    AccountEvent, BookUpdate, ConnectionState, Event, MarketEvent, SessionId, StreamKind,
    Subscription, Symbol,
};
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
pub async fn reconnect_loop<F, Fut>(name: &str, sink: &EventSink, connect: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), StreamError>>,
{
    reconnect_books(name, sink, &[], connect).await;
}

/// [`reconnect_loop`] for a connection that streams order books: each time
/// it ends, every one of `books` is reported [`BookUpdate::Stale`], after
/// `Disconnected` if it was up (the next connection starts them over from
/// a snapshot). Only the books of
/// this connection: a session may stream over several, and the others'
/// books are still in sync.
pub async fn reconnect_books<F, Fut>(name: &str, sink: &EventSink, books: &[Symbol], mut connect: F)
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
                // Right after `Disconnected`, so a reader can tell these
                // from books that fell out of sync on their own.
                for symbol in books {
                    let stale = BookUpdate::Stale {
                        symbol: symbol.clone(),
                    };
                    if sink.market(MarketEvent::Book(stale)).await.is_err() {
                        return;
                    }
                }
            }
        }
        tokio::time::sleep(backoff.next_delay()).await;
    }
}

/// The symbols of the order books (`Subscription::Depth`) among `subs`, for
/// [`reconnect_books`].
pub fn depth_symbols<'a>(subs: impl IntoIterator<Item = &'a Subscription>) -> Vec<Symbol> {
    let mut symbols: Vec<Symbol> = subs
        .into_iter()
        .filter_map(|s| match s {
            Subscription::Depth { symbol } => Some(symbol.clone()),
            _ => None,
        })
        .collect();
    symbols.sort();
    symbols.dedup();
    symbols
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

    #[tokio::test(start_paused = true)]
    async fn a_dropped_connection_reports_its_books_stale() {
        let (tx, mut rx) = mpsc::channel(16);
        let sink = EventSink::new(SessionId::new("s"), StreamKind::Market, tx);
        let subs = [
            Subscription::Trade {
                symbol: Symbol::new("ETHUSDT"),
            },
            Subscription::Depth {
                symbol: Symbol::new("BTCUSDT"),
            },
            Subscription::Depth {
                symbol: Symbol::new("BTCUSDT"),
            },
        ];
        let books = depth_symbols(&subs);
        assert_eq!(books, [Symbol::new("BTCUSDT")]);
        let mut attempts = 0;
        reconnect_books("test", &sink, &books, || {
            attempts += 1;
            let n = attempts;
            let sink = sink.clone();
            async move {
                match n {
                    1 => {
                        sink.connection(ConnectionState::Connected).await?;
                        Err(StreamError::Connection {
                            connected: true,
                            message: "reset".into(),
                        })
                    }
                    // Failed before it was up: no Disconnected, books still stale.
                    2 => Err(StreamError::Connection {
                        connected: false,
                        message: "refused".into(),
                    }),
                    _ => Err(StreamError::SinkClosed),
                }
            }
        })
        .await;
        let mut seen = Vec::new();
        while let Ok(event) = rx.try_recv() {
            seen.push(match event {
                Event::Connection { state, .. } => format!("{state:?}"),
                Event::Market {
                    event: MarketEvent::Book(BookUpdate::Stale { symbol }),
                    ..
                } => format!("stale {symbol}"),
                other => panic!("{other:?}"),
            });
        }
        assert_eq!(
            seen,
            [
                "Connected",
                "Disconnected",
                "stale BTCUSDT",
                "stale BTCUSDT"
            ]
        );
    }
}
