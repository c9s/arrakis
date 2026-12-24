//! One WebSocket connection with the bookkeeping every exchange stream
//! needs: stop when the engine goes away, detect a dead connection, keep it
//! alive, and tag errors with whether the stream had reported `Connected`.
//!
//! An adapter's stream reduces to: connect, subscribe, [`mark_connected`],
//! then `loop { parse(ws.recv(&sink).await?) }`, all inside
//! [`reconnect_loop`](crate::reconnect_loop).
//!
//! [`mark_connected`]: WsConnection::mark_connected

use std::fmt::Display;
use std::time::Duration;

use arrakis_types::ConnectionState;
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use tokio::net::TcpStream;
use tokio::time::{Instant, Interval, MissedTickBehavior};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::{EventSink, StreamError};

/// How a connection is kept alive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Heartbeat {
    /// The server pings; tungstenite answers on its own (Binance).
    Passive,
    /// Send a WebSocket ping frame this often.
    PingFrame(Duration),
    /// Send this text message this often, for exchanges with an
    /// application-level ping such as `"ping"` or `{"op":"ping"}`.
    Text { every: Duration, message: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WsOptions {
    /// Drop the connection after this long without receiving anything,
    /// pings and pongs included.
    pub idle_timeout: Duration,
    pub heartbeat: Heartbeat,
}

impl WsOptions {
    pub fn new(idle_timeout: Duration, heartbeat: Heartbeat) -> Self {
        Self {
            idle_timeout,
            heartbeat,
        }
    }
}

pub struct WsConnection {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    idle_timeout: Duration,
    heartbeat: Option<(Interval, Option<String>)>,
    last_received: Instant,
    connected: bool,
}

impl WsConnection {
    pub async fn connect(url: &str, options: WsOptions) -> Result<Self, StreamError> {
        let (ws, _) = connect_async(url)
            .await
            .map_err(|e| connection_error(false, e))?;
        let heartbeat = match options.heartbeat {
            Heartbeat::Passive => None,
            Heartbeat::PingFrame(every) => Some((interval(every), None)),
            Heartbeat::Text { every, message } => Some((interval(every), Some(message))),
        };
        Ok(Self {
            ws,
            idle_timeout: options.idle_timeout,
            heartbeat,
            last_received: Instant::now(),
            connected: false,
        })
    }

    /// Reports [`ConnectionState::Connected`] once the stream is subscribed.
    /// Errors after this are reported as disconnects.
    pub async fn mark_connected(&mut self, sink: &EventSink) -> Result<(), StreamError> {
        if !self.connected {
            self.connected = true;
            sink.connection(ConnectionState::Connected).await?;
        }
        Ok(())
    }

    /// Takes over from a connection to the same stream that already
    /// reported [`ConnectionState::Connected`] (a planned handover): errors
    /// after this are reported as disconnects, without a second `Connected`.
    pub fn assume_connected(&mut self) {
        self.connected = true;
    }

    pub fn is_connected(&self) -> bool {
        self.connected
    }

    /// A connection error carrying the current connected state.
    pub fn error(&self, message: impl Display) -> StreamError {
        connection_error(self.connected, message)
    }

    pub async fn send_text(&mut self, text: impl Into<String>) -> Result<(), StreamError> {
        let text: String = text.into();
        self.ws
            .send(Message::Text(text.into()))
            .await
            .map_err(|e| self.error(e))
    }

    pub async fn send_json<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), StreamError> {
        let text = serde_json::to_string(value).map_err(|e| self.error(e))?;
        self.send_text(text).await
    }

    /// The next text message. Binary frames are returned as text if they
    /// are UTF-8. Keeps the connection alive meanwhile, and fails on idle
    /// timeout, close, or when the sink closes (`StreamError::SinkClosed`).
    ///
    /// Cancel-safe: it can sit in a `select!` beside other timers, such as
    /// a listen key keepalive.
    pub async fn recv(&mut self, sink: &EventSink) -> Result<String, StreamError> {
        loop {
            match self.recv_frame(sink).await? {
                WsFrame::Text(text) => return Ok(text),
                WsFrame::Binary(bytes) => match String::from_utf8(bytes) {
                    Ok(text) => return Ok(text),
                    Err(e) => {
                        let len = e.as_bytes().len();
                        tracing::debug!(len, "ignored non-UTF-8 binary frame");
                    }
                },
            }
        }
    }

    /// The next text or binary frame, as received: for exchanges that send
    /// compressed binary frames (HTX's GZIP). Otherwise like [`recv`].
    ///
    /// [`recv`]: WsConnection::recv
    pub async fn recv_frame(&mut self, sink: &EventSink) -> Result<WsFrame, StreamError> {
        loop {
            let deadline = self.last_received + self.idle_timeout;
            let message = tokio::select! {
                () = sink.closed() => return Err(StreamError::SinkClosed),
                () = tokio::time::sleep_until(deadline) => return Err(self.error("idle timeout")),
                payload = next_heartbeat(&mut self.heartbeat) => {
                    let message = match payload {
                        Some(text) => Message::Text(text.into()),
                        None => Message::Ping(Vec::new().into()),
                    };
                    self.ws.send(message).await.map_err(|e| self.error(e))?;
                    continue;
                }
                next = self.ws.next() => next,
            };
            self.last_received = Instant::now();
            match message {
                None => return Err(self.error("stream ended")),
                Some(Err(e)) => return Err(self.error(e)),
                Some(Ok(Message::Text(text))) => {
                    return Ok(WsFrame::Text(text.as_str().to_owned()));
                }
                Some(Ok(Message::Binary(bytes))) => return Ok(WsFrame::Binary(bytes.to_vec())),
                Some(Ok(Message::Close(frame))) => {
                    return Err(self.error(format!("closed by server: {frame:?}")));
                }
                // Pings are answered by tungstenite; pongs only prove life.
                Some(Ok(_)) => {}
            }
        }
    }
}

/// A data frame from [`WsConnection::recv_frame`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsFrame {
    Text(String),
    Binary(Vec<u8>),
}

fn interval(every: Duration) -> Interval {
    let mut interval = tokio::time::interval_at(Instant::now() + every, every);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    interval
}

/// Waits for the next heartbeat; never completes without one. Returns the
/// text to send, or `None` for a ping frame.
async fn next_heartbeat(heartbeat: &mut Option<(Interval, Option<String>)>) -> Option<String> {
    match heartbeat {
        Some((interval, text)) => {
            interval.tick().await;
            text.clone()
        }
        None => std::future::pending().await,
    }
}

pub fn connection_error(connected: bool, message: impl Display) -> StreamError {
    StreamError::Connection {
        connected,
        message: message.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{Event, SessionId, StreamKind};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    /// A local server that sends `hello`, echoes text, then goes quiet.
    async fn server() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            ws.send(Message::Text("hello".into())).await.unwrap();
            while let Some(Ok(msg)) = ws.next().await {
                if let Message::Text(t) = msg {
                    ws.send(Message::Text(format!("echo {}", t.as_str()).into()))
                        .await
                        .unwrap();
                }
            }
        });
        format!("ws://{addr}")
    }

    fn sink() -> (EventSink, mpsc::Receiver<Event>) {
        let (tx, rx) = mpsc::channel(8);
        (
            EventSink::new(SessionId::new("s"), StreamKind::Market, tx),
            rx,
        )
    }

    #[tokio::test]
    async fn receives_sends_and_reports_connected_once() {
        let url = server().await;
        let (sink, mut rx) = sink();
        let options = WsOptions::new(Duration::from_secs(5), Heartbeat::Passive);
        let mut ws = WsConnection::connect(&url, options).await.unwrap();
        assert_eq!(ws.recv(&sink).await.unwrap(), "hello");
        ws.mark_connected(&sink).await.unwrap();
        ws.mark_connected(&sink).await.unwrap();
        ws.send_json(&serde_json::json!({"op": "sub"}))
            .await
            .unwrap();
        assert_eq!(ws.recv(&sink).await.unwrap(), r#"echo {"op":"sub"}"#);
        assert!(matches!(
            rx.try_recv(),
            Ok(Event::Connection {
                state: ConnectionState::Connected,
                ..
            })
        ));
        assert!(rx.try_recv().is_err(), "Connected is reported once");
    }

    #[tokio::test]
    async fn text_heartbeat_keeps_a_quiet_connection_alive_and_idle_timeout_fires() {
        let url = server().await;
        let (sink, _rx) = sink();
        let heartbeat = Heartbeat::Text {
            every: Duration::from_millis(50),
            message: "ping".into(),
        };
        let mut ws = WsConnection::connect(&url, WsOptions::new(Duration::from_secs(2), heartbeat))
            .await
            .unwrap();
        assert_eq!(ws.recv(&sink).await.unwrap(), "hello");
        // The server echoes our heartbeat, which proves it was sent.
        assert_eq!(ws.recv(&sink).await.unwrap(), "echo ping");

        let url = server().await;
        let options = WsOptions::new(Duration::from_millis(100), Heartbeat::Passive);
        let mut ws = WsConnection::connect(&url, options).await.unwrap();
        ws.recv(&sink).await.unwrap();
        match ws.recv(&sink).await {
            Err(StreamError::Connection {
                connected: false,
                message,
            }) => {
                assert_eq!(message, "idle timeout")
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn binary_frames_come_as_received() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            for frame in [vec![0x1f, 0x8b, 0xff], b"text".to_vec()] {
                ws.send(Message::Binary(frame.into())).await.unwrap();
            }
            ws.send(Message::Binary(vec![0xff].into())).await.unwrap();
            ws.send(Message::Text("after".into())).await.unwrap();
            while ws.next().await.is_some() {}
        });
        let (sink, _rx) = sink();
        let options = WsOptions::new(Duration::from_secs(5), Heartbeat::Passive);
        let mut ws = WsConnection::connect(&format!("ws://{addr}"), options)
            .await
            .unwrap();
        assert_eq!(
            ws.recv_frame(&sink).await.unwrap(),
            WsFrame::Binary(vec![0x1f, 0x8b, 0xff])
        );
        assert_eq!(
            ws.recv_frame(&sink).await.unwrap(),
            WsFrame::Binary(b"text".to_vec())
        );
        // `recv` skips binary frames that are not UTF-8.
        assert_eq!(ws.recv(&sink).await.unwrap(), "after");
    }

    #[tokio::test]
    async fn stops_when_the_sink_closes() {
        let url = server().await;
        let (sink, rx) = sink();
        let options = WsOptions::new(Duration::from_secs(60), Heartbeat::Passive);
        let mut ws = WsConnection::connect(&url, options).await.unwrap();
        ws.recv(&sink).await.unwrap();
        drop(rx);
        assert_eq!(ws.recv(&sink).await, Err(StreamError::SinkClosed));
    }
}
