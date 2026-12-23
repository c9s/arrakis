//! arrakis market data as a service.
//!
//! Exchange adapters stream into one hub task that keeps the market data
//! core ([`arrakis_marketdata`]) up to date; subscribers get it over gRPC
//! (schema: `arrakis-marketdata-proto`) or WebSocket (JSON at `/ws`, same
//! port; see the `ws` module docs for the protocol). `/healthz` answers
//! `ok`; `/stats` answers health counters as JSON ([`stats::Stats`]). One process can serve one exchange or several: every topic
//! carries its venue.
//!
//! ```ignore
//! let mut service = MarketDataService::new();
//! service.add_source(SessionId::new("binance"), Binance::new(config)?);
//! service.publish(SessionId::new("binance"), Subscription::Depth { symbol: "BTCUSDT".into() });
//! service.serve("0.0.0.0:50051".parse()?, shutdown).await?;
//! ```
//!
//! What subscribers can rely on, per topic: a snapshot first, then updates
//! with consecutive `seq`s. A subscriber that falls behind gets a new
//! snapshot (its `seq` jumps) instead of slowing the hub or other
//! subscribers.

pub mod client;
mod grpc;
mod hub;
mod source;
pub mod stats;
mod subscriptions;
mod ws;

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use arrakis_exchange::{ExchangeApi, KLineQuery};
use arrakis_marketdata::{MarketData, Topic};
use arrakis_marketdata_proto::v1 as pb;
use arrakis_types::{ExchangeError, SessionId, Subscription};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};

use crate::grpc::Grpc;
use crate::hub::{Hub, HubHandle};
use crate::source::{ExchangeSource, Source};
use crate::ws::WsState;

async fn stats(
    axum::extract::State(state): axum::extract::State<WsState>,
) -> axum::response::Response {
    use axum::http::{StatusCode, header};
    use axum::response::IntoResponse;
    match state.hub.stats().await {
        Ok(stats) => (
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::to_string(&stats).expect("stats serialize"),
        )
            .into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

/// Most klines one REST request returns on most exchanges.
const MAX_KLINE_PAGE: usize = 1000;

#[derive(Debug, Clone)]
pub struct ServiceOptions {
    /// Closed klines kept per kline topic (warmed up from REST at start,
    /// up to one page).
    pub kline_capacity: usize,
    /// Trades kept per trade topic, for the snapshot a subscriber starts
    /// with.
    pub trade_history: usize,
    /// Updates buffered per topic for subscribers. One that falls further
    /// behind is resynced with a snapshot.
    pub broadcast_capacity: usize,
    /// Updates queued per gRPC subscription.
    pub subscriber_buffer: usize,
    /// Most topics one WebSocket connection may subscribe to.
    pub ws_max_topics: usize,
    /// Longest wait for a WebSocket client to take one frame before it is
    /// disconnected.
    pub ws_send_timeout: std::time::Duration,
    /// Exchange events queued for the hub.
    pub event_buffer: usize,
}

impl Default for ServiceOptions {
    fn default() -> Self {
        Self {
            kline_capacity: 1000,
            trade_history: 200,
            broadcast_capacity: 1024,
            subscriber_buffer: 256,
            ws_max_topics: 256,
            ws_send_timeout: std::time::Duration::from_secs(10),
            event_buffer: 4096,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ServiceError {
    #[error("session {0} has no source; add_source it first")]
    UnknownSession(SessionId),
    #[error("{topic} is published by both {first} and {second}")]
    DuplicateTopic {
        topic: Topic,
        first: SessionId,
        second: SessionId,
    },
    #[error("{0}: book ticker topics cannot be published")]
    UnsupportedChannel(Topic),
    #[error("nothing to publish")]
    NoTopics,
    #[error("session {session}: {error}")]
    Exchange {
        session: SessionId,
        error: ExchangeError,
    },
    #[error("cannot listen: {0}")]
    Bind(#[from] std::io::Error),
    #[error("server: {0}")]
    Serve(std::io::Error),
    #[error("gRPC reflection: {0}")]
    Reflection(String),
}

/// Publishes market data from exchanges over gRPC and WebSocket.
pub struct MarketDataService {
    sources: Vec<Arc<dyn Source>>,
    topics: Vec<(SessionId, Subscription)>,
    options: ServiceOptions,
}

impl Default for MarketDataService {
    fn default() -> Self {
        Self::new()
    }
}

impl MarketDataService {
    pub fn new() -> Self {
        Self::with_options(ServiceOptions::default())
    }

    pub fn with_options(options: ServiceOptions) -> Self {
        Self {
            sources: Vec::new(),
            topics: Vec::new(),
            options,
        }
    }

    /// Adds an exchange to stream from. Public data needs no credentials.
    pub fn add_source<E: ExchangeApi>(&mut self, id: SessionId, exchange: E) {
        self.sources
            .push(Arc::new(ExchangeSource::new(id, exchange)));
    }

    /// Publishes `channel` from the source `session`, on that source's venue.
    pub fn publish(&mut self, session: SessionId, channel: Subscription) {
        self.topics.push((session, channel));
    }

    pub async fn serve(
        self,
        addr: SocketAddr,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServiceError> {
        let listener = TcpListener::bind(addr).await?;
        self.serve_with_listener(listener, shutdown).await
    }

    /// Like [`Self::serve`] on a listener the caller bound, e.g. to port 0.
    ///
    /// Checks every topic with its exchange and warms kline history up
    /// before accepting connections; fails without serving if either step
    /// fails. Runs until `shutdown` completes, then ends every subscription
    /// and stops the exchange streams.
    pub async fn serve_with_listener(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServiceError> {
        let options = self.options.clone();
        let plan = self.plan()?;
        let md = warm_up(&plan, &options).await?;

        let (event_tx, event_rx) = mpsc::channel(options.event_buffer.max(1));
        let mut streams = Vec::new();
        for source in &plan.sources {
            let subscriptions: Vec<Subscription> = plan
                .topics
                .iter()
                .filter(|(_, owner)| owner == source.id())
                .map(|(t, _)| t.channel.clone())
                .collect();
            if !subscriptions.is_empty() {
                streams.push(source.spawn_stream(subscriptions, event_tx.clone()));
            }
        }
        drop(event_tx);

        let sources = plan
            .sources
            .iter()
            .map(|s| (s.id().clone(), Arc::clone(s)))
            .collect::<HashMap<_, _>>();
        let topic_count = plan.topics.len();
        let hub = Hub::new(
            md,
            plan.topics,
            sources,
            options.broadcast_capacity,
            options.trade_history,
        );
        let (request_tx, request_rx) = mpsc::channel(256);
        let (stop_tx, stop_rx) = oneshot::channel();
        let hub_task = tokio::spawn(hub.run(event_rx, request_rx, stop_rx));

        let hub_handle = HubHandle::new(request_tx);
        let grpc = Grpc {
            hub: hub_handle.clone(),
            subscriber_buffer: options.subscriber_buffer,
        };
        let reflection = tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(pb::FILE_DESCRIPTOR_SET)
            .build_v1()
            .map_err(|e| ServiceError::Reflection(e.to_string()))?;
        let (ws_shutdown, ws_shutdown_rx) = watch::channel(());
        let (alive, mut alive_rx) = mpsc::channel::<()>(1);
        let web = axum::Router::new()
            .route("/ws", axum::routing::get(ws::upgrade))
            .route("/healthz", axum::routing::get(|| async { "ok" }))
            .route("/stats", axum::routing::get(stats))
            .with_state(WsState {
                hub: hub_handle,
                max_topics: options.ws_max_topics.max(1),
                send_timeout: options.ws_send_timeout,
                shutdown: ws_shutdown_rx,
                alive,
            });
        let app = tonic::service::Routes::new(pb::market_data_server::MarketDataServer::new(grpc))
            .add_service(reflection)
            .into_axum_router()
            .merge(web);

        tracing::info!(
            addr = %listener.local_addr()?,
            topics = topic_count,
            "market data service listening (gRPC, WebSocket at /ws)"
        );
        // Stopping the hub first ends the gRPC subscription streams, which
        // graceful shutdown would otherwise wait on forever. WebSocket
        // connections are told to close.
        let shutdown = async move {
            shutdown.await;
            let _ = stop_tx.send(());
            drop(ws_shutdown);
        };
        let served = axum::serve(listener, app)
            .with_graceful_shutdown(shutdown)
            .await;

        let _ = hub_task.await;
        // Every connection holds an `alive` sender; all dropped: all closed.
        if tokio::time::timeout(std::time::Duration::from_secs(5), alive_rx.recv())
            .await
            .is_err()
        {
            tracing::warn!("websocket connections did not close in time");
        }
        for stream in streams {
            if tokio::time::timeout(std::time::Duration::from_secs(5), stream)
                .await
                .is_err()
            {
                tracing::warn!("an exchange stream did not stop in time");
            }
        }
        served.map_err(ServiceError::Serve)
    }

    /// Resolves each topic to its venue and owner, and checks it.
    fn plan(self) -> Result<Plan, ServiceError> {
        if self.topics.is_empty() {
            return Err(ServiceError::NoTopics);
        }
        let mut topics: Vec<(Topic, SessionId)> = Vec::new();
        for (session, channel) in self.topics {
            let source = self
                .sources
                .iter()
                .find(|s| s.id() == &session)
                .ok_or_else(|| ServiceError::UnknownSession(session.clone()))?;
            let topic = Topic::new(source.venue(), channel);
            if matches!(topic.channel, Subscription::BookTicker { .. }) {
                return Err(ServiceError::UnsupportedChannel(topic));
            }
            source
                .check_subscription(&topic.channel)
                .map_err(|error| ServiceError::Exchange {
                    session: session.clone(),
                    error,
                })?;
            match topics.iter().find(|(t, _)| t == &topic) {
                // The same topic twice from one session is harmless.
                Some((_, owner)) if owner == &session => {}
                Some((_, owner)) => {
                    return Err(ServiceError::DuplicateTopic {
                        topic,
                        first: owner.clone(),
                        second: session,
                    });
                }
                None => topics.push((topic, session)),
            }
        }
        Ok(Plan {
            sources: self.sources,
            topics,
        })
    }
}

struct Plan {
    sources: Vec<Arc<dyn Source>>,
    topics: Vec<(Topic, SessionId)>,
}

/// Tracks every kline and depth topic and fills kline history from REST.
async fn warm_up(plan: &Plan, options: &ServiceOptions) -> Result<MarketData, ServiceError> {
    let mut md = MarketData::new();
    for (topic, owner) in &plan.topics {
        match &topic.channel {
            Subscription::KLine { symbol, interval } => {
                md.track_klines(
                    topic.venue,
                    symbol.clone(),
                    *interval,
                    options.kline_capacity,
                );
                let source = plan
                    .sources
                    .iter()
                    .find(|s| s.id() == owner)
                    .expect("planned topics have sources");
                // One extra: the newest kline is usually still forming.
                let limit = (options.kline_capacity + 1).min(MAX_KLINE_PAGE);
                let query = KLineQuery {
                    limit: Some(u16::try_from(limit).unwrap_or(u16::MAX)),
                    ..KLineQuery::default()
                };
                let klines = source
                    .query_klines(symbol.clone(), *interval, query)
                    .await
                    .map_err(|error| ServiceError::Exchange {
                        session: owner.clone(),
                        error,
                    })?;
                let series = md.klines_mut(topic).expect("just tracked");
                let kept = klines
                    .into_iter()
                    .filter(|k| series.seed(k.clone()))
                    .count();
                tracing::info!(%topic, klines = kept, "kline history loaded");
            }
            Subscription::Depth { symbol } => {
                md.track_book(topic.venue, symbol.clone());
            }
            // Kept by the hub, from the stream alone.
            Subscription::Trade { .. } | Subscription::Ticker { .. } => {}
            Subscription::BookTicker { .. } => unreachable!("refused by plan"),
        }
    }
    Ok(md)
}
