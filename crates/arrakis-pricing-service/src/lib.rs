//! The pricing service: subscribes to a market data service, prices its
//! order books with [`arrakis_pricing::PricingEngine`], and publishes the
//! prices per topic over gRPC (`arrakis.pricing.v1`, schema in `proto/`) and
//! a WebSocket (`/ws`, protocol in the [`ws`] module docs), on one port with
//! `/healthz` and `/stats`.
//!
//! Its own process by default, so pricing changes and restarts never touch
//! the exchange connections; one hub task owns the engine and every topic's
//! latest value, as in the market data service.

mod grpc;
pub mod hub;
pub mod proto;
mod subscriber;
pub mod ws;

use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;

use arrakis_marketdata_service::client::run_feed;
use arrakis_pricing::{Plan, PricingEngine};
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};

use crate::hub::{Hub, HubHandle};
use crate::proto::v1 as pb;

#[derive(Debug, Clone)]
pub struct ServiceOptions {
    /// Values queued for subscribers before a slow one is resynced.
    pub broadcast_capacity: usize,
    /// Updates queued per gRPC subscriber.
    pub subscriber_buffer: usize,
    /// How long a WebSocket client may take to accept a frame.
    pub ws_send_timeout: Duration,
}

impl Default for ServiceOptions {
    fn default() -> Self {
        Self {
            broadcast_capacity: 4096,
            subscriber_buffer: 1024,
            ws_send_timeout: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ServiceError {
    #[error("binding: {0}")]
    Bind(#[from] std::io::Error),
    #[error("gRPC reflection: {0}")]
    Reflection(String),
    #[error("serving: {0}")]
    Serve(std::io::Error),
}

pub struct PricingService {
    plan: Plan,
    /// The market data service, e.g. `http://127.0.0.1:50051`.
    source: String,
    options: ServiceOptions,
}

impl PricingService {
    pub fn new(plan: Plan, source: impl Into<String>, options: ServiceOptions) -> Self {
        Self {
            plan,
            source: source.into(),
            options,
        }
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
    /// Serves at once: topics have no value until their inputs arrive.
    pub async fn serve_with_listener(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServiceError> {
        let engine = PricingEngine::new(self.plan);
        let inputs = engine.inputs();
        let topic_count = engine.topics().len();
        let (feed_tx, feed_rx) = mpsc::channel(4096);
        let feed = tokio::spawn(run_feed(self.source.clone(), inputs, 0, feed_tx));

        let (hub, handle, requests) = Hub::new(engine, self.options.broadcast_capacity);
        let (stop_tx, stop_rx) = oneshot::channel();
        let hub_task = tokio::spawn(hub.run(feed_rx, requests, stop_rx));

        let grpc = grpc::Grpc {
            hub: handle.clone(),
            subscriber_buffer: self.options.subscriber_buffer,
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
            .with_state(ws::WsState {
                hub: handle,
                send_timeout: self.options.ws_send_timeout,
                shutdown: ws_shutdown_rx,
                alive,
            });
        let app = tonic::service::Routes::new(pb::pricing_server::PricingServer::new(grpc))
            .add_service(reflection)
            .into_axum_router()
            .merge(web);

        tracing::info!(
            addr = %listener.local_addr()?,
            source = %self.source,
            topics = topic_count,
            "pricing service listening (gRPC, WebSocket at /ws)"
        );
        // The hub stops first: that ends the gRPC streams, which graceful
        // shutdown would wait on forever. WebSocket connections are told to close.
        let shutdown = async move {
            shutdown.await;
            let _ = stop_tx.send(());
            drop(ws_shutdown);
        };
        let served = axum::serve(listener, app)
            .with_graceful_shutdown(shutdown)
            .await;
        let _ = hub_task.await;
        feed.abort();
        if tokio::time::timeout(Duration::from_secs(5), alive_rx.recv())
            .await
            .is_err()
        {
            tracing::warn!("websocket connections did not close in time");
        }
        served.map_err(ServiceError::Serve)
    }
}

async fn stats(State(state): State<ws::WsState>) -> axum::response::Response {
    let hub: &HubHandle = &state.hub;
    match hub.stats().await {
        Ok(stats) => (
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::to_string(&stats).unwrap_or_default(),
        )
            .into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
    }
}
