//! Exchanges as market data sources, type-erased so one service can hold
//! adapters of different types.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arrakis_exchange::{EventSink, ExchangeApi, KLineQuery};
use arrakis_types::{
    Event, ExchangeError, Interval, KLine, SessionId, StreamKind, Subscription, Symbol, Venue,
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

pub(crate) type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

pub(crate) trait Source: Send + Sync {
    fn id(&self) -> &SessionId;

    fn venue(&self) -> Venue;

    fn check_subscription(&self, subscription: &Subscription) -> Result<(), ExchangeError>;

    fn query_klines(
        &self,
        symbol: Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> BoxFuture<Result<Vec<KLine>, ExchangeError>>;

    /// Streams `subscriptions` into `events` until the receiver is dropped.
    fn spawn_stream(
        &self,
        subscriptions: Vec<Subscription>,
        events: mpsc::Sender<Event>,
    ) -> JoinHandle<()>;
}

pub(crate) struct ExchangeSource<E> {
    id: SessionId,
    exchange: Arc<E>,
}

impl<E: ExchangeApi> ExchangeSource<E> {
    pub(crate) fn new(id: SessionId, exchange: E) -> Self {
        Self {
            id,
            exchange: Arc::new(exchange),
        }
    }
}

impl<E: ExchangeApi> Source for ExchangeSource<E> {
    fn id(&self) -> &SessionId {
        &self.id
    }

    fn venue(&self) -> Venue {
        let ex = &self.exchange;
        Venue::new(ex.exchange(), ex.market_type(), ex.network())
    }

    fn check_subscription(&self, subscription: &Subscription) -> Result<(), ExchangeError> {
        self.exchange.check_subscription(subscription)
    }

    fn query_klines(
        &self,
        symbol: Symbol,
        interval: Interval,
        query: KLineQuery,
    ) -> BoxFuture<Result<Vec<KLine>, ExchangeError>> {
        let ex = Arc::clone(&self.exchange);
        Box::pin(async move { ex.query_klines(&symbol, interval, query).await })
    }

    fn spawn_stream(
        &self,
        subscriptions: Vec<Subscription>,
        events: mpsc::Sender<Event>,
    ) -> JoinHandle<()> {
        let ex = Arc::clone(&self.exchange);
        let sink = EventSink::new(self.id.clone(), StreamKind::Market, events);
        tokio::spawn(async move { ex.run_market_stream(subscriptions, sink).await })
    }
}
