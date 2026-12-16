//! The tokio side: connects an [`Engine`] to exchanges.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrakis_exchange::{EventSink, ExchangeApi, KLineQuery, execute};
use arrakis_types::{
    Command, Event, ExchangeError, Interval, KLine, SessionId, StreamKind, Subscription, Symbol,
};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};

use crate::{Engine, EngineError, LiveClock, SessionState, Strategy};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    #[error("session {session}: {error}")]
    Exchange {
        session: SessionId,
        error: ExchangeError,
    },
    #[error(transparent)]
    Engine(#[from] EngineError),
}

/// Type-erased session, so one runtime can hold different exchange types.
/// Each method is implemented once, generically, by [`ExchangeSession`].
trait SessionDriver: Send + Sync {
    fn id(&self) -> &SessionId;

    fn check_subscription(&self, subscription: &Subscription) -> Result<(), ExchangeError>;

    /// Markets, balances, and open orders of `symbols`.
    fn bootstrap(&self, symbols: Vec<Symbol>)
    -> BoxFuture<'_, Result<SessionState, ExchangeError>>;

    fn query_klines(
        &self,
        symbol: Symbol,
        interval: Interval,
        limit: u16,
    ) -> BoxFuture<'_, Result<Vec<KLine>, ExchangeError>>;

    /// Starts the streams and the command executor.
    fn spawn(&self, subscriptions: Vec<Subscription>, events: mpsc::Sender<Event>) -> SessionTasks;
}

struct SessionTasks {
    commands: mpsc::UnboundedSender<Command>,
    handles: Vec<JoinHandle<()>>,
}

struct ExchangeSession<E> {
    id: SessionId,
    exchange: Arc<E>,
}

impl<E: ExchangeApi> SessionDriver for ExchangeSession<E> {
    fn id(&self) -> &SessionId {
        &self.id
    }

    fn check_subscription(&self, subscription: &Subscription) -> Result<(), ExchangeError> {
        self.exchange.check_subscription(subscription)
    }

    fn bootstrap(
        &self,
        symbols: Vec<Symbol>,
    ) -> BoxFuture<'_, Result<SessionState, ExchangeError>> {
        Box::pin(async move {
            let ex = &*self.exchange;
            let markets = ex.query_markets().await?;
            let mut state =
                SessionState::new(self.id.clone(), ex.exchange(), ex.market_type(), markets)
                    .with_network(ex.network());
            state.set_balances(ex.query_balances().await?);
            for symbol in &symbols {
                state.set_open_orders(symbol, ex.query_open_orders(symbol).await?);
            }
            Ok(state)
        })
    }

    fn query_klines(
        &self,
        symbol: Symbol,
        interval: Interval,
        limit: u16,
    ) -> BoxFuture<'_, Result<Vec<KLine>, ExchangeError>> {
        Box::pin(async move {
            let query = KLineQuery {
                limit: Some(limit),
                ..KLineQuery::default()
            };
            self.exchange.query_klines(&symbol, interval, query).await
        })
    }

    fn spawn(&self, subscriptions: Vec<Subscription>, events: mpsc::Sender<Event>) -> SessionTasks {
        let mut handles = Vec::new();
        if !subscriptions.is_empty() {
            let ex = Arc::clone(&self.exchange);
            let sink = EventSink::new(self.id.clone(), StreamKind::Market, events.clone());
            handles.push(tokio::spawn(async move {
                ex.run_market_stream(subscriptions, sink).await
            }));
        }
        let ex = Arc::clone(&self.exchange);
        let sink = EventSink::new(self.id.clone(), StreamKind::User, events.clone());
        handles.push(tokio::spawn(async move { ex.run_user_stream(sink).await }));

        // Commands run concurrently; each result returns as an event.
        let (tx, mut rx) = mpsc::unbounded_channel::<Command>();
        let ex = Arc::clone(&self.exchange);
        handles.push(tokio::spawn(async move {
            let mut inflight = JoinSet::new();
            loop {
                tokio::select! {
                    command = rx.recv() => match command {
                        Some(command) => {
                            let (ex, events) = (Arc::clone(&ex), events.clone());
                            inflight.spawn(async move {
                                let _ = events.send(execute(&*ex, command).await).await;
                            });
                        }
                        None => break,
                    },
                    Some(_) = inflight.join_next(), if !inflight.is_empty() => {}
                }
            }
            while inflight.join_next().await.is_some() {}
        }));
        SessionTasks {
            commands: tx,
            handles,
        }
    }
}

/// Runs strategies live against real exchanges.
///
/// ```ignore
/// let mut rt = Runtime::new();
/// rt.add_session(SessionId::new("binance"), Binance::new(config)?);
/// rt.add_strategy(SessionId::new("binance"), Box::new(my_strategy));
/// rt.run(async { tokio::signal::ctrl_c().await.ok(); }).await?;
/// ```
pub struct Runtime {
    drivers: Vec<Box<dyn SessionDriver>>,
    strategies: Vec<(SessionId, Box<dyn Strategy>)>,
    shutdown_timeout: Duration,
    event_buffer: usize,
}

impl Default for Runtime {
    fn default() -> Self {
        Self::new()
    }
}

impl Runtime {
    pub fn new() -> Self {
        Self {
            drivers: Vec::new(),
            strategies: Vec::new(),
            shutdown_timeout: Duration::from_secs(10),
            event_buffer: 4096,
        }
    }

    /// How long shutdown waits for in-flight commands (such as the cancels
    /// strategies issue in `on_shutdown`) to finish.
    pub fn with_shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    pub fn add_session<E: ExchangeApi>(&mut self, id: SessionId, exchange: E) {
        self.drivers.push(Box::new(ExchangeSession {
            id,
            exchange: Arc::new(exchange),
        }));
    }

    pub fn add_strategy(&mut self, session: SessionId, strategy: Box<dyn Strategy>) {
        self.strategies.push((session, strategy));
    }

    /// Bootstraps every session, warms strategies up, then runs until
    /// `shutdown` completes (or every stream has ended), and finally shuts
    /// strategies down and waits for their last commands.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> Result<(), RuntimeError> {
        let Self {
            drivers,
            strategies,
            shutdown_timeout,
            event_buffer,
        } = self;
        let driver = |id: &SessionId| drivers.iter().find(|d| d.id() == id);

        let mut symbols: HashMap<SessionId, BTreeSet<Symbol>> = HashMap::new();
        for (session, strategy) in &strategies {
            let Some(d) = driver(session) else {
                return Err(EngineError::UnknownSession(session.clone()).into());
            };
            for subscription in strategy.subscriptions() {
                d.check_subscription(&subscription)
                    .map_err(|error| RuntimeError::Exchange {
                        session: session.clone(),
                        error,
                    })?;
            }
            symbols
                .entry(session.clone())
                .or_default()
                .extend(strategy.subscriptions().iter().map(|s| s.symbol().clone()));
        }

        let mut engine = Engine::new(LiveClock);
        for d in &drivers {
            let wanted = symbols
                .get(d.id())
                .map(|s| s.iter().cloned().collect())
                .unwrap_or_default();
            let state = d
                .bootstrap(wanted)
                .await
                .map_err(|error| RuntimeError::Exchange {
                    session: d.id().clone(),
                    error,
                })?;
            tracing::info!(session = %d.id(), balances = state.balances().len(), "session ready");
            engine.add_session(state)?;
        }
        for (session, strategy) in strategies {
            engine.add_strategy(session, strategy)?;
        }

        let mut fetched = Vec::new();
        for request in engine.warmup_requests() {
            let d = driver(&request.session).expect("checked above");
            // One extra: the newest kline is usually still forming.
            let limit = u16::try_from(request.limit + 1)
                .unwrap_or(u16::MAX)
                .min(1000);
            let klines = d
                .query_klines(request.symbol.clone(), request.interval, limit)
                .await
                .map_err(|error| RuntimeError::Exchange {
                    session: d.id().clone(),
                    error,
                })?;
            fetched.push((request, klines));
        }
        engine.warmup(fetched);

        engine.start()?;

        let (tx, mut rx) = mpsc::channel(event_buffer);
        let mut routes = HashMap::new();
        let mut handles = Vec::new();
        for d in &drivers {
            let subs = engine.subscriptions(d.id()).into_iter().collect();
            let tasks = d.spawn(subs, tx.clone());
            routes.insert(d.id().clone(), tasks.commands);
            handles.extend(tasks.handles);
        }
        drop(tx);
        route(&routes, engine.take_commands());

        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                biased;
                () = &mut shutdown => {
                    tracing::info!("shutdown requested");
                    break;
                }
                event = rx.recv() => match event {
                    Some(event) => {
                        engine.handle(event);
                        route(&routes, engine.take_commands());
                    }
                    None => {
                        tracing::warn!("all session tasks ended");
                        break;
                    }
                },
            }
        }

        engine.shutdown();
        route(&routes, engine.take_commands());
        let deadline = tokio::time::Instant::now() + shutdown_timeout;
        while engine.pending_requests() > 0 {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                // Strategies are shut down: only results and account
                // updates matter now, not new market data.
                Ok(Some(event @ (Event::CommandResult { .. } | Event::Account { .. }))) => {
                    engine.handle(event);
                    route(&routes, engine.take_commands());
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => {
                    tracing::warn!(
                        pending = engine.pending_requests(),
                        "shutdown with commands still in flight"
                    );
                    break;
                }
            }
        }

        // Closing the command channels stops the executors; dropping the
        // receiver stops the streams.
        drop(routes);
        drop(rx);
        for handle in handles {
            if tokio::time::timeout(Duration::from_secs(5), handle)
                .await
                .is_err()
            {
                tracing::warn!("a session task did not stop in time");
            }
        }
        Ok(())
    }
}

fn route(routes: &HashMap<SessionId, mpsc::UnboundedSender<Command>>, commands: Vec<Command>) {
    for command in commands {
        match routes.get(command.session()) {
            Some(tx) => {
                if tx.send(command).is_err() {
                    tracing::error!("command executor is gone");
                }
            }
            None => tracing::error!(session = %command.session(), "command for unknown session"),
        }
    }
}
