use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use arrakis_marketdata::{BookApplied, MarketData, Pushed, Topic};
use arrakis_types::{
    AccountEvent, BookTicker, BookUpdate, Command, CommandOutput, ConnectionState, Event,
    ExchangeError, Interval, KLine, MarketEvent, Order, SessionId, StreamKind, Subscription,
    Symbol, Timestamp, Trade, TradeId,
};

use crate::dispatch::{Dispatcher, Pending};
use crate::order_store::{Applied, CancelState, OrderStore};
use crate::{Clock, Context, LiveClock, Position, SessionState, Strategy};

/// Index of a strategy within its engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StrategyId(pub(crate) usize);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EngineError {
    #[error("unknown session {0}")]
    UnknownSession(SessionId),
    #[error("duplicate session {0}")]
    DuplicateSession(SessionId),
    #[error("duplicate strategy id {0:?}")]
    DuplicateStrategy(String),
    #[error("strategy {id} failed to start: {message}")]
    StrategyStart { id: String, message: String },
}

/// How many finished orders each strategy keeps for lookups.
const KEEP_FINISHED_ORDERS: usize = 1_000;
/// How many recent trade ids each strategy remembers to drop duplicates.
const SEEN_TRADES: usize = 10_000;

struct Slot {
    strategy: Box<dyn Strategy>,
    id: String,
    session: SessionId,
    subscriptions: HashSet<Subscription>,
    warmup: usize,
    orders: OrderStore,
    positions: HashMap<Symbol, Position>,
    seen_trades: SeenTrades,
}

/// Bounded memory of recently seen fills.
#[derive(Default)]
struct SeenTrades {
    order: VecDeque<(Symbol, TradeId)>,
    set: HashSet<(Symbol, TradeId)>,
}

impl SeenTrades {
    /// False if the trade was seen before.
    fn insert(&mut self, symbol: &Symbol, id: TradeId) -> bool {
        let key = (symbol.clone(), id);
        if !self.set.insert(key.clone()) {
            return false;
        }
        self.order.push_back(key);
        if self.order.len() > SEEN_TRADES
            && let Some(old) = self.order.pop_front()
        {
            self.set.remove(&old);
        }
        true
    }
}

/// The single-threaded core. It owns every session's state and every
/// strategy, and reacts to one [`Event`] at a time. It never performs I/O:
/// what it wants done on an exchange accumulates as [`Command`]s, collected
/// with [`Engine::take_commands`].
pub struct Engine<C: Clock = LiveClock> {
    clock: C,
    sessions: HashMap<SessionId, SessionState>,
    slots: Vec<Slot>,
    dispatch: Dispatcher,
    market_data: MarketData,
    /// The session whose stream feeds each order book. Book deltas are not
    /// idempotent across streams, so one session per venue streams a book
    /// and the others' strategies read it.
    book_owners: HashMap<Topic, SessionId>,
}

/// Klines to fetch before going live: the newest `limit` closed klines of
/// one channel, through `session`. One per kline topic that some strategy
/// warms up from, however many strategies share it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KLineRequest {
    pub session: SessionId,
    pub symbol: Symbol,
    pub interval: Interval,
    pub limit: usize,
}

/// Which hook to call; lets one helper own the borrow juggling.
enum Hook<'e> {
    KLine(&'e KLine),
    Market(&'e MarketEvent),
    Book(&'e Topic),
    OrderUpdate(&'e Order),
    Rejected(&'e arrakis_types::SubmitOrder, &'e ExchangeError),
    Trade(&'e Trade),
    Start,
    Shutdown,
}

impl<C: Clock> Engine<C> {
    pub fn new(clock: C) -> Self {
        let dispatch = Dispatcher::new(clock.now());
        Self {
            clock,
            sessions: HashMap::new(),
            slots: Vec::new(),
            dispatch,
            market_data: MarketData::new(),
            book_owners: HashMap::new(),
        }
    }

    pub fn add_session(&mut self, state: SessionState) -> Result<(), EngineError> {
        if self.sessions.contains_key(&state.id) {
            return Err(EngineError::DuplicateSession(state.id));
        }
        self.sessions.insert(state.id.clone(), state);
        Ok(())
    }

    pub fn add_strategy(
        &mut self,
        session: SessionId,
        strategy: Box<dyn Strategy>,
    ) -> Result<StrategyId, EngineError> {
        if !self.sessions.contains_key(&session) {
            return Err(EngineError::UnknownSession(session));
        }
        let id = strategy.id().to_owned();
        if self.slots.iter().any(|s| s.id == id) {
            return Err(EngineError::DuplicateStrategy(id));
        }
        let subscriptions: HashSet<Subscription> = strategy.subscriptions().into_iter().collect();
        let warmup = strategy.kline_warmup();
        let venue = self.sessions[&session].venue();
        for sub in &subscriptions {
            match sub {
                Subscription::KLine { symbol, interval } => {
                    self.market_data
                        .track_klines(venue, symbol.clone(), *interval, warmup);
                }
                Subscription::Depth { symbol } => {
                    let topic = self.market_data.track_book(venue, symbol.clone());
                    self.book_owners.entry(topic).or_insert(session.clone());
                }
                Subscription::BookTicker { .. }
                | Subscription::Trade { .. }
                | Subscription::Ticker { .. } => {}
            }
        }
        self.slots.push(Slot {
            strategy,
            id,
            session,
            subscriptions,
            warmup,
            orders: OrderStore::default(),
            positions: HashMap::new(),
            seen_trades: SeenTrades::default(),
        });
        Ok(StrategyId(self.slots.len() - 1))
    }

    pub fn session(&self, id: &SessionId) -> Option<&SessionState> {
        self.sessions.get(id)
    }

    pub fn session_mut(&mut self, id: &SessionId) -> Option<&mut SessionState> {
        self.sessions.get_mut(id)
    }

    pub fn strategy_ids(&self) -> impl Iterator<Item = StrategyId> + use<C> {
        (0..self.slots.len()).map(StrategyId)
    }

    pub fn strategy_session(&self, id: StrategyId) -> &SessionId {
        &self.slots[id.0].session
    }

    pub fn orders(&self, id: StrategyId) -> &OrderStore {
        &self.slots[id.0].orders
    }

    pub fn position(&self, id: StrategyId, symbol: &Symbol) -> Option<&Position> {
        self.slots[id.0].positions.get(symbol)
    }

    /// Every market data channel `session`'s stream must carry: what its
    /// strategies subscribed to, except order books another session on the
    /// venue streams already.
    pub fn subscriptions(&self, session: &SessionId) -> BTreeSet<Subscription> {
        let Some(venue) = self.sessions.get(session).map(SessionState::venue) else {
            return BTreeSet::new();
        };
        self.slots
            .iter()
            .filter(|s| &s.session == session)
            .flat_map(|s| s.subscriptions.iter().cloned())
            .filter(|sub| match sub {
                Subscription::Depth { .. } => {
                    self.book_owners.get(&Topic::new(venue, sub.clone())) == Some(session)
                }
                _ => true,
            })
            .collect()
    }

    /// Symbols whose account state matters on `session`: everything
    /// subscribed to, plus anything a strategy has active orders in.
    pub fn symbols(&self, session: &SessionId) -> BTreeSet<Symbol> {
        let mut out: BTreeSet<Symbol> = self
            .subscriptions(session)
            .iter()
            .map(|s| s.symbol().clone())
            .collect();
        for slot in self.slots.iter().filter(|s| &s.session == session) {
            out.extend(slot.orders.active().map(|o| o.symbol().clone()));
        }
        out
    }

    /// Market data state shared by every session and strategy.
    pub fn market_data(&self) -> &MarketData {
        &self.market_data
    }

    /// What to fetch for [`Engine::warmup`]: one request per kline topic,
    /// sized for the strategy wanting the most history.
    pub fn warmup_requests(&self) -> Vec<KLineRequest> {
        let mut wanted: BTreeMap<Topic, KLineRequest> = BTreeMap::new();
        for slot in self.slots.iter().filter(|s| s.warmup > 0) {
            let venue = self.sessions[&slot.session].venue();
            for sub in &slot.subscriptions {
                let Subscription::KLine { symbol, interval } = sub else {
                    continue;
                };
                wanted
                    .entry(Topic::new(venue, sub.clone()))
                    .and_modify(|r| r.limit = r.limit.max(slot.warmup))
                    .or_insert_with(|| KLineRequest {
                        session: slot.session.clone(),
                        symbol: symbol.clone(),
                        interval: *interval,
                        limit: slot.warmup,
                    });
            }
        }
        wanted.into_values().collect()
    }

    /// Fills the kline series with history and replays it, in time order
    /// across channels, to the strategies that asked for warmup, with
    /// orders disabled. Each strategy gets the newest `kline_warmup` closed
    /// klines of each of its channels. Klines still forming are skipped.
    pub fn warmup(&mut self, fetched: Vec<(KLineRequest, Vec<KLine>)>) {
        let mut bars: Vec<(Topic, KLine)> = Vec::new();
        // Start times per topic, oldest first, to find each strategy's window.
        let mut starts: HashMap<Topic, Vec<Timestamp>> = HashMap::new();
        for (request, klines) in fetched {
            let Some(session) = self.sessions.get(&request.session) else {
                tracing::warn!(session = %request.session, "warmup klines for unknown session");
                continue;
            };
            let topic = Topic::kline(session.venue(), request.symbol, request.interval);
            let mut closed: Vec<KLine> = klines
                .into_iter()
                .filter(|k| k.closed && k.interval == request.interval)
                .collect();
            closed.sort_by_key(|k| k.start_time);
            closed.dedup_by_key(|k| k.start_time);
            let skip = closed.len().saturating_sub(request.limit);
            let kept: Vec<KLine> = closed.into_iter().skip(skip).collect();
            starts.insert(topic.clone(), kept.iter().map(|k| k.start_time).collect());
            bars.extend(kept.into_iter().map(|k| (topic.clone(), k)));
        }
        // Interleave channels as they would arrive live.
        bars.sort_by(|(ta, a), (tb, b)| a.end_time.cmp(&b.end_time).then_with(|| ta.cmp(tb)));

        for (topic, kline) in bars {
            let Some(series) = self.market_data.klines_mut(&topic) else {
                continue;
            };
            if !series.seed(kline.clone()) {
                continue;
            }
            let first = |n: usize| {
                let s = &starts[&topic];
                s[s.len().saturating_sub(n)]
            };
            for id in self.subscribers(&topic) {
                let warmup = self.slots[id.0].warmup;
                if warmup > 0 && kline.start_time >= first(warmup) {
                    self.call(id, false, Hook::KLine(&kline));
                }
            }
        }
    }

    /// Calls every strategy's `on_start`.
    pub fn start(&mut self) -> Result<(), EngineError> {
        for id in self.strategy_ids() {
            if let Err(e) = self.call_raw(id, true, Hook::Start) {
                return Err(EngineError::StrategyStart {
                    id: self.slots[id.0].id.clone(),
                    message: e.to_string(),
                });
            }
        }
        Ok(())
    }

    /// Calls every strategy's `on_shutdown`.
    pub fn shutdown(&mut self) {
        for id in self.strategy_ids() {
            self.call(id, true, Hook::Shutdown);
        }
    }

    /// Commands produced since the last call.
    pub fn take_commands(&mut self) -> Vec<Command> {
        self.dispatch.take_commands()
    }

    /// Commands sent whose results have not come back yet.
    pub fn pending_requests(&self) -> usize {
        self.dispatch.pending_count()
    }

    pub fn handle(&mut self, event: Event) {
        match event {
            Event::Market { session, event } => self.on_market(&session, event),
            Event::Account { session, event } => self.on_account(&session, event),
            Event::Connection {
                session,
                stream,
                state,
            } => {
                self.on_connection(&session, stream, state);
            }
            Event::CommandResult { request_id, result } => {
                match self.dispatch.take_pending(request_id) {
                    Some(pending) => self.on_command_result(pending, result),
                    None => tracing::warn!(%request_id, "result for unknown request"),
                }
            }
            Event::Timer { .. } => {}
        }
    }

    fn on_market(&mut self, session: &SessionId, event: MarketEvent) {
        let Some(state) = self.sessions.get_mut(session) else {
            tracing::warn!(%session, "market event for unknown session");
            return;
        };
        let channel = match event {
            MarketEvent::KLine(k) => {
                if !k.closed {
                    return;
                }
                state.set_last_price(&k.symbol, k.close);
                let topic = Topic::kline(state.venue(), k.symbol.clone(), k.interval);
                self.on_kline(session, topic, k);
                return;
            }
            MarketEvent::BookTicker(ref t) => {
                state.set_book_ticker(t.clone());
                Subscription::BookTicker {
                    symbol: t.symbol.clone(),
                }
            }
            MarketEvent::Trade(ref t) => {
                state.set_last_price(&t.symbol, t.price);
                Subscription::Trade {
                    symbol: t.symbol.clone(),
                }
            }
            MarketEvent::Ticker(ref t) => Subscription::Ticker {
                symbol: t.symbol.clone(),
            },
            MarketEvent::Book(update) => {
                let topic = Topic::depth(state.venue(), update.symbol().clone());
                if self.book_owners.get(&topic) == Some(session) {
                    self.on_book(&topic, &update);
                }
                return;
            }
        };
        for i in 0..self.slots.len() {
            let slot = &self.slots[i];
            if &slot.session == session && slot.subscriptions.contains(&channel) {
                self.call(StrategyId(i), true, Hook::Market(&event));
            }
        }
    }

    /// A closed kline from `session`'s stream. It reaches strategies only
    /// through the topic's series, so repeats (two sessions on one venue,
    /// reconnects) are dropped and gaps are filled first.
    fn on_kline(&mut self, session: &SessionId, topic: Topic, kline: KLine) {
        let Some(series) = self.market_data.klines_mut(&topic) else {
            return; // nobody subscribed
        };
        match series.push(kline.clone()) {
            Pushed::Appended => self.deliver_klines(&topic, &[kline]),
            Pushed::Ignored | Pushed::Held => {}
            Pushed::Gap(gap) => {
                tracing::info!(%topic, start = %gap.start, end = %gap.end, "kline gap; backfilling");
                let (session, symbol, interval) = (session.clone(), kline.symbol, kline.interval);
                self.dispatch.send(
                    |request_id| Command::QueryKLines {
                        request_id,
                        session,
                        symbol,
                        interval,
                        start: gap.start,
                        end: gap.end,
                        limit: gap.limit,
                    },
                    Pending::KLines { topic },
                );
            }
        }
    }

    fn on_book(&mut self, topic: &Topic, update: &BookUpdate) {
        let Some(book) = self.market_data.book_mut(topic) else {
            return;
        };
        match book.apply(update) {
            BookApplied::Updated => {
                // Keep the top of book current for reference prices.
                if let (Some(bid), Some(ask)) = (book.best_bid(), book.best_ask()) {
                    let ticker = BookTicker {
                        symbol: book.symbol().clone(),
                        bid,
                        ask,
                        updated_at: book.updated_at(),
                    };
                    for state in self.sessions.values_mut() {
                        if state.venue() == topic.venue {
                            state.set_book_ticker(ticker.clone());
                        }
                    }
                }
                for id in self.subscribers(topic) {
                    self.call(id, true, Hook::Book(topic));
                }
            }
            BookApplied::Stale => tracing::warn!(%topic, "order book out of sync"),
            BookApplied::Ignored => {}
        }
    }

    /// Marks the books `session` streams out of sync.
    fn invalidate_books(&mut self, session: &SessionId) {
        for (topic, owner) in &self.book_owners {
            if owner == session
                && let Some(book) = self.market_data.book_mut(topic)
                && book.invalidate() == BookApplied::Stale
            {
                tracing::warn!(%topic, "order book stream disconnected");
            }
        }
    }

    /// Strategies whose session is on the topic's venue and who subscribed
    /// to its channel.
    fn subscribers(&self, topic: &Topic) -> Vec<StrategyId> {
        (0..self.slots.len())
            .filter(|&i| {
                let slot = &self.slots[i];
                slot.subscriptions.contains(&topic.channel)
                    && self.sessions[&slot.session].venue() == topic.venue
            })
            .map(StrategyId)
            .collect()
    }

    fn deliver_klines(&mut self, topic: &Topic, klines: &[KLine]) {
        let targets = self.subscribers(topic);
        for kline in klines {
            for &id in &targets {
                self.call(id, true, Hook::KLine(kline));
            }
        }
    }

    fn on_account(&mut self, session: &SessionId, event: AccountEvent) {
        let Some(state) = self.sessions.get_mut(session) else {
            tracing::warn!(%session, "account event for unknown session");
            return;
        };
        match event {
            AccountEvent::Balances(changed) => state.update_balances(changed),
            AccountEvent::Order(order) => {
                state.apply_order(&order);
                self.route_order_update(&order);
            }
            AccountEvent::Trade(trade) => self.route_trade(session, &trade),
        }
    }

    fn owner_of_order(&self, order: &Order) -> Option<StrategyId> {
        order
            .client_order_id
            .as_ref()
            .and_then(|c| self.dispatch.client_routes.get(c))
            .or_else(|| self.dispatch.order_routes.get(&order.order_id))
            .copied()
    }

    fn route_order_update(&mut self, order: &Order) {
        let Some(id) = self.owner_of_order(order) else {
            return; // placed outside this engine
        };
        let slot = &mut self.slots[id.0];
        if slot.orders.apply(order) != Applied::Changed {
            return;
        }
        self.dispatch
            .order_routes
            .insert(order.order_id.clone(), id);
        // A cancel asked for before the exchange knew the order goes out now.
        if let Some(client_id) = slot.orders.resolve(order)
            && let Some(tracked) = slot.orders.get_mut(&client_id)
            && tracked.cancel == CancelState::Requested
            && order.status.is_active()
        {
            tracked.cancel = CancelState::Sent;
            let (session, symbol, order_id) = (
                slot.session.clone(),
                order.symbol.clone(),
                order.order_id.clone(),
            );
            self.dispatch.send(
                |request_id| Command::CancelOrder {
                    request_id,
                    session,
                    symbol,
                    order_id,
                },
                Pending::Cancel {
                    strategy: id,
                    client_order_id: client_id,
                },
            );
        }
        let slot = &mut self.slots[id.0];
        slot.orders.prune_finished(KEEP_FINISHED_ORDERS);
        self.call(id, true, Hook::OrderUpdate(order));
    }

    fn route_trade(&mut self, session: &SessionId, trade: &Trade) {
        let owner = trade
            .client_order_id
            .as_ref()
            .and_then(|c| self.dispatch.client_routes.get(c))
            .or_else(|| self.dispatch.order_routes.get(&trade.order_id))
            .copied();
        let Some(id) = owner else {
            tracing::debug!(order_id = %trade.order_id, "fill of an order not placed by this engine");
            return;
        };
        let slot = &mut self.slots[id.0];
        if !slot
            .seen_trades
            .insert(&trade.symbol, trade.trade_id.clone())
        {
            return;
        }
        self.dispatch
            .order_routes
            .insert(trade.order_id.clone(), id);
        let market = self
            .sessions
            .get(session)
            .and_then(|s| s.market(&trade.symbol));
        match (slot.positions.get_mut(&trade.symbol), market) {
            (Some(p), _) => p.apply_trade(trade),
            (None, Some(m)) => {
                let mut p = Position::new(m);
                p.apply_trade(trade);
                slot.positions.insert(trade.symbol.clone(), p);
            }
            (None, None) => {
                tracing::warn!(symbol = %trade.symbol, "fill for a symbol without market info; position not tracked");
            }
        }
        self.call(id, true, Hook::Trade(trade));
    }

    fn on_connection(&mut self, session: &SessionId, stream: StreamKind, state: ConnectionState) {
        let connected = state == ConnectionState::Connected;
        let symbols = self.symbols(session);
        let Some(s) = self.sessions.get_mut(session) else {
            return;
        };
        match stream {
            StreamKind::Market => {
                s.market_connected = connected;
                if !connected {
                    self.invalidate_books(session);
                }
            }
            StreamKind::User if !connected => {
                s.user_connected = false;
                s.user_resync_needed = true;
            }
            StreamKind::User => {
                s.user_connected = true;
                if std::mem::take(&mut s.user_resync_needed) {
                    tracing::info!(%session, "user stream reconnected; resyncing account state");
                    self.resync(session, symbols);
                }
            }
        }
    }

    /// Re-reads balances and open orders after updates may have been lost.
    fn resync(&mut self, session: &SessionId, symbols: BTreeSet<Symbol>) {
        let s = session.clone();
        self.dispatch.send(
            |request_id| Command::QueryBalances {
                request_id,
                session: s,
            },
            Pending::Balances {
                session: session.clone(),
            },
        );
        for symbol in symbols {
            let (s, sym) = (session.clone(), symbol.clone());
            self.dispatch.send(
                |request_id| Command::QueryOpenOrders {
                    request_id,
                    session: s,
                    symbol: sym,
                },
                Pending::OpenOrders {
                    session: session.clone(),
                    symbol,
                },
            );
        }
    }

    fn on_command_result(
        &mut self,
        pending: Pending,
        result: Result<CommandOutput, ExchangeError>,
    ) {
        match (pending, result) {
            (Pending::Submit { strategy, .. }, Ok(CommandOutput::OrderSubmitted(order))) => {
                let session = self.slots[strategy.0].session.clone();
                if let Some(s) = self.sessions.get_mut(&session) {
                    s.apply_order(&order);
                }
                self.dispatch
                    .order_routes
                    .insert(order.order_id.clone(), strategy);
                self.route_order_update(&order);
            }
            (
                Pending::Submit {
                    strategy,
                    client_order_id,
                },
                Err(error),
            ) => {
                let slot = &mut self.slots[strategy.0];
                tracing::warn!(strategy = %slot.id, %client_order_id, %error, "order rejected");
                if slot.orders.reject(&client_order_id, error.clone())
                    && let Some(request) =
                        slot.orders.get(&client_order_id).map(|t| t.request.clone())
                {
                    self.call(strategy, true, Hook::Rejected(&request, &error));
                }
            }
            (
                Pending::Cancel {
                    strategy,
                    client_order_id,
                },
                Err(error),
            ) => {
                let slot = &mut self.slots[strategy.0];
                tracing::warn!(strategy = %slot.id, %client_order_id, %error, "cancel failed");
                // Let the strategy try again.
                if let Some(t) = slot.orders.get_mut(&client_order_id) {
                    t.cancel = CancelState::None;
                }
            }
            (Pending::Cancel { .. }, Ok(_)) => {} // the stream reports the canceled order
            (Pending::OpenOrders { session, symbol }, Ok(CommandOutput::OpenOrders(orders))) => {
                self.reconcile_open_orders(&session, &symbol, orders);
            }
            (Pending::Balances { session }, Ok(CommandOutput::Balances(balances))) => {
                if let Some(s) = self.sessions.get_mut(&session) {
                    s.set_balances(balances);
                }
            }
            (Pending::KLines { topic }, result) => {
                let fetched = match result {
                    Ok(CommandOutput::KLines(klines)) => klines,
                    Ok(other) => {
                        tracing::error!(?other, "kline query answered with something else");
                        Vec::new()
                    }
                    Err(error) => {
                        tracing::warn!(%topic, %error, "kline backfill failed; accepting the gap");
                        Vec::new()
                    }
                };
                let released = self
                    .market_data
                    .klines_mut(&topic)
                    .map(|s| s.fill(fetched))
                    .unwrap_or_default();
                self.deliver_klines(&topic, &released);
            }
            (Pending::OpenOrders { session, symbol }, Err(error)) => {
                tracing::warn!(%session, %symbol, %error, "open orders query failed");
            }
            (Pending::Balances { session }, Err(error)) => {
                tracing::warn!(%session, %error, "balance query failed");
            }
            (pending, Ok(output)) => {
                tracing::error!(?pending, ?output, "command result does not match request");
            }
        }
    }

    fn reconcile_open_orders(&mut self, session: &SessionId, symbol: &Symbol, orders: Vec<Order>) {
        if let Some(s) = self.sessions.get_mut(session) {
            s.set_open_orders(symbol, orders.clone());
        }
        for order in &orders {
            self.route_order_update(order);
        }
        let open: HashSet<_> = orders.iter().map(|o| o.order_id.clone()).collect();
        for slot in self.slots.iter().filter(|s| &s.session == session) {
            for t in slot.orders.active_for(symbol) {
                if let Some(id) = t.order_id().filter(|id| !open.contains(id)) {
                    // TODO: query the order to learn whether it filled or was
                    // canceled while the user stream was down.
                    tracing::warn!(strategy = %slot.id, order_id = %id, client_order_id = %t.client_order_id(), "order no longer open on the exchange; final state unknown");
                }
            }
        }
    }

    fn call(&mut self, id: StrategyId, live: bool, hook: Hook<'_>) {
        if let Err(e) = self.call_raw(id, live, hook) {
            tracing::error!(strategy = %self.slots[id.0].id, error = %e, "strategy hook failed");
        }
    }

    fn call_raw(&mut self, id: StrategyId, live: bool, hook: Hook<'_>) -> crate::HookResult {
        let now = self.clock.now();
        let slot = &mut self.slots[id.0];
        let session = self
            .sessions
            .get(&slot.session)
            .expect("strategy sessions exist");
        let mut ctx = Context {
            now,
            live,
            strategy: id,
            session,
            orders: &mut slot.orders,
            positions: &slot.positions,
            dispatch: &mut self.dispatch,
            market_data: &self.market_data,
        };
        let s = slot.strategy.as_mut();
        match hook {
            Hook::KLine(k) => s.on_kline_closed(&mut ctx, k),
            // Klines and books go through their own hooks, from market data.
            Hook::Market(MarketEvent::KLine(_) | MarketEvent::Book(_)) => Ok(()),
            Hook::Book(topic) => match self.market_data.book(topic) {
                Some(book) => s.on_order_book(&mut ctx, book),
                None => Ok(()),
            },
            Hook::Market(MarketEvent::BookTicker(t)) => s.on_book_ticker(&mut ctx, t),
            Hook::Market(MarketEvent::Trade(t)) => s.on_market_trade(&mut ctx, t),
            Hook::Market(MarketEvent::Ticker(t)) => s.on_ticker(&mut ctx, t),
            Hook::OrderUpdate(o) => s.on_order_update(&mut ctx, o),
            Hook::Rejected(r, e) => s.on_order_rejected(&mut ctx, r, e),
            Hook::Trade(t) => s.on_trade(&mut ctx, t),
            Hook::Start => s.on_start(&mut ctx),
            Hook::Shutdown => s.on_shutdown(&mut ctx),
        }
    }
}
