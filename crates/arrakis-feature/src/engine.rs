//! The feature engine: market data in, feature values out. Synchronous and
//! free of I/O like the trading and pricing engines: feed it with
//! `apply_*`, then call [`FeatureEngine::take_updates`] with the current
//! time (from a clock, so a replay computes the same values).

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use arrakis_marketdata::{BookApplied, OrderBook, Topic};
use arrakis_types::{BookUpdate, KLine, PublicTrade, Subscription, Timestamp, TradeId};

use crate::config::{NodePlan, Plan, Source};
use crate::node::{Ctx, Input, Node};
use crate::value::{FeatureUpdate, Output, Schema};

struct Slot {
    topic: Arc<str>,
    fingerprint: u64,
    inputs: Vec<Source>,
    every_ms: Option<i64>,
    /// Its own `min_interval_ms`, else the plan's.
    min_interval_ms: Option<i64>,
    schema: Schema,
    node: Box<dyn Node>,
    /// An input asked for a compute that has not happened yet.
    dirty: bool,
    computed_at: Option<Timestamp>,
    /// The timer's next run; set on the first `take_updates`.
    next_tick: Option<Timestamp>,
    /// The last output published.
    last: Option<Output>,
}

/// Closed klines of one topic, newest last: deduplicates history sent again
/// after a reconnect and warms up nodes added later.
#[derive(Default)]
struct KLines {
    recent: VecDeque<KLine>,
    keep: usize,
}

/// What [`FeatureEngine::reconfigure`] changed, by topic.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Reconfigured {
    pub added: Vec<Arc<str>>,
    /// Same topic, new settings or inputs: rebuilt, so warming up again.
    pub rebuilt: Vec<Arc<str>>,
    pub removed: Vec<Arc<str>>,
    /// Kept with their state.
    pub kept: usize,
}

pub struct FeatureEngine {
    min_interval_ms: i64,
    slots: Vec<Slot>,
    books: HashMap<Topic, OrderBook>,
    klines: HashMap<Topic, KLines>,
    /// The last trade per topic, to drop one sent again after a reconnect.
    last_trade: HashMap<Topic, (Timestamp, TradeId)>,
    /// Per market data topic: (node, slot) reading it.
    readers: HashMap<Topic, Vec<(usize, usize)>>,
    /// Per node: (node, slot, field) reading it; always later nodes.
    dependents: Vec<Vec<(usize, usize, Option<usize>)>>,
}

impl FeatureEngine {
    pub fn new(plan: Plan) -> Self {
        let mut engine = Self {
            min_interval_ms: 0,
            slots: Vec::new(),
            books: HashMap::new(),
            klines: HashMap::new(),
            last_trade: HashMap::new(),
            readers: HashMap::new(),
            dependents: Vec::new(),
        };
        engine.reconfigure(plan);
        engine
    }

    /// Switches to a new plan without stopping: nodes whose kind, settings
    /// and inputs did not change keep their state; new ones start from what
    /// the engine holds (books, recent klines, the last value of features
    /// they read); removed ones are dropped. A caller subscribing to market
    /// data should then subscribe to [`inputs`](Self::inputs).
    pub fn reconfigure(&mut self, plan: Plan) -> Reconfigured {
        self.min_interval_ms = plan.min_interval_ms as i64;
        let mut old: HashMap<Arc<str>, Slot> =
            self.slots.drain(..).map(|s| (s.topic.clone(), s)).collect();
        let mut changes = Reconfigured::default();
        let mut fresh = Vec::new();
        for NodePlan {
            topic,
            inputs,
            every_ms,
            min_interval_ms,
            schema,
            fingerprint,
            node,
            ..
        } in plan.nodes
        {
            let every_ms = every_ms.map(|e| e as i64);
            let min_interval_ms = min_interval_ms.map(|m| m as i64);
            match old.remove(&topic) {
                Some(mut slot) if slot.fingerprint == fingerprint => {
                    // Same node: its inputs are the same topics, but feature
                    // inputs may have moved in the new order.
                    slot.inputs = inputs;
                    slot.min_interval_ms = min_interval_ms;
                    changes.kept += 1;
                    self.slots.push(slot);
                    continue;
                }
                Some(_) => changes.rebuilt.push(topic.clone()),
                None => changes.added.push(topic.clone()),
            }
            fresh.push(self.slots.len());
            self.slots.push(Slot {
                topic,
                fingerprint,
                inputs,
                every_ms,
                min_interval_ms,
                schema,
                node,
                dirty: true,
                computed_at: None,
                next_tick: None,
                last: None,
            });
        }
        changes.removed = old.into_keys().collect();
        changes.removed.sort();
        self.wire();
        for i in fresh {
            self.warm(i);
        }
        changes
    }

    /// Rebuilds the input maps from the nodes, keeping books, klines and
    /// trades still read.
    fn wire(&mut self) {
        self.readers.clear();
        self.dependents = vec![Vec::new(); self.slots.len()];
        for (i, slot) in self.slots.iter().enumerate() {
            for (s, input) in slot.inputs.iter().enumerate() {
                match input {
                    Source::Topic(topic) => {
                        self.readers.entry(topic.clone()).or_default().push((i, s))
                    }
                    Source::Feature { node, field } => self.dependents[*node].push((i, s, *field)),
                }
            }
        }
        let read = |t: &Topic| self.readers.contains_key(t);
        self.books.retain(|t, _| read(t));
        self.klines.retain(|t, _| read(t));
        self.last_trade.retain(|t, _| read(t));
        for (topic, readers) in &self.readers {
            match &topic.channel {
                Subscription::Depth { symbol } => {
                    self.books
                        .entry(topic.clone())
                        .or_insert_with(|| OrderBook::new(symbol.clone()));
                }
                Subscription::KLine { .. } => {
                    let keep = readers
                        .iter()
                        .map(|&(i, _)| self.slots[i].node.warmup())
                        .max()
                        .unwrap_or(0);
                    let k = self.klines.entry(topic.clone()).or_default();
                    k.keep = keep;
                    while k.recent.len() > keep.max(1) {
                        k.recent.pop_front();
                    }
                }
                _ => {}
            }
        }
    }

    /// Gives a new node what the engine already holds for its inputs.
    fn warm(&mut self, i: usize) {
        let inputs = self.slots[i].inputs.clone();
        let mut asked = false;
        for (s, input) in inputs.iter().enumerate() {
            let node = &mut self.slots[i].node;
            match input {
                Source::Topic(topic) => {
                    if let Some(book) = self.books.get(topic).filter(|b| b.is_synced()) {
                        asked |= node.on_input(s, Input::Book(book));
                    }
                    if let Some(k) = self.klines.get(topic) {
                        for kline in &k.recent {
                            asked |= node.on_input(s, Input::KLine(kline));
                        }
                    }
                }
                Source::Feature { node: up, field } => {
                    if let Some(out) = &self.slots[*up].last {
                        let number = out.value.as_ref().and_then(|v| v.number(*field));
                        let status = out.status;
                        asked |= self.slots[i]
                            .node
                            .on_input(s, Input::Number(number, status));
                    }
                }
            }
        }
        self.slots[i].dirty |= asked;
    }

    /// Every feature topic, in compute order.
    pub fn topics(&self) -> impl Iterator<Item = &str> {
        self.slots.iter().map(|s| &*s.topic)
    }

    /// The schema of a feature topic.
    pub fn schema(&self, topic: &str) -> Option<&Schema> {
        self.slots
            .iter()
            .find(|s| &*s.topic == topic)
            .map(|s| &s.schema)
    }

    /// Every market data topic the engine reads, sorted.
    pub fn inputs(&self) -> Vec<Topic> {
        let mut topics: Vec<Topic> = self.readers.keys().cloned().collect();
        topics.sort();
        topics
    }

    /// Closed klines to ask for per kline topic: the most any node needs.
    pub fn kline_history(&self) -> u32 {
        self.klines
            .values()
            .map(|k| k.keep)
            .max()
            .unwrap_or(0)
            .try_into()
            .unwrap_or(u32::MAX)
    }

    pub fn apply_book(&mut self, topic: &Topic, update: &BookUpdate) {
        let Some(book) = self.books.get_mut(topic) else {
            return;
        };
        if book.apply(update) != BookApplied::Ignored {
            let book = &self.books[topic];
            Self::deliver(&mut self.slots, &self.readers, topic, Input::Book(book));
        }
    }

    /// A trade, delivered once: one already seen (the newest trade of a
    /// snapshot after a reconnect) or older than the last is dropped.
    pub fn apply_trade(&mut self, topic: &Topic, trade: &PublicTrade) {
        if !self.readers.contains_key(topic) {
            return;
        }
        if let Some((at, id)) = self.last_trade.get(topic)
            && (trade.traded_at < *at || (trade.traded_at == *at && trade.trade_id == *id))
        {
            return;
        }
        self.last_trade
            .insert(topic.clone(), (trade.traded_at, trade.trade_id.clone()));
        Self::deliver(&mut self.slots, &self.readers, topic, Input::Trade(trade));
    }

    /// A kline: closed ones are delivered once each, in order (history sent
    /// again after a reconnect is dropped); forming ones are ignored.
    pub fn apply_kline(&mut self, topic: &Topic, kline: &KLine) {
        let Some(k) = self.klines.get_mut(topic) else {
            return;
        };
        if !kline.closed
            || k.recent
                .back()
                .is_some_and(|last| kline.start_time <= last.start_time)
        {
            return;
        }
        k.recent.push_back(kline.clone());
        while k.recent.len() > k.keep.max(1) {
            k.recent.pop_front();
        }
        Self::deliver(&mut self.slots, &self.readers, topic, Input::KLine(kline));
    }

    /// The market data feed dropped: books are out of sync until their next
    /// snapshot, trades and klines may have been missed.
    pub fn disconnected(&mut self) {
        for (topic, book) in &mut self.books {
            if book.invalidate() != BookApplied::Ignored {
                Self::deliver(&mut self.slots, &self.readers, topic, Input::Book(book));
            }
        }
        for topic in self.readers.keys() {
            if !matches!(topic.channel, Subscription::Depth { .. }) {
                Self::deliver(&mut self.slots, &self.readers, topic, Input::Disconnected);
            }
        }
    }

    fn deliver(
        slots: &mut [Slot],
        readers: &HashMap<Topic, Vec<(usize, usize)>>,
        topic: &Topic,
        input: Input<'_>,
    ) {
        for &(i, s) in readers.get(topic).map(Vec::as_slice).unwrap_or_default() {
            let slot = &mut slots[i];
            slot.dirty |= slot.node.on_input(s, input);
        }
    }

    /// When [`take_updates`](Self::take_updates) next has something to
    /// compute (a past time: now); `None` while nothing is pending.
    pub fn next_due(&self) -> Option<Timestamp> {
        self.slots
            .iter()
            .filter_map(|s| match s.every_ms {
                Some(_) => Some(s.next_tick.unwrap_or(Timestamp::from_millis(0))),
                None if s.dirty => Some(
                    s.computed_at
                        .map(|t| {
                            Timestamp::from_millis(
                                t.as_millis() + s.min_interval_ms.unwrap_or(self.min_interval_ms),
                            )
                        })
                        .unwrap_or(Timestamp::from_millis(0)),
                ),
                None => None,
            })
            .min()
    }

    /// Computes every node due at `now`, in order (a node after the nodes
    /// it reads, so it sees their new values in the same call), and returns
    /// the outputs that changed.
    pub fn take_updates(&mut self, now: Timestamp) -> Vec<FeatureUpdate> {
        let mut updates = Vec::new();
        let t = now.as_millis();
        for i in 0..self.slots.len() {
            let slot = &mut self.slots[i];
            let due = match slot.every_ms {
                Some(every) => {
                    let next = slot.next_tick.get_or_insert_with(|| next_tick(t, every));
                    next.as_millis() <= t
                }
                None => {
                    let min = slot.min_interval_ms.unwrap_or(self.min_interval_ms);
                    slot.dirty && slot.computed_at.is_none_or(|at| t - at.as_millis() >= min)
                }
            };
            if !due {
                continue;
            }
            let ctx = Ctx {
                books: &self.books,
                inputs: &slot.inputs,
            };
            let out = slot.node.compute(&ctx, now);
            slot.dirty = false;
            slot.computed_at = Some(now);
            if let Some(every) = slot.every_ms {
                slot.next_tick = Some(next_tick(t, every));
            }
            if slot.last.as_ref().is_some_and(|last| last.same(&out)) {
                continue;
            }
            updates.push(FeatureUpdate {
                topic: slot.topic.clone(),
                at: now,
                status: out.status,
                value: out.value.clone(),
                schema: slot.schema.clone(),
            });
            for &(j, s, field) in &self.dependents[i] {
                let number = out.value.as_ref().and_then(|v| v.number(field));
                let next = &mut self.slots[j];
                next.dirty |= next.node.on_input(s, Input::Number(number, out.status));
            }
            self.slots[i].last = Some(out);
        }
        updates
    }
}

/// The first multiple of `every` after `t`.
fn next_tick(t: i64, every: i64) -> Timestamp {
    Timestamp::from_millis((t.div_euclid(every) + 1) * every)
}
