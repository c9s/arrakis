//! The pricing engine: books in, prices out. Synchronous and free of I/O,
//! like the trading engine: feed it market data with `apply_*`, then call
//! [`PricingEngine::take_updates`] with the current time (from a clock, so a
//! replay gives the same prices).

use std::collections::{BTreeSet, HashMap, HashSet};

use arrakis_marketdata::{BookApplied, OrderBook, Topic};
use arrakis_types::{Amount, BookUpdate, Price, PublicTrade, Timestamp};
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;

use crate::config::{BookSpec, Plan, Weighting};
use crate::depth::{Side, after_fee, cap_weights, median, sweep, value_within};
use crate::fx::Rates;
use crate::output::{
    BookQuote, Depth, IndexPrice, IndexSource, Liquidity, MarkPrice, PriceUpdate, SourceStatus,
};

/// One output, in the order they are computed (books, then indexes, then
/// the marks that read them).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Key {
    /// Position in `quoted`.
    Book(usize),
    Index(usize),
    Mark(usize),
}

struct Book {
    book: OrderBook,
    spec: BookSpec,
}

pub struct PricingEngine {
    plan: Plan,
    books: HashMap<Topic, Book>,
    /// Books priced on their own (index sources, contract books), in order.
    quoted: Vec<Topic>,
    /// What changes when an input does.
    deps: HashMap<Topic, Vec<Key>>,
    fx_books: HashSet<Topic>,
    rates: Rates,
    last_trade: HashMap<Topic, Price>,
    /// Per mark: the averaged basis and when it was last sampled.
    basis: Vec<Option<(Decimal, Timestamp)>>,
    dirty: BTreeSet<Key>,
    sent: HashMap<Key, Timestamp>,
}

impl PricingEngine {
    pub fn new(plan: Plan) -> Self {
        let mut books = HashMap::new();
        let mut quoted = Vec::new();
        let mut deps: HashMap<Topic, Vec<Key>> = HashMap::new();
        let mut rates = Rates::default();
        for [a, b] in &plan.pegs {
            rates.peg(a, b);
        }

        let add_book = |spec: &BookSpec, books: &mut HashMap<Topic, Book>| {
            books.entry(spec.topic.clone()).or_insert_with(|| Book {
                book: OrderBook::new(spec.topic.symbol().clone()),
                spec: spec.clone(),
            });
        };
        let quote_key = |topic: &Topic, quoted: &mut Vec<Topic>| {
            Key::Book(quoted.iter().position(|t| t == topic).unwrap_or_else(|| {
                quoted.push(topic.clone());
                quoted.len() - 1
            }))
        };

        let fx_books: HashSet<Topic> = plan.fx.iter().map(|s| s.topic.clone()).collect();
        for spec in &plan.fx {
            add_book(spec, &mut books);
        }
        for (i, index) in plan.indexes.iter().enumerate() {
            let marks: Vec<Key> = (0..plan.marks.len())
                .filter(|&m| plan.marks[m].index == i)
                .map(Key::Mark)
                .collect();
            for spec in &index.sources {
                add_book(spec, &mut books);
                let key = quote_key(&spec.topic, &mut quoted);
                let d = deps.entry(spec.topic.clone()).or_default();
                d.extend([key, Key::Index(i)]);
                d.extend(marks.iter().copied());
            }
        }
        for (m, mark) in plan.marks.iter().enumerate() {
            add_book(&mark.book, &mut books);
            let key = quote_key(&mark.book.topic, &mut quoted);
            deps.entry(mark.book.topic.clone())
                .or_default()
                .extend([key, Key::Mark(m)]);
            if let Some(trades) = &mark.trades {
                deps.entry(trades.clone()).or_default().push(Key::Mark(m));
            }
        }
        for d in deps.values_mut() {
            d.sort();
            d.dedup();
        }
        let basis = vec![None; plan.marks.len()];
        Self {
            plan,
            books,
            quoted,
            deps,
            fx_books,
            rates,
            last_trade: HashMap::new(),
            basis,
            dirty: BTreeSet::new(),
            sent: HashMap::new(),
        }
    }

    /// Every pricing topic the engine publishes, in output order: book
    /// quotes (`quote:binance:spot:BTCUSDT`), indexes (`index:BTCUSDT`),
    /// marks (`mark:BTCUSDT-PERP`).
    pub fn topics(&self) -> Vec<String> {
        self.quoted
            .iter()
            .map(|t| crate::output::quote_topic(&t.to_string()))
            .chain(
                self.plan
                    .indexes
                    .iter()
                    .map(|i| format!("index:{}", i.name)),
            )
            .chain(self.plan.marks.iter().map(|m| format!("mark:{}", m.name)))
            .collect()
    }

    /// Every topic the engine reads: books (sources, rates, contracts) and trades.
    pub fn inputs(&self) -> Vec<Topic> {
        let mut topics: Vec<Topic> = self.books.keys().cloned().collect();
        topics.extend(self.plan.marks.iter().filter_map(|m| m.trades.clone()));
        topics.sort();
        topics.dedup();
        topics
    }

    pub fn apply_book(&mut self, topic: &Topic, update: &BookUpdate) {
        let Some(book) = self.books.get_mut(topic) else {
            return;
        };
        if book.book.apply(update) != BookApplied::Ignored {
            self.changed(topic);
        }
    }

    /// The book's stream dropped: out of sync until its next snapshot.
    pub fn invalidate(&mut self, topic: &Topic) {
        let Some(book) = self.books.get_mut(topic) else {
            return;
        };
        if book.book.invalidate() != BookApplied::Ignored {
            self.changed(topic);
        }
    }

    /// The market data connection dropped: every book is out of sync until
    /// its next snapshot.
    pub fn invalidate_all(&mut self) {
        let topics: Vec<Topic> = self.books.keys().cloned().collect();
        for topic in topics {
            self.invalidate(&topic);
        }
    }

    pub fn apply_trade(&mut self, topic: &Topic, trade: &PublicTrade) {
        if self.deps.contains_key(topic) {
            self.last_trade.insert(topic.clone(), trade.price);
            self.changed(topic);
        }
    }

    fn changed(&mut self, topic: &Topic) {
        if self.fx_books.contains(topic) {
            let book = &self.books[topic];
            let mid = book
                .book
                .is_synced()
                .then(|| book.book.mid_price())
                .flatten();
            let (base, quote) = (book.spec.base.clone(), book.spec.quote.clone());
            self.rates.set(&base, &quote, mid.map(Price::get));
            // A rate feeds every conversion: reprice everything.
            self.dirty.extend((0..self.quoted.len()).map(Key::Book));
            self.dirty
                .extend((0..self.plan.indexes.len()).map(Key::Index));
            self.dirty.extend((0..self.plan.marks.len()).map(Key::Mark));
        }
        if let Some(keys) = self.deps.get(topic) {
            self.dirty.extend(keys.iter().copied());
        }
    }

    fn min_interval(&self) -> i64 {
        self.plan.min_interval_ms as i64
    }

    fn due(&self, key: Key) -> i64 {
        self.sent
            .get(&key)
            .map_or(i64::MIN, |t| t.as_millis() + self.min_interval())
    }

    /// When the next held output may go out; `None` with nothing pending.
    pub fn next_due(&self) -> Option<Timestamp> {
        self.dirty
            .iter()
            .map(|&k| self.due(k))
            .min()
            .map(|ms| Timestamp::from_millis(ms.max(0)))
    }

    /// Outputs that changed and whose interval has passed, computed as of `now`.
    pub fn take_updates(&mut self, now: Timestamp) -> Vec<PriceUpdate> {
        let ready: Vec<Key> = self
            .dirty
            .iter()
            .copied()
            .filter(|&k| self.due(k) <= now.as_millis())
            .collect();
        let mut out = Vec::with_capacity(ready.len());
        for key in ready {
            self.dirty.remove(&key);
            self.sent.insert(key, now);
            out.push(match key {
                Key::Book(q) => PriceUpdate::Book(Box::new(self.book_quote(&self.quoted[q], now))),
                Key::Index(i) => PriceUpdate::Index(self.index_price(i, now)),
                Key::Mark(m) => PriceUpdate::Mark(self.mark_price(m, now)),
            });
        }
        out
    }

    fn fee(&self, topic: &Topic) -> Decimal {
        self.plan
            .fees
            .get(&topic.venue.to_string())
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    fn mid(&self, topic: &Topic) -> Option<Price> {
        let book = &self.books.get(topic)?.book;
        book.is_synced().then(|| book.mid_price()).flatten()
    }

    /// Value within the band of the mid, both sides, in the book's quote.
    fn liquidity(&self, book: &OrderBook) -> Option<(Amount, Amount)> {
        let mid = book.is_synced().then(|| book.mid_price()).flatten()?;
        let band = self.plan.depth.band;
        Some((
            value_within(book.bids(), Side::Bid, mid * (Decimal::ONE - band)),
            value_within(book.asks(), Side::Ask, mid * (Decimal::ONE + band)),
        ))
    }

    fn book_quote(&self, topic: &Topic, now: Timestamp) -> BookQuote {
        let Book { book, spec } = &self.books[topic];
        let synced = book.is_synced();
        let fee = self.fee(topic);
        let depth_cfg = &self.plan.depth;
        let bid = book.best_bid().filter(|_| synced).map(|l| l.price);
        let ask = book.best_ask().filter(|_| synced).map(|l| l.price);
        let mid = bid.zip(ask).map(|(b, a)| (b + a) / Decimal::TWO);
        let notional_in_quote = self
            .rates
            .convert(depth_cfg.notional, &depth_cfg.currency, &spec.quote)
            .map(Amount::new);
        let (sell, buy) = match notional_in_quote.filter(|_| synced) {
            Some(n) => (sweep(book.bids(), n), sweep(book.asks(), n)),
            None => (None, None),
        };
        let liquidity = self.liquidity(book);
        let in_currency = |v: Amount| {
            self.rates
                .convert(v.get(), &spec.quote, &depth_cfg.currency)
        };
        BookQuote {
            topic: topic.to_string(),
            quote: spec.quote.clone(),
            synced,
            at: now,
            book_time: book.updated_at(),
            bid,
            ask,
            mid,
            fee,
            bid_after_fee: bid.map(|p| after_fee(p, Side::Bid, fee)),
            ask_after_fee: ask.map(|p| after_fee(p, Side::Ask, fee)),
            depth: Depth {
                notional: depth_cfg.notional,
                currency: depth_cfg.currency.clone(),
                notional_in_quote,
                sell,
                buy,
                sell_after_fee: sell.map(|s| after_fee(s.average, Side::Bid, fee)),
                buy_after_fee: buy.map(|s| after_fee(s.average, Side::Ask, fee)),
            },
            liquidity: Liquidity {
                band: depth_cfg.band,
                bid: liquidity.map(|l| l.0),
                ask: liquidity.map(|l| l.1),
                bid_in_currency: liquidity.and_then(|l| in_currency(l.0)),
                ask_in_currency: liquidity.and_then(|l| in_currency(l.1)),
                currency: depth_cfg.currency.clone(),
            },
        }
    }

    fn index_price(&self, i: usize, now: Timestamp) -> IndexPrice {
        let plan = &self.plan.indexes[i];
        let mut sources: Vec<IndexSource> = plan
            .sources
            .iter()
            .map(|spec| {
                let (price, status) = match self.mid(&spec.topic) {
                    None => (None, SourceStatus::NoBook),
                    Some(mid) => match self.rates.convert(mid.get(), &spec.quote, &plan.quote) {
                        None => (None, SourceStatus::NoRate),
                        Some(p) => (Some(Price::new(p)), SourceStatus::Included),
                    },
                };
                IndexSource {
                    topic: spec.topic.to_string(),
                    price,
                    weight: Decimal::ZERO,
                    status,
                }
            })
            .collect();
        let median = median(
            sources
                .iter()
                .filter_map(|s| s.price.map(Price::get))
                .collect(),
        );
        if let Some(med) = median.filter(|m| !m.is_zero()) {
            for s in &mut sources {
                if let Some(p) = s.price
                    && ((p.get() - med) / med).abs() > plan.max_deviation
                {
                    s.status = SourceStatus::Outlier;
                }
            }
        }
        // Weights over the included sources.
        let raw: Vec<Decimal> = plan
            .sources
            .iter()
            .zip(&sources)
            .map(|(spec, s)| {
                if s.status != SourceStatus::Included {
                    return Decimal::ZERO;
                }
                match plan.weighting {
                    Weighting::Equal => Decimal::ONE,
                    Weighting::Liquidity => self
                        .liquidity(&self.books[&spec.topic].book)
                        .and_then(|(b, a)| {
                            self.rates.convert((b + a).get(), &spec.quote, &plan.quote)
                        })
                        .unwrap_or(Decimal::ZERO),
                }
            })
            .collect();
        let included = sources
            .iter()
            .filter(|s| s.status == SourceStatus::Included)
            .count();
        let mut total: Decimal = raw.iter().sum();
        let mut raw = raw;
        if total.is_zero() && included > 0 {
            // No liquidity known anywhere: count them equally.
            for (w, s) in raw.iter_mut().zip(&sources) {
                if s.status == SourceStatus::Included {
                    *w = Decimal::ONE;
                }
            }
            total = Decimal::from(included);
        }
        let mut index = None;
        if included >= plan.min_sources && !total.is_zero() {
            let over_cap = plan
                .max_weight
                .filter(|cap| raw.iter().any(|w| *w > *cap * total));
            let mut sum = Decimal::ZERO;
            match over_cap {
                // One division at the end, so equal weights give the exact mean.
                None => {
                    for (s, w) in sources.iter_mut().zip(&raw) {
                        s.weight = *w / total;
                        if let Some(p) = s.price.filter(|_| s.status == SourceStatus::Included) {
                            sum += p.get() * *w;
                        }
                    }
                    index = Some(Price::new(sum / total));
                }
                Some(cap) => {
                    for (s, w) in sources.iter_mut().zip(cap_weights(&raw, cap)) {
                        s.weight = w;
                        if let Some(p) = s.price.filter(|_| s.status == SourceStatus::Included) {
                            sum += p.get() * w;
                        }
                    }
                    index = Some(Price::new(sum));
                }
            }
        }
        let converted = index
            .map(|p| {
                plan.also
                    .iter()
                    .filter_map(|c| {
                        Some((
                            c.clone(),
                            Price::new(self.rates.convert(p.get(), &plan.quote, c)?),
                        ))
                    })
                    .collect()
            })
            .unwrap_or_default();
        IndexPrice {
            name: plan.name.clone(),
            quote: plan.quote.clone(),
            at: now,
            median: median.map(Price::new),
            index,
            converted,
            sources,
        }
    }

    fn mark_price(&mut self, m: usize, now: Timestamp) -> MarkPrice {
        let index = self.index_price(self.plan.marks[m].index, now).index;
        let mark = &self.plan.marks[m];
        let quote = self.plan.indexes[mark.index].quote.clone();
        let contract_mid = self
            .mid(&mark.book.topic)
            .and_then(|p| self.rates.convert(p.get(), &mark.book.quote, &quote))
            .map(Price::new);
        let last_trade = mark
            .trades
            .as_ref()
            .and_then(|t| self.last_trade.get(t))
            .and_then(|p| self.rates.convert(p.get(), &mark.book.quote, &quote))
            .map(Price::new);
        if let (Some(i), Some(c)) = (index, contract_mid) {
            let sample = (c - i).get();
            let half_life_ms = (mark.basis_half_life_secs * 1000) as f64;
            self.basis[m] = Some(match self.basis[m] {
                None => (sample, now),
                Some((avg, at)) => {
                    let dt = (now.as_millis() - at.as_millis()).max(0) as f64;
                    let alpha = 1.0 - 0.5f64.powf(dt / half_life_ms);
                    let alpha = Decimal::from_f64(alpha).unwrap_or(Decimal::ONE);
                    (avg + (sample - avg) * alpha, now)
                }
            });
        }
        let basis = self.basis[m].map(|(b, _)| Price::new(b.round_dp(12)));
        let candidates: Vec<Decimal> = [
            index.zip(basis).map(|(i, b)| i + b),
            contract_mid,
            last_trade,
        ]
        .into_iter()
        .flatten()
        .map(Price::get)
        .collect();
        // Only with the index: without it there is nothing to anchor to.
        let mark_value = index.and_then(|_| median(candidates)).map(Price::new);
        MarkPrice {
            name: mark.name.clone(),
            quote,
            at: now,
            mark: mark_value,
            index,
            contract_mid,
            last_trade,
            basis,
        }
    }
}
