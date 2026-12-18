//! The market data core.
//!
//! Synchronous and free of I/O, like the engine: it takes market events in
//! and keeps validated state, so the same code runs inside the trading
//! engine (in memory, next to strategies), in a backtest, or behind a
//! market data service that publishes it to other processes.
//!
//! - [`Topic`]: one channel on one [`Venue`]
//!   (exchange, product, network). Sessions on the same venue share topics.
//! - [`KLineSeries`]: the closed klines of a topic, in order and without
//!   gaps; a gap is reported for backfill and later klines wait for it.
//! - [`OrderBook`]: a depth topic's book, built from adapter-checked
//!   snapshots and deltas; usable only while in sync.
//! - [`MarketData`]: every tracked topic.

mod book;
mod kline;
mod topic;

use std::collections::HashMap;

use arrakis_types::{Interval, Symbol, Venue};

pub use book::{BookApplied, OrderBook};
pub use kline::{Gap, KLineSeries, Pushed};
pub use topic::{ParseTopicError, Topic};

/// The market data state of every tracked topic.
#[derive(Debug, Clone, Default)]
pub struct MarketData {
    klines: HashMap<Topic, KLineSeries>,
    books: HashMap<Topic, OrderBook>,
}

impl MarketData {
    pub fn new() -> Self {
        Self::default()
    }

    /// Starts keeping the newest `capacity` closed klines of a channel, or
    /// grows the history kept if it is tracked already. Returns its topic.
    pub fn track_klines(
        &mut self,
        venue: Venue,
        symbol: Symbol,
        interval: Interval,
        capacity: usize,
    ) -> Topic {
        let topic = Topic::kline(venue, symbol, interval);
        self.klines
            .entry(topic.clone())
            .and_modify(|s| s.reserve(capacity))
            .or_insert_with(|| KLineSeries::new(interval, capacity));
        topic
    }

    pub fn klines(&self, topic: &Topic) -> Option<&KLineSeries> {
        self.klines.get(topic)
    }

    pub fn klines_mut(&mut self, topic: &Topic) -> Option<&mut KLineSeries> {
        self.klines.get_mut(topic)
    }

    /// Starts keeping the order book of `symbol`. Returns its topic.
    pub fn track_book(&mut self, venue: Venue, symbol: Symbol) -> Topic {
        let topic = Topic::depth(venue, symbol.clone());
        self.books
            .entry(topic.clone())
            .or_insert_with(|| OrderBook::new(symbol));
        topic
    }

    pub fn book(&self, topic: &Topic) -> Option<&OrderBook> {
        self.books.get(topic)
    }

    pub fn book_mut(&mut self, topic: &Topic) -> Option<&mut OrderBook> {
        self.books.get_mut(topic)
    }

    /// Every tracked kline topic, in no particular order.
    pub fn kline_topics(&self) -> impl Iterator<Item = (&Topic, &KLineSeries)> {
        self.klines.iter()
    }
}

#[cfg(test)]
mod tests {
    use arrakis_types::{ExchangeId, MarketType, Network};

    use super::*;

    #[test]
    fn tracking_twice_keeps_the_larger_history() {
        let venue = Venue::new(ExchangeId::Binance, MarketType::Spot, Network::Mainnet);
        let mut md = MarketData::new();
        let t = md.track_klines(venue, Symbol::new("BTCUSDT"), Interval::M1, 5);
        md.track_klines(venue, Symbol::new("BTCUSDT"), Interval::M1, 20);
        md.track_klines(venue, Symbol::new("BTCUSDT"), Interval::M1, 3);
        assert_eq!(md.klines(&t).unwrap().capacity(), 20);
        assert_eq!(md.kline_topics().count(), 1);
    }
}
