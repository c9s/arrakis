//! What one market stream keeps between messages: its order books and the
//! newest trade id per symbol. It outlives a single WebSocket connection, so
//! a planned handover to a new connection (Binance ends each one after 24
//! hours) keeps every book in sync: the new connection's first messages
//! overlap the old one's last, repeated diffs are already in the books, and
//! repeated trades are dropped by id.

use std::collections::HashMap;
use std::time::Duration;

use arrakis_exchange::diff_book::{Chain, DiffBooks, Step};
use arrakis_types::{BookLevels, ExchangeError, MarketEvent, Symbol};

use crate::depth::parse_depth_message;
use crate::stream::parse_market_message;

/// What to do after a message or a snapshot.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Out {
    /// Forward these, in order.
    pub events: Vec<MarketEvent>,
    /// Fetch snapshots of these symbols, each after its delay.
    pub fetch: Vec<(Symbol, Duration)>,
}

impl Out {
    fn push(&mut self, step: Step) {
        self.events
            .extend(step.updates.into_iter().map(MarketEvent::Book));
        self.fetch.extend(step.fetch);
    }

    pub fn extend(&mut self, other: Out) {
        self.events.extend(other.events);
        self.fetch.extend(other.fetch);
    }
}

pub(crate) struct MarketFeed {
    books: DiffBooks,
    /// Binance trade ids (spot `t`, futures aggregate `a`) increase per
    /// symbol.
    last_trade: HashMap<Symbol, u64>,
}

impl MarketFeed {
    pub fn new(futures: bool) -> Self {
        let chain = if futures {
            Chain::PrevId
        } else {
            Chain::FirstId
        };
        Self {
            books: DiffBooks::new("binance", chain),
            last_trade: HashMap::new(),
        }
    }

    pub fn on_text(&mut self, text: &str) -> Out {
        let mut out = Out::default();
        match parse_depth_message(text) {
            Ok(Some(diff)) => out.push(self.books.on_diff(diff)),
            Ok(None) => match parse_market_message(text) {
                Ok(Some(event)) if self.is_new(&event) => out.events.push(event),
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, message = %text, "bad market message"),
            },
            Err(e) => tracing::warn!(error = %e, message = %text, "bad depth message"),
        }
        out
    }

    pub fn on_snapshot(
        &mut self,
        symbol: Symbol,
        result: Result<BookLevels, ExchangeError>,
    ) -> Out {
        let mut out = Out::default();
        out.push(self.books.on_snapshot(symbol, result));
        out
    }

    /// False for a trade already forwarded.
    fn is_new(&mut self, event: &MarketEvent) -> bool {
        let MarketEvent::Trade(trade) = event else {
            return true;
        };
        let Ok(id) = trade.trade_id.as_str().parse::<u64>() else {
            return true;
        };
        match self.last_trade.get_mut(&trade.symbol) {
            Some(last) if id <= *last => false,
            Some(last) => {
                *last = id;
                true
            }
            None => {
                self.last_trade.insert(trade.symbol.clone(), id);
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use arrakis_types::{BookUpdate, Price, PriceLevel, Quantity, Timestamp};
    use rust_decimal_macros::dec;

    use super::*;

    fn spot_diff(first: u64, last: u64) -> String {
        format!(
            r#"{{"stream":"btcusdt@depth@100ms","data":{{"e":"depthUpdate","E":1,"s":"BTCUSDT","U":{first},"u":{last},"b":[["100","{last}"]],"a":[]}}}}"#
        )
    }

    fn futures_diff(first: u64, last: u64, prev: u64) -> String {
        format!(
            r#"{{"stream":"btcusdt@depth@100ms","data":{{"e":"depthUpdate","E":1,"T":1,"s":"BTCUSDT","U":{first},"u":{last},"pu":{prev},"b":[["100","{last}"]],"a":[]}}}}"#
        )
    }

    fn trade(id: u64) -> String {
        format!(
            r#"{{"stream":"btcusdt@trade","data":{{"e":"trade","E":1,"s":"BTCUSDT","t":{id},"p":"100","q":"1","T":2,"m":true,"M":true}}}}"#
        )
    }

    fn snapshot(update_id: u64) -> BookLevels {
        BookLevels {
            symbol: Symbol::new("BTCUSDT"),
            bids: vec![PriceLevel {
                price: Price::new(dec!(100)),
                quantity: Quantity::new(dec!(1)),
            }],
            asks: Vec::new(),
            update_id,
            event_time: Timestamp::from_millis(1),
        }
    }

    /// What came out, one word per event: `delta:<last id>`, `trade:<id>`,
    /// `snapshot:<id>`, `stale`.
    fn kinds(out: &Out) -> Vec<String> {
        out.events
            .iter()
            .map(|e| match e {
                MarketEvent::Book(BookUpdate::Delta(l)) => format!("delta:{}", l.update_id),
                MarketEvent::Book(BookUpdate::Snapshot(l)) => format!("snapshot:{}", l.update_id),
                MarketEvent::Book(BookUpdate::Stale { .. }) => "stale".into(),
                MarketEvent::Trade(t) => format!("trade:{}", t.trade_id),
                other => format!("{other:?}"),
            })
            .collect()
    }

    fn feed_all(feed: &mut MarketFeed, texts: &[String]) -> Out {
        let mut out = Out::default();
        for t in texts {
            out.extend(feed.on_text(t));
        }
        out
    }

    /// The old connection delivers up to diff 110 and trade 3 before it is
    /// closed; the new one, held during the overlap, starts a little
    /// earlier. Replaying it repeats nothing, misses nothing, and the book
    /// never goes stale.
    #[test]
    fn spot_handover_replays_the_overlap_without_a_resync() {
        let mut feed = MarketFeed::new(false);
        let first = feed_all(&mut feed, &[spot_diff(101, 105)]);
        assert_eq!(first.fetch.len(), 1, "a snapshot is fetched once");
        let synced = feed.on_snapshot(Symbol::new("BTCUSDT"), Ok(snapshot(103)));
        assert_eq!(kinds(&synced), ["snapshot:103", "delta:105"]);

        let old = feed_all(
            &mut feed,
            &[spot_diff(106, 110), trade(1), trade(2), trade(3)],
        );
        assert_eq!(kinds(&old), ["delta:110", "trade:1", "trade:2", "trade:3"]);

        let held = [
            trade(2),
            spot_diff(106, 110),
            trade(3),
            spot_diff(111, 115),
            trade(4),
            spot_diff(116, 120),
        ];
        let replayed = feed_all(&mut feed, &held);
        assert_eq!(kinds(&replayed), ["delta:115", "trade:4", "delta:120"]);
        assert!(replayed.fetch.is_empty());
    }

    /// Futures diffs chain by `pu`: a repeated diff is already in the book,
    /// and the next one continues from it.
    #[test]
    fn futures_handover_replays_the_overlap_without_a_resync() {
        let mut feed = MarketFeed::new(true);
        feed_all(&mut feed, &[futures_diff(200, 210, 190)]);
        let synced = feed.on_snapshot(Symbol::new("BTCUSDT"), Ok(snapshot(205)));
        assert_eq!(kinds(&synced), ["snapshot:205", "delta:210"]);
        let old = feed_all(&mut feed, &[futures_diff(215, 220, 210)]);
        assert_eq!(kinds(&old), ["delta:220"]);

        let held = [
            futures_diff(200, 210, 190),
            futures_diff(215, 220, 210),
            futures_diff(230, 240, 220),
        ];
        assert_eq!(kinds(&feed_all(&mut feed, &held)), ["delta:240"]);
    }

    /// Without the overlap (the new connection started too late), the gap is
    /// still caught: the book goes stale and is fetched again.
    #[test]
    fn a_handover_that_misses_diffs_still_resyncs() {
        let mut feed = MarketFeed::new(false);
        feed_all(&mut feed, &[spot_diff(101, 105)]);
        feed.on_snapshot(Symbol::new("BTCUSDT"), Ok(snapshot(103)));
        let out = feed_all(&mut feed, &[spot_diff(111, 115)]);
        assert_eq!(kinds(&out), ["stale"]);
        assert_eq!(out.fetch.len(), 1);
    }

    #[test]
    fn trades_are_deduplicated_per_symbol() {
        let mut feed = MarketFeed::new(false);
        let eth = trade(5).replace("BTCUSDT", "ETHUSDT");
        let out = feed_all(&mut feed, &[trade(7), trade(7), eth, trade(6), trade(8)]);
        assert_eq!(
            kinds(&out),
            ["trade:7", "trade:5", "trade:8"],
            "ETHUSDT has its own ids"
        );
    }
}
