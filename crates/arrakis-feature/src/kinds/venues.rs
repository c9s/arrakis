//! Features of one symbol across venues: a node per symbol reads that
//! symbol's book on every venue the config lists that publishes it.
//!
//! Books are taken as of when the node computes (each venue's latest), not
//! waited for. A venue counts while its book is in sync, and with
//! `max_age_ms` only if it changed within that long (by the book's own
//! event time); with fewer than `min_venues` counting, the value is stale.

use arrakis_marketdata::OrderBook;
use arrakis_types::Timestamp;
use serde::Deserialize;

use super::{f, median, refuse};
use crate::node::{BoxError, Channel, Ctx, FeatureKind, Input, Instance, Node, Shape};
use crate::register_feature;
use crate::value::{Output, Schema, Value};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VenuesParams {
    #[serde(default = "default_min_venues")]
    pub min_venues: usize,
    #[serde(default)]
    pub max_age_ms: Option<u64>,
}

fn default_min_venues() -> usize {
    2
}

struct Venues {
    names: Vec<String>,
    min: usize,
    max_age: Option<i64>,
    seen: bool,
}

impl Venues {
    fn new(params: &VenuesParams, instance: &Instance) -> Result<Self, BoxError> {
        if params.min_venues == 0 {
            return Err(refuse("min_venues must be 1 or more"));
        }
        Ok(Self {
            names: instance.venues.clone(),
            min: params.min_venues,
            max_age: params.max_age_ms.map(|m| m as i64),
            seen: false,
        })
    }

    /// Each venue's book if it counts now.
    fn books<'a>(&self, ctx: &Ctx<'a>, now: Timestamp) -> Vec<Option<&'a OrderBook>> {
        (0..ctx.len())
            .map(|slot| {
                ctx.book(slot).filter(|b| {
                    b.is_synced()
                        && b.best_bid().is_some()
                        && b.best_ask().is_some()
                        && self
                            .max_age
                            .is_none_or(|age| now.as_millis() - b.updated_at().as_millis() <= age)
                })
            })
            .collect()
    }

    /// Stale or warming when too few venues count.
    fn enough(&mut self, counting: usize) -> Result<(), Output> {
        if counting >= self.min {
            self.seen = true;
            Ok(())
        } else if self.seen {
            Err(Output::stale())
        } else {
            Err(Output::warming())
        }
    }
}

/// The median mid over the venues, and each venue's mid against it in bps
/// (null for a venue not counting).
pub struct VenuePremium;

struct Premium(Venues);

impl FeatureKind for VenuePremium {
    const NAME: &'static str = "venue_premium";
    const DESCRIPTION: &'static str =
        "Median mid across venues, and each venue's mid against it in bps";
    const SHAPE: Shape = Shape::AcrossVenues(Channel::Depth);
    const EVERY_MS: Option<u64> = Some(1000);
    type Params = VenuesParams;

    fn build(params: &VenuesParams, instance: &Instance) -> Result<Box<dyn Node>, BoxError> {
        Ok(Box::new(Premium(Venues::new(params, instance)?)))
    }
}

impl Node for Premium {
    fn schema(&self) -> Schema {
        Schema::record(std::iter::once("median".to_owned()).chain(self.0.names.iter().cloned()))
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        matches!(input, Input::Book(_))
    }

    fn compute(&mut self, ctx: &Ctx<'_>, now: Timestamp) -> Output {
        let mids: Vec<f64> = self
            .0
            .books(ctx, now)
            .into_iter()
            .map(|b| {
                b.and_then(OrderBook::mid_price)
                    .map_or(f64::NAN, |m| f(m.get()))
            })
            .collect();
        let mut counting: Vec<f64> = mids.iter().copied().filter(|m| m.is_finite()).collect();
        if let Err(out) = self.0.enough(counting.len()) {
            return out;
        }
        let med = median(&mut counting);
        let values = std::iter::once(med)
            .chain(mids.iter().map(|m| (m / med - 1.0) * 1e4))
            .collect();
        Output::ready(Value::Record(values))
    }
}

/// The best bid and best ask over all venues, and the spread between them
/// in bps of their mid: negative when one venue bids above another's ask
/// (before fees).
pub struct CrossSpread;

struct Cross(Venues);

impl FeatureKind for CrossSpread {
    const NAME: &'static str = "cross_spread";
    const DESCRIPTION: &'static str =
        "Best bid and ask over all venues, and the spread between in bps (negative: crossed)";
    const SHAPE: Shape = Shape::AcrossVenues(Channel::Depth);
    type Params = VenuesParams;

    fn build(params: &VenuesParams, instance: &Instance) -> Result<Box<dyn Node>, BoxError> {
        Ok(Box::new(Cross(Venues::new(params, instance)?)))
    }
}

impl Node for Cross {
    fn schema(&self) -> Schema {
        Schema::record(["best_bid", "best_ask", "spread_bps"])
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        matches!(input, Input::Book(_))
    }

    fn compute(&mut self, ctx: &Ctx<'_>, now: Timestamp) -> Output {
        let books: Vec<&OrderBook> = self.0.books(ctx, now).into_iter().flatten().collect();
        if let Err(out) = self.0.enough(books.len()) {
            return out;
        }
        let bid = books
            .iter()
            .map(|b| f(b.best_bid().expect("counting").price.get()))
            .fold(f64::NEG_INFINITY, f64::max);
        let ask = books
            .iter()
            .map(|b| f(b.best_ask().expect("counting").price.get()))
            .fold(f64::INFINITY, f64::min);
        let mid = (bid + ask) / 2.0;
        Output::ready(Value::Record(
            vec![bid, ask, (ask - bid) / mid * 1e4].into(),
        ))
    }
}

register_feature!(VenuePremium);
register_feature!(CrossSpread);

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrakis_marketdata::Topic;

    use super::*;
    use crate::config::Source;
    use crate::kinds::test_util::{book, close};
    use crate::value::Status;

    fn instance() -> Instance {
        Instance {
            key: "BTCUSDT".into(),
            venues: vec![
                "binance:spot".into(),
                "okx:spot".into(),
                "bybit:spot".into(),
            ],
            names: Vec::new(),
            interval: None,
            every_ms: None,
        }
    }

    fn setup(books: Vec<Option<OrderBook>>) -> (HashMap<Topic, OrderBook>, Vec<Source>) {
        let mut map = HashMap::new();
        let mut inputs = Vec::new();
        for (venue, b) in ["binance:spot", "okx:spot", "bybit:spot"].iter().zip(books) {
            let topic: Topic = format!("{venue}:depth:BTCUSDT").parse().unwrap();
            if let Some(b) = b {
                map.insert(topic.clone(), b);
            }
            inputs.push(Source::Topic(topic));
        }
        (map, inputs)
    }

    #[test]
    fn premium_against_the_median_with_a_venue_missing() {
        let params = VenuesParams {
            min_venues: 2,
            max_age_ms: None,
        };
        let mut node = VenuePremium::build(&params, &instance()).unwrap();
        assert_eq!(
            node.schema(),
            Schema::record(["median", "binance:spot", "okx:spot", "bybit:spot"])
        );
        let (books, inputs) = setup(vec![
            Some(book(&[(99.0, 1.0)], &[(101.0, 1.0)])),
            Some(book(&[(101.0, 1.0)], &[(103.0, 1.0)])),
            None,
        ]);
        let ctx = Ctx {
            books: &books,
            inputs: &inputs,
        };
        let out = node.compute(&ctx, Timestamp::from_millis(0));
        let Some(Value::Record(v)) = out.value else {
            panic!("{out:?}")
        };
        close(v[0], 101.0);
        close(v[1], (100.0 / 101.0 - 1.0) * 1e4);
        close(v[2], (102.0 / 101.0 - 1.0) * 1e4);
        assert!(v[3].is_nan());

        // Down to one venue: stale.
        let (books, inputs) = setup(vec![
            Some(book(&[(99.0, 1.0)], &[(101.0, 1.0)])),
            None,
            None,
        ]);
        let ctx = Ctx {
            books: &books,
            inputs: &inputs,
        };
        assert_eq!(
            node.compute(&ctx, Timestamp::from_millis(0)).status,
            Status::Stale
        );
    }

    #[test]
    fn crossed_venues_give_a_negative_spread() {
        let params = VenuesParams {
            min_venues: 2,
            max_age_ms: None,
        };
        let mut node = CrossSpread::build(&params, &instance()).unwrap();
        let (books, inputs) = setup(vec![
            Some(book(&[(100.0, 1.0)], &[(101.0, 1.0)])),
            Some(book(&[(101.5, 1.0)], &[(102.0, 1.0)])),
            Some(book(&[(99.0, 1.0)], &[(103.0, 1.0)])),
        ]);
        let ctx = Ctx {
            books: &books,
            inputs: &inputs,
        };
        let Some(Value::Record(v)) = node.compute(&ctx, Timestamp::from_millis(0)).value else {
            panic!()
        };
        close(v[0], 101.5);
        close(v[1], 101.0);
        close(v[2], (101.0 - 101.5) / 101.25 * 1e4);
    }
}
