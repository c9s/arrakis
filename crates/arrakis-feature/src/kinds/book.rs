//! Features of one market's order book, computed from the book when due.

use arrakis_types::Timestamp;
use serde::Deserialize;

use super::{f, refuse, short, usable};
use crate::node::{BoxError, Channel, Ctx, FeatureKind, Input, Instance, Node, Shape};
use crate::register_feature;
use crate::value::{Output, Schema, Value};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoParams {}

/// Best ask − best bid, in bps of the mid.
pub struct SpreadBps;

struct Spread {
    seen: bool,
}

impl FeatureKind for SpreadBps {
    const NAME: &'static str = "spread_bps";
    const DESCRIPTION: &'static str = "Best ask minus best bid, in bps of the mid";
    const SHAPE: Shape = Shape::Market(Channel::Depth);
    type Params = NoParams;

    fn build(_: &NoParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        Ok(Box::new(Spread { seen: false }))
    }
}

impl Node for Spread {
    fn schema(&self) -> Schema {
        Schema::Scalar
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        matches!(input, Input::Book(_))
    }

    fn compute(&mut self, ctx: &Ctx<'_>, _: Timestamp) -> Output {
        let book = match usable(ctx.book(0), &mut self.seen) {
            Ok(b) => b,
            Err(out) => return out,
        };
        let bid = f(book.best_bid().expect("usable").price.get());
        let ask = f(book.best_ask().expect("usable").price.get());
        let mid = (bid + ask) / 2.0;
        Output::ready(Value::Scalar((ask - bid) / mid * 1e4))
    }
}

/// Mid, microprice (`(bid × ask size + ask × bid size) / (bid size + ask
/// size)`: leans toward the side about to give way) and top-of-book
/// imbalance (`(bid size − ask size) / (bid size + ask size)`, −1 to 1).
pub struct Microprice;

struct Micro {
    seen: bool,
}

impl FeatureKind for Microprice {
    const NAME: &'static str = "microprice";
    const DESCRIPTION: &'static str = "Mid, size-weighted microprice and top-of-book imbalance";
    const SHAPE: Shape = Shape::Market(Channel::Depth);
    type Params = NoParams;

    fn build(_: &NoParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        Ok(Box::new(Micro { seen: false }))
    }
}

impl Node for Micro {
    fn schema(&self) -> Schema {
        Schema::record(["mid", "microprice", "imbalance"])
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        matches!(input, Input::Book(_))
    }

    fn compute(&mut self, ctx: &Ctx<'_>, _: Timestamp) -> Output {
        let book = match usable(ctx.book(0), &mut self.seen) {
            Ok(b) => b,
            Err(out) => return out,
        };
        let (bid, ask) = (
            book.best_bid().expect("usable"),
            book.best_ask().expect("usable"),
        );
        let (b, qb) = (f(bid.price.get()), f(bid.quantity.get()));
        let (a, qa) = (f(ask.price.get()), f(ask.quantity.get()));
        let size = qa + qb;
        Output::ready(Value::Record(
            vec![(a + b) / 2.0, (b * qa + a * qb) / size, (qb - qa) / size].into(),
        ))
    }
}

/// Value (price × size, in the quote currency) of the bids and asks within
/// each band of the mid, and `(bids − asks) / (bids + asks)` per band.
pub struct BookDepth;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BookDepthParams {
    /// Bands, in bps of the mid.
    #[serde(default = "default_bands")]
    pub bands_bps: Vec<f64>,
}

fn default_bands() -> Vec<f64> {
    vec![10.0, 50.0, 100.0]
}

struct Depth {
    bands: Vec<f64>,
    seen: bool,
}

impl FeatureKind for BookDepth {
    const NAME: &'static str = "book_depth";
    const DESCRIPTION: &'static str =
        "Value of bids and asks within bands of the mid (quote currency), and their imbalance";
    const SHAPE: Shape = Shape::Market(Channel::Depth);
    type Params = BookDepthParams;

    fn build(params: &BookDepthParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        let bands = &params.bands_bps;
        if bands.is_empty()
            || bands.iter().any(|b| !(b.is_finite() && *b > 0.0))
            || bands.windows(2).any(|w| w[0] >= w[1])
        {
            return Err(refuse(
                "bands_bps: give rising numbers above 0, like [10, 50, 100]",
            ));
        }
        Ok(Box::new(Depth {
            bands: bands.clone(),
            seen: false,
        }))
    }
}

impl Node for Depth {
    fn schema(&self) -> Schema {
        Schema::record(self.bands.iter().flat_map(|b| {
            let b = short(*b);
            [
                format!("bid_{b}bps"),
                format!("ask_{b}bps"),
                format!("imbalance_{b}bps"),
            ]
        }))
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        matches!(input, Input::Book(_))
    }

    fn compute(&mut self, ctx: &Ctx<'_>, _: Timestamp) -> Output {
        let book = match usable(ctx.book(0), &mut self.seen) {
            Ok(b) => b,
            Err(out) => return out,
        };
        let mid = f(book.mid_price().expect("usable").get());
        let widest = *self.bands.last().expect("not empty");
        let n = self.bands.len();
        let (mut bids, mut asks) = (vec![0.0; n], vec![0.0; n]);
        let sum = |levels: &mut dyn Iterator<Item = arrakis_types::PriceLevel>,
                   into: &mut [f64]| {
            for level in levels {
                let p = f(level.price.get());
                let away = (p - mid).abs() / mid * 1e4;
                if away > widest {
                    break;
                }
                let value = p * f(level.quantity.get());
                for (band, total) in self.bands.iter().zip(into.iter_mut()) {
                    if away <= *band {
                        *total += value;
                    }
                }
            }
        };
        sum(&mut book.bids(), &mut bids);
        sum(&mut book.asks(), &mut asks);
        let mut values = Vec::with_capacity(n * 3);
        for (b, a) in bids.into_iter().zip(asks) {
            values.extend([b, a, (b - a) / (b + a)]);
        }
        Output::ready(Value::Record(values.into()))
    }
}

register_feature!(SpreadBps);
register_feature!(Microprice);
register_feature!(BookDepth);

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrakis_marketdata::Topic;

    use super::*;
    use crate::config::Source;
    use crate::kinds::test_util::{book, close};
    use crate::value::Status;

    fn run(node: &mut dyn Node, b: Option<arrakis_marketdata::OrderBook>) -> Output {
        let topic: Topic = "binance:spot:depth:BTCUSDT".parse().unwrap();
        let mut books = HashMap::new();
        if let Some(b) = b {
            books.insert(topic.clone(), b);
        }
        let inputs = [Source::Topic(topic)];
        node.compute(
            &Ctx {
                books: &books,
                inputs: &inputs,
            },
            Timestamp::from_millis(0),
        )
    }

    fn record(out: &Output) -> Vec<f64> {
        match &out.value {
            Some(Value::Record(v)) => v.to_vec(),
            other => panic!("not a record: {other:?}"),
        }
    }

    #[test]
    fn spread_in_bps_of_the_mid() {
        let mut node = SpreadBps::build(&NoParams {}, &instance()).unwrap();
        let out = run(&mut *node, Some(book(&[(99.0, 1.0)], &[(101.0, 1.0)])));
        let Some(Value::Scalar(x)) = out.value else {
            panic!()
        };
        close(x, 200.0);
    }

    #[test]
    fn a_book_never_synced_is_warming_then_stale_once_lost() {
        let mut node = SpreadBps::build(&NoParams {}, &instance()).unwrap();
        assert_eq!(run(&mut *node, None).status, Status::Warming);
        run(&mut *node, Some(book(&[(99.0, 1.0)], &[(101.0, 1.0)])));
        let mut lost = book(&[(99.0, 1.0)], &[(101.0, 1.0)]);
        lost.invalidate();
        assert_eq!(run(&mut *node, Some(lost)).status, Status::Stale);
    }

    #[test]
    fn microprice_leans_to_the_thin_side() {
        let mut node = Microprice::build(&NoParams {}, &instance()).unwrap();
        // 3 on the bid, 1 on the ask: the ask is about to go, price up.
        let out = record(&run(
            &mut *node,
            Some(book(&[(100.0, 3.0)], &[(102.0, 1.0)])),
        ));
        close(out[0], 101.0);
        close(out[1], (100.0 * 1.0 + 102.0 * 3.0) / 4.0);
        close(out[2], 0.5);
    }

    #[test]
    fn depth_sums_value_per_band() {
        let params = BookDepthParams {
            bands_bps: vec![10.0, 100.0],
        };
        let mut node = BookDepth::build(&params, &instance()).unwrap();
        assert_eq!(
            node.schema(),
            Schema::record([
                "bid_10bps",
                "ask_10bps",
                "imbalance_10bps",
                "bid_100bps",
                "ask_100bps",
                "imbalance_100bps"
            ])
        );
        // Mid 1000: 10 bps is 999..1001, 100 bps is 990..1010.
        let b = book(
            &[(999.5, 1.0), (995.0, 2.0), (980.0, 50.0)],
            &[(1000.5, 1.0), (1009.0, 1.0)],
        );
        let out = record(&run(&mut *node, Some(b)));
        close(out[0], 999.5);
        close(out[1], 1000.5);
        close(out[3], 999.5 + 1990.0);
        close(out[4], 1000.5 + 1009.0);
        close(out[5], (2989.5 - 2009.5) / (2989.5 + 2009.5));
    }

    #[test]
    fn bands_must_rise() {
        let params = BookDepthParams {
            bands_bps: vec![50.0, 10.0],
        };
        assert!(BookDepth::build(&params, &instance()).is_err());
    }

    fn instance() -> Instance {
        Instance {
            key: "binance:spot:BTCUSDT".into(),
            venues: Vec::new(),
            names: Vec::new(),
            interval: None,
            every_ms: None,
        }
    }
}
