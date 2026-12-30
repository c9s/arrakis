//! `depth_ratio`: quantity bid over quantity asked, over the best levels.

use arrakis_feature::{
    BoxError, Channel, Ctx, FeatureKind, Input, Instance, Node, Output, Schema, Shape, Value,
};
use arrakis_types::{Decimal, PriceLevel, Timestamp};
use serde::Deserialize;

struct DepthRatio;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    /// Levels of each side to add up.
    levels: usize,
}

struct Ratio {
    levels: usize,
    seen: bool,
}

impl FeatureKind for DepthRatio {
    const NAME: &'static str = "depth_ratio";
    const DESCRIPTION: &'static str = "Bid quantity over ask quantity in the best levels";
    const SHAPE: Shape = Shape::Market(Channel::Depth);
    type Params = Params;

    fn build(params: &Params, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if params.levels == 0 {
            return Err("levels must be above 0".into());
        }
        Ok(Box::new(Ratio {
            levels: params.levels,
            seen: false,
        }))
    }
}

impl Node for Ratio {
    fn schema(&self) -> Schema {
        Schema::Scalar
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        matches!(input, Input::Book(_))
    }

    fn compute(&mut self, ctx: &Ctx<'_>, _: Timestamp) -> Output {
        let sum = |side: &mut dyn Iterator<Item = PriceLevel>| -> Decimal {
            side.take(self.levels).map(|l| l.quantity.get()).sum()
        };
        let sums = ctx
            .book(0)
            .filter(|b| b.is_synced())
            .map(|b| (sum(&mut b.bids()), sum(&mut b.asks())));
        match sums {
            Some((bid, ask)) if !ask.is_zero() => {
                self.seen = true;
                let ratio = f64::try_from(bid / ask).unwrap_or(f64::NAN);
                Output::ready(Value::Scalar(ratio))
            }
            _ if self.seen => Output::stale(),
            _ => Output::warming(),
        }
    }
}

arrakis_feature::register_feature!(DepthRatio);
