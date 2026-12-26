//! Features of other features.

use std::collections::VecDeque;

use arrakis_types::Timestamp;
use serde::Deserialize;

use super::refuse;
use crate::node::{BoxError, Ctx, FeatureKind, Input, Instance, Node, Shape};
use crate::register_feature;
use crate::value::{Output, Schema, Status, Value};

/// How far the number it reads is from its average over the last `window`
/// samples, in standard deviations. It samples on its timer (1 s by
/// default), taking the number only while that feature is ready.
pub struct ZScore;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ZScoreParams {
    /// In samples.
    #[serde(default = "default_window")]
    pub window: usize,
}

fn default_window() -> usize {
    300
}

struct Z {
    window: usize,
    samples: VecDeque<f64>,
    latest: Option<f64>,
    status: Status,
    seen: bool,
}

impl FeatureKind for ZScore {
    const NAME: &'static str = "zscore";
    const DESCRIPTION: &'static str = "Another feature's number against its average over a window of samples, in standard deviations";
    const SHAPE: Shape = Shape::Feature;
    const EVERY_MS: Option<u64> = Some(1000);
    type Params = ZScoreParams;

    fn build(params: &ZScoreParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if params.window < 2 {
            return Err(refuse("window must be 2 or more"));
        }
        Ok(Box::new(Z {
            window: params.window,
            samples: VecDeque::with_capacity(params.window + 1),
            latest: None,
            status: Status::Warming,
            seen: false,
        }))
    }
}

impl Node for Z {
    fn schema(&self) -> Schema {
        Schema::Scalar
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        if let Input::Number(x, status) = input {
            self.latest = x;
            self.status = status;
        }
        true
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        let x = match (self.status, self.latest) {
            (Status::Ready, Some(x)) => x,
            _ if self.seen => return Output::stale(),
            _ => return Output::warming(),
        };
        self.samples.push_back(x);
        if self.samples.len() > self.window {
            self.samples.pop_front();
        }
        let n = self.samples.len();
        if n < self.window {
            return Output::warming();
        }
        self.seen = true;
        let mean = self.samples.iter().sum::<f64>() / n as f64;
        let sd =
            (self.samples.iter().map(|s| (s - mean).powi(2)).sum::<f64>() / (n - 1) as f64).sqrt();
        Output::ready(Value::Scalar(if sd > 0.0 { (x - mean) / sd } else { 0.0 }))
    }
}

register_feature!(ZScore);
