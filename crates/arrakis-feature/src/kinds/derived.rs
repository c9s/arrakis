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

/// The number a feature reads, as last published, and whether it may be
/// sampled: only while that feature is ready. Warming until the first
/// sample, stale after.
#[derive(Default)]
struct Reading {
    latest: Option<f64>,
    ready: bool,
    seen: bool,
}

impl Reading {
    /// Takes a [`Input::Number`]; true for any input (to be computed).
    fn on_input(&mut self, input: Input<'_>) -> bool {
        if let Input::Number(x, status) = input {
            self.latest = x;
            self.ready = status == Status::Ready;
        }
        true
    }

    fn sample(&mut self) -> Result<f64, Output> {
        match (self.ready, self.latest) {
            (true, Some(x)) => {
                self.seen = true;
                Ok(x)
            }
            _ if self.seen => Err(Output::stale()),
            _ => Err(Output::warming()),
        }
    }
}

fn mean_sd(xs: impl Iterator<Item = f64> + Clone) -> (f64, f64) {
    let (n, sum) = xs.clone().fold((0usize, 0.0), |(n, s), x| (n + 1, s + x));
    let mean = sum / n as f64;
    let var = xs.map(|x| (x - mean).powi(2)).sum::<f64>() / (n.max(2) - 1) as f64;
    (mean, var.sqrt())
}

/// Exponentially weighted mean and standard deviation of the number it
/// reads, decaying by time (`half_life_ms`), and how far the latest is
/// from the mean in standard deviations. Samples on its timer (1 s by
/// default); ready once a half-life has passed since the first sample.
pub struct Ewm;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EwmParams {
    pub half_life_ms: u64,
}

struct EwmNode {
    half_life: f64,
    reading: Reading,
    first: Option<i64>,
    last: i64,
    mean: f64,
    var: f64,
}

impl FeatureKind for Ewm {
    const NAME: &'static str = "ewm";
    const DESCRIPTION: &'static str = "Another feature's number: exponentially weighted mean, standard deviation and z-score, decaying by time";
    const SHAPE: Shape = Shape::Feature;
    const EVERY_MS: Option<u64> = Some(1000);
    type Params = EwmParams;

    fn build(params: &EwmParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if params.half_life_ms == 0 {
            return Err(refuse("half_life_ms must be above 0"));
        }
        Ok(Box::new(EwmNode {
            half_life: params.half_life_ms as f64,
            reading: Reading::default(),
            first: None,
            last: 0,
            mean: 0.0,
            var: 0.0,
        }))
    }
}

impl Node for EwmNode {
    fn schema(&self) -> Schema {
        Schema::record(["mean", "std", "z"])
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        self.reading.on_input(input)
    }

    fn compute(&mut self, _: &Ctx<'_>, now: Timestamp) -> Output {
        let x = match self.reading.sample() {
            Ok(x) => x,
            Err(out) => return out,
        };
        let t = now.as_millis();
        let Some(first) = self.first else {
            self.first = Some(t);
            self.last = t;
            self.mean = x;
            return Output::warming();
        };
        let dt = (t - self.last).max(0) as f64;
        self.last = t;
        let alpha = 1.0 - (-std::f64::consts::LN_2 * dt / self.half_life).exp();
        let diff = x - self.mean;
        let step = alpha * diff;
        self.mean += step;
        self.var = (1.0 - alpha) * (self.var + diff * step);
        if ((t - first) as f64) < self.half_life {
            return Output::warming();
        }
        let sd = self.var.sqrt();
        let z = if sd > 0.0 { (x - self.mean) / sd } else { 0.0 };
        Output::ready(Value::Record(vec![self.mean, sd, z].into()))
    }
}

/// Over the last `window` samples of the number it reads (on its timer, 1 s
/// by default): mean, sample standard deviation, min, max, the latest as a
/// z-score, and its rank (the share of the window below it, 0 to 1).
pub struct Rolling;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RollingParams {
    /// In samples.
    #[serde(default = "default_window")]
    pub window: usize,
}

struct RollingNode {
    window: usize,
    reading: Reading,
    samples: VecDeque<f64>,
}

impl FeatureKind for Rolling {
    const NAME: &'static str = "rolling";
    const DESCRIPTION: &'static str = "Another feature's number over a window of samples: mean, standard deviation, min, max, z-score, rank";
    const SHAPE: Shape = Shape::Feature;
    const EVERY_MS: Option<u64> = Some(1000);
    type Params = RollingParams;

    fn build(params: &RollingParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if !(2..=86_400).contains(&params.window) {
            return Err(refuse("window must be 2 to 86400 samples"));
        }
        Ok(Box::new(RollingNode {
            window: params.window,
            reading: Reading::default(),
            samples: VecDeque::with_capacity(params.window + 1),
        }))
    }
}

impl Node for RollingNode {
    fn schema(&self) -> Schema {
        Schema::record(["mean", "std", "min", "max", "z", "rank"])
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        self.reading.on_input(input)
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        let x = match self.reading.sample() {
            Ok(x) => x,
            Err(out) => return out,
        };
        self.samples.push_back(x);
        if self.samples.len() > self.window {
            self.samples.pop_front();
        }
        if self.samples.len() < self.window {
            return Output::warming();
        }
        let (mean, sd) = mean_sd(self.samples.iter().copied());
        let (mut min, mut max, mut below) = (f64::INFINITY, f64::NEG_INFINITY, 0usize);
        for &s in &self.samples {
            min = min.min(s);
            max = max.max(s);
            below += usize::from(s < x);
        }
        let z = if sd > 0.0 { (x - mean) / sd } else { 0.0 };
        let rank = below as f64 / (self.samples.len() - 1) as f64;
        Output::ready(Value::Record(vec![mean, sd, min, max, z, rank].into()))
    }
}

/// The number it reads against itself `lag` samples ago (on its timer, 1 s
/// by default): the difference, and the change in bps of the old value
/// (null when that was 0).
pub struct Change;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangeParams {
    /// In samples.
    #[serde(default = "default_lag")]
    pub lag: usize,
}

fn default_lag() -> usize {
    60
}

struct ChangeNode {
    lag: usize,
    reading: Reading,
    samples: VecDeque<f64>,
}

impl FeatureKind for Change {
    const NAME: &'static str = "change";
    const DESCRIPTION: &'static str =
        "Another feature's number against itself some samples ago: difference and bps";
    const SHAPE: Shape = Shape::Feature;
    const EVERY_MS: Option<u64> = Some(1000);
    type Params = ChangeParams;

    fn build(params: &ChangeParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if !(1..=86_400).contains(&params.lag) {
            return Err(refuse("lag must be 1 to 86400 samples"));
        }
        Ok(Box::new(ChangeNode {
            lag: params.lag,
            reading: Reading::default(),
            samples: VecDeque::with_capacity(params.lag + 2),
        }))
    }
}

impl Node for ChangeNode {
    fn schema(&self) -> Schema {
        Schema::record(["diff", "bps"])
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        self.reading.on_input(input)
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        let x = match self.reading.sample() {
            Ok(x) => x,
            Err(out) => return out,
        };
        self.samples.push_back(x);
        if self.samples.len() > self.lag + 1 {
            self.samples.pop_front();
        }
        if self.samples.len() <= self.lag {
            return Output::warming();
        }
        let old = self.samples[0];
        let bps = if old != 0.0 {
            (x - old) / old.abs() * 1e4
        } else {
            f64::NAN
        };
        Output::ready(Value::Record(vec![x - old, bps].into()))
    }
}

/// A signal from the number it reads, with hysteresis: 1 from when it
/// reaches `high` until it falls back to `exit_high` (default `high`), −1
/// from when it reaches `low` until it rises back to `exit_low` (default
/// `low`), 0 otherwise. Computed on input.
pub struct Threshold;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ThresholdParams {
    pub high: f64,
    pub low: f64,
    #[serde(default)]
    pub exit_high: Option<f64>,
    #[serde(default)]
    pub exit_low: Option<f64>,
}

struct ThresholdNode {
    high: f64,
    low: f64,
    exit_high: f64,
    exit_low: f64,
    reading: Reading,
    state: f64,
}

impl FeatureKind for Threshold {
    const NAME: &'static str = "threshold";
    const DESCRIPTION: &'static str = "Another feature's number as a signal: 1 above high, -1 below low, 0 between, with hysteresis";
    const SHAPE: Shape = Shape::Feature;
    type Params = ThresholdParams;

    fn build(p: &ThresholdParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        let exit_high = p.exit_high.unwrap_or(p.high);
        let exit_low = p.exit_low.unwrap_or(p.low);
        let all = [p.high, p.low, exit_high, exit_low];
        if all.iter().any(|x| !x.is_finite()) {
            return Err(refuse("thresholds must be numbers"));
        }
        if !(p.low < p.high && exit_high <= p.high && exit_low >= p.low && exit_low <= exit_high) {
            return Err(refuse(
                "give low < high, exit_high <= high, exit_low >= low and exit_low <= exit_high",
            ));
        }
        Ok(Box::new(ThresholdNode {
            high: p.high,
            low: p.low,
            exit_high,
            exit_low,
            reading: Reading::default(),
            state: 0.0,
        }))
    }
}

impl Node for ThresholdNode {
    fn schema(&self) -> Schema {
        Schema::Scalar
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        self.reading.on_input(input)
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        let x = match self.reading.sample() {
            Ok(x) => x,
            Err(out) => {
                self.state = 0.0;
                return out;
            }
        };
        self.state = if x >= self.high {
            1.0
        } else if x <= self.low {
            -1.0
        } else if (self.state > 0.0 && x <= self.exit_high)
            || (self.state < 0.0 && x >= self.exit_low)
        {
            0.0
        } else {
            self.state
        };
        Output::ready(Value::Scalar(self.state))
    }
}

register_feature!(Ewm);
register_feature!(Rolling);
register_feature!(Change);
register_feature!(Threshold);

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::kinds::test_util::close;

    fn instance() -> Instance {
        Instance {
            key: "k".into(),
            venues: Vec::new(),
            names: Vec::new(),
            interval: None,
            every_ms: None,
        }
    }

    /// Feeds `x` (ready) and computes at `t` ms.
    fn step(node: &mut dyn Node, x: f64, t: i64) -> Output {
        node.on_input(0, Input::Number(Some(x), Status::Ready));
        let books = HashMap::new();
        node.compute(
            &Ctx {
                books: &books,
                inputs: &[],
            },
            Timestamp::from_millis(t),
        )
    }

    fn record(out: &Output) -> Vec<f64> {
        match &out.value {
            Some(Value::Record(v)) => v.to_vec(),
            other => panic!("not a record: {other:?} ({:?})", out.status),
        }
    }

    fn scalar(out: &Output) -> f64 {
        match &out.value {
            Some(Value::Scalar(x)) => *x,
            other => panic!("not a scalar: {other:?} ({:?})", out.status),
        }
    }

    #[test]
    fn ewm_halves_the_distance_each_half_life() {
        let mut node = Ewm::build(&EwmParams { half_life_ms: 1000 }, &instance()).unwrap();
        assert_eq!(step(&mut *node, 0.0, 0).status, Status::Warming);
        let out = record(&step(&mut *node, 10.0, 1000));
        close(out[0], 5.0);
        let out = record(&step(&mut *node, 10.0, 2000));
        close(out[0], 7.5);
        assert!(out[1] > 0.0 && out[2] > 0.0);
    }

    #[test]
    fn rolling_stats_and_rank() {
        let mut node = Rolling::build(&RollingParams { window: 4 }, &instance()).unwrap();
        for (i, x) in [3.0, 1.0, 2.0].into_iter().enumerate() {
            assert_eq!(step(&mut *node, x, i as i64).status, Status::Warming);
        }
        let out = record(&step(&mut *node, 4.0, 3));
        close(out[0], 2.5);
        close(out[1], (5.0f64 / 3.0).sqrt());
        close(out[2], 1.0);
        close(out[3], 4.0);
        close(out[5], 1.0);
        // The window moves: 1, 2, 4, 0 -> 0 is the lowest.
        let out = record(&step(&mut *node, 0.0, 4));
        close(out[2], 0.0);
        close(out[5], 0.0);
    }

    #[test]
    fn change_against_lag_samples_ago() {
        let mut node = Change::build(&ChangeParams { lag: 2 }, &instance()).unwrap();
        step(&mut *node, 100.0, 0);
        assert_eq!(step(&mut *node, 101.0, 1).status, Status::Warming);
        let out = record(&step(&mut *node, 102.0, 2));
        close(out[0], 2.0);
        close(out[1], 200.0);
    }

    #[test]
    fn threshold_holds_until_its_exit() {
        let params = ThresholdParams {
            high: 2.0,
            low: -2.0,
            exit_high: Some(0.5),
            exit_low: None,
        };
        let mut node = Threshold::build(&params, &instance()).unwrap();
        let seq = [
            (0.0, 0.0),
            (2.5, 1.0),
            (1.0, 1.0),
            (0.4, 0.0),
            (-2.0, -1.0),
            (-1.9, 0.0),
        ];
        for (i, (x, want)) in seq.into_iter().enumerate() {
            close(scalar(&step(&mut *node, x, i as i64)), want);
        }
        let bad = ThresholdParams {
            high: 1.0,
            low: 2.0,
            exit_high: None,
            exit_low: None,
        };
        assert!(Threshold::build(&bad, &instance()).is_err());
    }

    #[test]
    fn a_reading_not_ready_is_warming_then_stale() {
        let mut node = Rolling::build(&RollingParams { window: 2 }, &instance()).unwrap();
        node.on_input(0, Input::Number(None, Status::Warming));
        let books = HashMap::new();
        let ctx = Ctx {
            books: &books,
            inputs: &[],
        };
        assert_eq!(
            node.compute(&ctx, Timestamp::from_millis(0)).status,
            Status::Warming
        );
        step(&mut *node, 1.0, 1);
        node.on_input(0, Input::Number(Some(1.0), Status::Stale));
        assert_eq!(
            node.compute(&ctx, Timestamp::from_millis(2)).status,
            Status::Stale
        );
    }
}
