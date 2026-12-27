//! Technical indicators of one market's closed klines, updated as each
//! closes.

use std::collections::VecDeque;

use arrakis_indicator::{Bar, Ema as EmaIndicator, Indicator, Rma, Sma as SmaIndicator};
use arrakis_types::Timestamp;
use serde::Deserialize;

use super::klines::WindowParams;
use super::refuse;
use crate::node::{BoxError, Channel, Ctx, FeatureKind, Input, Instance, Node, Shape};
use crate::register_feature;
use crate::value::{Output, Schema, Value};

/// Bars of a kline input, or nothing for any other input.
fn bar(input: Input<'_>) -> Option<Bar> {
    match input {
        Input::KLine(kline) => Some(Bar::from(kline)),
        _ => None,
    }
}

/// The last `n` bars, oldest first.
struct Bars {
    n: usize,
    bars: VecDeque<Bar>,
}

impl Bars {
    fn new(n: usize) -> Self {
        Self {
            n,
            bars: VecDeque::with_capacity(n + 1),
        }
    }

    fn push(&mut self, bar: Bar) {
        self.bars.push_back(bar);
        if self.bars.len() > self.n {
            self.bars.pop_front();
        }
    }

    fn full(&self) -> bool {
        self.bars.len() == self.n
    }
}

fn check_window(window: usize) -> Result<(), BoxError> {
    if (1..=10_000).contains(&window) {
        Ok(())
    } else {
        Err(refuse("window must be 1 to 10000 klines"))
    }
}

fn bars_per_year(instance: &Instance, kind: &str) -> Result<f64, BoxError> {
    let interval = instance
        .interval
        .ok_or_else(|| refuse(format!("{kind} reads klines: give `interval`")))?;
    Ok(365.0 * 86_400.0 / interval.seconds() as f64)
}

/// Simple moving average of closes.
pub struct Sma;

struct SmaNode(SmaIndicator);

impl FeatureKind for Sma {
    const NAME: &'static str = "sma";
    const DESCRIPTION: &'static str = "Simple moving average of closes";
    const SHAPE: Shape = Shape::Market(Channel::KLine);
    type Params = WindowParams;

    fn build(params: &WindowParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        check_window(params.window)?;
        Ok(Box::new(SmaNode(SmaIndicator::new(params.window))))
    }
}

impl Node for SmaNode {
    fn schema(&self) -> Schema {
        Schema::Scalar
    }

    fn warmup(&self) -> usize {
        self.0.window()
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        bar(input).map(|b| self.0.update(b.close)).is_some()
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        match self.0.value() {
            Some(x) => Output::ready(Value::Scalar(x)),
            None => Output::warming(),
        }
    }
}

/// Relative strength index (Wilder): 100 − 100 / (1 + average gain /
/// average loss) over `window` closes (14 by default), 0 to 100.
pub struct Rsi;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RsiParams {
    #[serde(default = "default_rsi")]
    pub window: usize,
}

fn default_rsi() -> usize {
    14
}

struct RsiNode {
    window: usize,
    gain: Rma,
    loss: Rma,
    prev: Option<f64>,
}

impl FeatureKind for Rsi {
    const NAME: &'static str = "rsi";
    const DESCRIPTION: &'static str = "Relative strength index of closes (Wilder), 0 to 100";
    const SHAPE: Shape = Shape::Market(Channel::KLine);
    type Params = RsiParams;

    fn build(params: &RsiParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        check_window(params.window)?;
        Ok(Box::new(RsiNode {
            window: params.window,
            gain: Rma::new(params.window),
            loss: Rma::new(params.window),
            prev: None,
        }))
    }
}

impl Node for RsiNode {
    fn schema(&self) -> Schema {
        Schema::Scalar
    }

    fn warmup(&self) -> usize {
        self.window * 4
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        let Some(b) = bar(input) else {
            return false;
        };
        if let Some(prev) = self.prev {
            let change = b.close - prev;
            self.gain.update(change.max(0.0));
            self.loss.update((-change).max(0.0));
        }
        self.prev = Some(b.close);
        true
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        match (self.gain.value(), self.loss.value()) {
            (Some(g), Some(l)) => Output::ready(Value::Scalar(if l == 0.0 {
                if g == 0.0 { 50.0 } else { 100.0 }
            } else {
                100.0 - 100.0 / (1.0 + g / l)
            })),
            _ => Output::warming(),
        }
    }
}

/// MACD: EMA(`fast`) − EMA(`slow`) of closes, its EMA(`signal`), and the
/// difference (histogram). 12, 26, 9 by default.
pub struct Macd;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MacdParams {
    #[serde(default = "default_fast")]
    pub fast: usize,
    #[serde(default = "default_slow")]
    pub slow: usize,
    #[serde(default = "default_signal")]
    pub signal: usize,
}

fn default_fast() -> usize {
    12
}

fn default_slow() -> usize {
    26
}

fn default_signal() -> usize {
    9
}

struct MacdNode {
    fast: EmaIndicator,
    slow: EmaIndicator,
    signal: EmaIndicator,
}

impl FeatureKind for Macd {
    const NAME: &'static str = "macd";
    const DESCRIPTION: &'static str =
        "MACD of closes: fast EMA minus slow EMA, its signal EMA, and the histogram";
    const SHAPE: Shape = Shape::Market(Channel::KLine);
    type Params = MacdParams;

    fn build(p: &MacdParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        for w in [p.fast, p.slow, p.signal] {
            check_window(w)?;
        }
        if p.fast >= p.slow {
            return Err(refuse("fast must be below slow"));
        }
        Ok(Box::new(MacdNode {
            fast: EmaIndicator::new(p.fast),
            slow: EmaIndicator::new(p.slow),
            signal: EmaIndicator::new(p.signal),
        }))
    }
}

impl Node for MacdNode {
    fn schema(&self) -> Schema {
        Schema::record(["macd", "signal", "histogram"])
    }

    fn warmup(&self) -> usize {
        (self.slow.window() + self.signal.window()) * 3
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        let Some(b) = bar(input) else {
            return false;
        };
        let fast = self.fast.update(b.close);
        let slow = self.slow.update(b.close);
        if let (Some(f), Some(s)) = (fast, slow) {
            self.signal.update(f - s);
        }
        true
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        match (self.fast.value(), self.slow.value(), self.signal.value()) {
            (Some(f), Some(s), Some(signal)) => {
                let macd = f - s;
                Output::ready(Value::Record(vec![macd, signal, macd - signal].into()))
            }
            _ => Output::warming(),
        }
    }
}

/// Bollinger bands over `window` closes (20 by default): the average, the
/// bands `k` (2 by default) standard deviations either side, their width in
/// bps of the average, and where the close sits between them (`%b`: 0 at
/// the lower band, 1 at the upper).
pub struct Bollinger;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BollingerParams {
    #[serde(default = "default_bollinger")]
    pub window: usize,
    #[serde(default = "default_k")]
    pub k: f64,
}

fn default_bollinger() -> usize {
    20
}

fn default_k() -> f64 {
    2.0
}

struct BollingerNode {
    k: f64,
    closes: Bars,
}

impl FeatureKind for Bollinger {
    const NAME: &'static str = "bollinger";
    const DESCRIPTION: &'static str =
        "Bollinger bands of closes: average, upper and lower band, width in bps, %b";
    const SHAPE: Shape = Shape::Market(Channel::KLine);
    type Params = BollingerParams;

    fn build(p: &BollingerParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        check_window(p.window)?;
        if p.window < 2 {
            return Err(refuse("window must be 2 or more"));
        }
        if !(p.k.is_finite() && p.k > 0.0) {
            return Err(refuse("k must be above 0"));
        }
        Ok(Box::new(BollingerNode {
            k: p.k,
            closes: Bars::new(p.window),
        }))
    }
}

impl Node for BollingerNode {
    fn schema(&self) -> Schema {
        Schema::record(["mid", "upper", "lower", "width_bps", "percent_b"])
    }

    fn warmup(&self) -> usize {
        self.closes.n
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        bar(input).map(|b| self.closes.push(b)).is_some()
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        if !self.closes.full() {
            return Output::warming();
        }
        let n = self.closes.bars.len() as f64;
        let mean = self.closes.bars.iter().map(|b| b.close).sum::<f64>() / n;
        let sd = (self
            .closes
            .bars
            .iter()
            .map(|b| (b.close - mean).powi(2))
            .sum::<f64>()
            / n)
            .sqrt();
        let (upper, lower) = (mean + self.k * sd, mean - self.k * sd);
        let close = self.closes.bars.back().expect("full").close;
        let percent_b = if upper > lower {
            (close - lower) / (upper - lower)
        } else {
            0.5
        };
        Output::ready(Value::Record(
            vec![mean, upper, lower, (upper - lower) / mean * 1e4, percent_b].into(),
        ))
    }
}

/// Log returns of the close over each of `windows` klines (1, 5, 15, 60 by
/// default), in bps: `r_<n>`.
pub struct Returns;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReturnsParams {
    #[serde(default = "default_returns")]
    pub windows: Vec<usize>,
}

fn default_returns() -> Vec<usize> {
    vec![1, 5, 15, 60]
}

struct ReturnsNode {
    windows: Vec<usize>,
    closes: Bars,
}

impl FeatureKind for Returns {
    const NAME: &'static str = "returns";
    const DESCRIPTION: &'static str =
        "Log returns of the close over several numbers of klines, in bps";
    const SHAPE: Shape = Shape::Market(Channel::KLine);
    type Params = ReturnsParams;

    fn build(p: &ReturnsParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        let w = &p.windows;
        if w.is_empty() || w.windows(2).any(|x| x[0] >= x[1]) {
            return Err(refuse(
                "windows: give rising numbers of klines, like [1, 5, 15]",
            ));
        }
        for &n in w {
            check_window(n)?;
        }
        let longest = *w.last().expect("not empty");
        Ok(Box::new(ReturnsNode {
            windows: w.clone(),
            closes: Bars::new(longest + 1),
        }))
    }
}

impl Node for ReturnsNode {
    fn schema(&self) -> Schema {
        Schema::record(self.windows.iter().map(|n| format!("r_{n}")))
    }

    fn warmup(&self) -> usize {
        self.closes.n
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        bar(input).map(|b| self.closes.push(b)).is_some()
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        let bars = &self.closes.bars;
        let len = bars.len();
        if len < 2 {
            return Output::warming();
        }
        let last = bars[len - 1].close;
        let values: Vec<f64> = self
            .windows
            .iter()
            .map(|&n| match len.checked_sub(n + 1) {
                Some(i) if bars[i].close > 0.0 && last > 0.0 => (last / bars[i].close).ln() * 1e4,
                _ => f64::NAN,
            })
            .collect();
        if !self.closes.full() {
            // The shorter windows are known already; the record says
            // warming until every one is.
            return Output {
                status: crate::value::Status::Warming,
                value: Some(Value::Record(values.into())),
            };
        }
        Output::ready(Value::Record(values.into()))
    }
}

/// Volatility from each kline's range over `window` klines, annualized:
/// Parkinson (high/low), Garman-Klass (open/high/low/close) and
/// Rogers-Satchell (drift-free). More efficient than close-to-close.
pub struct RangeVol;

struct RangeVolNode {
    bars_per_year: f64,
    bars: Bars,
}

impl FeatureKind for RangeVol {
    const NAME: &'static str = "range_vol";
    const DESCRIPTION: &'static str =
        "Annualized volatility from kline ranges: Parkinson, Garman-Klass, Rogers-Satchell";
    const SHAPE: Shape = Shape::Market(Channel::KLine);
    type Params = WindowParams;

    fn build(params: &WindowParams, instance: &Instance) -> Result<Box<dyn Node>, BoxError> {
        check_window(params.window)?;
        Ok(Box::new(RangeVolNode {
            bars_per_year: bars_per_year(instance, Self::NAME)?,
            bars: Bars::new(params.window),
        }))
    }
}

impl Node for RangeVolNode {
    fn schema(&self) -> Schema {
        Schema::record(["parkinson", "garman_klass", "rogers_satchell"])
    }

    fn warmup(&self) -> usize {
        self.bars.n
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        bar(input)
            .filter(|b| b.open > 0.0 && b.high > 0.0 && b.low > 0.0 && b.close > 0.0)
            .map(|b| self.bars.push(b))
            .is_some()
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        if !self.bars.full() {
            return Output::warming();
        }
        let n = self.bars.bars.len() as f64;
        let (mut park, mut gk, mut rs) = (0.0, 0.0, 0.0);
        for b in &self.bars.bars {
            let hl = (b.high / b.low).ln();
            let co = (b.close / b.open).ln();
            let hc = (b.high / b.close).ln();
            let ho = (b.high / b.open).ln();
            let lc = (b.low / b.close).ln();
            let lo = (b.low / b.open).ln();
            park += hl * hl;
            gk += 0.5 * hl * hl - (2.0 * std::f64::consts::LN_2 - 1.0) * co * co;
            rs += hc * ho + lc * lo;
        }
        let year = self.bars_per_year;
        let annual = |var_per_bar: f64| (var_per_bar.max(0.0) * year).sqrt();
        Output::ready(Value::Record(
            vec![
                annual(park / (4.0 * std::f64::consts::LN_2 * n)),
                annual(gk / n),
                annual(rs / n),
            ]
            .into(),
        ))
    }
}

/// Volume-weighted average of the typical price ((high + low + close) / 3)
/// over `window` klines, and the last close against it in bps. Null while
/// the window has no volume.
pub struct KLineVwap;

struct KLineVwapNode {
    bars: Bars,
}

impl FeatureKind for KLineVwap {
    const NAME: &'static str = "kline_vwap";
    const DESCRIPTION: &'static str =
        "Volume-weighted average price over a window of klines, and the close against it in bps";
    const SHAPE: Shape = Shape::Market(Channel::KLine);
    type Params = WindowParams;

    fn build(params: &WindowParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        check_window(params.window)?;
        Ok(Box::new(KLineVwapNode {
            bars: Bars::new(params.window),
        }))
    }
}

impl Node for KLineVwapNode {
    fn schema(&self) -> Schema {
        Schema::record(["vwap", "close_bps"])
    }

    fn warmup(&self) -> usize {
        self.bars.n
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        bar(input).map(|b| self.bars.push(b)).is_some()
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        if !self.bars.full() {
            return Output::warming();
        }
        let (value, volume) = self.bars.bars.iter().fold((0.0, 0.0), |(v, q), b| {
            (
                v + (b.high + b.low + b.close) / 3.0 * b.volume,
                q + b.volume,
            )
        });
        let vwap = if volume > 0.0 {
            value / volume
        } else {
            f64::NAN
        };
        let close = self.bars.bars.back().expect("full").close;
        Output::ready(Value::Record(vec![vwap, (close / vwap - 1.0) * 1e4].into()))
    }
}

/// Stochastic oscillator: where the close sits in the high-low range of
/// the last `window` klines (`k`, 0 to 100; 14 by default), and its
/// `smooth`-kline average (`d`; 3 by default).
pub struct Stochastic;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StochasticParams {
    #[serde(default = "default_rsi")]
    pub window: usize,
    #[serde(default = "default_smooth")]
    pub smooth: usize,
}

fn default_smooth() -> usize {
    3
}

struct StochasticNode {
    bars: Bars,
    d: SmaIndicator,
    k: Option<f64>,
}

impl FeatureKind for Stochastic {
    const NAME: &'static str = "stochastic";
    const DESCRIPTION: &'static str = "Stochastic oscillator: the close within the window's high-low range (%K) and its average (%D)";
    const SHAPE: Shape = Shape::Market(Channel::KLine);
    type Params = StochasticParams;

    fn build(p: &StochasticParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        check_window(p.window)?;
        check_window(p.smooth)?;
        Ok(Box::new(StochasticNode {
            bars: Bars::new(p.window),
            d: SmaIndicator::new(p.smooth),
            k: None,
        }))
    }
}

impl Node for StochasticNode {
    fn schema(&self) -> Schema {
        Schema::record(["k", "d"])
    }

    fn warmup(&self) -> usize {
        self.bars.n + self.d.window()
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        let Some(b) = bar(input) else {
            return false;
        };
        self.bars.push(b);
        if self.bars.full() {
            let (hi, lo) = self
                .bars
                .bars
                .iter()
                .fold((f64::NEG_INFINITY, f64::INFINITY), |(h, l), b| {
                    (h.max(b.high), l.min(b.low))
                });
            let k = if hi > lo {
                (b.close - lo) / (hi - lo) * 100.0
            } else {
                50.0
            };
            self.k = Some(k);
            self.d.update(k);
        }
        true
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        match (self.k, self.d.value()) {
            (Some(k), Some(d)) => Output::ready(Value::Record(vec![k, d].into())),
            _ => Output::warming(),
        }
    }
}

register_feature!(Sma);
register_feature!(Rsi);
register_feature!(Macd);
register_feature!(Bollinger);
register_feature!(Returns);
register_feature!(RangeVol);
register_feature!(KLineVwap);
register_feature!(Stochastic);

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrakis_types::{Amount, ExchangeId, Interval, KLine, Price, Quantity, Symbol};
    use rust_decimal::Decimal;

    use super::*;
    use crate::kinds::test_util::close;
    use crate::value::Status;

    fn d(x: f64) -> Decimal {
        Decimal::try_from(x).unwrap()
    }

    fn ohlcv(minute: i64, o: f64, h: f64, l: f64, c: f64, v: f64) -> KLine {
        KLine {
            exchange: ExchangeId::Binance,
            symbol: Symbol::new("BTCUSDT"),
            interval: Interval::M1,
            start_time: Timestamp::from_millis(minute * 60_000),
            end_time: Timestamp::from_millis(minute * 60_000 + 59_999),
            open: Price::new(d(o)),
            high: Price::new(d(h)),
            low: Price::new(d(l)),
            close: Price::new(d(c)),
            volume: Quantity::new(d(v)),
            quote_volume: Amount::new(d(v * c)),
            trade_count: 1,
            closed: true,
        }
    }

    fn closes(node: &mut dyn Node, xs: &[f64]) {
        for (i, &x) in xs.iter().enumerate() {
            node.on_input(0, Input::KLine(&ohlcv(i as i64, x, x, x, x, 1.0)));
        }
    }

    fn compute(node: &mut dyn Node) -> Output {
        let books = HashMap::new();
        node.compute(
            &Ctx {
                books: &books,
                inputs: &[],
            },
            Timestamp::from_millis(0),
        )
    }

    fn record(out: &Output) -> Vec<f64> {
        match &out.value {
            Some(Value::Record(v)) => v.to_vec(),
            other => panic!("not a record: {other:?} ({:?})", out.status),
        }
    }

    fn instance() -> Instance {
        Instance {
            key: "binance:spot:BTCUSDT".into(),
            venues: Vec::new(),
            names: Vec::new(),
            interval: Some(Interval::M1),
            every_ms: None,
        }
    }

    #[test]
    fn sma_of_the_last_closes() {
        let mut node = Sma::build(&WindowParams { window: 3 }, &instance()).unwrap();
        closes(&mut *node, &[1.0, 2.0]);
        assert_eq!(compute(&mut *node).status, Status::Warming);
        closes(&mut *node, &[3.0, 6.0]);
        let Some(Value::Scalar(x)) = compute(&mut *node).value else {
            panic!()
        };
        close(x, (2.0 + 3.0 + 6.0) / 3.0);
    }

    #[test]
    fn rsi_only_up_is_100_and_balanced_is_50() {
        let mut node = Rsi::build(&RsiParams { window: 2 }, &instance()).unwrap();
        closes(&mut *node, &[1.0, 2.0, 3.0, 4.0]);
        let Some(Value::Scalar(x)) = compute(&mut *node).value else {
            panic!()
        };
        close(x, 100.0);
        let mut node = Rsi::build(&RsiParams { window: 2 }, &instance()).unwrap();
        closes(&mut *node, &[1.0, 2.0, 1.0, 2.0, 1.0]);
        let Some(Value::Scalar(x)) = compute(&mut *node).value else {
            panic!()
        };
        assert!(x > 0.0 && x < 100.0, "{x}");
    }

    #[test]
    fn macd_is_zero_on_a_flat_series() {
        let p = MacdParams {
            fast: 2,
            slow: 3,
            signal: 2,
        };
        let mut node = Macd::build(&p, &instance()).unwrap();
        closes(&mut *node, &[5.0; 10]);
        let out = record(&compute(&mut *node));
        for x in out {
            close(x, 0.0);
        }
        let bad = MacdParams {
            fast: 3,
            slow: 3,
            signal: 2,
        };
        assert!(Macd::build(&bad, &instance()).is_err());
    }

    #[test]
    fn bollinger_bands_and_percent_b() {
        let p = BollingerParams { window: 4, k: 1.0 };
        let mut node = Bollinger::build(&p, &instance()).unwrap();
        closes(&mut *node, &[1.0, 3.0, 1.0, 3.0]);
        let out = record(&compute(&mut *node));
        // Mean 2, population sd 1.
        close(out[0], 2.0);
        close(out[1], 3.0);
        close(out[2], 1.0);
        close(out[3], 1e4);
        close(out[4], 1.0);
    }

    #[test]
    fn returns_over_each_window() {
        let p = ReturnsParams {
            windows: vec![1, 2],
        };
        let mut node = Returns::build(&p, &instance()).unwrap();
        closes(&mut *node, &[100.0, 110.0]);
        let out = compute(&mut *node);
        assert_eq!(out.status, Status::Warming);
        let v = record(&out);
        close(v[0], 1.1f64.ln() * 1e4);
        assert!(v[1].is_nan());
        closes(&mut *node, &[121.0]);
        let v = record(&compute(&mut *node));
        // Minutes restart, but only the order of closes counts: 110, 121.
        close(v[0], 1.1f64.ln() * 1e4);
    }

    #[test]
    fn range_vol_of_identical_bars() {
        let mut node = RangeVol::build(&WindowParams { window: 2 }, &instance()).unwrap();
        for i in 0..2 {
            node.on_input(0, Input::KLine(&ohlcv(i, 100.0, 101.0, 99.0, 100.0, 1.0)));
        }
        let v = record(&compute(&mut *node));
        let hl = (101.0f64 / 99.0).ln();
        let year = 525_600.0f64;
        close(
            v[0],
            (hl * hl / (4.0 * std::f64::consts::LN_2) * year).sqrt(),
        );
        close(v[1], (0.5 * hl * hl * year).sqrt());
        let rs = (1.01f64).ln().powi(2) + (0.99f64).ln().powi(2);
        close(v[2], (rs * year).sqrt());
    }

    #[test]
    fn vwap_weights_by_volume() {
        let mut node = KLineVwap::build(&WindowParams { window: 2 }, &instance()).unwrap();
        node.on_input(0, Input::KLine(&ohlcv(0, 10.0, 10.0, 10.0, 10.0, 3.0)));
        node.on_input(0, Input::KLine(&ohlcv(1, 20.0, 20.0, 20.0, 20.0, 1.0)));
        let v = record(&compute(&mut *node));
        close(v[0], 12.5);
        close(v[1], (20.0 / 12.5 - 1.0) * 1e4);
    }

    #[test]
    fn stochastic_at_the_top_of_the_range() {
        let p = StochasticParams {
            window: 3,
            smooth: 1,
        };
        let mut node = Stochastic::build(&p, &instance()).unwrap();
        for (i, c) in [1.0, 2.0, 3.0].into_iter().enumerate() {
            node.on_input(0, Input::KLine(&ohlcv(i as i64, c, c, c, c, 1.0)));
        }
        let v = record(&compute(&mut *node));
        close(v[0], 100.0);
        close(v[1], 100.0);
    }
}
