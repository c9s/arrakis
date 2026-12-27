//! Features of one market's closed klines, updated as each closes.

use std::collections::VecDeque;

use arrakis_indicator::{Atr as AtrIndicator, Bar, Ema as EmaIndicator, Indicator, to_f64};
use arrakis_types::Timestamp;
use serde::Deserialize;

use super::refuse;
use crate::node::{BoxError, Channel, Ctx, FeatureKind, Input, Instance, Node, Shape};
use crate::register_feature;
use crate::value::{Output, Schema, Value};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WindowParams {
    /// In klines.
    pub window: usize,
}

/// Standard deviation of log returns close to close over the last `window`
/// klines, per bar and annualized (× √(bars in 365 days)).
pub struct RealizedVol;

struct Vol {
    window: usize,
    bars_per_year: f64,
    prev_close: Option<f64>,
    returns: VecDeque<f64>,
}

impl FeatureKind for RealizedVol {
    const NAME: &'static str = "realized_vol";
    const DESCRIPTION: &'static str =
        "Standard deviation of log returns over a window of klines, per bar and annualized";
    const SHAPE: Shape = Shape::Market(Channel::KLine);
    type Params = WindowParams;

    fn build(params: &WindowParams, instance: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if params.window < 2 {
            return Err(refuse("window must be 2 or more"));
        }
        let interval = instance
            .interval
            .ok_or_else(|| refuse("realized_vol reads klines: give `interval`"))?;
        Ok(Box::new(Vol {
            window: params.window,
            bars_per_year: 365.0 * 86_400.0 / interval.seconds() as f64,
            prev_close: None,
            returns: VecDeque::with_capacity(params.window + 1),
        }))
    }
}

impl Node for Vol {
    fn schema(&self) -> Schema {
        Schema::record(["per_bar", "annualized"])
    }

    fn warmup(&self) -> usize {
        self.window + 1
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        let Input::KLine(kline) = input else {
            return false;
        };
        let close = to_f64(kline.close);
        if let Some(prev) = self.prev_close.filter(|p| *p > 0.0)
            && close > 0.0
        {
            self.returns.push_back((close / prev).ln());
            if self.returns.len() > self.window {
                self.returns.pop_front();
            }
        }
        self.prev_close = Some(close);
        true
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        let n = self.returns.len();
        if n < self.window {
            return Output::warming();
        }
        let mean = self.returns.iter().sum::<f64>() / n as f64;
        let var = self.returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n - 1) as f64;
        let per_bar = var.sqrt();
        Output::ready(Value::Record(
            vec![per_bar, per_bar * self.bars_per_year.sqrt()].into(),
        ))
    }
}

/// Exponential moving average of closes (seeded with the simple average of
/// the first `window`).
pub struct Ema;

struct EmaNode {
    ema: EmaIndicator,
}

impl FeatureKind for Ema {
    const NAME: &'static str = "ema";
    const DESCRIPTION: &'static str = "Exponential moving average of closes";
    const SHAPE: Shape = Shape::Market(Channel::KLine);
    type Params = WindowParams;

    fn build(params: &WindowParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if params.window == 0 {
            return Err(refuse("window must be above 0"));
        }
        Ok(Box::new(EmaNode {
            ema: EmaIndicator::new(params.window),
        }))
    }
}

impl Node for EmaNode {
    fn schema(&self) -> Schema {
        Schema::Scalar
    }

    /// Three windows, so the seed has mostly worn off.
    fn warmup(&self) -> usize {
        self.ema.window() * 3
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        let Input::KLine(kline) = input else {
            return false;
        };
        self.ema.update(to_f64(kline.close));
        true
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        match self.ema.value() {
            Some(x) => Output::ready(Value::Scalar(x)),
            None => Output::warming(),
        }
    }
}

/// Average true range (Wilder), and the same in bps of the last close.
pub struct Atr;

struct AtrNode {
    window: usize,
    atr: AtrIndicator,
    close: f64,
}

impl FeatureKind for Atr {
    const NAME: &'static str = "atr";
    const DESCRIPTION: &'static str = "Average true range, and in bps of the close";
    const SHAPE: Shape = Shape::Market(Channel::KLine);
    type Params = WindowParams;

    fn build(params: &WindowParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if params.window == 0 {
            return Err(refuse("window must be above 0"));
        }
        Ok(Box::new(AtrNode {
            window: params.window,
            atr: AtrIndicator::new(params.window),
            close: f64::NAN,
        }))
    }
}

impl Node for AtrNode {
    fn schema(&self) -> Schema {
        Schema::record(["atr", "bps"])
    }

    fn warmup(&self) -> usize {
        self.window * 3
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        let Input::KLine(kline) = input else {
            return false;
        };
        let bar = Bar::from(kline);
        self.close = bar.close;
        self.atr.update(bar);
        true
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        match self.atr.value() {
            Some(atr) => Output::ready(Value::Record(vec![atr, atr / self.close * 1e4].into())),
            None => Output::warming(),
        }
    }
}

register_feature!(RealizedVol);
register_feature!(Ema);
register_feature!(Atr);

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrakis_types::{Amount, ExchangeId, Interval, KLine, Price, Quantity, Symbol};
    use rust_decimal::Decimal;

    use super::*;
    use crate::kinds::test_util::close;
    use crate::value::Status;

    pub(crate) fn kline(minute: i64, close: f64) -> KLine {
        let p = Price::new(Decimal::try_from(close).unwrap());
        KLine {
            exchange: ExchangeId::Binance,
            symbol: Symbol::new("BTCUSDT"),
            interval: Interval::M1,
            start_time: Timestamp::from_millis(minute * 60_000),
            end_time: Timestamp::from_millis(minute * 60_000 + 59_999),
            open: p,
            high: p,
            low: p,
            close: p,
            volume: Quantity::new(Decimal::ONE),
            quote_volume: Amount::new(Decimal::ONE),
            trade_count: 1,
            closed: true,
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

    #[test]
    fn realized_vol_of_alternating_returns() {
        let instance = Instance {
            key: "k".into(),
            venues: Vec::new(),
            names: Vec::new(),
            interval: Some(Interval::M1),
            every_ms: None,
        };
        let mut node = RealizedVol::build(&WindowParams { window: 2 }, &instance).unwrap();
        assert_eq!(node.warmup(), 3);
        node.on_input(0, Input::KLine(&kline(0, 100.0)));
        node.on_input(0, Input::KLine(&kline(1, 110.0)));
        assert_eq!(compute(&mut *node).status, Status::Warming);
        node.on_input(0, Input::KLine(&kline(2, 100.0)));
        let Some(Value::Record(v)) = compute(&mut *node).value else {
            panic!()
        };
        // Returns ln(1.1) and −ln(1.1): mean 0, sample sd ln(1.1) × √2.
        let sd = 1.1f64.ln() * 2f64.sqrt();
        close(v[0], sd);
        close(v[1], sd * (525_600f64).sqrt());
    }

    #[test]
    fn ema_is_ready_after_its_window() {
        let instance = Instance {
            key: "k".into(),
            venues: Vec::new(),
            names: Vec::new(),
            interval: Some(Interval::M1),
            every_ms: None,
        };
        let mut node = Ema::build(&WindowParams { window: 2 }, &instance).unwrap();
        node.on_input(0, Input::KLine(&kline(0, 10.0)));
        assert_eq!(compute(&mut *node).status, Status::Warming);
        node.on_input(0, Input::KLine(&kline(1, 20.0)));
        let Some(Value::Scalar(x)) = compute(&mut *node).value else {
            panic!()
        };
        close(x, 15.0);
    }
}
