//! Features of one market's trades over a time window.

use std::collections::VecDeque;

use arrakis_types::{Side, Timestamp};
use serde::Deserialize;

use super::{f, refuse};
use crate::node::{BoxError, Channel, Ctx, FeatureKind, Input, Instance, Node, Shape};
use crate::register_feature;
use crate::value::{Output, Schema, Value};

/// Over the last `window_ms`: VWAP, volume, value bought and sold by
/// takers, `(bought − sold) / (bought + sold)`, trade count, and the value
/// of trades worth at least `large_notional` each, per side. On a timer (1 s
/// by default), since the window moves without trades.
pub struct TradeFlow;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TradeFlowParams {
    #[serde(default = "default_window")]
    pub window_ms: u64,
    /// In the quote currency.
    #[serde(default = "default_large")]
    pub large_notional: f64,
}

fn default_window() -> u64 {
    60_000
}

fn default_large() -> f64 {
    100_000.0
}

struct Trade {
    at: i64,
    quantity: f64,
    value: f64,
    buy: bool,
}

#[derive(Default)]
struct Sums {
    quantity: f64,
    value: f64,
    bought: f64,
    sold: f64,
    large_bought: f64,
    large_sold: f64,
}

impl Sums {
    fn add(&mut self, t: &Trade, large: f64, sign: f64) {
        self.quantity += sign * t.quantity;
        self.value += sign * t.value;
        let big = t.value >= large;
        match (t.buy, big) {
            (true, true) => {
                self.bought += sign * t.value;
                self.large_bought += sign * t.value;
            }
            (true, false) => self.bought += sign * t.value,
            (false, true) => {
                self.sold += sign * t.value;
                self.large_sold += sign * t.value;
            }
            (false, false) => self.sold += sign * t.value,
        }
    }
}

struct Flow {
    window: i64,
    large: f64,
    trades: VecDeque<Trade>,
    sums: Sums,
    /// When the node first computed: the window is full `window` later.
    since: Option<i64>,
    /// The feed dropped and no trade has come since.
    gap: bool,
}

impl FeatureKind for TradeFlow {
    const NAME: &'static str = "trade_flow";
    const DESCRIPTION: &'static str = "Over a time window: VWAP, volume, taker buy/sell value and imbalance, trade count, large trades";
    const SHAPE: Shape = Shape::Market(Channel::Trade);
    const EVERY_MS: Option<u64> = Some(1000);
    type Params = TradeFlowParams;

    fn build(params: &TradeFlowParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if params.window_ms == 0 {
            return Err(refuse("window_ms must be above 0"));
        }
        if !(params.large_notional.is_finite() && params.large_notional >= 0.0) {
            return Err(refuse("large_notional must be 0 or more"));
        }
        Ok(Box::new(Flow {
            window: params.window_ms as i64,
            large: params.large_notional,
            trades: VecDeque::new(),
            sums: Sums::default(),
            since: None,
            gap: false,
        }))
    }
}

impl Node for Flow {
    fn schema(&self) -> Schema {
        Schema::record([
            "vwap",
            "volume",
            "value",
            "bought",
            "sold",
            "imbalance",
            "trades",
            "large_bought",
            "large_sold",
        ])
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        match input {
            Input::Trade(trade) => {
                let price = f(trade.price.get());
                let quantity = f(trade.quantity.get());
                let t = Trade {
                    at: trade.traded_at.as_millis(),
                    quantity,
                    value: price * quantity,
                    buy: trade.taker_side == Side::Buy,
                };
                self.sums.add(&t, self.large, 1.0);
                self.trades.push_back(t);
                self.gap = false;
            }
            Input::Disconnected => self.gap = true,
            _ => {}
        }
        false
    }

    fn compute(&mut self, _: &Ctx<'_>, now: Timestamp) -> Output {
        let now = now.as_millis();
        let since = *self.since.get_or_insert(now);
        while self
            .trades
            .front()
            .is_some_and(|t| t.at <= now - self.window)
        {
            let t = self.trades.pop_front().expect("checked");
            self.sums.add(&t, self.large, -1.0);
        }
        if self.trades.is_empty() {
            // No drift left over from adding and taking away.
            self.sums = Sums::default();
        }
        if self.gap {
            return Output::stale();
        }
        if now - since < self.window {
            return Output::warming();
        }
        let s = &self.sums;
        let vwap = if s.quantity > 0.0 {
            s.value / s.quantity
        } else {
            f64::NAN
        };
        let imbalance = if s.value > 0.0 {
            (s.bought - s.sold) / s.value
        } else {
            f64::NAN
        };
        Output::ready(Value::Record(
            vec![
                vwap,
                s.quantity,
                s.value,
                s.bought,
                s.sold,
                imbalance,
                self.trades.len() as f64,
                s.large_bought,
                s.large_sold,
            ]
            .into(),
        ))
    }
}

register_feature!(TradeFlow);

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrakis_types::{Price, PublicTrade, Quantity, Symbol, TradeId};
    use rust_decimal::Decimal;

    use super::*;
    use crate::kinds::test_util::close;
    use crate::value::Status;

    fn trade(id: u64, at: i64, price: f64, qty: f64, side: Side) -> PublicTrade {
        PublicTrade {
            symbol: Symbol::new("BTCUSDT"),
            trade_id: TradeId::from(id),
            price: Price::new(Decimal::try_from(price).unwrap()),
            quantity: Quantity::new(Decimal::try_from(qty).unwrap()),
            taker_side: side,
            traded_at: Timestamp::from_millis(at),
        }
    }

    fn compute(node: &mut dyn Node, now: i64) -> Output {
        let books = HashMap::new();
        node.compute(
            &Ctx {
                books: &books,
                inputs: &[],
            },
            Timestamp::from_millis(now),
        )
    }

    #[test]
    fn sums_the_window_and_lets_old_trades_go() {
        let params = TradeFlowParams {
            window_ms: 1000,
            large_notional: 500.0,
        };
        let instance = Instance {
            key: "k".into(),
            venues: Vec::new(),
            names: Vec::new(),
            interval: None,
            every_ms: None,
        };
        let mut node = TradeFlow::build(&params, &instance).unwrap();
        assert_eq!(compute(&mut *node, 0).status, Status::Warming);
        node.on_input(0, Input::Trade(&trade(1, 100, 100.0, 1.0, Side::Buy)));
        node.on_input(0, Input::Trade(&trade(2, 900, 110.0, 5.0, Side::Sell)));
        let out = compute(&mut *node, 1000);
        let Some(Value::Record(v)) = out.value else {
            panic!("{out:?}")
        };
        close(v[0], (100.0 + 550.0) / 6.0);
        close(v[1], 6.0);
        close(v[3], 100.0);
        close(v[4], 550.0);
        close(v[5], (100.0 - 550.0) / 650.0);
        close(v[6], 2.0);
        close(v[7], 0.0);
        close(v[8], 550.0);
        // At 1100 the first trade (at 100) is out.
        let Some(Value::Record(v)) = compute(&mut *node, 1100).value else {
            panic!()
        };
        close(v[1], 5.0);
        close(v[6], 1.0);
        node.on_input(0, Input::Disconnected);
        assert_eq!(compute(&mut *node, 1200).status, Status::Stale);
        node.on_input(0, Input::Trade(&trade(3, 1250, 100.0, 1.0, Side::Buy)));
        assert_eq!(compute(&mut *node, 1300).status, Status::Ready);
    }
}
