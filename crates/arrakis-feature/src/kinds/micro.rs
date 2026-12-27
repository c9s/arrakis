//! Market microstructure: how the book and the trades move price.

use std::collections::VecDeque;

use arrakis_marketdata::OrderBook;
use arrakis_types::{PriceLevel, Side, Timestamp};
use serde::Deserialize;

use super::{f, refuse, usable};
use crate::node::{BoxError, Channel, Ctx, FeatureKind, Input, Instance, Node, Shape};
use crate::register_feature;
use crate::value::{Output, Schema, Status, Value};

/// `10k`, `2.5k`, `1m` for field names made from notionals.
fn human(x: f64) -> String {
    let (v, unit) = if x >= 1e9 {
        (x / 1e9, "b")
    } else if x >= 1e6 {
        (x / 1e6, "m")
    } else if x >= 1e3 {
        (x / 1e3, "k")
    } else {
        (x, "")
    };
    format!("{v}{unit}")
}

fn rising(xs: &[f64], what: &str) -> Result<(), BoxError> {
    if xs.is_empty()
        || xs.iter().any(|x| !(x.is_finite() && *x > 0.0))
        || xs.windows(2).any(|w| w[0] >= w[1])
    {
        return Err(refuse(format!("{what}: give rising numbers above 0")));
    }
    Ok(())
}

/// Order flow imbalance at the top of the book (Cont, Kukanov and Stoikov):
/// each book change adds the size that joined the best bid or left the best
/// ask, and takes away the opposite. Summed over `window_ms` (10 s by
/// default), in the base currency, and divided by the average top-of-book
/// size over the same changes (`normalized`), with the number of changes.
/// On a timer (1 s by default); a book out of sync starts over from its
/// next state.
pub struct Ofi;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OfiParams {
    #[serde(default = "default_ofi_window")]
    pub window_ms: u64,
}

fn default_ofi_window() -> u64 {
    10_000
}

#[derive(Clone, Copy)]
struct Top {
    bid: f64,
    bid_size: f64,
    ask: f64,
    ask_size: f64,
}

impl Top {
    fn of(book: &OrderBook) -> Option<Self> {
        if !book.is_synced() {
            return None;
        }
        let (b, a) = (book.best_bid()?, book.best_ask()?);
        Some(Self {
            bid: f(b.price.get()),
            bid_size: f(b.quantity.get()),
            ask: f(a.price.get()),
            ask_size: f(a.quantity.get()),
        })
    }

    /// The flow from `prev` to `self`.
    fn flow(&self, prev: &Top) -> f64 {
        let mut e = 0.0;
        if self.bid >= prev.bid {
            e += self.bid_size;
        }
        if self.bid <= prev.bid {
            e -= prev.bid_size;
        }
        if self.ask <= prev.ask {
            e -= self.ask_size;
        }
        if self.ask >= prev.ask {
            e += prev.ask_size;
        }
        e
    }
}

/// The changes of one compute period.
#[derive(Default, Clone, Copy)]
struct Bucket {
    at: i64,
    flow: f64,
    depth: f64,
    events: f64,
}

struct OfiNode {
    window: i64,
    prev: Option<Top>,
    pending: Bucket,
    buckets: VecDeque<Bucket>,
    since: Option<i64>,
    synced: bool,
    seen: bool,
}

impl FeatureKind for Ofi {
    const NAME: &'static str = "ofi";
    const DESCRIPTION: &'static str = "Order flow imbalance at the top of the book over a time window, raw and per top-of-book size";
    const SHAPE: Shape = Shape::Market(Channel::Depth);
    const EVERY_MS: Option<u64> = Some(1000);
    type Params = OfiParams;

    fn build(p: &OfiParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if p.window_ms == 0 {
            return Err(refuse("window_ms must be above 0"));
        }
        Ok(Box::new(OfiNode {
            window: p.window_ms as i64,
            prev: None,
            pending: Bucket::default(),
            buckets: VecDeque::new(),
            since: None,
            synced: false,
            seen: false,
        }))
    }
}

impl Node for OfiNode {
    fn schema(&self) -> Schema {
        Schema::record(["ofi", "normalized", "events"])
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        let Input::Book(book) = input else {
            return false;
        };
        let top = Top::of(book);
        self.synced = top.is_some();
        if let (Some(now), Some(prev)) = (top, self.prev) {
            self.pending.flow += now.flow(&prev);
            self.pending.depth += (now.bid_size + now.ask_size) / 2.0;
            self.pending.events += 1.0;
        }
        self.prev = top;
        true
    }

    fn compute(&mut self, _: &Ctx<'_>, now: Timestamp) -> Output {
        let t = now.as_millis();
        let mut bucket = std::mem::take(&mut self.pending);
        bucket.at = t;
        self.buckets.push_back(bucket);
        while self
            .buckets
            .front()
            .is_some_and(|b| b.at <= t - self.window)
        {
            self.buckets.pop_front();
        }
        if !self.synced {
            return if self.seen {
                Output::stale()
            } else {
                Output::warming()
            };
        }
        let since = *self.since.get_or_insert(t);
        if t - since < self.window {
            return Output::warming();
        }
        self.seen = true;
        let (flow, depth, events) = self.buckets.iter().fold((0.0, 0.0, 0.0), |(f, d, e), b| {
            (f + b.flow, d + b.depth, e + b.events)
        });
        let normalized = if depth > 0.0 {
            flow / (depth / events)
        } else {
            0.0
        };
        Output::ready(Value::Record(vec![flow, normalized, events].into()))
    }
}

/// What taking each of `notionals` (quote currency; 10k, 100k, 1m by
/// default) from the book costs against the mid, in bps, per side
/// (`buy_<n>_bps` sweeping the asks, `sell_<n>_bps` the bids). Null when
/// the book is not deep enough.
pub struct ImpactBps;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImpactParams {
    #[serde(default = "default_notionals")]
    pub notionals: Vec<f64>,
}

fn default_notionals() -> Vec<f64> {
    vec![10_000.0, 100_000.0, 1_000_000.0]
}

struct Impact {
    notionals: Vec<f64>,
    seen: bool,
}

impl FeatureKind for ImpactBps {
    const NAME: &'static str = "impact_bps";
    const DESCRIPTION: &'static str =
        "Cost of taking a notional from the book against the mid, in bps, per side and size";
    const SHAPE: Shape = Shape::Market(Channel::Depth);
    type Params = ImpactParams;

    fn build(p: &ImpactParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        rising(&p.notionals, "notionals")?;
        Ok(Box::new(Impact {
            notionals: p.notionals.clone(),
            seen: false,
        }))
    }
}

/// The average price of taking each notional from `levels`, in order;
/// NaN for those the levels cannot fill.
fn sweep(levels: impl Iterator<Item = PriceLevel>, notionals: &[f64]) -> Vec<f64> {
    let mut out = Vec::with_capacity(notionals.len());
    let (mut value, mut quantity) = (0.0, 0.0);
    let mut next = 0;
    for level in levels {
        let (p, q) = (f(level.price.get()), f(level.quantity.get()));
        let (mut lv, mut lq) = (p * q, q);
        while next < notionals.len() && value + lv >= notionals[next] {
            let need = notionals[next] - value;
            out.push(notionals[next] / (quantity + need / p));
            next += 1;
            // Later notionals continue from this one.
            value += need;
            quantity += need / p;
            lv -= need;
            lq -= need / p;
        }
        value += lv;
        quantity += lq;
        if next == notionals.len() {
            break;
        }
    }
    out.resize(notionals.len(), f64::NAN);
    out
}

impl Node for Impact {
    fn schema(&self) -> Schema {
        Schema::record(self.notionals.iter().flat_map(|n| {
            let n = human(*n);
            [format!("buy_{n}_bps"), format!("sell_{n}_bps")]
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
        let buys = sweep(book.asks(), &self.notionals);
        let sells = sweep(book.bids(), &self.notionals);
        let mut values = Vec::with_capacity(self.notionals.len() * 2);
        for (b, s) in buys.into_iter().zip(sells) {
            values.extend([(b / mid - 1.0) * 1e4, (1.0 - s / mid) * 1e4]);
        }
        Output::ready(Value::Record(values.into()))
    }
}

/// The shape of the top `levels` levels per side (10 by default):
/// the mid weighted by the size on the other side (`weighted_mid`, like the
/// microprice over more levels) and how far it leans from the mid in bps
/// (`skew_bps`), the imbalance of size over those levels, and each side's
/// slope: quote value per bp of distance to its last level counted.
pub struct BookShape;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BookShapeParams {
    #[serde(default = "default_levels")]
    pub levels: usize,
}

fn default_levels() -> usize {
    10
}

struct ShapeNode {
    levels: usize,
    seen: bool,
}

impl FeatureKind for BookShape {
    const NAME: &'static str = "book_shape";
    const DESCRIPTION: &'static str = "Top levels of the book: size-weighted mid and its skew in bps, size imbalance, each side's slope";
    const SHAPE: Shape = Shape::Market(Channel::Depth);
    type Params = BookShapeParams;

    fn build(p: &BookShapeParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if !(1..=1000).contains(&p.levels) {
            return Err(refuse("levels must be 1 to 1000"));
        }
        Ok(Box::new(ShapeNode {
            levels: p.levels,
            seen: false,
        }))
    }
}

/// Over the first `n` levels: total size, value, and the last price.
fn side(levels: impl Iterator<Item = PriceLevel>, n: usize) -> (f64, f64, f64) {
    let (mut size, mut value, mut last) = (0.0, 0.0, f64::NAN);
    for level in levels.take(n) {
        let (p, q) = (f(level.price.get()), f(level.quantity.get()));
        size += q;
        value += p * q;
        last = p;
    }
    (size, value, last)
}

impl Node for ShapeNode {
    fn schema(&self) -> Schema {
        Schema::record([
            "weighted_mid",
            "skew_bps",
            "imbalance",
            "bid_slope",
            "ask_slope",
        ])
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
        let (bq, bv, blast) = side(book.bids(), self.levels);
        let (aq, av, alast) = side(book.asks(), self.levels);
        let (bavg, aavg) = (bv / bq, av / aq);
        let weighted = (bavg * aq + aavg * bq) / (aq + bq);
        let slope = |value: f64, last: f64| {
            let away = (last - mid).abs() / mid * 1e4;
            if away > 0.0 { value / away } else { f64::NAN }
        };
        Output::ready(Value::Record(
            vec![
                weighted,
                (weighted / mid - 1.0) * 1e4,
                (bq - aq) / (bq + aq),
                slope(bv, blast),
                slope(av, alast),
            ]
            .into(),
        ))
    }
}

/// VPIN (volume-synchronized probability of informed trading): trades are
/// cut into buckets of `bucket_notional` (quote currency) each, and VPIN is
/// the average of |bought − sold| / bucket over the last `buckets` (50 by
/// default), 0 to 1. Takers' sides come from the exchange, so no bulk
/// classification is needed. Computed as each bucket fills.
pub struct Vpin;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VpinParams {
    pub bucket_notional: f64,
    #[serde(default = "default_buckets")]
    pub buckets: usize,
}

fn default_buckets() -> usize {
    50
}

struct VpinNode {
    size: f64,
    keep: usize,
    /// The filling bucket: value bought, value sold.
    bought: f64,
    sold: f64,
    imbalances: VecDeque<f64>,
}

impl FeatureKind for Vpin {
    const NAME: &'static str = "vpin";
    const DESCRIPTION: &'static str = "Volume-synchronized probability of informed trading over buckets of equal traded value, 0 to 1";
    const SHAPE: Shape = Shape::Market(Channel::Trade);
    type Params = VpinParams;

    fn build(p: &VpinParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if !(p.bucket_notional.is_finite() && p.bucket_notional > 0.0) {
            return Err(refuse("bucket_notional must be above 0"));
        }
        if !(2..=10_000).contains(&p.buckets) {
            return Err(refuse("buckets must be 2 to 10000"));
        }
        Ok(Box::new(VpinNode {
            size: p.bucket_notional,
            keep: p.buckets,
            bought: 0.0,
            sold: 0.0,
            imbalances: VecDeque::with_capacity(p.buckets + 1),
        }))
    }
}

impl Node for VpinNode {
    fn schema(&self) -> Schema {
        Schema::Scalar
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        let Input::Trade(trade) = input else {
            return false;
        };
        let mut value = f(trade.price.get()) * f(trade.quantity.get());
        let buy = trade.taker_side == Side::Buy;
        let mut filled = false;
        while value > 0.0 {
            let room = self.size - self.bought - self.sold;
            let take = value.min(room);
            if buy {
                self.bought += take;
            } else {
                self.sold += take;
            }
            value -= take;
            if self.bought + self.sold >= self.size * (1.0 - 1e-12) {
                let imbalance = (self.bought - self.sold).abs() / self.size;
                self.imbalances.push_back(imbalance);
                if self.imbalances.len() > self.keep {
                    self.imbalances.pop_front();
                }
                self.bought = 0.0;
                self.sold = 0.0;
                filled = true;
            }
        }
        filled
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        if self.imbalances.len() < self.keep {
            return Output::warming();
        }
        let sum: f64 = self.imbalances.iter().sum();
        Output::ready(Value::Scalar(sum / self.keep as f64))
    }
}

/// Kyle's lambda: how far price moves per traded value. Each timer period
/// (5 s by default) is one bin: the taker-signed value traded in it
/// (bought − sold, in millions of the quote currency) and the log return of
/// the last trade price over it, in bps. Over the last `bins` (120 by
/// default) the slope of returns on signed value (`lambda`, bps per
/// million), and how much of the returns it explains (`r2`).
pub struct KyleLambda;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KyleParams {
    #[serde(default = "default_bins")]
    pub bins: usize,
}

fn default_bins() -> usize {
    120
}

struct KyleNode {
    bins: usize,
    signed: f64,
    price: Option<f64>,
    /// The last price at the end of the previous bin.
    prev: Option<f64>,
    points: VecDeque<(f64, f64)>,
    gap: bool,
}

impl FeatureKind for KyleLambda {
    const NAME: &'static str = "kyle_lambda";
    const DESCRIPTION: &'static str =
        "Kyle's lambda: price move per traded value (bps per million, signed by taker) and its r²";
    const SHAPE: Shape = Shape::Market(Channel::Trade);
    const EVERY_MS: Option<u64> = Some(5000);
    type Params = KyleParams;

    fn build(p: &KyleParams, _: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if !(3..=100_000).contains(&p.bins) {
            return Err(refuse("bins must be 3 to 100000"));
        }
        Ok(Box::new(KyleNode {
            bins: p.bins,
            signed: 0.0,
            price: None,
            prev: None,
            points: VecDeque::with_capacity(p.bins + 1),
            gap: false,
        }))
    }
}

impl Node for KyleNode {
    fn schema(&self) -> Schema {
        Schema::record(["lambda", "r2"])
    }

    fn on_input(&mut self, _: usize, input: Input<'_>) -> bool {
        match input {
            Input::Trade(trade) => {
                let price = f(trade.price.get());
                let value = price * f(trade.quantity.get());
                self.signed += if trade.taker_side == Side::Buy {
                    value
                } else {
                    -value
                };
                self.price = Some(price);
            }
            Input::Disconnected => self.gap = true,
            _ => {}
        }
        false
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        let signed = std::mem::take(&mut self.signed) / 1e6;
        if std::mem::take(&mut self.gap) {
            // A bin across a gap would pair a return with missing trades.
            self.prev = self.price;
        } else if let (Some(prev), Some(price)) = (self.prev, self.price)
            && prev > 0.0
            && price > 0.0
        {
            self.points.push_back((signed, (price / prev).ln() * 1e4));
            if self.points.len() > self.bins {
                self.points.pop_front();
            }
        }
        self.prev = self.price;
        if self.points.len() < self.bins {
            return Output::warming();
        }
        let n = self.points.len() as f64;
        let (mx, my) = self
            .points
            .iter()
            .fold((0.0, 0.0), |(a, b), (x, y)| (a + x / n, b + y / n));
        let (mut sxx, mut sxy, mut syy) = (0.0, 0.0, 0.0);
        for (x, y) in &self.points {
            sxx += (x - mx).powi(2);
            sxy += (x - mx) * (y - my);
            syy += (y - my).powi(2);
        }
        if sxx == 0.0 {
            return Output {
                status: Status::Ready,
                value: Some(Value::Record(vec![f64::NAN, f64::NAN].into())),
            };
        }
        let lambda = sxy / sxx;
        let r2 = if syy > 0.0 {
            sxy * sxy / (sxx * syy)
        } else {
            0.0
        };
        Output::ready(Value::Record(vec![lambda, r2].into()))
    }
}

register_feature!(Ofi);
register_feature!(ImpactBps);
register_feature!(BookShape);
register_feature!(Vpin);
register_feature!(KyleLambda);

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrakis_marketdata::Topic;
    use arrakis_types::{Price, PublicTrade, Quantity, Symbol, TradeId};
    use rust_decimal::Decimal;

    use super::*;
    use crate::config::Source;
    use crate::kinds::test_util::{book, close};

    fn instance() -> Instance {
        Instance {
            key: "binance:spot:BTCUSDT".into(),
            venues: Vec::new(),
            names: Vec::new(),
            interval: None,
            every_ms: None,
        }
    }

    fn run(node: &mut dyn Node, b: Option<OrderBook>, t: i64) -> Output {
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
            Timestamp::from_millis(t),
        )
    }

    fn record(out: &Output) -> Vec<f64> {
        match &out.value {
            Some(Value::Record(v)) => v.to_vec(),
            other => panic!("not a record: {other:?} ({:?})", out.status),
        }
    }

    fn trade(price: f64, quantity: f64, side: Side) -> PublicTrade {
        PublicTrade {
            symbol: Symbol::new("BTCUSDT"),
            trade_id: TradeId::from(1u64),
            price: Price::new(Decimal::try_from(price).unwrap()),
            quantity: Quantity::new(Decimal::try_from(quantity).unwrap()),
            taker_side: side,
            traded_at: Timestamp::from_millis(0),
        }
    }

    #[test]
    fn human_names() {
        assert_eq!(human(10_000.0), "10k");
        assert_eq!(human(2_500.0), "2.5k");
        assert_eq!(human(1_000_000.0), "1m");
        assert_eq!(human(500.0), "500");
    }

    #[test]
    fn ofi_counts_bid_joins_and_ask_leaves() {
        let mut node = Ofi::build(&OfiParams { window_ms: 1000 }, &instance()).unwrap();
        let books = [
            book(&[(100.0, 1.0)], &[(101.0, 1.0)]),
            // 2 more at the bid: +2.
            book(&[(100.0, 3.0)], &[(101.0, 1.0)]),
            // The ask lifted to 102 with 4: + the old ask's 1.
            book(&[(100.0, 3.0)], &[(102.0, 4.0)]),
        ];
        for b in &books {
            node.on_input(0, Input::Book(b));
        }
        assert_eq!(run(&mut *node, None, 0).status, Status::Warming);
        let out = record(&run(&mut *node, None, 1000));
        // The first compute's bucket left the window at 1000.
        close(out[2], 0.0);
        for b in &books {
            node.on_input(0, Input::Book(b));
        }
        let out = record(&run(&mut *node, None, 1500));
        // Book 3 -> book 1 is a change too: the bid 3 -> 1 at the same
        // price (−2), the ask back down to 101 (−1); then +2 and +1.
        close(out[2], 3.0);
        close(out[0], (1.0 - 3.0 - 1.0) + 2.0 + 1.0);
    }

    #[test]
    fn impact_sweeps_levels() {
        let p = ImpactParams {
            notionals: vec![100.0, 300.0, 10_000.0],
        };
        let mut node = ImpactBps::build(&p, &instance()).unwrap();
        assert_eq!(
            node.schema(),
            Schema::record([
                "buy_100_bps",
                "sell_100_bps",
                "buy_300_bps",
                "sell_300_bps",
                "buy_10k_bps",
                "sell_10k_bps"
            ])
        );
        // Mid 100; asks 100.5 (2 = 201), 101 (2 = 202).
        let b = book(&[(99.5, 2.0), (99.0, 2.0)], &[(100.5, 2.0), (101.0, 2.0)]);
        let v = record(&run(&mut *node, Some(b), 0));
        close(v[0], 50.0);
        close(v[1], 50.0);
        // 300: 201 at 100.5, 99 at 101.
        let q = 2.0 + 99.0 / 101.0;
        close(v[2], (300.0 / q / 100.0 - 1.0) * 1e4);
        assert!(v[4].is_nan() && v[5].is_nan());
    }

    #[test]
    fn book_shape_leans_to_the_thin_side() {
        let mut node = BookShape::build(&BookShapeParams { levels: 2 }, &instance()).unwrap();
        let b = book(&[(99.0, 3.0), (98.0, 3.0)], &[(101.0, 1.0), (102.0, 1.0)]);
        let v = record(&run(&mut *node, Some(b), 0));
        // Bid avg 98.5 (6), ask avg 101.5 (2): (98.5×2 + 101.5×6) / 8.
        close(v[0], (98.5 * 2.0 + 101.5 * 6.0) / 8.0);
        assert!(v[1] > 0.0);
        close(v[2], 0.5);
        close(v[3], (99.0 * 3.0 + 98.0 * 3.0) / 200.0);
    }

    #[test]
    fn vpin_over_full_buckets() {
        let p = VpinParams {
            bucket_notional: 100.0,
            buckets: 2,
        };
        let mut node = Vpin::build(&p, &instance()).unwrap();
        // 150 bought fills one bucket all bought and half the next.
        assert!(node.on_input(0, Input::Trade(&trade(10.0, 15.0, Side::Buy))));
        assert_eq!(run(&mut *node, None, 0).status, Status::Warming);
        assert!(node.on_input(0, Input::Trade(&trade(10.0, 5.0, Side::Sell))));
        let Some(Value::Scalar(x)) = run(&mut *node, None, 0).value else {
            panic!()
        };
        // Buckets: |100 − 0| / 100 = 1, |50 − 50| / 100 = 0.
        close(x, 0.5);
    }

    #[test]
    fn kyle_lambda_fits_returns_to_signed_value() {
        let mut node = KyleLambda::build(&KyleParams { bins: 3 }, &instance()).unwrap();
        let mut price = 100.0;
        node.on_input(0, Input::Trade(&trade(price, 0.0, Side::Buy)));
        run(&mut *node, None, 0);
        // Each bin: buy x million, price up 2 bps per million.
        for x in [1.0, -2.0, 3.0] {
            price *= (2.0 * x / 1e4f64).exp();
            node.on_input(
                0,
                Input::Trade(&trade(
                    price,
                    x.abs() * 1e6 / price,
                    if x > 0.0 { Side::Buy } else { Side::Sell },
                )),
            );
            run(&mut *node, None, 0);
        }
        let v = record(&run(&mut *node, None, 0));
        // A last bin with no trades and no move joins the fit, still on the line.
        close(v[0], 2.0);
        close(v[1], 1.0);
    }
}
