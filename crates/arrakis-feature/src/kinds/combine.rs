//! Features that combine several inputs: other features by name, or one
//! symbol's books across venues over time.

use std::collections::VecDeque;

use arrakis_types::Timestamp;
use serde::Deserialize;

use super::{f, refuse};
use crate::node::{BoxError, Channel, Ctx, FeatureKind, Input, Instance, Node, Shape};
use crate::register_feature;
use crate::value::{Output, Schema, Status, Value};

/// Each input's latest number and status, by slot.
struct Readings {
    latest: Vec<Option<f64>>,
    status: Vec<Status>,
    seen: bool,
}

impl Readings {
    fn new(n: usize) -> Self {
        Self {
            latest: vec![None; n],
            status: vec![Status::Warming; n],
            seen: false,
        }
    }

    fn on_input(&mut self, slot: usize, input: Input<'_>) -> bool {
        if let Input::Number(x, status) = input
            && slot < self.latest.len()
        {
            self.latest[slot] = x;
            self.status[slot] = status;
        }
        true
    }

    /// Every input's number when all are ready; else stale if any is (or
    /// once seen), warming otherwise.
    fn all(&mut self) -> Result<Vec<f64>, Output> {
        if self.status.iter().all(|s| *s == Status::Ready) {
            self.seen = true;
            return Ok(self.latest.iter().map(|x| x.unwrap_or(f64::NAN)).collect());
        }
        if self.seen || self.status.contains(&Status::Stale) {
            Err(Output::stale())
        } else {
            Err(Output::warming())
        }
    }
}

// ---- expressions -------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Expr {
    Num(f64),
    Var(usize),
    Neg(Box<Expr>),
    Bin(Op, Box<Expr>, Box<Expr>),
    Call(Func, Vec<Expr>),
    /// `cond ? a : b`: `a` when `cond` is above 0.
    If(Box<Expr>, Box<Expr>, Box<Expr>),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Op {
    Add,
    Sub,
    Mul,
    Div,
    Pow,
    Lt,
    Gt,
    Le,
    Ge,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Func {
    Abs,
    Sqrt,
    Ln,
    Exp,
    Sign,
    Min,
    Max,
    Clamp,
}

impl Func {
    fn of(name: &str) -> Option<(Self, usize)> {
        Some(match name {
            "abs" => (Self::Abs, 1),
            "sqrt" => (Self::Sqrt, 1),
            "ln" => (Self::Ln, 1),
            "exp" => (Self::Exp, 1),
            "sign" => (Self::Sign, 1),
            "min" => (Self::Min, 2),
            "max" => (Self::Max, 2),
            "clamp" => (Self::Clamp, 3),
            _ => return None,
        })
    }
}

impl Expr {
    fn eval(&self, vars: &[f64]) -> f64 {
        match self {
            Self::Num(x) => *x,
            Self::Var(i) => vars[*i],
            Self::Neg(e) => -e.eval(vars),
            Self::Bin(op, a, b) => {
                let (a, b) = (a.eval(vars), b.eval(vars));
                let truth = |t: bool| if t { 1.0 } else { 0.0 };
                match op {
                    Op::Add => a + b,
                    Op::Sub => a - b,
                    Op::Mul => a * b,
                    Op::Div => a / b,
                    Op::Pow => a.powf(b),
                    Op::Lt => truth(a < b),
                    Op::Gt => truth(a > b),
                    Op::Le => truth(a <= b),
                    Op::Ge => truth(a >= b),
                }
            }
            Self::Call(func, args) => {
                let x = |i: usize| args[i].eval(vars);
                match func {
                    Func::Abs => x(0).abs(),
                    Func::Sqrt => x(0).sqrt(),
                    Func::Ln => x(0).ln(),
                    Func::Exp => x(0).exp(),
                    Func::Sign => {
                        let v = x(0);
                        if v.is_nan() {
                            v
                        } else if v == 0.0 {
                            0.0
                        } else {
                            v.signum()
                        }
                    }
                    Func::Min => x(0).min(x(1)),
                    Func::Max => x(0).max(x(1)),
                    Func::Clamp => x(0).max(x(1)).min(x(2)),
                }
            }
            Self::If(c, a, b) => {
                if c.eval(vars) > 0.0 {
                    a.eval(vars)
                } else {
                    b.eval(vars)
                }
            }
        }
    }

    fn uses(&self, into: &mut [bool]) {
        match self {
            Self::Num(_) => {}
            Self::Var(i) => into[*i] = true,
            Self::Neg(e) => e.uses(into),
            Self::Bin(_, a, b) => {
                a.uses(into);
                b.uses(into);
            }
            Self::Call(_, args) => args.iter().for_each(|a| a.uses(into)),
            Self::If(c, a, b) => {
                c.uses(into);
                a.uses(into);
                b.uses(into);
            }
        }
    }
}

/// A small recursive-descent parser:
///
/// ```text
/// expr    = compare ("?" expr ":" expr)?
/// compare = sum (("<" | ">" | "<=" | ">=") sum)?
/// sum     = product (("+" | "-") product)*
/// product = unary (("*" | "/") unary)*
/// unary   = "-" unary | power
/// power   = atom ("^" unary)?
/// atom    = number | name | name "(" expr ("," expr)* ")" | "(" expr ")"
/// ```
struct Parser<'a> {
    text: &'a [u8],
    at: usize,
    names: &'a [String],
}

fn parse(text: &str, names: &[String]) -> Result<Expr, String> {
    let mut p = Parser {
        text: text.as_bytes(),
        at: 0,
        names,
    };
    let e = p.expr()?;
    p.space();
    if p.at < p.text.len() {
        return Err(format!("unexpected {:?} at {}", p.rest(), p.at));
    }
    Ok(e)
}

impl Parser<'_> {
    fn rest(&self) -> String {
        String::from_utf8_lossy(&self.text[self.at..])
            .chars()
            .take(10)
            .collect()
    }

    fn space(&mut self) {
        while self.at < self.text.len() && self.text[self.at].is_ascii_whitespace() {
            self.at += 1;
        }
    }

    fn eat(&mut self, token: &str) -> bool {
        self.space();
        if self.text[self.at..].starts_with(token.as_bytes()) {
            self.at += token.len();
            true
        } else {
            false
        }
    }

    fn expr(&mut self) -> Result<Expr, String> {
        let c = self.compare()?;
        if self.eat("?") {
            let a = self.expr()?;
            if !self.eat(":") {
                return Err(format!("expected ':' at {}", self.at));
            }
            let b = self.expr()?;
            return Ok(Expr::If(Box::new(c), Box::new(a), Box::new(b)));
        }
        Ok(c)
    }

    fn compare(&mut self) -> Result<Expr, String> {
        let a = self.sum()?;
        for (token, op) in [("<=", Op::Le), (">=", Op::Ge), ("<", Op::Lt), (">", Op::Gt)] {
            if self.eat(token) {
                let b = self.sum()?;
                return Ok(Expr::Bin(op, Box::new(a), Box::new(b)));
            }
        }
        Ok(a)
    }

    fn sum(&mut self) -> Result<Expr, String> {
        let mut e = self.product()?;
        loop {
            let op = if self.eat("+") {
                Op::Add
            } else if self.eat("-") {
                Op::Sub
            } else {
                return Ok(e);
            };
            e = Expr::Bin(op, Box::new(e), Box::new(self.product()?));
        }
    }

    fn product(&mut self) -> Result<Expr, String> {
        let mut e = self.unary()?;
        loop {
            let op = if self.eat("*") {
                Op::Mul
            } else if self.eat("/") {
                Op::Div
            } else {
                return Ok(e);
            };
            e = Expr::Bin(op, Box::new(e), Box::new(self.unary()?));
        }
    }

    fn unary(&mut self) -> Result<Expr, String> {
        if self.eat("-") {
            return Ok(Expr::Neg(Box::new(self.unary()?)));
        }
        let base = self.atom()?;
        if self.eat("^") {
            return Ok(Expr::Bin(Op::Pow, Box::new(base), Box::new(self.unary()?)));
        }
        Ok(base)
    }

    fn atom(&mut self) -> Result<Expr, String> {
        self.space();
        if self.eat("(") {
            let e = self.expr()?;
            if !self.eat(")") {
                return Err(format!("expected ')' at {}", self.at));
            }
            return Ok(e);
        }
        let start = self.at;
        let at = |p: &Self| p.text.get(p.at).copied();
        if at(self).is_some_and(|c| c.is_ascii_digit() || c == b'.') {
            while at(self).is_some_and(|c| c.is_ascii_digit() || c == b'.') {
                self.at += 1;
            }
            if at(self).is_some_and(|c| c == b'e' || c == b'E') {
                self.at += 1;
                if at(self).is_some_and(|c| c == b'+' || c == b'-') {
                    self.at += 1;
                }
                while at(self).is_some_and(|c| c.is_ascii_digit()) {
                    self.at += 1;
                }
            }
            let text = std::str::from_utf8(&self.text[start..self.at]).expect("ascii");
            return text
                .parse()
                .map(Expr::Num)
                .map_err(|_| format!("bad number {text:?}"));
        }
        if at(self).is_some_and(|c| c.is_ascii_alphabetic() || c == b'_') {
            while at(self).is_some_and(|c| c.is_ascii_alphanumeric() || c == b'_') {
                self.at += 1;
            }
            let name = std::str::from_utf8(&self.text[start..self.at]).expect("ascii");
            if self.eat("(") {
                let (func, arity) =
                    Func::of(name).ok_or_else(|| format!("unknown function {name:?}"))?;
                let mut args = vec![self.expr()?];
                while self.eat(",") {
                    args.push(self.expr()?);
                }
                if !self.eat(")") {
                    return Err(format!("expected ')' after the arguments of {name}"));
                }
                if args.len() != arity {
                    return Err(format!("{name} takes {arity} arguments"));
                }
                return Ok(Expr::Call(func, args));
            }
            return self
                .names
                .iter()
                .position(|n| n == name)
                .map(Expr::Var)
                .ok_or_else(|| {
                    format!("unknown name {name:?} (inputs: {})", self.names.join(", "))
                });
        }
        Err(if self.at < self.text.len() {
            format!("unexpected {:?} at {}", self.rest(), self.at)
        } else {
            "unexpected end".to_owned()
        })
    }
}

/// A formula over several features, by the names `of` gives them:
/// `+ - * / ^`, comparisons (1 or 0), `c ? a : b`, and `abs sqrt ln exp
/// sign min max clamp`. Ready when every input is; computed on input.
///
/// ```toml
/// [[features]]
/// name = "basis_bps"
/// kind = "expr"
/// of = { perp = "micro.mid@binance:usdt_futures", spot = "micro.mid@binance:spot" }
/// expr = "(perp - spot) / spot * 1e4"
/// ```
pub struct ExprKind;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExprParams {
    pub expr: String,
}

struct ExprNode {
    expr: Expr,
    readings: Readings,
}

impl FeatureKind for ExprKind {
    const NAME: &'static str = "expr";
    const DESCRIPTION: &'static str = "A formula over several features by name (+ - * / ^, comparisons, c ? a : b, abs sqrt ln exp sign min max clamp)";
    const SHAPE: Shape = Shape::Features;
    type Params = ExprParams;

    fn build(p: &ExprParams, instance: &Instance) -> Result<Box<dyn Node>, BoxError> {
        let expr = parse(&p.expr, &instance.names).map_err(|e| refuse(format!("expr: {e}")))?;
        let mut used = vec![false; instance.names.len()];
        expr.uses(&mut used);
        if let Some(i) = used.iter().position(|u| !u) {
            return Err(refuse(format!(
                "expr does not use input {:?}: leave it out of `of`",
                instance.names[i]
            )));
        }
        Ok(Box::new(ExprNode {
            expr,
            readings: Readings::new(instance.names.len()),
        }))
    }
}

impl Node for ExprNode {
    fn schema(&self) -> Schema {
        Schema::Scalar
    }

    fn on_input(&mut self, slot: usize, input: Input<'_>) -> bool {
        self.readings.on_input(slot, input)
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        match self.readings.all() {
            Ok(vars) => Output::ready(Value::Scalar(self.expr.eval(&vars))),
            Err(out) => out,
        }
    }
}

// ---- correlation ---------------------------------------------------------

/// Rolling correlation of two features, `x` and `y` by name, sampled on its
/// timer (1 s by default) over `window` samples (300 by default), and the
/// beta of `y` on `x`. With `changes = true`, of their changes from one
/// sample to the next (for prices: their moves, not their levels).
pub struct Correlation;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CorrelationParams {
    #[serde(default = "default_window")]
    pub window: usize,
    #[serde(default)]
    pub changes: bool,
}

fn default_window() -> usize {
    300
}

struct CorrNode {
    window: usize,
    changes: bool,
    readings: Readings,
    prev: Option<(f64, f64)>,
    points: VecDeque<(f64, f64)>,
}

impl FeatureKind for Correlation {
    const NAME: &'static str = "correlation";
    const DESCRIPTION: &'static str =
        "Rolling correlation and beta of two features (x, y), of their levels or changes";
    const SHAPE: Shape = Shape::Features;
    const EVERY_MS: Option<u64> = Some(1000);
    type Params = CorrelationParams;

    fn build(p: &CorrelationParams, instance: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if instance.names != ["x", "y"] {
            return Err(refuse(
                "correlation reads two features: of = { x = \"...\", y = \"...\" }",
            ));
        }
        if !(3..=86_400).contains(&p.window) {
            return Err(refuse("window must be 3 to 86400 samples"));
        }
        Ok(Box::new(CorrNode {
            window: p.window,
            changes: p.changes,
            readings: Readings::new(2),
            prev: None,
            points: VecDeque::with_capacity(p.window + 1),
        }))
    }
}

/// Correlation and slope of `y` on `x`, over finite pairs; NaN when either
/// does not vary.
fn fit(points: impl Iterator<Item = (f64, f64)> + Clone) -> (f64, f64) {
    let pts = points.filter(|(x, y)| x.is_finite() && y.is_finite());
    let n = pts.clone().count() as f64;
    if n < 3.0 {
        return (f64::NAN, f64::NAN);
    }
    let (mx, my) = pts
        .clone()
        .fold((0.0, 0.0), |(a, b), (x, y)| (a + x / n, b + y / n));
    let (mut sxx, mut sxy, mut syy) = (0.0, 0.0, 0.0);
    for (x, y) in pts {
        sxx += (x - mx).powi(2);
        sxy += (x - mx) * (y - my);
        syy += (y - my).powi(2);
    }
    if sxx == 0.0 || syy == 0.0 {
        return (f64::NAN, if sxx == 0.0 { f64::NAN } else { sxy / sxx });
    }
    (sxy / (sxx * syy).sqrt(), sxy / sxx)
}

impl Node for CorrNode {
    fn schema(&self) -> Schema {
        Schema::record(["corr", "beta"])
    }

    fn on_input(&mut self, slot: usize, input: Input<'_>) -> bool {
        self.readings.on_input(slot, input)
    }

    fn compute(&mut self, _: &Ctx<'_>, _: Timestamp) -> Output {
        let v = match self.readings.all() {
            Ok(v) => v,
            Err(out) => {
                self.prev = None;
                return out;
            }
        };
        let now = (v[0], v[1]);
        let point = if self.changes {
            let p = self.prev.map(|(x, y)| (now.0 - x, now.1 - y));
            self.prev = Some(now);
            p
        } else {
            Some(now)
        };
        if let Some(p) = point {
            self.points.push_back(p);
            if self.points.len() > self.window {
                self.points.pop_front();
            }
        }
        if self.points.len() < self.window {
            return Output::warming();
        }
        let (corr, beta) = fit(self.points.iter().copied());
        Output::ready(Value::Record(vec![corr, beta].into()))
    }
}

// ---- lead / lag across venues --------------------------------------------

/// Which venue moves first: each timer tick (1 s by default) samples every
/// venue's mid, and over the last `window` returns (300 by default) the
/// returns of each other venue are correlated with the first venue's at
/// shifts of up to `max_lag` samples (5 by default) either way. Per venue
/// after the first: the shift with the highest correlation (`<venue>_lag_ms`,
/// samples × the timer; above 0: that venue follows the first, below 0: it
/// leads) and that correlation (`<venue>_corr`). The timer sets the
/// resolution: venues tend to move within the same second, so sample faster
/// (`every_ms = 250`) to tell them apart.
pub struct LeadLag;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeadLagParams {
    #[serde(default = "default_window")]
    pub window: usize,
    #[serde(default = "default_max_lag")]
    pub max_lag: usize,
}

fn default_max_lag() -> usize {
    5
}

struct LeadLagNode {
    venues: Vec<String>,
    step_ms: f64,
    window: usize,
    max_lag: usize,
    prev: Vec<Option<f64>>,
    /// Per venue, its returns (NaN when its book did not count), newest last.
    returns: Vec<VecDeque<f64>>,
    seen: bool,
}

impl FeatureKind for LeadLag {
    const NAME: &'static str = "lead_lag";
    const DESCRIPTION: &'static str = "Which venue moves first: per venue, the shift of its mid returns that best matches the first venue's, and that correlation";
    const SHAPE: Shape = Shape::AcrossVenues(Channel::Depth);
    const EVERY_MS: Option<u64> = Some(1000);
    type Params = LeadLagParams;

    fn build(p: &LeadLagParams, instance: &Instance) -> Result<Box<dyn Node>, BoxError> {
        if !(10..=86_400).contains(&p.window) {
            return Err(refuse("window must be 10 to 86400 samples"));
        }
        if p.max_lag == 0 || p.max_lag * 4 > p.window {
            return Err(refuse("max_lag must be 1 to a quarter of window"));
        }
        let n = instance.venues.len();
        Ok(Box::new(LeadLagNode {
            venues: instance.venues.clone(),
            step_ms: instance.every_ms.unwrap_or(1000) as f64,
            window: p.window,
            max_lag: p.max_lag,
            prev: vec![None; n],
            returns: vec![VecDeque::with_capacity(p.window + p.max_lag + 1); n],
            seen: false,
        }))
    }
}

impl Node for LeadLagNode {
    fn schema(&self) -> Schema {
        Schema::record(
            self.venues
                .iter()
                .skip(1)
                .flat_map(|v| [format!("{v}_lag_ms"), format!("{v}_corr")]),
        )
    }

    fn on_input(&mut self, _: usize, _: Input<'_>) -> bool {
        false
    }

    fn compute(&mut self, ctx: &Ctx<'_>, _: Timestamp) -> Output {
        let keep = self.window + self.max_lag;
        for slot in 0..self.venues.len() {
            let mid = ctx
                .book(slot)
                .filter(|b| b.is_synced())
                .and_then(|b| b.mid_price())
                .map(|m| f(m.get()))
                .filter(|m| *m > 0.0);
            let r = match (self.prev[slot], mid) {
                (Some(p), Some(m)) => (m / p).ln(),
                _ => f64::NAN,
            };
            self.prev[slot] = mid;
            let q = &mut self.returns[slot];
            q.push_back(r);
            if q.len() > keep {
                q.pop_front();
            }
        }
        if self.venues.len() < 2 {
            return Output::warming();
        }
        if self.returns[0].len() < keep {
            return if self.seen {
                Output::stale()
            } else {
                Output::warming()
            };
        }
        let lead = &self.returns[0];
        let lag = self.max_lag as isize;
        let mut values = Vec::with_capacity((self.venues.len() - 1) * 2);
        let mut any = false;
        for other in &self.returns[1..] {
            let mut best = (f64::NAN, f64::NAN);
            for shift in -lag..=lag {
                // other[t + shift] against lead[t], t over the window.
                let pairs = (0..self.window).filter_map(|t| {
                    let i = t as isize + lag;
                    let j = i + shift;
                    (j >= 0 && (j as usize) < other.len())
                        .then(|| (lead[i as usize], other[j as usize]))
                });
                let (corr, _) = fit(pairs);
                if corr.is_finite() && (best.1.is_nan() || corr > best.1) {
                    best = (shift as f64 * self.step_ms, corr);
                }
            }
            any |= best.1.is_finite();
            values.extend([best.0, best.1]);
        }
        if !any {
            return if self.seen {
                Output::stale()
            } else {
                Output::warming()
            };
        }
        self.seen = true;
        Output::ready(Value::Record(values.into()))
    }
}

register_feature!(ExprKind);
register_feature!(Correlation);
register_feature!(LeadLag);

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrakis_marketdata::{OrderBook, Topic};

    use super::*;
    use crate::config::Source;
    use crate::kinds::test_util::{book, close};

    fn names(n: &[&str]) -> Vec<String> {
        n.iter().map(|s| s.to_string()).collect()
    }

    fn eval(text: &str, vars: &[f64]) -> f64 {
        let n = names(&["a", "b", "c"][..vars.len()]);
        parse(text, &n).unwrap().eval(vars)
    }

    #[test]
    fn expressions_follow_precedence() {
        close(eval("1 + 2 * 3", &[]), 7.0);
        close(eval("(1 + 2) * 3", &[]), 9.0);
        close(eval("-2 ^ 2", &[]), -4.0);
        close(eval("2 ^ 3 ^ 2", &[]), 512.0);
        close(eval("1e4 * (a - b) / b", &[101.0, 100.0]), 100.0);
        close(eval("a > b ? a : b", &[1.0, 2.0]), 2.0);
        close(
            eval("clamp(a, -1, 1) + abs(b) + max(c, 0)", &[5.0, -2.0, -3.0]),
            3.0,
        );
        close(eval("sign(a - b)", &[1.0, 1.0]), 0.0);
        close(eval("ln(exp(2))", &[]), 2.0);
        close(eval("2.5e-1 * 4", &[]), 1.0);
    }

    #[test]
    fn bad_expressions_are_refused() {
        let n = names(&["a"]);
        for bad in [
            "a +", "b", "nope(a)", "min(a)", "(a", "a ? 1", "1 2", "a $ 2",
        ] {
            assert!(parse(bad, &n).is_err(), "{bad} parsed");
        }
    }

    fn instance(n: &[&str]) -> Instance {
        Instance {
            key: "BTCUSDT".into(),
            venues: Vec::new(),
            names: names(n),
            interval: None,
            every_ms: None,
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
    fn expr_waits_for_every_input() {
        let p = ExprParams {
            expr: "a - b".into(),
        };
        let mut node = ExprKind::build(&p, &instance(&["a", "b"])).unwrap();
        node.on_input(0, Input::Number(Some(3.0), Status::Ready));
        assert_eq!(compute(&mut *node).status, Status::Warming);
        node.on_input(1, Input::Number(Some(1.0), Status::Ready));
        let Some(Value::Scalar(x)) = compute(&mut *node).value else {
            panic!()
        };
        close(x, 2.0);
        node.on_input(1, Input::Number(None, Status::Stale));
        assert_eq!(compute(&mut *node).status, Status::Stale);
        let unused = ExprParams { expr: "a".into() };
        assert!(ExprKind::build(&unused, &instance(&["a", "b"])).is_err());
    }

    #[test]
    fn correlation_of_changes() {
        let p = CorrelationParams {
            window: 3,
            changes: true,
        };
        let mut node = Correlation::build(&p, &instance(&["x", "y"])).unwrap();
        let mut last = None;
        for (x, y) in [(0.0, 0.0), (1.0, -2.0), (3.0, -6.0), (2.0, -4.0)] {
            node.on_input(0, Input::Number(Some(x), Status::Ready));
            node.on_input(1, Input::Number(Some(y), Status::Ready));
            last = Some(compute(&mut *node));
        }
        let Some(Value::Record(v)) = last.unwrap().value else {
            panic!()
        };
        close(v[0], -1.0);
        close(v[1], -2.0);
        assert!(Correlation::build(&p, &instance(&["a", "b"])).is_err());
    }

    #[test]
    fn lead_lag_finds_the_follower() {
        let venues = ["binance:spot", "okx:spot"];
        let instance = Instance {
            key: "BTCUSDT".into(),
            venues: venues.iter().map(|v| v.to_string()).collect(),
            names: Vec::new(),
            interval: None,
            every_ms: Some(250),
        };
        let p = LeadLagParams {
            window: 40,
            max_lag: 3,
        };
        let mut node = LeadLag::build(&p, &instance).unwrap();
        assert_eq!(
            node.schema(),
            Schema::record(["okx:spot_lag_ms", "okx:spot_corr"])
        );
        let topics: Vec<Topic> = venues
            .iter()
            .map(|v| format!("{v}:depth:BTCUSDT").parse().unwrap())
            .collect();
        let inputs: Vec<Source> = topics.iter().cloned().map(Source::Topic).collect();
        // A pseudo-random walk; okx repeats binance's moves 2 samples late.
        let mut seed = 7u64;
        let mut walk = vec![100.0];
        for _ in 0..80 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let step = ((seed >> 33) as f64 / (1u64 << 31) as f64 - 0.5) * 0.2;
            walk.push(walk.last().unwrap() + step);
        }
        let mut out = None;
        for t in 2..walk.len() {
            let mut books: HashMap<Topic, OrderBook> = HashMap::new();
            let (a, b) = (walk[t], walk[t - 2]);
            books.insert(
                topics[0].clone(),
                book(&[(a - 0.01, 1.0)], &[(a + 0.01, 1.0)]),
            );
            books.insert(
                topics[1].clone(),
                book(&[(b - 0.01, 1.0)], &[(b + 0.01, 1.0)]),
            );
            out = Some(node.compute(
                &Ctx {
                    books: &books,
                    inputs: &inputs,
                },
                Timestamp::from_millis(t as i64 * 1000),
            ));
        }
        let Some(Value::Record(v)) = out.unwrap().value else {
            panic!()
        };
        // Two samples of a 250 ms timer.
        close(v[0], 500.0);
        assert!(v[1] > 0.99, "{}", v[1]);
    }
}
