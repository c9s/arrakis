//! Incremental technical indicators.
//!
//! Every indicator is fed one value at a time with `update` and keeps only
//! the state it needs, so feeding history during warmup and feeding live
//! klines afterwards is the same code path. `update` returns `None` until
//! the indicator has seen enough input to produce a value.
//!
//! Indicators compute in `f64`: they drive signals, not order sizes or
//! prices, and `f64` keeps them fast. Convert prices with [`to_f64`] or
//! build a [`Bar`] from a kline.

mod atr;
mod bar;
mod cross;
mod ema;
mod rma;
mod sma;

pub use atr::Atr;
pub use bar::{Bar, to_f64};
pub use cross::{Cross, CrossDetector};
pub use ema::Ema;
pub use rma::Rma;
pub use sma::Sma;

/// Common interface of single-output indicators.
pub trait Indicator {
    type Input;

    /// Feeds one input and returns the new value, if ready.
    fn update(&mut self, input: Self::Input) -> Option<f64>;

    /// The latest value, if ready.
    fn value(&self) -> Option<f64>;

    fn is_ready(&self) -> bool {
        self.value().is_some()
    }

    /// Forgets all input.
    fn reset(&mut self);
}

#[cfg(test)]
pub(crate) fn assert_close(actual: Option<f64>, expected: f64) {
    let actual = actual.expect("indicator should be ready");
    assert!(
        (actual - expected).abs() < 1e-9,
        "expected {expected}, got {actual}"
    );
}
