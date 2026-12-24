use std::collections::VecDeque;

use crate::Indicator;

/// Simple moving average over the last `window` values.
#[derive(Debug, Clone)]
pub struct Sma {
    window: usize,
    values: VecDeque<f64>,
    sum: f64,
    updates: u64,
}

impl Sma {
    /// # Panics
    /// If `window` is zero.
    pub fn new(window: usize) -> Self {
        assert!(window > 0, "SMA window must be positive");
        Self {
            window,
            values: VecDeque::with_capacity(window + 1),
            sum: 0.0,
            updates: 0,
        }
    }

    pub fn window(&self) -> usize {
        self.window
    }
}

impl Indicator for Sma {
    type Input = f64;

    fn update(&mut self, input: f64) -> Option<f64> {
        self.values.push_back(input);
        self.sum += input;
        if self.values.len() > self.window {
            self.sum -= self.values.pop_front().unwrap_or_default();
        }
        // Add/subtract leaves rounding residue in the running sum; resum the
        // window now and then so it cannot drift over a long live session.
        self.updates += 1;
        if self.updates.is_multiple_of(4096) {
            self.sum = self.values.iter().sum();
        }
        self.value()
    }

    fn value(&self) -> Option<f64> {
        (self.values.len() == self.window).then_some(self.sum / self.window as f64)
    }

    fn reset(&mut self) {
        self.values.clear();
        self.sum = 0.0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assert_close;

    #[test]
    fn rolling_mean() {
        let mut sma = Sma::new(3);
        assert_eq!(sma.update(1.0), None);
        assert_eq!(sma.update(2.0), None);
        assert_close(sma.update(3.0), 2.0);
        assert_close(sma.update(10.0), 5.0);
        sma.reset();
        assert_eq!(sma.value(), None);
    }
}
