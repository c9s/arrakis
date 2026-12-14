use crate::{Bar, Indicator, Rma};

/// Average true range: Wilder's average of the true range, where true
/// range is the largest of `high - low`, `|high - prev close|` and
/// `|low - prev close|`. The first bar has no previous close, so its true
/// range is `high - low`.
#[derive(Debug, Clone)]
pub struct Atr {
    rma: Rma,
    prev_close: Option<f64>,
}

impl Atr {
    /// # Panics
    /// If `window` is zero.
    pub fn new(window: usize) -> Self {
        Self {
            rma: Rma::new(window),
            prev_close: None,
        }
    }

    pub fn true_range(bar: &Bar, prev_close: Option<f64>) -> f64 {
        let range = bar.high - bar.low;
        match prev_close {
            Some(pc) => range.max((bar.high - pc).abs()).max((bar.low - pc).abs()),
            None => range,
        }
    }
}

impl Indicator for Atr {
    type Input = Bar;

    fn update(&mut self, bar: Bar) -> Option<f64> {
        let tr = Self::true_range(&bar, self.prev_close);
        self.prev_close = Some(bar.close);
        self.rma.update(tr)
    }

    fn value(&self) -> Option<f64> {
        self.rma.value()
    }

    fn reset(&mut self) {
        self.rma.reset();
        self.prev_close = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assert_close;

    fn bar(high: f64, low: f64, close: f64) -> Bar {
        Bar::new(close, high, low, close, 0.0)
    }

    #[test]
    fn true_range_and_smoothing() {
        let mut atr = Atr::new(2);
        // TR1 = 10 - 8 = 2 (no previous close)
        assert_eq!(atr.update(bar(10.0, 8.0, 9.0)), None);
        // TR2 = max(12-11, |12-9|, |11-9|) = 3 → seed = mean(2, 3) = 2.5
        assert_close(atr.update(bar(12.0, 11.0, 11.5)), 2.5);
        // TR3 = max(11-7, |11-11.5|, |7-11.5|) = 4.5 → 2.5 + (4.5-2.5)/2 = 3.5
        assert_close(atr.update(bar(11.0, 7.0, 8.0)), 3.5);
    }
}
