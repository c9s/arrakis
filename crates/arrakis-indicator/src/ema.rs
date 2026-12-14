use crate::{Indicator, Sma};

/// Exponential moving average with `alpha = 2 / (window + 1)`, seeded with
/// the simple average of the first `window` values (the convention most
/// charting tools follow).
#[derive(Debug, Clone)]
pub struct Ema {
    alpha: f64,
    seed: Sma,
    value: Option<f64>,
}

impl Ema {
    /// # Panics
    /// If `window` is zero.
    pub fn new(window: usize) -> Self {
        Self::with_alpha(window, 2.0 / (window as f64 + 1.0))
    }

    pub(crate) fn with_alpha(window: usize, alpha: f64) -> Self {
        Self {
            alpha,
            seed: Sma::new(window),
            value: None,
        }
    }

    pub fn window(&self) -> usize {
        self.seed.window()
    }
}

impl Indicator for Ema {
    type Input = f64;

    fn update(&mut self, input: f64) -> Option<f64> {
        self.value = match self.value {
            Some(prev) => Some(prev + self.alpha * (input - prev)),
            None => self.seed.update(input),
        };
        self.value
    }

    fn value(&self) -> Option<f64> {
        self.value
    }

    fn reset(&mut self) {
        self.seed.reset();
        self.value = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assert_close;

    #[test]
    fn seeded_with_sma_then_smoothed() {
        // window 3 → alpha 0.5. Seed = mean(1,2,3) = 2.
        let mut ema = Ema::new(3);
        assert_eq!(ema.update(1.0), None);
        assert_eq!(ema.update(2.0), None);
        assert_close(ema.update(3.0), 2.0);
        assert_close(ema.update(4.0), 3.0);
        assert_close(ema.update(10.0), 6.5);
    }
}
