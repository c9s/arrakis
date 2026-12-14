use crate::{Ema, Indicator};

/// Wilder's moving average (RMA / SMMA): an EMA with `alpha = 1 / window`,
/// seeded with the simple average. Used by ATR and RSI.
#[derive(Debug, Clone)]
pub struct Rma(Ema);

impl Rma {
    /// # Panics
    /// If `window` is zero.
    pub fn new(window: usize) -> Self {
        Self(Ema::with_alpha(window, 1.0 / window as f64))
    }

    pub fn window(&self) -> usize {
        self.0.window()
    }
}

impl Indicator for Rma {
    type Input = f64;

    fn update(&mut self, input: f64) -> Option<f64> {
        self.0.update(input)
    }

    fn value(&self) -> Option<f64> {
        self.0.value()
    }

    fn reset(&mut self) {
        self.0.reset();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assert_close;

    #[test]
    fn wilder_smoothing() {
        // window 2 → alpha 0.5. Seed = mean(2,4) = 3.
        let mut rma = Rma::new(2);
        assert_eq!(rma.update(2.0), None);
        assert_close(rma.update(4.0), 3.0);
        assert_close(rma.update(7.0), 5.0);
    }
}
