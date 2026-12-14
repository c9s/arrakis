/// A crossing between two series.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cross {
    /// The fast series moved from at-or-below to above the slow one.
    Over,
    /// The fast series moved from at-or-above to below the slow one.
    Under,
}

/// Detects when one series crosses another, e.g. a fast EMA crossing a
/// slow one.
#[derive(Debug, Clone, Default)]
pub struct CrossDetector {
    prev_diff: Option<f64>,
}

impl CrossDetector {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feeds the current values of both series. Reports a cross only when
    /// the sign of `fast - slow` changes strictly, so touching without
    /// crossing does not count.
    pub fn update(&mut self, fast: f64, slow: f64) -> Option<Cross> {
        let diff = fast - slow;
        let cross = match self.prev_diff {
            Some(prev) if prev <= 0.0 && diff > 0.0 => Some(Cross::Over),
            Some(prev) if prev >= 0.0 && diff < 0.0 => Some(Cross::Under),
            _ => None,
        };
        // Remember a touch (diff == 0) only if we had nothing before, so a
        // dip to equality then back does not count as a cross.
        if diff != 0.0 || self.prev_diff.is_none() {
            self.prev_diff = Some(diff);
        }
        cross
    }

    pub fn reset(&mut self) {
        self.prev_diff = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_crosses() {
        let mut c = CrossDetector::new();
        assert_eq!(c.update(1.0, 2.0), None);
        assert_eq!(c.update(3.0, 2.0), Some(Cross::Over));
        assert_eq!(c.update(4.0, 2.0), None);
        // Touch and back up: not a cross.
        assert_eq!(c.update(2.0, 2.0), None);
        assert_eq!(c.update(3.0, 2.0), None);
        assert_eq!(c.update(1.0, 2.0), Some(Cross::Under));
    }
}
