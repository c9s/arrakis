//! Conversion between quote currencies (USDT, USDC, USD, TWD, ...), from
//! rates taken off order books (a USDTTWD book: 1 USDT = mid TWD) and pegs
//! the config declares equal (USD = USDT).

use std::collections::{HashMap, HashSet, VecDeque};

use rust_decimal::Decimal;

/// Known rates between currencies; a conversion may chain them.
#[derive(Debug, Clone, Default)]
pub struct Rates {
    /// (base, quote) -> quote per base.
    rates: HashMap<(String, String), Decimal>,
    pegs: HashSet<(String, String)>,
}

/// The most rates one conversion chains (USDC -> USDT -> TWD is two).
const MAX_HOPS: usize = 3;

impl Rates {
    /// Treats `a` and `b` as worth the same.
    pub fn peg(&mut self, a: &str, b: &str) {
        self.pegs.insert((a.to_owned(), b.to_owned()));
    }

    /// 1 `base` is worth `rate` `quote`; a rate that is not positive removes it.
    pub fn set(&mut self, base: &str, quote: &str, rate: Option<Decimal>) {
        let key = (base.to_owned(), quote.to_owned());
        match rate {
            Some(r) if r > Decimal::ZERO => {
                self.rates.insert(key, r);
            }
            _ => {
                self.rates.remove(&key);
            }
        }
    }

    /// Quote per base: how many `to` one `from` is worth, over the fewest
    /// rates. `None` when no chain of known rates links them.
    pub fn rate(&self, from: &str, to: &str) -> Option<Decimal> {
        if from == to {
            return Some(Decimal::ONE);
        }
        let mut seen = HashSet::from([from.to_owned()]);
        let mut queue = VecDeque::from([(from.to_owned(), Decimal::ONE, 0)]);
        while let Some((at, value, hops)) = queue.pop_front() {
            if hops == MAX_HOPS {
                continue;
            }
            for (next, rate) in self.edges(&at) {
                let value = value * rate;
                if next == to {
                    return Some(value);
                }
                if seen.insert(next.clone()) {
                    queue.push_back((next, value, hops + 1));
                }
            }
        }
        None
    }

    /// `amount` of `from` in `to`.
    pub fn convert(&self, amount: Decimal, from: &str, to: &str) -> Option<Decimal> {
        Some(amount * self.rate(from, to)?)
    }

    /// Currencies one step from `at`, with how many of them one `at` is worth.
    fn edges(&self, at: &str) -> Vec<(String, Decimal)> {
        let mut out = Vec::new();
        for ((base, quote), &rate) in &self.rates {
            if base == at {
                out.push((quote.clone(), rate));
            } else if quote == at {
                out.push((base.clone(), Decimal::ONE / rate));
            }
        }
        for (a, b) in &self.pegs {
            if a == at {
                out.push((b.clone(), Decimal::ONE));
            } else if b == at {
                out.push((a.clone(), Decimal::ONE));
            }
        }
        // Deterministic order, so equal-length chains always pick the same one.
        out.sort_by(|x, y| x.0.cmp(&y.0));
        out
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn direct_inverse_chained_and_pegged_rates() {
        let mut r = Rates::default();
        r.set("USDT", "TWD", Some(dec!(32)));
        r.set("USDC", "USDT", Some(dec!(0.999)));
        r.peg("USD", "USDT");

        assert_eq!(r.rate("USDT", "USDT"), Some(dec!(1)));
        assert_eq!(r.rate("USDT", "TWD"), Some(dec!(32)));
        assert_eq!(r.rate("TWD", "USDT"), Some(dec!(1) / dec!(32)));
        assert_eq!(r.rate("USDC", "TWD"), Some(dec!(0.999) * dec!(32)));
        assert_eq!(r.rate("USD", "TWD"), Some(dec!(32)));
        assert_eq!(
            r.convert(dec!(10000), "USD", "USDC"),
            Some(dec!(10000) / dec!(0.999))
        );
        assert_eq!(r.rate("USDT", "EUR"), None);

        // A book that lost sync takes its rate away.
        r.set("USDT", "TWD", None);
        assert_eq!(r.rate("USDC", "TWD"), None);
        assert_eq!(r.rate("USDC", "USD"), Some(dec!(0.999)));
    }
}
