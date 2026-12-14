//! Decimal newtypes that keep prices, quantities and quote amounts apart.
//!
//! Multiplying a [`Price`] by a [`Quantity`] yields an [`Amount`] (quote
//! currency); dividing an [`Amount`] by a [`Price`] yields a [`Quantity`].
//! Mixing them up any other way is a compile error. Use `.get()` to drop to
//! a raw [`Decimal`] when doing math the types do not model.

use std::fmt;
use std::iter::Sum;
use std::ops::{Add, AddAssign, Div, Mul, Neg, Sub, SubAssign};
use std::str::FromStr;

use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};

macro_rules! decimal_newtype {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(
            Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(Decimal);

        impl $name {
            pub const ZERO: Self = Self(Decimal::ZERO);

            #[inline]
            pub const fn new(value: Decimal) -> Self {
                Self(value)
            }

            #[inline]
            pub const fn get(self) -> Decimal {
                self.0
            }

            #[inline]
            pub fn is_zero(self) -> bool {
                self.0.is_zero()
            }

            #[inline]
            pub fn is_positive(self) -> bool {
                self.0.is_sign_positive() && !self.0.is_zero()
            }

            #[inline]
            pub fn is_negative(self) -> bool {
                self.0.is_sign_negative() && !self.0.is_zero()
            }

            #[inline]
            pub fn abs(self) -> Self {
                Self(self.0.abs())
            }

            /// Rounds toward zero to a multiple of `step`. A zero step returns
            /// the value unchanged.
            pub fn trunc_to_step(self, step: Self) -> Self {
                if step.0.is_zero() {
                    return self;
                }
                Self((self.0 / step.0).trunc() * step.0)
            }

            /// Rounds to the nearest multiple of `step` (midpoint away from
            /// zero). A zero step returns the value unchanged.
            pub fn round_to_step(self, step: Self) -> Self {
                if step.0.is_zero() {
                    return self;
                }
                Self(
                    (self.0 / step.0)
                        .round_dp_with_strategy(0, RoundingStrategy::MidpointAwayFromZero)
                        * step.0,
                )
            }
        }

        impl From<Decimal> for $name {
            #[inline]
            fn from(value: Decimal) -> Self {
                Self(value)
            }
        }

        impl From<$name> for Decimal {
            #[inline]
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl FromStr for $name {
            type Err = rust_decimal::Error;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Decimal::from_str(s).map(Self)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0.normalize(), f)
            }
        }

        impl Add for $name {
            type Output = Self;
            #[inline]
            fn add(self, rhs: Self) -> Self {
                Self(self.0 + rhs.0)
            }
        }

        impl Sub for $name {
            type Output = Self;
            #[inline]
            fn sub(self, rhs: Self) -> Self {
                Self(self.0 - rhs.0)
            }
        }

        impl AddAssign for $name {
            #[inline]
            fn add_assign(&mut self, rhs: Self) {
                self.0 += rhs.0;
            }
        }

        impl SubAssign for $name {
            #[inline]
            fn sub_assign(&mut self, rhs: Self) {
                self.0 -= rhs.0;
            }
        }

        impl Neg for $name {
            type Output = Self;
            #[inline]
            fn neg(self) -> Self {
                Self(-self.0)
            }
        }

        /// Scaling by a dimensionless factor.
        impl Mul<Decimal> for $name {
            type Output = Self;
            #[inline]
            fn mul(self, rhs: Decimal) -> Self {
                Self(self.0 * rhs)
            }
        }

        /// Scaling by a dimensionless factor.
        impl Div<Decimal> for $name {
            type Output = Self;
            #[inline]
            fn div(self, rhs: Decimal) -> Self {
                Self(self.0 / rhs)
            }
        }

        /// Ratio of two values of the same kind.
        impl Div for $name {
            type Output = Decimal;
            #[inline]
            fn div(self, rhs: Self) -> Decimal {
                self.0 / rhs.0
            }
        }

        impl Sum for $name {
            fn sum<I: Iterator<Item = Self>>(iter: I) -> Self {
                Self(iter.map(|v| v.0).sum())
            }
        }
    };
}

decimal_newtype!(
    /// A price in quote currency per unit of base currency.
    Price
);
decimal_newtype!(
    /// A quantity in base currency (or contracts, for futures).
    Quantity
);
decimal_newtype!(
    /// An amount in quote currency, such as notional value, fees or PnL.
    Amount
);

impl Mul<Quantity> for Price {
    type Output = Amount;
    #[inline]
    fn mul(self, rhs: Quantity) -> Amount {
        Amount(self.0 * rhs.0)
    }
}

impl Mul<Price> for Quantity {
    type Output = Amount;
    #[inline]
    fn mul(self, rhs: Price) -> Amount {
        Amount(self.0 * rhs.0)
    }
}

impl Div<Price> for Amount {
    type Output = Quantity;
    #[inline]
    fn div(self, rhs: Price) -> Quantity {
        Quantity(self.0 / rhs.0)
    }
}

impl Div<Quantity> for Amount {
    type Output = Price;
    #[inline]
    fn div(self, rhs: Quantity) -> Price {
        Price(self.0 / rhs.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn notional_math_keeps_units() {
        let price = Price::new(dec!(25000.5));
        let qty = Quantity::new(dec!(0.002));
        let notional: Amount = price * qty;
        assert_eq!(notional, Amount::new(dec!(50.001)));
        assert_eq!(notional / price, qty);
        assert_eq!(notional / qty, price);
    }

    #[test]
    fn step_rounding() {
        let step = Quantity::new(dec!(0.001));
        assert_eq!(
            Quantity::new(dec!(1.23456)).trunc_to_step(step),
            Quantity::new(dec!(1.234))
        );
        assert_eq!(
            Quantity::new(dec!(1.2345)).round_to_step(step),
            Quantity::new(dec!(1.235))
        );
        assert_eq!(
            Quantity::new(dec!(-1.2349)).trunc_to_step(step),
            Quantity::new(dec!(-1.234))
        );
        assert_eq!(
            Quantity::new(dec!(1.5)).trunc_to_step(Quantity::ZERO),
            Quantity::new(dec!(1.5))
        );
    }

    #[test]
    fn serde_is_transparent_string() {
        let p: Price = serde_json::from_str("\"0.10\"").unwrap();
        assert_eq!(p, Price::new(dec!(0.1)));
        let p: Price = serde_json::from_str("0.1").unwrap();
        assert_eq!(p, Price::new(dec!(0.1)));
        assert_eq!(
            serde_json::to_string(&Price::new(dec!(1.50))).unwrap(),
            "\"1.50\""
        );
        assert_eq!(Price::new(dec!(1.50)).to_string(), "1.5");
    }
}
