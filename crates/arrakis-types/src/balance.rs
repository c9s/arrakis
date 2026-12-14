use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::Currency;

/// Balance of one currency. All amounts are in that currency.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Balance {
    pub currency: Currency,
    pub available: Decimal,
    #[serde(default)]
    pub locked: Decimal,
    /// Margin only.
    #[serde(default)]
    pub borrowed: Decimal,
    /// Margin only: accrued interest not yet repaid.
    #[serde(default)]
    pub interest: Decimal,
}

impl Balance {
    pub fn new(currency: Currency, available: Decimal) -> Self {
        Self {
            currency,
            available,
            locked: Decimal::ZERO,
            borrowed: Decimal::ZERO,
            interest: Decimal::ZERO,
        }
    }

    pub fn total(&self) -> Decimal {
        self.available + self.locked
    }

    /// What is ours after paying back debt and interest.
    pub fn net(&self) -> Decimal {
        self.total() - self.borrowed - self.interest
    }
}

/// Balances keyed by currency. Ordered, so logs and backtest output are
/// deterministic.
pub type BalanceMap = BTreeMap<Currency, Balance>;
