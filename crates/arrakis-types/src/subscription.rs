use serde::{Deserialize, Serialize};

use crate::{Interval, Symbol};

/// A public market data channel. Strategies declare these; exchange adapters
/// translate them into their own stream names.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "channel", rename_all = "snake_case")]
pub enum Subscription {
    KLine {
        symbol: Symbol,
        interval: Interval,
    },
    BookTicker {
        symbol: Symbol,
    },
    Trade {
        symbol: Symbol,
    },
    /// The full order book, kept in sync from a snapshot plus deltas.
    Depth {
        symbol: Symbol,
    },
    /// Rolling 24-hour statistics, as the exchange computes them.
    Ticker {
        symbol: Symbol,
    },
}

impl Subscription {
    pub fn symbol(&self) -> &Symbol {
        match self {
            Self::KLine { symbol, .. }
            | Self::BookTicker { symbol }
            | Self::Trade { symbol }
            | Self::Depth { symbol }
            | Self::Ticker { symbol } => symbol,
        }
    }
}
