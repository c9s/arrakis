use serde::{Deserialize, Serialize};

use crate::{PriceLevel, Symbol, Timestamp};

/// A change to an order book, already checked for continuity by the
/// exchange adapter: deltas follow their snapshot without gaps, and a
/// detected gap is reported as [`BookUpdate::Stale`] before the adapter
/// fetches a fresh snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BookUpdate {
    /// The whole book: replaces whatever was there.
    Snapshot(BookLevels),
    /// Changed levels only. A zero quantity removes the level.
    Delta(BookLevels),
    /// The book is out of sync until the next snapshot.
    Stale { symbol: Symbol },
}

impl BookUpdate {
    pub fn symbol(&self) -> &Symbol {
        match self {
            Self::Snapshot(b) | Self::Delta(b) => &b.symbol,
            Self::Stale { symbol } => symbol,
        }
    }
}

/// Price levels of one side or both, with absolute quantities.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLevels {
    pub symbol: Symbol,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    /// The exchange's id of the last change included, increasing; 0 when
    /// the exchange has none.
    pub update_id: u64,
    pub event_time: Timestamp,
}
