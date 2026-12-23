//! What the engine publishes. Serializable, for the web, strategies and
//! recording alike.

use std::collections::BTreeMap;

use arrakis_types::{Amount, Price, Timestamp};
use rust_decimal::Decimal;
use serde::Serialize;

use crate::depth::Sweep;

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PriceUpdate {
    Book(Box<BookQuote>),
    Index(IndexPrice),
    Mark(MarkPrice),
}

impl PriceUpdate {
    /// The book topic, index or mark name it is about.
    pub fn name(&self) -> &str {
        match self {
            Self::Book(b) => &b.topic,
            Self::Index(i) => &i.name,
            Self::Mark(m) => &m.name,
        }
    }

    /// The pricing topic it is published on: `quote:<venue>:<symbol>` (see
    /// [`quote_topic`]), `index:<name>` or `mark:<name>`.
    pub fn topic(&self) -> String {
        match self {
            Self::Book(b) => quote_topic(&b.topic),
            Self::Index(i) => format!("index:{}", i.name),
            Self::Mark(m) => format!("mark:{}", m.name),
        }
    }
}

/// `quote:binance:spot:BTCUSDT` for the book `binance:spot:depth:BTCUSDT`.
pub fn quote_topic(book: &str) -> String {
    let mut parts: Vec<&str> = book.split(':').collect();
    if parts.len() == 4 && parts[2] == "depth" {
        parts.remove(2);
    }
    format!("quote:{}", parts.join(":"))
}

/// One venue's book, priced. Everything is `None` while the book is out of
/// sync (`synced` false) or the side is empty.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct BookQuote {
    pub topic: String,
    /// Currency of the prices and values (the symbol's quote asset).
    pub quote: String,
    pub synced: bool,
    /// When this was computed.
    pub at: Timestamp,
    /// Exchange time of the book's last change.
    pub book_time: Timestamp,
    pub bid: Option<Price>,
    pub ask: Option<Price>,
    pub mid: Option<Price>,
    /// The venue's taker fee (0.001 is 0.1%).
    pub fee: Decimal,
    /// Best bid less the fee: what selling a little actually gets.
    pub bid_after_fee: Option<Price>,
    /// Best ask plus the fee: what buying a little actually costs.
    pub ask_after_fee: Option<Price>,
    pub depth: Depth,
    pub liquidity: Liquidity,
}

/// Taking a fixed notional from each side.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Depth {
    /// The notional asked for, in `currency` (10,000 USD).
    pub notional: Decimal,
    pub currency: String,
    /// The same in the book's quote currency; `None` without a rate.
    pub notional_in_quote: Option<Amount>,
    /// Selling the notional into the bids; `None` if they hold less.
    pub sell: Option<Sweep>,
    /// Buying the notional from the asks; `None` if they hold less.
    pub buy: Option<Sweep>,
    pub sell_after_fee: Option<Price>,
    pub buy_after_fee: Option<Price>,
}

/// The value resting within `band` of the mid.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Liquidity {
    pub band: Decimal,
    /// In the book's quote currency.
    pub bid: Option<Amount>,
    pub ask: Option<Amount>,
    /// The same in the depth currency (USD); `None` without a rate.
    pub bid_in_currency: Option<Decimal>,
    pub ask_in_currency: Option<Decimal>,
    pub currency: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct IndexPrice {
    pub name: String,
    pub quote: String,
    pub at: Timestamp,
    /// Median of the sources' mids, all of them in sync.
    pub median: Option<Price>,
    /// Weighted mean of the sources within `max_deviation` of the median;
    /// `None` with fewer than `min_sources`.
    pub index: Option<Price>,
    /// The index in each currency of `also`, where a rate is known.
    pub converted: BTreeMap<String, Price>,
    pub sources: Vec<IndexSource>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct IndexSource {
    pub topic: String,
    /// Its mid in the index's quote currency.
    pub price: Option<Price>,
    /// Share of the index (weights sum to 1 over the included sources).
    pub weight: Decimal,
    pub status: SourceStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceStatus {
    Included,
    /// Out of sync or one side empty.
    NoBook,
    /// No rate from its quote currency to the index's.
    NoRate,
    /// Further than `max_deviation` from the median.
    Outlier,
}

/// A contract's mark price: the median of the index plus the averaged basis,
/// the contract's mid and its last trade (as exchanges compute it, without
/// the funding term).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MarkPrice {
    pub name: String,
    pub quote: String,
    pub at: Timestamp,
    pub mark: Option<Price>,
    pub index: Option<Price>,
    pub contract_mid: Option<Price>,
    pub last_trade: Option<Price>,
    /// Time-weighted average of contract mid − index.
    pub basis: Option<Price>,
}
