use std::fmt;

use arrakis_types::{Interval, Subscription, Symbol, Venue};

/// One stream of market data: a channel on a venue. Topics carry the
/// venue, so one store (or one service) can hold several exchanges, and
/// two sessions on the same venue share a topic.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Topic {
    pub venue: Venue,
    pub channel: Subscription,
}

impl Topic {
    pub fn new(venue: Venue, channel: Subscription) -> Self {
        Self { venue, channel }
    }

    pub fn kline(venue: Venue, symbol: Symbol, interval: Interval) -> Self {
        Self::new(venue, Subscription::KLine { symbol, interval })
    }

    pub fn depth(venue: Venue, symbol: Symbol) -> Self {
        Self::new(venue, Subscription::Depth { symbol })
    }

    pub fn symbol(&self) -> &Symbol {
        self.channel.symbol()
    }
}

/// `binance:spot:kline:BTCUSDT:1m`, `okx-testnet:spot:book_ticker:BTCUSDT`.
impl fmt::Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:", self.venue)?;
        match &self.channel {
            Subscription::KLine { symbol, interval } => write!(f, "kline:{symbol}:{interval}"),
            Subscription::BookTicker { symbol } => write!(f, "book_ticker:{symbol}"),
            Subscription::Trade { symbol } => write!(f, "trade:{symbol}"),
            Subscription::Depth { symbol } => write!(f, "depth:{symbol}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use arrakis_types::{ExchangeId, MarketType, Network};

    use super::*;

    #[test]
    fn display() {
        let venue = Venue::new(ExchangeId::Binance, MarketType::Spot, Network::Mainnet);
        let t = Topic::kline(venue, Symbol::new("BTCUSDT"), Interval::M1);
        assert_eq!(t.to_string(), "binance:spot:kline:BTCUSDT:1m");
        let t = Topic::new(
            venue,
            Subscription::BookTicker {
                symbol: Symbol::new("ETHUSDT"),
            },
        );
        assert_eq!(t.to_string(), "binance:spot:book_ticker:ETHUSDT");
    }
}
