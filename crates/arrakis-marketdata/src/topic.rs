use std::fmt;
use std::str::FromStr;

use arrakis_types::{ExchangeId, Interval, Network, Product, Subscription, Symbol, Venue};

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

    pub fn trade(venue: Venue, symbol: Symbol) -> Self {
        Self::new(venue, Subscription::Trade { symbol })
    }

    pub fn ticker(venue: Venue, symbol: Symbol) -> Self {
        Self::new(venue, Subscription::Ticker { symbol })
    }

    pub fn symbol(&self) -> &Symbol {
        self.channel.symbol()
    }
}

/// `binance:spot:kline:BTCUSDT:1m`, `okx-testnet:spot:book_ticker:BTCUSDT`,
/// `binance:spot:trade:BTCUSDT`, `binance:spot:ticker:BTCUSDT`.
impl fmt::Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:", self.venue)?;
        match &self.channel {
            Subscription::KLine { symbol, interval } => write!(f, "kline:{symbol}:{interval}"),
            Subscription::BookTicker { symbol } => write!(f, "book_ticker:{symbol}"),
            Subscription::Trade { symbol } => write!(f, "trade:{symbol}"),
            Subscription::Depth { symbol } => write!(f, "depth:{symbol}"),
            Subscription::Ticker { symbol } => write!(f, "ticker:{symbol}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid topic {topic:?}: {reason}")]
pub struct ParseTopicError {
    topic: String,
    reason: String,
}

/// The [`Display`](fmt::Display) form back:
/// `{exchange}[-testnet]:{product}:{channel}:{symbol}[:{interval}]`.
impl FromStr for Topic {
    type Err = ParseTopicError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let err = |reason: String| ParseTopicError {
            topic: s.to_owned(),
            reason,
        };
        let parts: Vec<&str> = s.split(':').collect();
        let (venue, product, channel, symbol, rest) = match parts.as_slice() {
            [v, p, c, sym, rest @ ..] if !sym.is_empty() => (*v, *p, *c, *sym, rest),
            _ => {
                return Err(err(
                    "expected exchange:product:channel:symbol[:interval]".into()
                ));
            }
        };
        let (exchange, network) = match venue.strip_suffix("-testnet") {
            Some(e) => (e, Network::Testnet),
            None => (venue, Network::Mainnet),
        };
        let exchange: ExchangeId = exchange.parse().map_err(|e| err(format!("{e}")))?;
        let product = match product {
            "spot" => Product::Spot,
            "usdt_futures" => Product::UsdtFutures,
            other => return Err(err(format!("unknown product {other:?}"))),
        };
        let symbol = Symbol::new(symbol);
        let channel = match (channel, rest) {
            ("kline", [interval]) => Subscription::KLine {
                symbol,
                interval: interval.parse().map_err(|e| err(format!("{e}")))?,
            },
            ("kline", _) => return Err(err("a kline topic ends with :interval".into())),
            ("book_ticker", []) => Subscription::BookTicker { symbol },
            ("trade", []) => Subscription::Trade { symbol },
            ("depth", []) => Subscription::Depth { symbol },
            ("ticker", []) => Subscription::Ticker { symbol },
            ("book_ticker" | "trade" | "depth" | "ticker", _) => {
                return Err(err(format!("a {channel} topic ends with the symbol")));
            }
            (other, _) => return Err(err(format!("unknown channel {other:?}"))),
        };
        let venue = Venue {
            exchange,
            product,
            network,
        };
        Ok(Self::new(venue, channel))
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

    #[test]
    fn parses_what_it_displays() {
        for s in [
            "binance:spot:kline:BTCUSDT:1m",
            "binance-testnet:usdt_futures:depth:ETHUSDT",
            "okx:spot:book_ticker:BTCUSDT",
            "bybit-testnet:spot:trade:SOLUSDT",
            "binance:usdt_futures:ticker:BTCUSDT",
        ] {
            let t: Topic = s.parse().unwrap();
            assert_eq!(t.to_string(), s);
        }
        let t: Topic = "binance-testnet:spot:kline:BTCUSDT:15m".parse().unwrap();
        assert_eq!(t.venue.network, Network::Testnet);
        assert_eq!(
            t.channel,
            Subscription::KLine {
                symbol: Symbol::new("BTCUSDT"),
                interval: Interval::M15
            }
        );
    }

    #[test]
    fn rejects_malformed_topics() {
        for (s, why) in [
            ("binance:spot:kline:BTCUSDT", "ends with :interval"),
            ("binance:spot:kline:BTCUSDT:7m", "unsupported interval"),
            ("binance:margin:depth:BTCUSDT", "unknown product"),
            ("No_pe:spot:depth:BTCUSDT", "invalid exchange name"),
            ("binance:spot:depth:BTCUSDT:1m", "ends with the symbol"),
            ("binance:spot:ticker:BTCUSDT:1d", "ends with the symbol"),
            ("binance:spot:candles:BTCUSDT", "unknown channel"),
            ("binance:spot:depth:", "expected exchange"),
            ("binance:spot", "expected exchange"),
        ] {
            let err = s.parse::<Topic>().unwrap_err().to_string();
            assert!(err.contains(why), "{s}: {err}");
        }
    }
}
