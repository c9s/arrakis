//! Protobuf messages and gRPC stubs of the arrakis market data service,
//! with conversions to and from [`arrakis_types`].
//!
//! The schema lives in `proto/arrakis/marketdata/v1/marketdata.proto`;
//! clients in other languages generate their stubs from that file.

use std::str::FromStr;

use arrakis_marketdata::Topic;
use arrakis_types::{
    Amount, BookLevels, Decimal, ExchangeId, Interval, KLine, Network, Price, PriceLevel, Product,
    PublicTrade, Quantity, Side, Subscription, Symbol, Ticker, Timestamp, TradeId, Venue,
};

/// Generated code for `arrakis.marketdata.v1`.
#[allow(clippy::all, missing_docs)]
pub mod v1 {
    tonic::include_proto!("arrakis.marketdata.v1");

    /// The encoded `FileDescriptorSet` of the schema, for gRPC server
    /// reflection.
    pub const FILE_DESCRIPTOR_SET: &[u8] =
        include_bytes!(concat!(env!("OUT_DIR"), "/descriptor.bin"));
}

use v1 as pb;

/// A message that does not describe a valid arrakis value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ConvertError(String);

impl ConvertError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

fn decimal(field: &str, s: &str) -> Result<Decimal, ConvertError> {
    Decimal::from_str(s).map_err(|e| ConvertError::new(format!("{field} {s:?}: {e}")))
}

fn interval(s: &str) -> Result<Interval, ConvertError> {
    s.parse().map_err(|e| ConvertError::new(format!("{e}")))
}

fn symbol(s: &str) -> Result<Symbol, ConvertError> {
    if s.is_empty() {
        return Err(ConvertError::new("empty symbol"));
    }
    Ok(Symbol::new(s))
}

impl From<Venue> for pb::Venue {
    fn from(v: Venue) -> Self {
        Self {
            exchange: v.exchange.as_str().to_owned(),
            product: match v.product {
                Product::Spot => pb::Product::Spot,
                Product::UsdtFutures => pb::Product::UsdtFutures,
            }
            .into(),
            network: match v.network {
                Network::Mainnet => pb::Network::Mainnet,
                Network::Testnet => pb::Network::Testnet,
            }
            .into(),
        }
    }
}

impl TryFrom<&pb::Venue> for Venue {
    type Error = ConvertError;

    fn try_from(v: &pb::Venue) -> Result<Self, Self::Error> {
        let exchange =
            ExchangeId::from_str(&v.exchange).map_err(|e| ConvertError::new(format!("{e}")))?;
        let product = match pb::Product::try_from(v.product) {
            Ok(pb::Product::Spot) => Product::Spot,
            Ok(pb::Product::UsdtFutures) => Product::UsdtFutures,
            Ok(pb::Product::Unspecified) | Err(_) => {
                return Err(ConvertError::new("venue product is missing or unknown"));
            }
        };
        let network = match pb::Network::try_from(v.network) {
            Ok(pb::Network::Mainnet) => Network::Mainnet,
            Ok(pb::Network::Testnet) => Network::Testnet,
            Err(_) => return Err(ConvertError::new("unknown venue network")),
        };
        Ok(Self {
            exchange,
            product,
            network,
        })
    }
}

/// Book ticker topics are not on the wire.
impl TryFrom<&Topic> for pb::Topic {
    type Error = ConvertError;

    fn try_from(t: &Topic) -> Result<Self, Self::Error> {
        let channel = match &t.channel {
            Subscription::KLine { symbol, interval } => {
                pb::topic::Channel::Kline(pb::KLineChannel {
                    symbol: symbol.to_string(),
                    interval: interval.as_str().to_owned(),
                })
            }
            Subscription::Depth { symbol } => pb::topic::Channel::Depth(pb::DepthChannel {
                symbol: symbol.to_string(),
            }),
            Subscription::Trade { symbol } => pb::topic::Channel::Trade(pb::TradeChannel {
                symbol: symbol.to_string(),
            }),
            Subscription::Ticker { symbol } => pb::topic::Channel::Ticker(pb::TickerChannel {
                symbol: symbol.to_string(),
            }),
            Subscription::BookTicker { .. } => {
                return Err(ConvertError::new(format!(
                    "{t}: book ticker topics are not published"
                )));
            }
        };
        Ok(Self {
            venue: Some(t.venue.into()),
            channel: Some(channel),
        })
    }
}

impl TryFrom<&pb::Topic> for Topic {
    type Error = ConvertError;

    fn try_from(t: &pb::Topic) -> Result<Self, Self::Error> {
        let venue = t
            .venue
            .as_ref()
            .ok_or_else(|| ConvertError::new("topic has no venue"))?
            .try_into()?;
        let channel = match t.channel.as_ref() {
            Some(pb::topic::Channel::Kline(k)) => Subscription::KLine {
                symbol: symbol(&k.symbol)?,
                interval: interval(&k.interval)?,
            },
            Some(pb::topic::Channel::Depth(d)) => Subscription::Depth {
                symbol: symbol(&d.symbol)?,
            },
            Some(pb::topic::Channel::Trade(c)) => Subscription::Trade {
                symbol: symbol(&c.symbol)?,
            },
            Some(pb::topic::Channel::Ticker(c)) => Subscription::Ticker {
                symbol: symbol(&c.symbol)?,
            },
            None => return Err(ConvertError::new("topic has no channel")),
        };
        Ok(Topic::new(venue, channel))
    }
}

impl From<&KLine> for pb::KLine {
    fn from(k: &KLine) -> Self {
        Self {
            symbol: k.symbol.to_string(),
            interval: k.interval.as_str().to_owned(),
            start_time_ms: k.start_time.as_millis(),
            end_time_ms: k.end_time.as_millis(),
            open: k.open.get().to_string(),
            high: k.high.get().to_string(),
            low: k.low.get().to_string(),
            close: k.close.get().to_string(),
            volume: k.volume.get().to_string(),
            quote_volume: k.quote_volume.get().to_string(),
            trade_count: k.trade_count,
            closed: k.closed,
        }
    }
}

/// A kline back from the wire. The exchange comes from its topic's venue.
pub fn kline_from_proto(exchange: ExchangeId, k: &pb::KLine) -> Result<KLine, ConvertError> {
    Ok(KLine {
        exchange,
        symbol: symbol(&k.symbol)?,
        interval: interval(&k.interval)?,
        start_time: Timestamp::from_millis(k.start_time_ms),
        end_time: Timestamp::from_millis(k.end_time_ms),
        open: Price::new(decimal("open", &k.open)?),
        high: Price::new(decimal("high", &k.high)?),
        low: Price::new(decimal("low", &k.low)?),
        close: Price::new(decimal("close", &k.close)?),
        volume: Quantity::new(decimal("volume", &k.volume)?),
        quote_volume: Amount::new(decimal("quote_volume", &k.quote_volume)?),
        trade_count: k.trade_count,
        closed: k.closed,
    })
}

impl From<&PublicTrade> for pb::PublicTrade {
    fn from(t: &PublicTrade) -> Self {
        Self {
            symbol: t.symbol.to_string(),
            trade_id: t.trade_id.to_string(),
            price: t.price.get().to_string(),
            quantity: t.quantity.get().to_string(),
            taker_side: match t.taker_side {
                Side::Buy => pb::Side::Buy,
                Side::Sell => pb::Side::Sell,
            }
            .into(),
            traded_at_ms: t.traded_at.as_millis(),
        }
    }
}

impl TryFrom<&pb::PublicTrade> for PublicTrade {
    type Error = ConvertError;

    fn try_from(t: &pb::PublicTrade) -> Result<Self, Self::Error> {
        let taker_side = match pb::Side::try_from(t.taker_side) {
            Ok(pb::Side::Buy) => Side::Buy,
            Ok(pb::Side::Sell) => Side::Sell,
            Ok(pb::Side::Unspecified) | Err(_) => {
                return Err(ConvertError::new("trade taker side is missing or unknown"));
            }
        };
        Ok(Self {
            symbol: symbol(&t.symbol)?,
            trade_id: TradeId::new(&t.trade_id),
            price: Price::new(decimal("price", &t.price)?),
            quantity: Quantity::new(decimal("quantity", &t.quantity)?),
            taker_side,
            traded_at: Timestamp::from_millis(t.traded_at_ms),
        })
    }
}

impl From<&Ticker> for pb::Ticker {
    fn from(t: &Ticker) -> Self {
        Self {
            symbol: t.symbol.to_string(),
            open: t.open.get().to_string(),
            high: t.high.get().to_string(),
            low: t.low.get().to_string(),
            last: t.last.get().to_string(),
            volume: t.volume.get().to_string(),
            quote_volume: t.quote_volume.get().to_string(),
            trade_count: t.trade_count,
            window_start_ms: t.window_start.as_millis(),
            event_time_ms: t.updated_at.as_millis(),
        }
    }
}

impl TryFrom<&pb::Ticker> for Ticker {
    type Error = ConvertError;

    fn try_from(t: &pb::Ticker) -> Result<Self, Self::Error> {
        Ok(Self {
            symbol: symbol(&t.symbol)?,
            open: Price::new(decimal("open", &t.open)?),
            high: Price::new(decimal("high", &t.high)?),
            low: Price::new(decimal("low", &t.low)?),
            last: Price::new(decimal("last", &t.last)?),
            volume: Quantity::new(decimal("volume", &t.volume)?),
            quote_volume: Amount::new(decimal("quote_volume", &t.quote_volume)?),
            trade_count: t.trade_count,
            window_start: Timestamp::from_millis(t.window_start_ms),
            updated_at: Timestamp::from_millis(t.event_time_ms),
        })
    }
}

impl From<PriceLevel> for pb::PriceLevel {
    fn from(l: PriceLevel) -> Self {
        Self {
            price: l.price.get().to_string(),
            quantity: l.quantity.get().to_string(),
        }
    }
}

impl TryFrom<&pb::PriceLevel> for PriceLevel {
    type Error = ConvertError;

    fn try_from(l: &pb::PriceLevel) -> Result<Self, Self::Error> {
        Ok(Self {
            price: Price::new(decimal("price", &l.price)?),
            quantity: Quantity::new(decimal("quantity", &l.quantity)?),
        })
    }
}

impl From<&BookLevels> for pb::BookLevels {
    fn from(b: &BookLevels) -> Self {
        Self {
            bids: b.bids.iter().copied().map(Into::into).collect(),
            asks: b.asks.iter().copied().map(Into::into).collect(),
            update_id: b.update_id,
            event_time_ms: b.event_time.as_millis(),
        }
    }
}

/// Book levels back from the wire. The symbol comes from their topic.
pub fn book_levels_from_proto(
    symbol: Symbol,
    b: &pb::BookLevels,
) -> Result<BookLevels, ConvertError> {
    let levels = |side: &[pb::PriceLevel]| {
        side.iter()
            .map(PriceLevel::try_from)
            .collect::<Result<Vec<_>, _>>()
    };
    Ok(BookLevels {
        symbol,
        bids: levels(&b.bids)?,
        asks: levels(&b.asks)?,
        update_id: b.update_id,
        event_time: Timestamp::from_millis(b.event_time_ms),
    })
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    fn kline() -> KLine {
        KLine {
            exchange: ExchangeId::Binance,
            symbol: Symbol::new("BTCUSDT"),
            interval: Interval::M1,
            start_time: Timestamp::from_millis(1_700_000_040_000),
            end_time: Timestamp::from_millis(1_700_000_099_999),
            open: Price::new(dec!(100.5)),
            high: Price::new(dec!(101.25)),
            low: Price::new(dec!(99.000)),
            close: Price::new(dec!(100.75)),
            volume: Quantity::new(dec!(0.00012345)),
            quote_volume: Amount::new(dec!(12.5)),
            trade_count: 42,
            closed: true,
        }
    }

    #[test]
    fn topics_round_trip() {
        for s in [
            "binance:spot:kline:BTCUSDT:1m",
            "binance-testnet:usdt_futures:depth:ETHUSDT",
            "okx:spot:trade:BTCUSDT",
            "binance:usdt_futures:ticker:ETHUSDT",
        ] {
            let topic: Topic = s.parse().unwrap();
            let wire = pb::Topic::try_from(&topic).unwrap();
            assert_eq!(Topic::try_from(&wire).unwrap(), topic);
        }
    }

    #[test]
    fn book_ticker_topics_are_not_on_the_wire() {
        let ticker: Topic = "binance:spot:book_ticker:BTCUSDT".parse().unwrap();
        assert!(pb::Topic::try_from(&ticker).is_err());
    }

    #[test]
    fn invalid_topics_are_refused() {
        let good =
            pb::Topic::try_from(&"okx:spot:depth:BTCUSDT".parse::<Topic>().unwrap()).unwrap();
        let mut t = good.clone();
        t.venue.as_mut().unwrap().product = pb::Product::Unspecified.into();
        assert!(
            Topic::try_from(&t)
                .unwrap_err()
                .to_string()
                .contains("product")
        );
        let mut t = good.clone();
        t.venue.as_mut().unwrap().exchange = "Nas-daq".into();
        assert!(
            Topic::try_from(&t)
                .unwrap_err()
                .to_string()
                .contains("Nas-daq")
        );
        let mut t = good.clone();
        t.channel = None;
        assert!(Topic::try_from(&t).is_err());
        let mut t = good;
        t.channel = Some(pb::topic::Channel::Kline(pb::KLineChannel {
            symbol: "BTCUSDT".into(),
            interval: "7m".into(),
        }));
        assert!(Topic::try_from(&t).is_err());
    }

    #[test]
    fn klines_keep_exact_decimals() {
        let k = kline();
        let wire = pb::KLine::from(&k);
        assert_eq!(wire.open, "100.5");
        assert_eq!(
            wire.low, "99.000",
            "scale is kept, not rounded through a float"
        );
        assert_eq!(kline_from_proto(ExchangeId::Binance, &wire).unwrap(), k);

        let mut bad = wire;
        bad.close = "1e".into();
        assert!(
            kline_from_proto(ExchangeId::Binance, &bad)
                .unwrap_err()
                .to_string()
                .contains("close")
        );
    }

    #[test]
    fn trades_and_tickers_round_trip() {
        let trade = PublicTrade {
            symbol: Symbol::new("BTCUSDT"),
            trade_id: TradeId::from(42),
            price: Price::new(dec!(100.10)),
            quantity: Quantity::new(dec!(0.005)),
            taker_side: Side::Sell,
            traded_at: Timestamp::from_millis(9),
        };
        let wire = pb::PublicTrade::from(&trade);
        assert_eq!((wire.price.as_str(), wire.taker_side), ("100.10", 2));
        assert_eq!(PublicTrade::try_from(&wire).unwrap(), trade);
        let mut bad = wire;
        bad.taker_side = 0;
        assert!(PublicTrade::try_from(&bad).is_err());

        let ticker = Ticker {
            symbol: Symbol::new("BTCUSDT"),
            open: Price::new(dec!(100)),
            high: Price::new(dec!(110)),
            low: Price::new(dec!(90)),
            last: Price::new(dec!(105.5)),
            volume: Quantity::new(dec!(12)),
            quote_volume: Amount::new(dec!(1200)),
            trade_count: 7,
            window_start: Timestamp::from_millis(1),
            updated_at: Timestamp::from_millis(2),
        };
        assert_eq!(
            Ticker::try_from(&pb::Ticker::from(&ticker)).unwrap(),
            ticker
        );
    }

    #[test]
    fn book_levels_round_trip() {
        let levels = BookLevels {
            symbol: Symbol::new("BTCUSDT"),
            bids: vec![PriceLevel {
                price: Price::new(dec!(100.1)),
                quantity: Quantity::new(dec!(2)),
            }],
            asks: vec![PriceLevel {
                price: Price::new(dec!(100.2)),
                quantity: Quantity::ZERO,
            }],
            update_id: 7,
            event_time: Timestamp::from_millis(5),
        };
        let wire = pb::BookLevels::from(&levels);
        assert_eq!(
            book_levels_from_proto(Symbol::new("BTCUSDT"), &wire).unwrap(),
            levels
        );
    }
}
