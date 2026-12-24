//! Small string identifiers. They are cheap to clone (inline up to 23 bytes)
//! and distinct types so a symbol cannot be passed where a currency is
//! expected.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use smol_str::SmolStr;

macro_rules! string_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(SmolStr);

        impl $name {
            pub fn new(value: impl AsRef<str>) -> Self {
                Self(SmolStr::new(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self::new(value)
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(SmolStr::from(value))
            }
        }
    };
}

string_id!(
    /// A normalized market symbol such as `BTCUSDT`. Exchange adapters map it
    /// to and from their own local symbol.
    Symbol
);
string_id!(
    /// A currency or asset code such as `BTC` or `USDT`.
    Currency
);
string_id!(
    /// The name of a configured session (one exchange account in one market
    /// type), as written in the config file.
    SessionId
);

string_id!(
    /// A client-assigned order id, used to match exchange order updates back to
    /// the strategy that submitted the order.
    ClientOrderId
);
string_id!(
    /// Exchange-assigned order id. A string, since exchanges differ: Binance
    /// and MAX use integers, Coinbase and Bybit UUIDs, KuCoin hex strings.
    OrderId
);
string_id!(
    /// Exchange-assigned trade (fill) id. A string for the same reason as
    /// [`OrderId`].
    TradeId
);

macro_rules! from_integer {
    ($($name:ident),*) => {$(
        impl From<u64> for $name {
            fn from(value: u64) -> Self {
                Self(SmolStr::new(value.to_string()))
            }
        }
    )*};
}
from_integer!(OrderId, TradeId);

/// Exchanges arrakis knows how to talk to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum ExchangeId {
    Binance,
    Max,
    Okx,
    Bybit,
    Bitget,
    Kucoin,
    Coinbase,
    Bitfinex,
    Backpack,
    Kraken,
    Gate,
    Htx,
    CryptoCom,
    Whitebit,
    Bullish,
}

impl ExchangeId {
    pub const ALL: [Self; 15] = [
        Self::Binance,
        Self::Max,
        Self::Okx,
        Self::Bybit,
        Self::Bitget,
        Self::Kucoin,
        Self::Coinbase,
        Self::Bitfinex,
        Self::Backpack,
        Self::Kraken,
        Self::Gate,
        Self::Htx,
        Self::CryptoCom,
        Self::Whitebit,
        Self::Bullish,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Binance => "binance",
            Self::Max => "max",
            Self::Okx => "okx",
            Self::Bybit => "bybit",
            Self::Bitget => "bitget",
            Self::Kucoin => "kucoin",
            Self::Coinbase => "coinbase",
            Self::Bitfinex => "bitfinex",
            Self::Backpack => "backpack",
            Self::Kraken => "kraken",
            Self::Gate => "gate",
            Self::Htx => "htx",
            Self::CryptoCom => "cryptocom",
            Self::Whitebit => "whitebit",
            Self::Bullish => "bullish",
        }
    }
}

impl fmt::Display for ExchangeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown exchange {0:?}")]
pub struct ParseExchangeIdError(String);

/// The lower-case name, as [`ExchangeId::as_str`] spells it.
impl FromStr for ExchangeId {
    type Err = ParseExchangeIdError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|e| e.as_str() == s)
            .ok_or_else(|| ParseExchangeIdError(s.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exchange_id_round_trips_through_its_name() {
        for e in ExchangeId::ALL {
            assert_eq!(e.as_str().parse::<ExchangeId>(), Ok(e));
            let json = serde_json::to_string(&e).unwrap();
            assert_eq!(
                json,
                format!("\"{}\"", e.as_str()),
                "serde uses the same name"
            );
        }
        assert!("Binance".parse::<ExchangeId>().is_err());
    }
}
