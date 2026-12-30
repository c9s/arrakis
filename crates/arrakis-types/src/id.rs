//! Small string identifiers. They are cheap to clone (inline up to 23 bytes)
//! and distinct types so a symbol cannot be passed where a currency is
//! expected.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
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

/// An exchange, by its lower-case name: one whose adapter is part of
/// arrakis, or one added from outside ([`ExchangeId::custom`]).
///
/// A name parses whether or not an adapter for it is linked in, so that a
/// client or a gateway can read any server's topics. Which exchanges a
/// binary can connect to is up to its registry (`arrakis::exchange`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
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
    /// An exchange arrakis itself has no adapter for. Never one of the
    /// names above: only made by [`ExchangeId::custom`] and parsing.
    Custom(ExchangeName),
}

/// The name of an [`ExchangeId::Custom`], kept inline so that the id stays
/// `Copy`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExchangeName {
    // Zero padded, so the derived order is the names' order.
    bytes: [u8; Self::MAX_LEN],
    len: u8,
}

impl ExchangeName {
    /// Longest name, in bytes.
    pub const MAX_LEN: usize = 16;

    /// `None` unless `name` is 1 to 16 of `a-z` and `0-9`, a letter first.
    /// (`:` and `-` have a meaning in topics.)
    const fn new(name: &str) -> Option<Self> {
        let name = name.as_bytes();
        if name.is_empty() || name.len() > Self::MAX_LEN || !name[0].is_ascii_lowercase() {
            return None;
        }
        let mut bytes = [0; Self::MAX_LEN];
        let mut i = 0;
        while i < name.len() {
            if !name[i].is_ascii_lowercase() && !name[i].is_ascii_digit() {
                return None;
            }
            bytes[i] = name[i];
            i += 1;
        }
        Some(Self {
            bytes,
            len: name.len() as u8,
        })
    }

    pub const fn as_str(&self) -> &str {
        match std::str::from_utf8(self.bytes.split_at(self.len as usize).0) {
            Ok(name) => name,
            Err(_) => unreachable!(),
        }
    }
}

impl fmt::Debug for ExchangeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl ExchangeId {
    /// The exchanges arrakis has an adapter for.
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

    /// The id of an exchange whose adapter lives outside arrakis:
    ///
    /// ```
    /// # use arrakis_types::ExchangeId;
    /// const ACME: ExchangeId = ExchangeId::custom("acme");
    /// assert_eq!("acme".parse(), Ok(ACME));
    /// ```
    ///
    /// # Panics
    ///
    /// When `name` is not 1 to 16 of `a-z` and `0-9` starting with a letter,
    /// or belongs to an exchange of [`ExchangeId::ALL`]. In a `const`, as
    /// above, that is a compile error.
    pub const fn custom(name: &str) -> Self {
        let Some(custom) = ExchangeName::new(name) else {
            panic!("an exchange name is 1 to 16 of a-z and 0-9, starting with a letter");
        };
        let mut i = 0;
        while i < Self::ALL.len() {
            if same(Self::ALL[i].as_str(), name) {
                panic!("arrakis has an exchange of this name");
            }
            i += 1;
        }
        Self::Custom(custom)
    }

    pub const fn as_str(&self) -> &str {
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
            Self::Custom(name) => name.as_str(),
        }
    }
}

/// `a == b`, which is not `const`.
const fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

impl fmt::Display for ExchangeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid exchange name {0:?}: 1 to 16 of a-z and 0-9, starting with a letter")]
pub struct ParseExchangeIdError(String);

/// The lower-case name, as [`ExchangeId::as_str`] spells it. A well-formed
/// name that is not in [`ExchangeId::ALL`] is a [`ExchangeId::Custom`].
impl FromStr for ExchangeId {
    type Err = ParseExchangeIdError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|e| e.as_str() == s)
            .or_else(|| ExchangeName::new(s).map(Self::Custom))
            .ok_or_else(|| ParseExchangeIdError(s.to_owned()))
    }
}

impl Serialize for ExchangeId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ExchangeId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = std::borrow::Cow::<str>::deserialize(deserializer)?;
        name.parse().map_err(serde::de::Error::custom)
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

    #[test]
    fn a_custom_exchange_round_trips_and_never_shadows_a_known_one() {
        const ACME: ExchangeId = ExchangeId::custom("acme");
        assert_eq!(ACME.as_str(), "acme");
        assert_eq!("acme".parse(), Ok(ACME));
        assert_eq!(serde_json::to_string(&ACME).unwrap(), "\"acme\"");
        assert_eq!(
            serde_json::from_str::<ExchangeId>("\"acme\"").unwrap(),
            ACME
        );
        // From an owned string too (no borrowing from the input).
        assert_eq!(
            serde_json::from_value::<ExchangeId>("acme".into()).unwrap(),
            ACME
        );
        assert_eq!(format!("{ACME:?}"), "Custom(\"acme\")");
        assert_eq!("binance".parse(), Ok(ExchangeId::Binance));
        assert!(ExchangeId::custom("abc") < ExchangeId::custom("abcd"));
        assert!(ExchangeId::custom("abcd") < ExchangeId::custom("abd"));

        assert!("exactly16letters".parse::<ExchangeId>().is_ok());
        for bad in [
            "",
            "Acme",
            "ac-me",
            "ac:me",
            "1acme",
            "seventeen17letter",
            "é",
        ] {
            assert!(bad.parse::<ExchangeId>().is_err(), "{bad:?}");
        }
    }

    #[test]
    #[should_panic(expected = "has an exchange of this name")]
    fn a_custom_exchange_cannot_take_a_known_name() {
        let _ = ExchangeId::custom("kraken");
    }
}
