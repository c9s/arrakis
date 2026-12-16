use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{ExchangeId, MarketType};

/// The instrument family market data belongs to. Margin accounts trade the
/// spot instruments, so they share spot market data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Product {
    Spot,
    UsdtFutures,
}

impl Product {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::UsdtFutures => "usdt_futures",
        }
    }
}

impl From<MarketType> for Product {
    fn from(market_type: MarketType) -> Self {
        match market_type {
            MarketType::Spot | MarketType::Margin { .. } => Self::Spot,
            MarketType::UsdtFutures => Self::UsdtFutures,
        }
    }
}

/// Production or the exchange's test environment (testnet, sandbox, demo
/// trading). Their prices differ, so their market data never mixes.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Network {
    #[default]
    Mainnet,
    Testnet,
}

/// Where market data comes from: one exchange, one instrument family, one
/// network. Sessions on the same venue see the same market data, whichever
/// account they trade.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Venue {
    pub exchange: ExchangeId,
    pub product: Product,
    pub network: Network,
}

impl Venue {
    pub fn new(exchange: ExchangeId, market_type: MarketType, network: Network) -> Self {
        Self {
            exchange,
            product: market_type.into(),
            network,
        }
    }
}

/// `binance:spot`, or `binance-testnet:usdt_futures`.
impl fmt::Display for Venue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.exchange.as_str())?;
        if self.network == Network::Testnet {
            f.write_str("-testnet")?;
        }
        write!(f, ":{}", self.product.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn margin_shares_spot_data() {
        let spot = Venue::new(ExchangeId::Binance, MarketType::Spot, Network::Mainnet);
        let margin = Venue::new(
            ExchangeId::Binance,
            MarketType::Margin { isolated: true },
            Network::Mainnet,
        );
        assert_eq!(spot, margin);
        assert_ne!(
            spot,
            Venue::new(ExchangeId::Binance, MarketType::Spot, Network::Testnet)
        );
    }

    #[test]
    fn display() {
        let v = Venue::new(
            ExchangeId::Binance,
            MarketType::UsdtFutures,
            Network::Testnet,
        );
        assert_eq!(v.to_string(), "binance-testnet:usdt_futures");
        let v = Venue::new(ExchangeId::Okx, MarketType::Spot, Network::Mainnet);
        assert_eq!(v.to_string(), "okx:spot");
    }
}
