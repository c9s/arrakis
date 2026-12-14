//! arrakis configuration, read from TOML.
//!
//! ```toml
//! [runtime]
//! shutdown_timeout_secs = 10
//!
//! [sessions.binance]
//! exchange = "binance"
//! market = "spot"            # spot | cross_margin | isolated_margin | usdt_futures
//! credentials = "BINANCE"    # reads BINANCE_API_KEY / BINANCE_API_SECRET from the environment
//!
//! [[strategies]]
//! id = "btc-emacross"
//! strategy = "emacross"
//! session = "binance"
//! symbol = "BTCUSDC"         # everything else belongs to the strategy
//! interval = "15m"
//! ```
//!
//! Secrets never live in the file: a session names the environment
//! variable prefix its credentials come from. This crate only describes
//! and validates the configuration; building sessions and strategies from
//! it is the binary's job.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use arrakis_types::{ExchangeId, MarketType, SessionId, Symbol};
use serde::Deserialize;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read {path}: {source}")]
    Io {
        path: String,
        source: std::io::Error,
    },
    #[error("invalid TOML: {0}")]
    Parse(#[from] toml::de::Error),
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub runtime: RuntimeConfig,
    /// Exchange accounts, keyed by session name.
    #[serde(default)]
    pub sessions: BTreeMap<String, SessionConfig>,
    #[serde(default)]
    pub strategies: Vec<StrategyConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeConfig {
    /// How long shutdown waits for in-flight orders and cancels.
    #[serde(default = "default_shutdown_timeout")]
    pub shutdown_timeout_secs: u64,
}

fn default_shutdown_timeout() -> u64 {
    10
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            shutdown_timeout_secs: default_shutdown_timeout(),
        }
    }
}

/// Which product a session trades. Spelled out flat, which reads better in
/// a config file than [`MarketType`]'s tagged form.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Market {
    Spot,
    CrossMargin,
    IsolatedMargin,
    UsdtFutures,
}

impl From<Market> for MarketType {
    fn from(m: Market) -> Self {
        match m {
            Market::Spot => Self::Spot,
            Market::CrossMargin => Self::Margin { isolated: false },
            Market::IsolatedMargin => Self::Margin { isolated: true },
            Market::UsdtFutures => Self::UsdtFutures,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionConfig {
    pub exchange: ExchangeId,
    pub market: Market,
    /// Environment variable prefix for `{PREFIX}_API_KEY` and
    /// `{PREFIX}_API_SECRET`. Defaults to the exchange name in upper case.
    #[serde(default)]
    pub credentials: Option<String>,
    #[serde(default)]
    pub testnet: bool,
    /// The pair of an `isolated_margin` session, e.g. `"BTCUSDT"`: an
    /// isolated margin account holds one pair. Required for that market,
    /// refused for the others.
    #[serde(default)]
    pub isolated_symbol: Option<Symbol>,
}

impl SessionConfig {
    pub fn market_type(&self) -> MarketType {
        self.market.into()
    }

    pub fn credentials_prefix(&self) -> String {
        self.credentials
            .clone()
            .unwrap_or_else(|| self.exchange.as_str().to_ascii_uppercase())
    }
}

/// One strategy instance. `id`, `strategy` and `session` belong to arrakis;
/// every other key is handed to the strategy as its own configuration.
#[derive(Debug, Clone, Deserialize)]
pub struct StrategyConfig {
    /// Unique instance id, used in logs and order bookkeeping.
    pub id: String,
    /// Registered strategy name, e.g. `emacross`.
    pub strategy: String,
    /// Session (key of `[sessions]`) the strategy trades on.
    pub session: String,
    #[serde(flatten)]
    pub params: toml::Table,
}

impl StrategyConfig {
    pub fn session_id(&self) -> SessionId {
        SessionId::new(&self.session)
    }
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.display().to_string(),
            source,
        })?;
        Self::from_toml(&text)
    }

    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        let config: Self = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        let invalid = |msg: String| Err(ConfigError::Invalid(msg));
        if self.strategies.is_empty() {
            return invalid("no [[strategies]] configured".into());
        }
        let mut ids = HashSet::new();
        for s in &self.strategies {
            if s.id.trim().is_empty() {
                return invalid(format!("strategy {:?} has an empty id", s.strategy));
            }
            if !ids.insert(s.id.as_str()) {
                return invalid(format!("duplicate strategy id {:?}", s.id));
            }
            if !self.sessions.contains_key(&s.session) {
                return invalid(format!(
                    "strategy {:?} uses session {:?}, which is not defined under [sessions]",
                    s.id, s.session
                ));
            }
        }
        for (name, session) in &self.sessions {
            if session.testnet && !matches!(session.market, Market::Spot | Market::UsdtFutures) {
                return invalid(format!(
                    "session {name:?}: testnet supports spot and usdt_futures only"
                ));
            }
            match (session.market, &session.isolated_symbol) {
                (Market::IsolatedMargin, None) => {
                    return invalid(format!(
                        "session {name:?}: isolated_margin needs isolated_symbol (the pair)"
                    ));
                }
                (Market::IsolatedMargin, Some(_)) | (_, None) => {}
                (_, Some(_)) => {
                    return invalid(format!(
                        "session {name:?}: isolated_symbol is only for isolated_margin"
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = r#"
        [sessions.binance]
        exchange = "binance"
        market = "spot"

        [sessions.margin]
        exchange = "binance"
        market = "cross_margin"
        credentials = "BINANCE_MARGIN"

        [[strategies]]
        id = "btc"
        strategy = "emacross"
        session = "binance"
        symbol = "BTCUSDC"
        fast = 9
    "#;

    #[test]
    fn parses_sessions_and_strategy_params() {
        let c = Config::from_toml(EXAMPLE).unwrap();
        assert_eq!(c.runtime.shutdown_timeout_secs, 10);
        let spot = &c.sessions["binance"];
        assert_eq!(spot.market_type(), MarketType::Spot);
        assert_eq!(spot.credentials_prefix(), "BINANCE");
        let margin = &c.sessions["margin"];
        assert_eq!(margin.market_type(), MarketType::Margin { isolated: false });
        assert_eq!(margin.credentials_prefix(), "BINANCE_MARGIN");

        let s = &c.strategies[0];
        assert_eq!((s.id.as_str(), s.strategy.as_str()), ("btc", "emacross"));
        assert_eq!(
            s.params.len(),
            2,
            "only strategy-specific keys remain: {:?}",
            s.params
        );
        assert_eq!(s.params["fast"].as_integer(), Some(9));
    }

    #[test]
    fn rejects_mistakes_with_useful_errors() {
        let typo = EXAMPLE.replace("market = \"spot\"", "markt = \"spot\"");
        let err = Config::from_toml(&typo).unwrap_err().to_string();
        assert!(err.contains("markt"), "{err}");

        let missing = EXAMPLE.replace("session = \"binance\"", "session = \"nope\"");
        let err = Config::from_toml(&missing).unwrap_err().to_string();
        assert!(err.contains("not defined under [sessions]"), "{err}");

        let dup = format!(
            "{EXAMPLE}\n[[strategies]]\nid = \"btc\"\nstrategy = \"x\"\nsession = \"binance\"\n"
        );
        assert!(
            Config::from_toml(&dup)
                .unwrap_err()
                .to_string()
                .contains("duplicate")
        );

        let bad_market = EXAMPLE.replace("\"cross_margin\"", "\"margin\"");
        assert!(Config::from_toml(&bad_market).is_err());
    }

    #[test]
    fn testnet_is_for_spot_and_futures() {
        let futures = EXAMPLE.replace(
            "market = \"cross_margin\"",
            "market = \"usdt_futures\"\ntestnet = true",
        );
        let config = Config::from_toml(&futures).unwrap();
        assert_eq!(
            config.sessions["margin"].market_type(),
            MarketType::UsdtFutures
        );
        let margin = EXAMPLE.replace(
            "market = \"cross_margin\"",
            "market = \"cross_margin\"\ntestnet = true",
        );
        let err = Config::from_toml(&margin).unwrap_err().to_string();
        assert!(
            err.contains("testnet supports spot and usdt_futures only"),
            "{err}"
        );
    }

    #[test]
    fn isolated_margin_names_its_pair() {
        let isolated = EXAMPLE.replace("\"cross_margin\"", "\"isolated_margin\"");
        let err = Config::from_toml(&isolated).unwrap_err().to_string();
        assert!(err.contains("needs isolated_symbol"), "{err}");

        let with_pair = isolated.replace(
            "credentials = \"BINANCE_MARGIN\"",
            "credentials = \"BINANCE_MARGIN\"\nisolated_symbol = \"BTCUSDT\"",
        );
        let config = Config::from_toml(&with_pair).unwrap();
        let session = &config.sessions["margin"];
        assert_eq!(session.market_type(), MarketType::Margin { isolated: true });
        assert_eq!(session.isolated_symbol, Some(Symbol::new("BTCUSDT")));

        let stray = EXAMPLE.replace(
            "credentials = \"BINANCE_MARGIN\"",
            "credentials = \"BINANCE_MARGIN\"\nisolated_symbol = \"BTCUSDT\"",
        );
        let err = Config::from_toml(&stray).unwrap_err().to_string();
        assert!(err.contains("only for isolated_margin"), "{err}");
    }
}
