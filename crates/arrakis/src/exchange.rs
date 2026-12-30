//! The registry of exchanges a binary can connect to.
//!
//! An exchange becomes usable as `exchange = "..."` in the config by
//! implementing [`ExchangeFactory`] and registering it with
//! [`register_exchange!`](crate::register_exchange), once per binary:
//!
//! ```ignore
//! struct AcmeFactory;
//!
//! impl ExchangeFactory for AcmeFactory {
//!     const ID: ExchangeId = ExchangeId::custom("acme");
//!     type Adapter = Acme; // its market data and trading API traits
//!     type Options = AcmeOptions; // [sessions.<name>.options]
//!     fn build(session: &Session<'_>, options: AcmeOptions) -> Result<Acme, BoxError> { ... }
//! }
//!
//! arrakis::register_exchange!(AcmeFactory, trading); // public data only: no `, trading`
//! ```
//!
//! Like strategies and feature kinds, registration happens at compile time
//! through `inventory`; a crate that registers something only has to be
//! linked into the binary (`use acme_exchange as _;` if nothing else names
//! it). arrakis' own adapters are registered the same way, in `builtin.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;

use anyhow::{Context as _, anyhow, bail};
use arrakis_config::SessionConfig;
pub use arrakis_engine::BoxError;
use arrakis_engine::Runtime;
use arrakis_exchange::Credentials;
use arrakis_exchange::prelude::*;
use arrakis_marketdata_service::MarketDataService;
use arrakis_types::{ExchangeId, MarketType, SessionId, Subscription, Symbol};
use serde::Deserialize;
use serde::de::DeserializeOwned;

/// Builds an exchange's adapter from a session of the config file.
pub trait ExchangeFactory: 'static {
    /// `exchange = "..."` in the config, and the exchange in its topics.
    /// Must be unique, and what [`Exchange::exchange`] of the adapter
    /// returns.
    ///
    /// [`Exchange::exchange`]: arrakis_exchange::Exchange::exchange
    const ID: ExchangeId;

    /// Public market data needs API keys too. By default a feed never reads
    /// them: [`Session::credentials`] is `None`.
    const FEED_NEEDS_KEYS: bool = false;

    type Adapter: PublicApi;

    /// `[sessions.<name>.options]`. Should deny unknown fields; [`NoOptions`]
    /// for an exchange without any.
    type Options: DeserializeOwned;

    /// Refuse here what the exchange does not have (a testnet, a market
    /// type). Errors need not name the session.
    fn build(session: &Session<'_>, options: Self::Options) -> Result<Self::Adapter, BoxError>;
}

/// The options of an exchange that has none: any key is refused.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoOptions {}

/// A session of the config file, as an [`ExchangeFactory`] sees it.
#[derive(Debug, Clone, Copy)]
pub struct Session<'a> {
    config: &'a SessionConfig,
    keys: bool,
}

impl Session<'_> {
    pub fn market_type(&self) -> MarketType {
        self.config.market_type()
    }

    pub fn testnet(&self) -> bool {
        self.config.testnet
    }

    /// The pair of an isolated margin session.
    pub fn isolated_symbol(&self) -> Option<&Symbol> {
        self.config.isolated_symbol.as_ref()
    }

    /// `{PREFIX}_API_KEY` and `{PREFIX}_API_SECRET` from the environment.
    /// `None` when the session is only a market data feed and the exchange
    /// needs no keys for that; an error when they are needed and not set.
    pub fn credentials(&self) -> Result<Option<Credentials>, BoxError> {
        if !self.keys {
            return Ok(None);
        }
        let prefix = self.config.credentials_prefix();
        match Credentials::from_env(&prefix) {
            Some(credentials) => Ok(Some(credentials)),
            None => Err(format!(
                "set {prefix}_API_KEY and {prefix}_API_SECRET (e.g. in .env.local)"
            )
            .into()),
        }
    }

    /// `{PREFIX}_API_PASSPHRASE`, for exchanges whose keys carry one; like
    /// [`Session::credentials`].
    pub fn passphrase(&self) -> Result<Option<String>, BoxError> {
        if !self.keys {
            return Ok(None);
        }
        let var = format!("{}_API_PASSPHRASE", self.config.credentials_prefix());
        match std::env::var(&var) {
            Ok(passphrase) => Ok(Some(passphrase)),
            Err(e) => Err(format!("set {var} (e.g. in .env.local): {e}").into()),
        }
    }
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;
type Probe = for<'a> fn(
    &'a str,
    &'a SessionConfig,
    &'a BTreeSet<Subscription>,
) -> BoxFuture<'a, anyhow::Result<()>>;

/// A registered exchange, as collected by
/// [`register_exchange!`](crate::register_exchange): what the commands do
/// with an adapter, whatever its type.
pub struct Registration {
    pub id: ExchangeId,
    pub feed_needs_keys: bool,
    check: fn(&str, &SessionConfig) -> anyhow::Result<()>,
    add_source: fn(&str, &SessionConfig, &mut MarketDataService) -> anyhow::Result<()>,
    probe_feed: Probe,
    trading: Option<Trading>,
}

struct Trading {
    add_session: fn(&str, &SessionConfig, &mut Runtime) -> anyhow::Result<()>,
    probe: Probe,
}

impl Registration {
    /// An exchange for public market data only.
    pub const fn public<F: ExchangeFactory>() -> Self {
        Self {
            id: F::ID,
            feed_needs_keys: F::FEED_NEEDS_KEYS,
            check: |name, session| options::<F>(name, session).map(drop),
            add_source: |name, session, service| {
                let adapter = build::<F>(name, session, F::FEED_NEEDS_KEYS)?;
                service.add_source(SessionId::new(name), adapter);
                Ok(())
            },
            probe_feed: |name, session, subscriptions| {
                Box::pin(async move {
                    let adapter = build::<F>(name, session, F::FEED_NEEDS_KEYS)?;
                    probe_feed(name, &adapter, subscriptions).await
                })
            },
            trading: None,
        }
    }

    /// An exchange that strategies can trade on, too.
    pub const fn trading<F: ExchangeFactory<Adapter: ExchangeApi>>() -> Self {
        Self {
            trading: Some(Trading {
                add_session: |name, session, runtime| {
                    let adapter = build::<F>(name, session, true)?;
                    runtime.add_session(SessionId::new(name), adapter);
                    Ok(())
                },
                probe: |name, session, subscriptions| {
                    Box::pin(async move {
                        let adapter = build::<F>(name, session, true)?;
                        probe(name, &adapter, subscriptions).await
                    })
                },
            }),
            ..Self::public::<F>()
        }
    }

    pub fn trades(&self) -> bool {
        self.trading.is_some()
    }

    /// Adds the session's adapter to `service` as the source `name`.
    pub fn add_source(
        &self,
        name: &str,
        session: &SessionConfig,
        service: &mut MarketDataService,
    ) -> anyhow::Result<()> {
        (self.add_source)(name, session, service)
    }

    /// Adds the session's adapter to `runtime` as the session `name`.
    pub fn add_session(
        &self,
        name: &str,
        session: &SessionConfig,
        runtime: &mut Runtime,
    ) -> anyhow::Result<()> {
        (self.needs_trading(name)?.add_session)(name, session, runtime)
    }

    /// Read-only check of a market data feed: channels supported, symbols
    /// listed.
    pub(crate) async fn probe_feed(
        &self,
        name: &str,
        session: &SessionConfig,
        subscriptions: &BTreeSet<Subscription>,
    ) -> anyhow::Result<()> {
        (self.probe_feed)(name, session, subscriptions).await
    }

    /// Read-only check of a trading session: also that the keys can read
    /// balances.
    pub(crate) async fn probe(
        &self,
        name: &str,
        session: &SessionConfig,
        subscriptions: &BTreeSet<Subscription>,
    ) -> anyhow::Result<()> {
        (self.needs_trading(name)?.probe)(name, session, subscriptions).await
    }

    fn needs_trading(&self, name: &str) -> anyhow::Result<&Trading> {
        self.trading.as_ref().with_context(|| {
            format!(
                "session {name:?}: {} supports public market data only (marketdata serve)",
                self.id
            )
        })
    }
}

fn options<F: ExchangeFactory>(name: &str, session: &SessionConfig) -> anyhow::Result<F::Options> {
    session
        .options
        .clone()
        .try_into()
        .with_context(|| format!("[sessions.{name}.options]"))
}

fn build<F: ExchangeFactory>(
    name: &str,
    session: &SessionConfig,
    keys: bool,
) -> anyhow::Result<F::Adapter> {
    let options = options::<F>(name, session)?;
    let session = Session {
        config: session,
        keys,
    };
    let adapter = F::build(&session, options)
        .map_err(|e| anyhow!(e))
        .with_context(|| format!("session {name:?}"))?;
    // Its topics would carry another exchange's name.
    if adapter.exchange() != F::ID {
        bail!(
            "session {name:?}: the adapter of {} says it is {}",
            F::ID,
            adapter.exchange()
        );
    }
    Ok(adapter)
}

inventory::collect!(Registration);

/// Registers an [`ExchangeFactory`](crate::exchange::ExchangeFactory) so
/// the config can name it: `register_exchange!(Factory)` for public market
/// data, `register_exchange!(Factory, trading)` for an adapter that also
/// implements the trading and user stream traits.
#[macro_export]
macro_rules! register_exchange {
    ($ty:ty) => {
        $crate::__private::inventory::submit! {
            $crate::exchange::Registration::public::<$ty>()
        }
    };
    ($ty:ty, trading) => {
        $crate::__private::inventory::submit! {
            $crate::exchange::Registration::trading::<$ty>()
        }
    };
}

/// Every registered exchange, sorted by name.
pub fn registered() -> Vec<&'static Registration> {
    let mut all: Vec<_> = inventory::iter::<Registration>.into_iter().collect();
    all.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
    all
}

/// The exchange of session `name`.
pub fn find(name: &str, session: &SessionConfig) -> anyhow::Result<&'static Registration> {
    let mut named = inventory::iter::<Registration>
        .into_iter()
        .filter(|r| r.id == session.exchange);
    let Some(found) = named.next() else {
        let known: Vec<_> = registered().iter().map(|r| r.id.as_str()).collect();
        bail!(
            "session {name:?}: no exchange {:?} in this binary (it has {})",
            session.exchange.as_str(),
            known.join(", ")
        );
    };
    if named.next().is_some() {
        bail!(
            "session {name:?}: exchange {:?} is registered twice in this binary",
            session.exchange.as_str()
        );
    }
    Ok(found)
}

/// Checks that every session names a registered exchange and that its
/// options are ones the exchange knows. Reads no keys, connects to nothing.
pub(crate) fn check_sessions(sessions: &BTreeMap<String, SessionConfig>) -> anyhow::Result<()> {
    for (name, session) in sessions {
        (find(name, session)?.check)(name, session)?;
    }
    Ok(())
}

/// Read-only check of a market data feed: channels supported, symbols
/// listed.
async fn probe_feed<E: PublicApi>(
    name: &str,
    exchange: &E,
    subscriptions: &BTreeSet<Subscription>,
) -> anyhow::Result<()> {
    for sub in subscriptions {
        exchange
            .check_subscription(sub)
            .with_context(|| format!("feed {name:?}"))?;
    }
    let markets = exchange
        .query_markets()
        .await
        .with_context(|| format!("feed {name:?}: loading markets"))?;
    let symbols: BTreeSet<&Symbol> = subscriptions.iter().map(Subscription::symbol).collect();
    for &symbol in &symbols {
        if !markets.iter().any(|m| &m.symbol == symbol) {
            bail!("feed {name:?}: {symbol} is not traded in this market");
        }
    }
    println!("feed     {name}: online, {} topics ok", subscriptions.len());
    Ok(())
}

/// Read-only connectivity check of one session.
async fn probe<E: ExchangeApi>(
    name: &str,
    exchange: &E,
    subscriptions: &BTreeSet<Subscription>,
) -> anyhow::Result<()> {
    for sub in subscriptions {
        exchange
            .check_subscription(sub)
            .with_context(|| format!("session {name:?}"))?;
    }
    let symbols: BTreeSet<&Symbol> = subscriptions.iter().map(Subscription::symbol).collect();
    let markets = exchange
        .query_markets()
        .await
        .with_context(|| format!("session {name:?}: loading markets"))?;
    for &symbol in &symbols {
        if !markets.iter().any(|m| &m.symbol == symbol) {
            bail!("session {name:?}: {symbol} is not traded in this market");
        }
    }
    let balances = exchange
        .query_balances()
        .await
        .with_context(|| format!("session {name:?}: reading balances"))?;
    println!(
        "session  {name}: online, {} markets, {} non-zero balances, symbols ok: {}",
        markets.len(),
        balances.len(),
        symbols
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrakis_config::Config;

    use super::*;

    fn session(exchange: &str, extra: &str) -> SessionConfig {
        let text = format!(
            "[sessions.x]\nexchange = \"{exchange}\"\nmarket = \"spot\"\n{extra}\n\
             [marketdata.feeds.x]\ndepth = [\"BTCUSDT\"]\n"
        );
        Config::from_toml(&text).unwrap().sessions["x"].clone()
    }

    #[test]
    fn every_exchange_of_arrakis_is_registered_once() {
        let mut registered: Vec<_> = registered().iter().map(|r| r.id).collect();
        registered.sort();
        assert_eq!(registered, ExchangeId::ALL);
    }

    #[test]
    fn an_unknown_exchange_is_refused_with_the_known_ones() {
        let err = find("x", &session("binanec", ""))
            .err()
            .unwrap()
            .to_string();
        assert!(
            err.contains("\"binanec\"") && err.contains("backpack, binance,"),
            "{err}"
        );
    }

    #[test]
    fn feeds_of_every_exchange_build_without_keys() {
        for r in registered() {
            assert!(!r.feed_needs_keys, "{}", r.id);
            let mut service = MarketDataService::new();
            r.add_source("x", &session(r.id.as_str(), ""), &mut service)
                .unwrap();
        }
    }

    #[test]
    fn options_an_exchange_does_not_know_are_refused() {
        let sessions = BTreeMap::from([(
            "x".to_owned(),
            session("binance", "[sessions.x.options]\nregion = \"tw\""),
        )]);
        let err = format!("{:#}", check_sessions(&sessions).unwrap_err());
        assert!(
            err.contains("[sessions.x.options]") && err.contains("region"),
            "{err}"
        );
    }

    #[test]
    fn a_public_data_only_exchange_cannot_trade() {
        let session = session("kraken", "");
        let kraken = find("x", &session).unwrap();
        assert!(!kraken.trades());
        let err = kraken
            .add_session("x", &session, &mut Runtime::new())
            .unwrap_err()
            .to_string();
        assert!(err.contains("public market data only"), "{err}");
    }

    #[test]
    fn a_trading_session_needs_its_keys() {
        let session = session("okx", "credentials = \"ARRAKIS_TEST_UNSET\"");
        let err = find("x", &session)
            .unwrap()
            .add_session("x", &session, &mut Runtime::new())
            .unwrap_err();
        let err = format!("{err:#}");
        assert!(err.contains("ARRAKIS_TEST_UNSET_API_KEY"), "{err}");
    }
}
