//! `arrakis`: run trading strategies from a TOML config.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context as _, bail};
use arrakis_config::{Config, SessionConfig};
use arrakis_engine::{Runtime, Strategy};
use arrakis_exchange::{Credentials, ExchangeApi};
use arrakis_exchange_backpack::{Backpack, BackpackConfig};
use arrakis_exchange_binance::{Binance, BinanceConfig};
use arrakis_exchange_bitfinex::{Bitfinex, BitfinexConfig};
use arrakis_exchange_bitget::{Bitget, BitgetConfig};
use arrakis_exchange_bybit::{Bybit, BybitConfig};
use arrakis_exchange_coinbase::{Coinbase, CoinbaseConfig};
use arrakis_exchange_kucoin::{Kucoin, KucoinConfig};
use arrakis_exchange_max::{Max, MaxConfig};
use arrakis_exchange_okx::{Okx, OkxConfig};
use arrakis_types::{ExchangeId, SessionId, Subscription, Symbol};
use clap::{Parser, Subcommand};
use tracing::{info, warn};

#[derive(Debug, Parser)]
#[command(
    name = "arrakis",
    version,
    about = "Crypto trading engine: run strategies from a TOML config"
)]
struct Cli {
    /// Config file.
    #[arg(
        short,
        long,
        global = true,
        env = "ARRAKIS_CONFIG",
        default_value = "arrakis.toml"
    )]
    config: PathBuf,

    /// File of environment variables (API credentials) to load. Defaults to
    /// `.env.local`, then `.env`, if present. Variables already set win.
    #[arg(long, global = true, env = "ARRAKIS_ENV_FILE")]
    env_file: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the configured strategies until Ctrl-C or SIGTERM.
    Run,
    /// Validate the config and build every strategy without trading.
    Check {
        /// Also connect read-only: load markets, check symbols exist and
        /// that the credentials can read balances.
        #[arg(long)]
        online: bool,
    },
    /// List the strategies this binary was built with.
    Strategies,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    if let Command::Strategies = cli.command {
        for r in arrakis_strategy::registered() {
            println!("{:<16} {}", r.name, r.description);
        }
        return Ok(());
    }

    load_env_file(cli.env_file.as_deref())?;
    let config =
        Config::load(&cli.config).with_context(|| format!("loading {}", cli.config.display()))?;

    // Single-threaded: the engine is one loop, and the I/O tasks around it
    // are light. One thread keeps ordering simple and overhead low.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    match cli.command {
        Command::Run => rt.block_on(run(config)),
        Command::Check { online } => rt.block_on(check(config, online)),
        Command::Strategies => unreachable!(),
    }
}

fn load_env_file(explicit: Option<&Path>) -> anyhow::Result<()> {
    match explicit {
        Some(path) => {
            dotenvy::from_path(path).with_context(|| format!("loading {}", path.display()))?;
        }
        None => {
            for candidate in [".env.local", ".env"] {
                if Path::new(candidate).exists() {
                    dotenvy::from_filename(candidate)
                        .with_context(|| format!("loading {candidate}"))?;
                    break;
                }
            }
        }
    }
    Ok(())
}

fn credentials(name: &str, session: &SessionConfig) -> anyhow::Result<Credentials> {
    let prefix = session.credentials_prefix();
    Credentials::from_env(&prefix).with_context(|| {
        format!(
            "session {name:?}: set {prefix}_API_KEY and {prefix}_API_SECRET (e.g. in .env.local)"
        )
    })
}

/// `{prefix}_API_PASSPHRASE`, for exchanges whose keys carry one.
fn passphrase(name: &str, session: &SessionConfig) -> anyhow::Result<String> {
    let var = format!("{}_API_PASSPHRASE", session.credentials_prefix());
    std::env::var(&var).with_context(|| format!("session {name:?}: set {var} (e.g. in .env.local)"))
}

fn kucoin(name: &str, session: &SessionConfig) -> anyhow::Result<Kucoin> {
    if session.testnet {
        bail!("session {name:?}: KuCoin has no testnet");
    }
    let config = KucoinConfig::new(
        session.market_type(),
        Some(credentials(name, session)?),
        Some(passphrase(name, session)?),
    );
    Kucoin::new(config).with_context(|| format!("session {name:?}"))
}

fn okx(name: &str, session: &SessionConfig) -> anyhow::Result<Okx> {
    let (credentials, passphrase) = (
        Some(credentials(name, session)?),
        Some(passphrase(name, session)?),
    );
    // OKX calls its testnet "demo trading": same hosts, a header selects it.
    let config = if session.testnet {
        OkxConfig::demo(session.market_type(), credentials, passphrase)
    } else {
        OkxConfig::new(session.market_type(), credentials, passphrase)
    };
    Okx::new(config).with_context(|| format!("session {name:?}"))
}

fn bitget(name: &str, session: &SessionConfig) -> anyhow::Result<Bitget> {
    if session.testnet {
        bail!("session {name:?}: Bitget has no testnet");
    }
    let config = BitgetConfig::new(
        session.market_type(),
        Some(credentials(name, session)?),
        Some(passphrase(name, session)?),
    );
    Bitget::new(config).with_context(|| format!("session {name:?}"))
}

fn backpack(name: &str, session: &SessionConfig) -> anyhow::Result<Backpack> {
    if session.testnet {
        bail!("session {name:?}: Backpack has no testnet");
    }
    let config = BackpackConfig::new(session.market_type(), Some(credentials(name, session)?));
    Backpack::new(config).with_context(|| format!("session {name:?}"))
}

fn bitfinex(name: &str, session: &SessionConfig) -> anyhow::Result<Bitfinex> {
    if session.testnet {
        bail!("session {name:?}: Bitfinex has no testnet");
    }
    let config = BitfinexConfig::new(session.market_type(), Some(credentials(name, session)?));
    Bitfinex::new(config).with_context(|| format!("session {name:?}"))
}

fn coinbase(name: &str, session: &SessionConfig) -> anyhow::Result<Coinbase> {
    let (credentials, passphrase) = (
        Some(credentials(name, session)?),
        Some(passphrase(name, session)?),
    );
    // The user stream follows every online product (user_symbols empty).
    let config = if session.testnet {
        CoinbaseConfig::sandbox(session.market_type(), credentials, passphrase)
    } else {
        CoinbaseConfig::new(session.market_type(), credentials, passphrase)
    };
    Coinbase::new(config).with_context(|| format!("session {name:?}"))
}

fn max(name: &str, session: &SessionConfig) -> anyhow::Result<Max> {
    if session.testnet {
        bail!("session {name:?}: MAX has no testnet");
    }
    let config = MaxConfig::new(session.market_type(), Some(credentials(name, session)?));
    Max::new(config).with_context(|| format!("session {name:?}"))
}

fn bybit(name: &str, session: &SessionConfig) -> anyhow::Result<Bybit> {
    let credentials = Some(credentials(name, session)?);
    let config = if session.testnet {
        BybitConfig::testnet(session.market_type(), credentials)
    } else {
        BybitConfig::new(session.market_type(), credentials)
    };
    Bybit::new(config).with_context(|| format!("session {name:?}"))
}

fn binance(name: &str, session: &SessionConfig) -> anyhow::Result<Binance> {
    Binance::new(BinanceConfig {
        testnet: session.testnet,
        isolated_symbol: session.isolated_symbol.clone(),
        ..BinanceConfig::new(session.market_type(), Some(credentials(name, session)?))
    })
    .with_context(|| format!("session {name:?}"))
}

/// Builds every configured strategy, as `(session, strategy)`.
fn strategies(config: &Config) -> anyhow::Result<Vec<(SessionId, Box<dyn Strategy>)>> {
    config
        .strategies
        .iter()
        .map(|s| {
            let strategy = arrakis_strategy::build(&s.strategy, s.id.clone(), s.params.clone())?;
            Ok((s.session_id(), strategy))
        })
        .collect()
}

async fn run(config: Config) -> anyhow::Result<()> {
    let mut runtime = Runtime::new()
        .with_shutdown_timeout(Duration::from_secs(config.runtime.shutdown_timeout_secs));
    for (name, session) in &config.sessions {
        let id = SessionId::new(name);
        match session.exchange {
            ExchangeId::Binance => runtime.add_session(id, binance(name, session)?),
            ExchangeId::Max => runtime.add_session(id, max(name, session)?),
            ExchangeId::Bybit => runtime.add_session(id, bybit(name, session)?),
            ExchangeId::Kucoin => runtime.add_session(id, kucoin(name, session)?),
            ExchangeId::Okx => runtime.add_session(id, okx(name, session)?),
            ExchangeId::Bitget => runtime.add_session(id, bitget(name, session)?),
            ExchangeId::Backpack => runtime.add_session(id, backpack(name, session)?),
            ExchangeId::Bitfinex => runtime.add_session(id, bitfinex(name, session)?),
            ExchangeId::Coinbase => runtime.add_session(id, coinbase(name, session)?),
            other => bail!("session {name:?}: {} is not supported yet", other.as_str()),
        }
        info!(session = %name, exchange = %session.exchange.as_str(), market = ?session.market, "session configured");
    }
    for (session, strategy) in strategies(&config)? {
        info!(strategy = strategy.id(), %session, "strategy configured");
        runtime.add_strategy(session, strategy);
    }
    runtime.run(shutdown_signal()).await?;
    info!("stopped");
    Ok(())
}

/// Resolves on the first Ctrl-C or SIGTERM. A second one exits at once,
/// skipping the graceful shutdown.
async fn shutdown_signal() {
    wait_for_signal().await;
    info!("shutting down (press Ctrl-C again to exit immediately)");
    tokio::spawn(async {
        wait_for_signal().await;
        warn!("second signal, exiting without graceful shutdown");
        std::process::exit(130);
    });
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn check(config: Config, online: bool) -> anyhow::Result<()> {
    let built = strategies(&config)?;
    for (name, session) in &config.sessions {
        let prefix = session.credentials_prefix();
        let found = Credentials::from_env(&prefix).is_some();
        println!(
            "session  {name}: {} {:?}{}, credentials {prefix}_API_KEY/_API_SECRET {}",
            session.exchange.as_str(),
            session.market,
            if session.testnet { " (testnet)" } else { "" },
            if found { "found" } else { "MISSING" },
        );
    }
    for (session, strategy) in &built {
        println!("strategy {} on {session}: ok", strategy.id());
    }
    if !online {
        return Ok(());
    }

    for (name, session) in &config.sessions {
        let symbols: BTreeSet<Subscription> = built
            .iter()
            .filter(|(s, _)| s.as_str() == name)
            .flat_map(|(_, strategy)| strategy.subscriptions())
            .collect();
        match session.exchange {
            ExchangeId::Binance => probe(name, &binance(name, session)?, &symbols).await?,
            ExchangeId::Max => probe(name, &max(name, session)?, &symbols).await?,
            ExchangeId::Bybit => probe(name, &bybit(name, session)?, &symbols).await?,
            ExchangeId::Kucoin => probe(name, &kucoin(name, session)?, &symbols).await?,
            ExchangeId::Okx => probe(name, &okx(name, session)?, &symbols).await?,
            ExchangeId::Bitget => probe(name, &bitget(name, session)?, &symbols).await?,
            ExchangeId::Backpack => probe(name, &backpack(name, session)?, &symbols).await?,
            ExchangeId::Bitfinex => probe(name, &bitfinex(name, session)?, &symbols).await?,
            ExchangeId::Coinbase => probe(name, &coinbase(name, session)?, &symbols).await?,
            other => bail!("session {name:?}: {} is not supported yet", other.as_str()),
        }
    }
    println!("all checks passed");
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
    use super::*;

    #[test]
    fn example_config_builds() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/emacross.toml");
        let config = Config::load(path).unwrap();
        let built = strategies(&config).unwrap();
        assert_eq!(built.len(), config.strategies.len());
    }

    #[test]
    fn cli_parses() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
        let cli = Cli::try_parse_from(["arrakis", "check", "--online", "-c", "x.toml"]).unwrap();
        assert!(matches!(cli.command, Command::Check { online: true }));
        assert_eq!(cli.config, PathBuf::from("x.toml"));
    }
}
