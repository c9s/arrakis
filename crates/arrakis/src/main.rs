//! `arrakis`: run trading strategies from a TOML config.

mod feature;
mod gateway;
mod marketdata;
mod pricing;

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context as _, bail};
use arrakis_config::{Config, SessionConfig};
use arrakis_engine::{Runtime, Strategy};
use arrakis_exchange::{Credentials, ExchangeApi, PublicApi};
use arrakis_exchange_backpack::{Backpack, BackpackConfig};
use arrakis_exchange_binance::{Binance, BinanceConfig};
use arrakis_exchange_bitfinex::{Bitfinex, BitfinexConfig};
use arrakis_exchange_bitget::{Bitget, BitgetConfig};
use arrakis_exchange_bullish::{Bullish, BullishConfig};
use arrakis_exchange_bybit::{Bybit, BybitConfig};
use arrakis_exchange_coinbase::{Coinbase, CoinbaseConfig};
use arrakis_exchange_cryptocom::{CryptoCom, CryptoComConfig};
use arrakis_exchange_gate::{Gate, GateConfig};
use arrakis_exchange_htx::{Htx, HtxConfig};
use arrakis_exchange_kraken::{Kraken, KrakenConfig};
use arrakis_exchange_kucoin::{Kucoin, KucoinConfig};
use arrakis_exchange_max::{Max, MaxConfig};
use arrakis_exchange_okx::{Okx, OkxConfig};
use arrakis_exchange_whitebit::{Whitebit, WhitebitConfig};
use arrakis_marketdata::Topic;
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
    /// The market data service: publish over gRPC, or read from one.
    #[command(subcommand)]
    Marketdata(MarketdataCommand),
    /// The market data gateway: several market data servers served as one.
    #[command(subcommand)]
    Gateway(GatewayCommand),
    /// The pricing engine: index, median and mark prices, depth quotes from a market data server.
    #[command(subcommand)]
    Pricing(PricingCommand),
    /// The feature engine: features over books, trades and klines from a market data server.
    #[command(subcommand)]
    Feature(FeatureCommand),
}

#[derive(Debug, Subcommand)]
enum FeatureCommand {
    /// Subscribe to a market data server and print feature updates as JSON lines until
    /// Ctrl-C or SIGTERM. SIGHUP reloads the config without stopping: unchanged features
    /// keep their state.
    Run {
        #[command(flatten)]
        server: ServerArg,
        /// Feature config (TOML), e.g. examples/features.toml or deploy/features.toml.
        config: PathBuf,
    },
    /// Publish features per topic over gRPC (arrakis.feature.v1) and WebSocket (/ws),
    /// from a market data server, until Ctrl-C or SIGTERM. SIGHUP reloads the config
    /// without stopping.
    Serve {
        #[command(flatten)]
        server: ServerArg,
        /// Listen address.
        #[arg(long, default_value = "127.0.0.1:50071")]
        listen: SocketAddr,
        /// Feature config (TOML), e.g. examples/features.toml or deploy/features.toml.
        config: PathBuf,
    },
    /// Subscribe to a feature server and record its updates to hourly gzip files of
    /// JSON lines (`features-<UTC hour>.jsonl.gz`) until Ctrl-C or SIGTERM.
    Record {
        /// Feature server URL.
        #[arg(
            long,
            env = "ARRAKIS_FEATURE_URL",
            default_value = "http://127.0.0.1:50071"
        )]
        server: String,
        /// Directory of the files.
        #[arg(long)]
        out_dir: PathBuf,
        /// Delete files older than this many hours.
        #[arg(long, default_value_t = 72)]
        keep_hours: u64,
        /// Topics to record (`feature:<name>:<key>`); none: every topic, and topics added later.
        topics: Vec<String>,
    },
    /// List the feature kinds this binary was built with.
    Kinds,
}

#[derive(Debug, Subcommand)]
enum PricingCommand {
    /// Subscribe to a market data server and print prices as JSON lines
    /// (one object per update) until Ctrl-C or SIGTERM.
    Run {
        #[command(flatten)]
        server: ServerArg,
        /// Pricing config (TOML), e.g. deploy/pricing.toml.
        config: PathBuf,
    },
    /// Publish prices per topic over gRPC (arrakis.pricing.v1) and WebSocket
    /// (/ws), from a market data server, until Ctrl-C or SIGTERM.
    Serve {
        #[command(flatten)]
        server: ServerArg,
        /// Listen address.
        #[arg(long, default_value = "127.0.0.1:50061")]
        listen: SocketAddr,
        /// Pricing config (TOML), e.g. deploy/pricing.toml.
        config: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum GatewayCommand {
    /// Subscribe to every topic of the configured market data servers and publish them all
    /// from one address, with the same gRPC and WebSocket (/ws) protocol, until Ctrl-C or
    /// SIGTERM.
    Serve {
        /// Gateway config (TOML), e.g. examples/gateway.toml.
        config: PathBuf,
        /// Listen address; overrides the config's `listen`.
        #[arg(long)]
        listen: Option<SocketAddr>,
    },
}

#[derive(Debug, Subcommand)]
enum MarketdataCommand {
    /// Publish the topics under [marketdata] over gRPC and WebSocket (/ws) until Ctrl-C or
    /// SIGTERM. Public data: no API keys needed.
    Serve {
        /// Listen address; overrides `marketdata.listen`.
        #[arg(long)]
        listen: Option<SocketAddr>,
        /// Only these feeds of the config (names under `marketdata.feeds`, comma separated),
        /// so several servers can share one config, each with its part.
        #[arg(long, value_delimiter = ',')]
        feeds: Vec<String>,
    },
    /// Print a server's updates, one line each, e.g.
    /// `arrakis marketdata tail binance:spot:kline:BTCUSDT:1m`.
    Tail {
        #[command(flatten)]
        server: ServerArg,
        /// Closed klines to print first for each kline topic.
        #[arg(long, default_value_t = 0)]
        history: u32,
        /// Topics, e.g. binance:spot:kline:BTCUSDT:1m or binance-testnet:spot:depth:ETHUSDT.
        #[arg(required = true)]
        topics: Vec<Topic>,
    },
    /// List the topics a server publishes.
    Topics {
        #[command(flatten)]
        server: ServerArg,
    },
    /// A server's health counters since it started: per source, market stream connects and
    /// disconnects; per topic, updates and order book resyncs (gaps, drops). Shows only topics
    /// with resyncs or no recent update, unless `--all`.
    Stats {
        #[command(flatten)]
        server: ServerArg,
        /// Every topic.
        #[arg(long)]
        all: bool,
        /// The raw JSON from `/stats`.
        #[arg(long, conflicts_with = "all")]
        json: bool,
    },
}

#[derive(Debug, clap::Args)]
struct ServerArg {
    /// Market data server URL.
    #[arg(
        long = "server",
        env = "ARRAKIS_MARKETDATA_URL",
        default_value = "http://127.0.0.1:50051"
    )]
    url: String,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        // Logs on stderr: stdout is for what a command prints (pricing JSON lines).
        .with_writer(std::io::stderr)
        .init();

    // Single-threaded: the engine is one loop, and the I/O tasks around it
    // are light. One thread keeps ordering simple and overhead low.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;

    // Commands that need no config file.
    match &cli.command {
        Command::Strategies => {
            for r in arrakis_strategy::registered() {
                println!("{:<16} {}", r.name, r.description);
            }
            return Ok(());
        }
        Command::Marketdata(MarketdataCommand::Tail {
            server,
            history,
            topics,
        }) => return rt.block_on(marketdata::tail(&server.url, topics, *history)),
        Command::Marketdata(MarketdataCommand::Topics { server }) => {
            return rt.block_on(marketdata::topics(&server.url));
        }
        Command::Marketdata(MarketdataCommand::Stats { server, all, json }) => {
            return rt.block_on(marketdata::stats(&server.url, *all, *json));
        }
        Command::Feature(FeatureCommand::Kinds) => {
            feature::kinds();
            return Ok(());
        }
        Command::Feature(FeatureCommand::Run { server, config }) => {
            return rt.block_on(feature::run(&server.url, config));
        }
        Command::Feature(FeatureCommand::Serve {
            server,
            listen,
            config,
        }) => {
            return rt.block_on(feature::serve(&server.url, *listen, config));
        }
        Command::Feature(FeatureCommand::Record {
            server,
            out_dir,
            keep_hours,
            topics,
        }) => {
            return rt.block_on(feature::record(
                server,
                topics,
                out_dir.clone(),
                *keep_hours,
            ));
        }
        Command::Gateway(GatewayCommand::Serve { config, listen }) => {
            return rt.block_on(gateway::serve(config, *listen));
        }
        Command::Pricing(PricingCommand::Run { server, config }) => {
            return rt.block_on(pricing::run(&server.url, config));
        }
        Command::Pricing(PricingCommand::Serve {
            server,
            listen,
            config,
        }) => {
            return rt.block_on(pricing::serve(&server.url, *listen, config));
        }
        _ => {}
    }

    load_env_file(cli.env_file.as_deref())?;
    let config =
        Config::load(&cli.config).with_context(|| format!("loading {}", cli.config.display()))?;
    match cli.command {
        Command::Run => rt.block_on(run(config)),
        Command::Check { online } => rt.block_on(check(config, online)),
        Command::Marketdata(MarketdataCommand::Serve { listen, feeds }) => {
            rt.block_on(marketdata::serve(config, listen, &feeds))
        }
        Command::Strategies
        | Command::Marketdata(_)
        | Command::Gateway(_)
        | Command::Pricing(_)
        | Command::Feature(_) => {
            unreachable!("handled above")
        }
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

/// What a session is built for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Need {
    /// Orders and balances: API keys required.
    Trading,
    /// Public market data only: keys are never loaded.
    PublicData,
}

fn credentials(
    name: &str,
    session: &SessionConfig,
    need: Need,
) -> anyhow::Result<Option<Credentials>> {
    if need == Need::PublicData {
        return Ok(None);
    }
    let prefix = session.credentials_prefix();
    Credentials::from_env(&prefix).map(Some).with_context(|| {
        format!(
            "session {name:?}: set {prefix}_API_KEY and {prefix}_API_SECRET (e.g. in .env.local)"
        )
    })
}

/// `{prefix}_API_PASSPHRASE`, for exchanges whose keys carry one.
fn passphrase(name: &str, session: &SessionConfig, need: Need) -> anyhow::Result<Option<String>> {
    if need == Need::PublicData {
        return Ok(None);
    }
    let var = format!("{}_API_PASSPHRASE", session.credentials_prefix());
    std::env::var(&var)
        .map(Some)
        .with_context(|| format!("session {name:?}: set {var} (e.g. in .env.local)"))
}

/// Builds the adapter of a session and evaluates `$body` with it bound to
/// `$ex`, whatever its concrete type. For use in functions returning
/// `anyhow::Result`.
macro_rules! with_exchange {
    ($name:expr, $session:expr, $need:expr, |$ex:ident| $body:expr) => {{
        let (name, session, need): (&str, &SessionConfig, Need) = ($name, $session, $need);
        match session.exchange {
            ExchangeId::Binance => {
                let $ex = binance(name, session, need)?;
                $body
            }
            ExchangeId::Max => {
                let $ex = max(name, session, need)?;
                $body
            }
            ExchangeId::Bybit => {
                let $ex = bybit(name, session, need)?;
                $body
            }
            ExchangeId::Kucoin => {
                let $ex = kucoin(name, session, need)?;
                $body
            }
            ExchangeId::Okx => {
                let $ex = okx(name, session, need)?;
                $body
            }
            ExchangeId::Bitget => {
                let $ex = bitget(name, session, need)?;
                $body
            }
            ExchangeId::Backpack => {
                let $ex = backpack(name, session, need)?;
                $body
            }
            ExchangeId::Bitfinex => {
                let $ex = bitfinex(name, session, need)?;
                $body
            }
            ExchangeId::Coinbase => {
                let $ex = coinbase(name, session, need)?;
                $body
            }
            ExchangeId::Kraken => bail!(
                "session {name:?}: Kraken supports public market data only so far (marketdata serve)"
            ),
            ExchangeId::CryptoCom => bail!(
                "session {name:?}: Crypto.com supports public market data only so far (marketdata serve)"
            ),
            ExchangeId::Gate => bail!(
                "session {name:?}: Gate supports public market data only so far (marketdata serve)"
            ),
            ExchangeId::Htx => bail!(
                "session {name:?}: HTX supports public market data only so far (marketdata serve)"
            ),
            ExchangeId::Whitebit => bail!(
                "session {name:?}: WhiteBIT supports public market data only so far (marketdata serve)"
            ),
            ExchangeId::Bullish => bail!(
                "session {name:?}: Bullish supports public market data only so far (marketdata serve)"
            ),
            other => bail!("session {name:?}: {} is not supported yet", other.as_str()),
        }
    }};
}
pub(crate) use with_exchange;

/// [`with_exchange!`] for public market data (`marketdata serve`, feed
/// checks): also builds the adapters that implement only the public API
/// traits, and needs no credentials.
macro_rules! with_public {
    ($name:expr, $session:expr, |$ex:ident| $body:expr) => {{
        let (name, session): (&str, &SessionConfig) = ($name, $session);
        match session.exchange {
            ExchangeId::Kraken => {
                let $ex = kraken(name, session)?;
                $body
            }
            ExchangeId::CryptoCom => {
                let $ex = cryptocom(name, session)?;
                $body
            }
            ExchangeId::Gate => {
                let $ex = gate(name, session)?;
                $body
            }
            ExchangeId::Htx => {
                let $ex = htx(name, session)?;
                $body
            }
            ExchangeId::Whitebit => {
                let $ex = whitebit(name, session)?;
                $body
            }
            ExchangeId::Bullish => {
                let $ex = bullish(name, session)?;
                $body
            }
            _ => with_exchange!(name, session, Need::PublicData, |$ex| $body),
        }
    }};
}
pub(crate) use with_public;

fn kucoin(name: &str, session: &SessionConfig, need: Need) -> anyhow::Result<Kucoin> {
    if session.testnet {
        bail!("session {name:?}: KuCoin has no testnet");
    }
    let config = KucoinConfig::new(
        session.market_type(),
        credentials(name, session, need)?,
        passphrase(name, session, need)?,
    );
    Kucoin::new(config).with_context(|| format!("session {name:?}"))
}

fn okx(name: &str, session: &SessionConfig, need: Need) -> anyhow::Result<Okx> {
    let (credentials, passphrase) = (
        credentials(name, session, need)?,
        passphrase(name, session, need)?,
    );
    // OKX calls its testnet "demo trading": same hosts, a header selects it.
    let config = if session.testnet {
        OkxConfig::demo(session.market_type(), credentials, passphrase)
    } else {
        OkxConfig::new(session.market_type(), credentials, passphrase)
    };
    Okx::new(config).with_context(|| format!("session {name:?}"))
}

fn bitget(name: &str, session: &SessionConfig, need: Need) -> anyhow::Result<Bitget> {
    if session.testnet {
        bail!("session {name:?}: Bitget has no testnet");
    }
    let config = BitgetConfig::new(
        session.market_type(),
        credentials(name, session, need)?,
        passphrase(name, session, need)?,
    );
    Bitget::new(config).with_context(|| format!("session {name:?}"))
}

fn backpack(name: &str, session: &SessionConfig, need: Need) -> anyhow::Result<Backpack> {
    if session.testnet {
        bail!("session {name:?}: Backpack has no testnet");
    }
    let config = BackpackConfig::new(session.market_type(), credentials(name, session, need)?);
    Backpack::new(config).with_context(|| format!("session {name:?}"))
}

fn bitfinex(name: &str, session: &SessionConfig, need: Need) -> anyhow::Result<Bitfinex> {
    if session.testnet {
        bail!("session {name:?}: Bitfinex has no testnet");
    }
    let config = BitfinexConfig::new(session.market_type(), credentials(name, session, need)?);
    Bitfinex::new(config).with_context(|| format!("session {name:?}"))
}

fn kraken(name: &str, session: &SessionConfig) -> anyhow::Result<Kraken> {
    if session.testnet {
        bail!("session {name:?}: Kraken has no testnet");
    }
    Kraken::new(KrakenConfig::new(session.market_type()))
        .with_context(|| format!("session {name:?}"))
}

fn cryptocom(name: &str, session: &SessionConfig) -> anyhow::Result<CryptoCom> {
    if session.testnet {
        bail!("session {name:?}: Crypto.com has no testnet");
    }
    CryptoCom::new(CryptoComConfig::new(session.market_type()))
        .with_context(|| format!("session {name:?}"))
}

fn gate(name: &str, session: &SessionConfig) -> anyhow::Result<Gate> {
    if session.testnet {
        bail!("session {name:?}: Gate's testnet is not supported (public market data only)");
    }
    Gate::new(GateConfig::new(session.market_type())).with_context(|| format!("session {name:?}"))
}

fn htx(name: &str, session: &SessionConfig) -> anyhow::Result<Htx> {
    if session.testnet {
        bail!("session {name:?}: HTX has no testnet");
    }
    Htx::new(HtxConfig::new(session.market_type())).with_context(|| format!("session {name:?}"))
}

fn whitebit(name: &str, session: &SessionConfig) -> anyhow::Result<Whitebit> {
    if session.testnet {
        bail!("session {name:?}: WhiteBIT has no testnet");
    }
    Whitebit::new(WhitebitConfig::new(session.market_type()))
        .with_context(|| format!("session {name:?}"))
}

fn bullish(name: &str, session: &SessionConfig) -> anyhow::Result<Bullish> {
    if session.testnet {
        bail!("session {name:?}: Bullish's testnet is not supported (public market data only)");
    }
    Bullish::new(BullishConfig::new(session.market_type()))
        .with_context(|| format!("session {name:?}"))
}

fn coinbase(name: &str, session: &SessionConfig, need: Need) -> anyhow::Result<Coinbase> {
    let (credentials, passphrase) = (
        credentials(name, session, need)?,
        passphrase(name, session, need)?,
    );
    // The user stream follows every online product (user_symbols empty).
    let config = if session.testnet {
        CoinbaseConfig::sandbox(session.market_type(), credentials, passphrase)
    } else {
        CoinbaseConfig::new(session.market_type(), credentials, passphrase)
    };
    Coinbase::new(config).with_context(|| format!("session {name:?}"))
}

fn max(name: &str, session: &SessionConfig, need: Need) -> anyhow::Result<Max> {
    if session.testnet {
        bail!("session {name:?}: MAX has no testnet");
    }
    let config = MaxConfig::new(session.market_type(), credentials(name, session, need)?);
    Max::new(config).with_context(|| format!("session {name:?}"))
}

fn bybit(name: &str, session: &SessionConfig, need: Need) -> anyhow::Result<Bybit> {
    let credentials = credentials(name, session, need)?;
    let config = if session.testnet {
        BybitConfig::testnet(session.market_type(), credentials)
    } else {
        BybitConfig::new(session.market_type(), credentials)
    };
    Bybit::new(config).with_context(|| format!("session {name:?}"))
}

fn binance(name: &str, session: &SessionConfig, need: Need) -> anyhow::Result<Binance> {
    Binance::new(BinanceConfig {
        testnet: session.testnet,
        isolated_symbol: session.isolated_symbol.clone(),
        ..BinanceConfig::new(session.market_type(), credentials(name, session, need)?)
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
    if config.strategies.is_empty() {
        bail!("no [[strategies]] to run (for [marketdata], use `arrakis marketdata serve`)");
    }
    let mut runtime = Runtime::new()
        .with_shutdown_timeout(Duration::from_secs(config.runtime.shutdown_timeout_secs));
    for (name, session) in &config.sessions {
        let id = SessionId::new(name);
        with_exchange!(name, session, Need::Trading, |ex| runtime
            .add_session(id, ex));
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
    let trading: BTreeSet<&str> = config
        .strategies
        .iter()
        .map(|s| s.session.as_str())
        .collect();
    for (name, session) in &config.sessions {
        let access = if trading.contains(name.as_str()) {
            let prefix = session.credentials_prefix();
            let found = Credentials::from_env(&prefix).is_some();
            format!(
                "credentials {prefix}_API_KEY/_API_SECRET {}",
                if found { "found" } else { "MISSING" }
            )
        } else {
            "public data only".to_owned()
        };
        println!(
            "session  {name}: {} {:?}{}, {access}",
            session.exchange.as_str(),
            session.market,
            if session.testnet { " (testnet)" } else { "" },
        );
    }
    for (session, strategy) in &built {
        println!("strategy {} on {session}: ok", strategy.id());
    }
    if let Some(md) = &config.marketdata {
        for (name, feed) in &md.feeds {
            let venue = config.sessions[name].venue();
            for sub in feed.subscriptions() {
                println!("publish  {} from {name}", Topic::new(venue, sub));
            }
        }
        println!("listen   {}", md.listen);
    }
    if !online {
        return Ok(());
    }

    for (name, session) in &config.sessions {
        if !trading.contains(name.as_str()) {
            continue;
        }
        let subscriptions: BTreeSet<Subscription> = built
            .iter()
            .filter(|(s, _)| s.as_str() == name)
            .flat_map(|(_, strategy)| strategy.subscriptions())
            .collect();
        with_exchange!(name, session, Need::Trading, |ex| probe(
            name,
            &ex,
            &subscriptions
        )
        .await?);
    }
    if let Some(md) = &config.marketdata {
        for (name, feed) in &md.feeds {
            let session = &config.sessions[name];
            let subscriptions: BTreeSet<Subscription> = feed.subscriptions().into_iter().collect();
            with_public!(name, session, |ex| probe_feed(name, &ex, &subscriptions)
                .await?);
        }
    }
    println!("all checks passed");
    Ok(())
}

/// Read-only check of a market data feed: channels supported, symbols
/// listed. Needs no credentials.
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
    use super::*;

    #[test]
    fn marketdata_example_config_is_valid() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../examples/marketdata.toml"
        );
        let config = Config::load(path).unwrap();
        assert!(config.marketdata.is_some());
    }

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

        let cli = Cli::try_parse_from([
            "arrakis",
            "marketdata",
            "tail",
            "--history",
            "5",
            "binance:spot:kline:BTCUSDT:1m",
            "binance-testnet:spot:depth:ETHUSDT",
        ])
        .unwrap();
        let Command::Marketdata(MarketdataCommand::Tail {
            history, topics, ..
        }) = cli.command
        else {
            panic!("tail")
        };
        assert_eq!(history, 5);
        assert_eq!(topics[1].to_string(), "binance-testnet:spot:depth:ETHUSDT");
        let bad = Cli::try_parse_from(["arrakis", "marketdata", "tail", "binance:spot:kline:BTC"]);
        assert!(bad.is_err());

        let cli = Cli::try_parse_from([
            "arrakis",
            "marketdata",
            "serve",
            "--listen",
            "127.0.0.1:7000",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Marketdata(MarketdataCommand::Serve {
                listen: Some(_),
                ..
            })
        ));
    }
}
