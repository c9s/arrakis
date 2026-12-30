//! The `arrakis` command line as a library.
//!
//! The `arrakis` binary is [`main`] and nothing else. A binary of your own
//! gets every command, plus what it links in: exchanges
//! ([`register_exchange!`]), feature kinds (`arrakis_feature::register_feature!`)
//! and strategies (`arrakis_strategy::register_strategy!`), from crates that
//! can live outside this repository. `examples/external` is one.

mod builtin;
pub mod exchange;
mod feature;
mod gateway;
mod marketdata;
mod pricing;

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context as _, bail};
use arrakis_config::Config;
use arrakis_engine::{Runtime, Strategy};
use arrakis_exchange::Credentials;
use arrakis_marketdata::Topic;
use arrakis_types::{SessionId, Subscription};
use clap::{Parser, Subcommand};
use tracing::{info, warn};

#[doc(hidden)]
pub mod __private {
    pub use inventory;
}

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
    /// List the exchanges this binary was built with.
    Exchanges,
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

/// Runs the command line: parses the arguments, sets up logging, and runs
/// the command to its end.
pub fn main() -> anyhow::Result<()> {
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
        Command::Exchanges => {
            for r in exchange::registered() {
                let what = if r.trades() {
                    "market data, trading"
                } else {
                    "market data"
                };
                let keys = if r.feed_needs_keys {
                    " (market data needs API keys)"
                } else {
                    ""
                };
                println!("{:<16} {what}{keys}", r.id.as_str());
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
    exchange::check_sessions(&config.sessions)
        .with_context(|| format!("checking {}", cli.config.display()))?;
    match cli.command {
        Command::Run => rt.block_on(run(config)),
        Command::Check { online } => rt.block_on(check(config, online)),
        Command::Marketdata(MarketdataCommand::Serve { listen, feeds }) => {
            rt.block_on(marketdata::serve(config, listen, &feeds))
        }
        Command::Strategies
        | Command::Exchanges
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
        exchange::find(name, session)?.add_session(name, session, &mut runtime)?;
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
        exchange::find(name, session)?
            .probe(name, session, &subscriptions)
            .await?;
    }
    if let Some(md) = &config.marketdata {
        for (name, feed) in &md.feeds {
            let session = &config.sessions[name];
            let subscriptions: BTreeSet<Subscription> = feed.subscriptions().into_iter().collect();
            exchange::find(name, session)?
                .probe_feed(name, session, &subscriptions)
                .await?;
        }
    }
    println!("all checks passed");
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
