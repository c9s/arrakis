//! `arrakis feature`: the feature engine behind a market data client.

use std::collections::HashSet;
use std::io::Write as _;
use std::path::Path;
use std::time::Duration;

use anyhow::Context as _;
use arrakis_feature::{FeatureConfig, FeatureEngine, Plan, Shape, registered};
use arrakis_marketdata::Topic;
use arrakis_marketdata_proto::v1 as pb;
use arrakis_marketdata_proto::v1::market_data_client::MarketDataClient;
use arrakis_marketdata_service::client::{FeedEvent, run_feed};
use arrakis_types::Timestamp;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::{info, warn};

/// `arrakis feature kinds`.
pub fn kinds() {
    for k in registered() {
        let shape = match k.shape {
            Shape::Market(_) => "market",
            Shape::AcrossVenues(_) => "across venues",
            Shape::Feature => "of a feature",
        };
        println!("{:<14} {:<14} {}", k.name, shape, k.description);
    }
}

/// What the server publishes: the config's other markets are left out.
async fn available(url: &str) -> anyhow::Result<HashSet<Topic>> {
    let mut client = MarketDataClient::connect(url.to_owned())
        .await
        .with_context(|| format!("connecting to {url}"))?;
    let topics = client
        .list_topics(pb::ListTopicsRequest {})
        .await?
        .into_inner()
        .topics;
    Ok(topics.iter().filter_map(|t| t.key.parse().ok()).collect())
}

fn load(path: &Path, available: &HashSet<Topic>) -> anyhow::Result<Plan> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let config: FeatureConfig =
        toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    let plan = config
        .plan_with(|t| available.contains(t))
        .with_context(|| format!("checking {}", path.display()))?;
    if !plan.missing.is_empty() {
        let missing: Vec<String> = plan.missing.iter().map(ToString::to_string).collect();
        warn!(missing = %missing.join(", "), "not published by the market data server; left out");
    }
    Ok(plan)
}

fn feed(url: &str, engine: &FeatureEngine, tx: &mpsc::Sender<FeedEvent>) -> JoinHandle<()> {
    let inputs = engine.inputs();
    info!(%url, inputs = inputs.len(), history = engine.kline_history(), "subscribing");
    tokio::spawn(run_feed(
        url.to_owned(),
        inputs,
        engine.kline_history(),
        tx.clone(),
    ))
}

/// `arrakis feature run`: prints feature updates as JSON lines. SIGHUP
/// reloads the config: unchanged features keep their state, new ones warm
/// up from what the engine holds, and the subscription follows when the
/// inputs change.
pub async fn run(url: &str, path: &Path) -> anyhow::Result<()> {
    let mut engine = FeatureEngine::new(load(path, &available(url).await?)?);
    info!(features = engine.topics().count(), "features");

    let (tx, mut rx) = mpsc::channel(4096);
    let mut task = feed(url, &engine, &tx);
    let shutdown = crate::shutdown_signal();
    tokio::pin!(shutdown);
    #[cfg(unix)]
    let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        .context("installing the SIGHUP handler")?;
    let mut out = std::io::stdout().lock();
    let result = loop {
        let wait = engine.next_due().map(|due| {
            Duration::from_millis((due.as_millis() - Timestamp::now().as_millis()).max(0) as u64)
        });
        #[cfg(unix)]
        let reload = hup.recv();
        #[cfg(not(unix))]
        let reload = std::future::pending::<Option<()>>();
        tokio::select! {
            event = rx.recv() => {
                let Some(event) = event else { break Err(anyhow::anyhow!("the market data feed stopped")) };
                apply(&mut engine, event);
                while let Ok(event) = rx.try_recv() {
                    apply(&mut engine, event);
                }
            }
            _ = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => {
                for update in engine.take_updates(Timestamp::now()) {
                    serde_json::to_writer(&mut out, &update)?;
                    out.write_all(b"\n")?;
                }
                out.flush()?;
            }
            _ = reload => {
                let plan = match available(url).await.and_then(|a| load(path, &a)) {
                    Ok(plan) => plan,
                    Err(e) => {
                        warn!("reload refused, still running the previous config: {e:#}");
                        continue;
                    }
                };
                let inputs = engine.inputs();
                let changes = engine.reconfigure(plan);
                info!(
                    added = changes.added.len(),
                    rebuilt = changes.rebuilt.len(),
                    removed = changes.removed.len(),
                    kept = changes.kept,
                    "reloaded"
                );
                if engine.inputs() != inputs {
                    task.abort();
                    task = feed(url, &engine, &tx);
                }
            }
            _ = &mut shutdown => break Ok(()),
        }
    };
    task.abort();
    result
}

fn apply(engine: &mut FeatureEngine, event: FeedEvent) {
    match event {
        FeedEvent::Book { topic, update } => engine.apply_book(&topic, &update),
        FeedEvent::Trade { topic, trade } => engine.apply_trade(&topic, &trade),
        FeedEvent::KLine { topic, kline } => engine.apply_kline(&topic, &kline),
        FeedEvent::Disconnected => engine.disconnected(),
        FeedEvent::Connected | FeedEvent::Ticker { .. } => {}
    }
}
