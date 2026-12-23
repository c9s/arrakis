//! `arrakis pricing run`: the pricing engine behind a market data client.

use std::io::Write as _;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use anyhow::Context as _;
use arrakis_marketdata_service::client::{FeedEvent, run_feed};
use arrakis_pricing::{Plan, PricingConfig, PricingEngine};
use arrakis_pricing_service::{PricingService, ServiceOptions};
use arrakis_types::Timestamp;
use tokio::sync::mpsc;

fn load(path: &Path) -> anyhow::Result<Plan> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let config: PricingConfig =
        toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    config
        .plan()
        .with_context(|| format!("checking {}", path.display()))
}

/// `arrakis pricing serve`: the pricing service.
pub async fn serve(url: &str, listen: SocketAddr, path: &Path) -> anyhow::Result<()> {
    let plan = load(path)?;
    PricingService::new(plan, url, ServiceOptions::default())
        .serve(listen, crate::shutdown_signal())
        .await
        .context("pricing service")
}

pub async fn run(url: &str, path: &Path) -> anyhow::Result<()> {
    let mut engine = PricingEngine::new(load(path)?);
    let inputs = engine.inputs();
    tracing::info!(%url, inputs = inputs.len(), "pricing");

    let (tx, mut rx) = mpsc::channel(4096);
    let feed = tokio::spawn(run_feed(url.to_owned(), inputs, 0, tx));
    let shutdown = crate::shutdown_signal();
    tokio::pin!(shutdown);
    let mut out = std::io::stdout().lock();
    let result = loop {
        let wait = engine.next_due().map(|due| {
            Duration::from_millis((due.as_millis() - Timestamp::now().as_millis()).max(0) as u64)
        });
        tokio::select! {
            event = rx.recv() => {
                let Some(event) = event else { break Err(anyhow::anyhow!("the market data feed stopped")) };
                apply(&mut engine, event);
                // Take whatever else has arrived before pricing.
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
            _ = &mut shutdown => break Ok(()),
        }
    };
    feed.abort();
    result
}

fn apply(engine: &mut PricingEngine, event: FeedEvent) {
    match event {
        FeedEvent::Book { topic, update } => engine.apply_book(&topic, &update),
        FeedEvent::Trade { topic, trade } => engine.apply_trade(&topic, &trade),
        FeedEvent::Disconnected => engine.invalidate_all(),
        FeedEvent::Connected | FeedEvent::KLine { .. } | FeedEvent::Ticker { .. } => {}
    }
}
