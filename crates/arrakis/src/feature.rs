//! `arrakis feature`: the feature engine behind a market data client.

use std::collections::{HashMap, HashSet};
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use arrakis_feature::{FeatureConfig, FeatureEngine, FeatureUpdate, Plan, Shape, registered};
use arrakis_feature_service::client::{ClientEvent, run_subscription};
use arrakis_feature_service::{FeatureService, ServiceOptions};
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
            Shape::Features => "of features",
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

/// `available` at startup: the market data server may not be up yet (started
/// together, or restarting), so it is asked again, 1 s doubling to 30 s,
/// rather than the program exiting for its supervisor to start it again.
async fn available_at_start(url: &str) -> HashSet<Topic> {
    let mut wait = Duration::from_secs(1);
    loop {
        match available(url).await {
            Ok(topics) => return topics,
            Err(e) => {
                warn!(retry_in = ?wait, "market data server not ready: {e:#}");
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(Duration::from_secs(30));
            }
        }
    }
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

/// SIGHUP, or never where there is none.
async fn hangup(#[cfg(unix)] hup: &mut tokio::signal::unix::Signal) -> Option<()> {
    #[cfg(unix)]
    return hup.recv().await;
    #[cfg(not(unix))]
    std::future::pending().await
}

#[cfg(unix)]
fn hangups() -> anyhow::Result<tokio::signal::unix::Signal> {
    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        .context("installing the SIGHUP handler")
}

/// `arrakis feature serve`: the feature service. SIGHUP reloads the config
/// as `run` does, for every subscriber.
pub async fn serve(url: &str, listen: SocketAddr, path: &Path) -> anyhow::Result<()> {
    let plan = load(path, &available_at_start(url).await)?;
    let (reload, reloads) = mpsc::channel(1);
    #[cfg(unix)]
    let mut hup = hangups()?;
    let (url_owned, path_owned) = (url.to_owned(), path.to_owned());
    tokio::spawn(async move {
        loop {
            #[cfg(unix)]
            let signal = hangup(&mut hup).await;
            #[cfg(not(unix))]
            let signal = hangup().await;
            if signal.is_none() {
                return;
            }
            match available(&url_owned)
                .await
                .and_then(|a| load(&path_owned, &a))
            {
                Ok(plan) => {
                    if reload.send(plan).await.is_err() {
                        return;
                    }
                }
                Err(e) => warn!("reload refused, still running the previous config: {e:#}"),
            }
        }
    });
    FeatureService::new(plan, url, ServiceOptions::default())
        .serve(listen, reloads, crate::shutdown_signal())
        .await
        .context("feature service")
}

/// `arrakis feature record`: subscribes to a feature service and writes
/// what it publishes to hourly gzip files of JSON lines. A topic's snapshot
/// is written unless it repeats the value last written (same time), so a
/// reconnect adds nothing; one never computed is not written.
pub async fn record(
    url: &str,
    topics: &[String],
    dir: PathBuf,
    keep_hours: u64,
) -> anyhow::Result<()> {
    let mut out = record::Hourly::new(dir, keep_hours)?;
    let (tx, mut rx) = mpsc::channel(4096);
    let task = tokio::spawn(run_subscription(url.to_owned(), topics.to_vec(), tx));
    info!(%url, topics = if topics.is_empty() { "all".to_owned() } else { topics.len().to_string() }, "recording");
    let shutdown = crate::shutdown_signal();
    tokio::pin!(shutdown);
    let mut flush = tokio::time::interval(Duration::from_secs(1));
    let mut written: HashMap<Arc<str>, Timestamp> = HashMap::new();
    let result = loop {
        tokio::select! {
            event = rx.recv() => {
                let Some(event) = event else { break Err(anyhow::anyhow!("the feature stream stopped")) };
                match event {
                    ClientEvent::Snapshot(u) => {
                        if u.at.as_millis() != 0 && written.get(&u.topic) != Some(&u.at) {
                            written.insert(Arc::clone(&u.topic), u.at);
                            out.write_update(&u)?;
                        }
                    }
                    ClientEvent::Update(u) => {
                        written.insert(Arc::clone(&u.topic), u.at);
                        out.write_update(&u)?;
                    }
                    ClientEvent::Removed(topic) => {
                        info!(%topic, "removed from the feature service");
                        written.remove(&topic);
                    }
                    ClientEvent::Connected => info!(%url, "subscribed"),
                    ClientEvent::Disconnected => {}
                }
            }
            _ = flush.tick() => out.done(Timestamp::now())?,
            _ = &mut shutdown => break Ok(()),
        }
    };
    task.abort();
    out.done(Timestamp::from_millis(i64::MAX))?;
    result
}

/// `arrakis feature run`: prints feature updates as JSON lines. SIGHUP
/// reloads the config: unchanged features keep their state, new ones warm
/// up from what the engine holds, and the subscription follows when the
/// inputs change.
pub async fn run(url: &str, path: &Path) -> anyhow::Result<()> {
    let mut out = std::io::stdout().lock();
    let mut engine = FeatureEngine::new(load(path, &available_at_start(url).await)?);
    info!(features = engine.topics().count(), "features");

    let (tx, mut rx) = mpsc::channel(4096);
    let mut task = feed(url, &engine, &tx);
    let shutdown = crate::shutdown_signal();
    tokio::pin!(shutdown);
    #[cfg(unix)]
    let mut hup = hangups()?;
    let result = loop {
        let wait = engine.next_due().map(|due| {
            Duration::from_millis((due.as_millis() - Timestamp::now().as_millis()).max(0) as u64)
        });
        #[cfg(unix)]
        let reload = hangup(&mut hup);
        #[cfg(not(unix))]
        let reload = hangup();
        tokio::select! {
            event = rx.recv() => {
                let Some(event) = event else { break Err(anyhow::anyhow!("the market data feed stopped")) };
                apply(&mut engine, event);
                while let Ok(event) = rx.try_recv() {
                    apply(&mut engine, event);
                }
            }
            _ = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => {
                let now = Timestamp::now();
                for update in engine.take_updates(now) {
                    out.write_update(&update)?;
                }
                out.done(now)?;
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
    out.done(Timestamp::from_millis(i64::MAX))?;
    result
}

/// A destination for updates, one JSON line each.
trait Lines {
    fn write_update(&mut self, update: &FeatureUpdate) -> anyhow::Result<()>;
    /// The end of one round of updates at `now`.
    fn done(&mut self, now: Timestamp) -> anyhow::Result<()>;
}

impl Lines for std::io::StdoutLock<'_> {
    fn write_update(&mut self, update: &FeatureUpdate) -> anyhow::Result<()> {
        serde_json::to_writer(&mut *self, update)?;
        self.write_all(b"\n")?;
        Ok(())
    }

    fn done(&mut self, _: Timestamp) -> anyhow::Result<()> {
        self.flush()?;
        Ok(())
    }
}

mod record {
    //! Hourly gzip files: `features-2026-12-26T06.jsonl.gz` (UTC, by the
    //! update's time), flushed about once a second so a reader (or a crash)
    //! sees all but the last second; reopened after a restart by appending
    //! a gzip member (`zcat` reads them as one). Files older than the
    //! retention are deleted when the hour turns.

    use std::fs::{File, OpenOptions};
    use std::io::{BufWriter, Write as _};
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime};

    use anyhow::Context as _;
    use arrakis_feature::FeatureUpdate;
    use arrakis_types::Timestamp;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use tracing::{info, warn};

    const HOUR_MS: i64 = 3_600_000;

    pub struct Hourly {
        dir: PathBuf,
        keep: Duration,
        open: Option<(i64, GzEncoder<BufWriter<File>>)>,
        flushed: i64,
    }

    impl Hourly {
        pub fn new(dir: PathBuf, keep_hours: u64) -> anyhow::Result<Self> {
            std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
            Ok(Self {
                dir,
                keep: Duration::from_secs(keep_hours.max(1) * 3600),
                open: None,
                flushed: 0,
            })
        }

        fn name(hour: i64) -> String {
            let at = Timestamp::from_millis(hour * HOUR_MS)
                .to_jiff()
                .map(|t| t.to_string())
                .unwrap_or_default();
            // 2026-12-26T06:00:00Z -> 2026-12-26T06
            format!("features-{}.jsonl.gz", at.get(..13).unwrap_or("unknown"))
        }

        fn file(&mut self, hour: i64) -> anyhow::Result<&mut GzEncoder<BufWriter<File>>> {
            if self.open.as_ref().is_none_or(|(h, _)| *h != hour) {
                if let Some((_, old)) = self.open.take() {
                    old.finish()?.flush()?;
                }
                let path = self.dir.join(Self::name(hour));
                let file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                    .with_context(|| format!("opening {}", path.display()))?;
                info!(file = %path.display(), "recording");
                self.open = Some((
                    hour,
                    GzEncoder::new(BufWriter::new(file), Compression::default()),
                ));
                self.prune();
            }
            Ok(&mut self.open.as_mut().expect("opened").1)
        }

        fn prune(&self) {
            let Ok(entries) = std::fs::read_dir(&self.dir) else {
                return;
            };
            let now = SystemTime::now();
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if !(name.starts_with("features-") && name.ends_with(".jsonl.gz")) {
                    continue;
                }
                let old = entry
                    .metadata()
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|m| now.duration_since(m).ok())
                    .is_some_and(|age| age > self.keep);
                if old {
                    match std::fs::remove_file(entry.path()) {
                        Ok(()) => info!(file = %name, "deleted (past retention)"),
                        Err(e) => warn!(file = %name, "cannot delete: {e}"),
                    }
                }
            }
        }
    }

    impl super::Lines for Hourly {
        fn write_update(&mut self, update: &FeatureUpdate) -> anyhow::Result<()> {
            let file = self.file(update.at.as_millis().div_euclid(HOUR_MS))?;
            serde_json::to_writer(&mut *file, update)?;
            file.write_all(b"\n")?;
            Ok(())
        }

        fn done(&mut self, now: Timestamp) -> anyhow::Result<()> {
            if now.as_millis() == i64::MAX {
                if let Some((_, file)) = self.open.take() {
                    file.finish()?.flush()?;
                }
                return Ok(());
            }
            if now.as_millis() - self.flushed >= 1000 {
                if let Some((_, file)) = self.open.as_mut() {
                    file.flush()?;
                }
                self.flushed = now.as_millis();
            }
            Ok(())
        }
    }

    #[cfg(test)]
    mod tests {
        use std::io::Read as _;

        use arrakis_feature::{Schema, Status, Value};

        use super::super::Lines as _;
        use super::*;

        fn update(at: i64, x: f64) -> FeatureUpdate {
            FeatureUpdate {
                topic: "feature:x:BTCUSDT".into(),
                at: Timestamp::from_millis(at),
                status: Status::Ready,
                value: Some(Value::Scalar(x)),
                schema: Schema::Scalar,
            }
        }

        fn read(path: &std::path::Path) -> String {
            let mut text = String::new();
            flate2::read::MultiGzDecoder::new(File::open(path).unwrap())
                .read_to_string(&mut text)
                .unwrap();
            text
        }

        #[test]
        fn hourly_files_survive_a_restart() {
            let dir = std::env::temp_dir().join(format!("arrakis-record-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let hour = 1_798_264_800_000; // 2026-12-26T06:00:00Z
            let mut rec = Hourly::new(dir.clone(), 72).unwrap();
            rec.write_update(&update(hour + 1, 1.0)).unwrap();
            rec.write_update(&update(hour + HOUR_MS, 2.0)).unwrap(); // the next hour
            rec.done(Timestamp::from_millis(i64::MAX)).unwrap();
            // A restart in the same hour appends a member.
            let mut rec = Hourly::new(dir.clone(), 72).unwrap();
            rec.write_update(&update(hour + 2, 3.0)).unwrap();
            rec.done(Timestamp::from_millis(i64::MAX)).unwrap();

            let first = read(&dir.join("features-2026-12-26T06.jsonl.gz"));
            assert_eq!(first.lines().count(), 2, "{first}");
            assert!(first.contains(r#""value":1.0"#) && first.contains(r#""value":3.0"#));
            let second = read(&dir.join("features-2026-12-26T07.jsonl.gz"));
            assert!(second.contains(r#""value":2.0"#));
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }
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
