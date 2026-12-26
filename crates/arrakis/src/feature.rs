//! `arrakis feature`: the feature engine behind a market data client.

use std::collections::HashSet;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context as _;
use arrakis_feature::{FeatureConfig, FeatureEngine, FeatureUpdate, Plan, Shape, registered};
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

/// Where updates go: stdout, or hourly gzip files in a directory.
pub enum Output {
    Stdout,
    Files { dir: PathBuf, keep_hours: u64 },
}

/// `arrakis feature run`: writes feature updates as JSON lines. SIGHUP
/// reloads the config: unchanged features keep their state, new ones warm
/// up from what the engine holds, and the subscription follows when the
/// inputs change.
pub async fn run(url: &str, path: &Path, output: Output) -> anyhow::Result<()> {
    let mut out: Box<dyn Lines> = match output {
        Output::Stdout => Box::new(std::io::stdout().lock()),
        Output::Files { dir, keep_hours } => Box::new(record::Hourly::new(dir, keep_hours)?),
    };
    let mut engine = FeatureEngine::new(load(path, &available(url).await?)?);
    info!(features = engine.topics().count(), "features");

    let (tx, mut rx) = mpsc::channel(4096);
    let mut task = feed(url, &engine, &tx);
    let shutdown = crate::shutdown_signal();
    tokio::pin!(shutdown);
    #[cfg(unix)]
    let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        .context("installing the SIGHUP handler")?;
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
