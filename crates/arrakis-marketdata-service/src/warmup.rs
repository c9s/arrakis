//! Kline history from REST: at start, and retried in the background for a
//! source whose warm-up failed, so one exchange refusing us (a ban by
//! region, rate limits, an outage) never keeps the others from serving.

use std::sync::Arc;
use std::time::Duration;

use arrakis_exchange::KLineQuery;
use arrakis_marketdata::{MarketData, Topic};
use arrakis_types::{KLine, Subscription};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::source::Source;
use crate::{Plan, ServiceOptions};

/// Most klines one REST request returns on most exchanges.
const MAX_KLINE_PAGE: usize = 1000;

/// First wait before retrying a failed warm-up, doubled after every
/// failure up to [`RETRY_MAX`].
const RETRY_FIRST: Duration = Duration::from_secs(30);
const RETRY_MAX: Duration = Duration::from_secs(600);

/// Kline topics left without history, with their source.
pub(crate) struct Late {
    pub(crate) source: Arc<dyn Source>,
    pub(crate) topics: Vec<Topic>,
    limit: u16,
}

/// History fetched late for one topic.
pub(crate) type History = (Topic, Vec<KLine>);

/// Tracks every kline and depth topic and fills kline history from REST.
///
/// Sources warm up at the same time, each one topic after another (its
/// client keeps it under the exchange's rate limits). A source's first
/// failure skips its remaining kline topics: asking again right away would
/// only add to rate limits. Those topics come back in the [`Late`] list for
/// [`retry`].
pub(crate) async fn warm_up(plan: &Plan, options: &ServiceOptions) -> (MarketData, Vec<Late>) {
    // One extra: the newest kline is usually still forming.
    let limit = (options.kline_capacity + 1).min(MAX_KLINE_PAGE);
    let limit = u16::try_from(limit).unwrap_or(u16::MAX);
    let mut md = MarketData::new();
    let mut by_source: Vec<(Arc<dyn Source>, Vec<Topic>)> = Vec::new();
    for (topic, owner) in &plan.topics {
        match &topic.channel {
            Subscription::KLine { symbol, interval } => {
                md.track_klines(
                    topic.venue,
                    symbol.clone(),
                    *interval,
                    options.kline_capacity,
                );
                match by_source.iter_mut().find(|(s, _)| s.id() == owner) {
                    Some((_, topics)) => topics.push(topic.clone()),
                    None => {
                        let source = plan
                            .sources
                            .iter()
                            .find(|s| s.id() == owner)
                            .expect("planned topics have sources");
                        by_source.push((Arc::clone(source), vec![topic.clone()]));
                    }
                }
            }
            Subscription::Depth { symbol } => {
                md.track_book(topic.venue, symbol.clone());
            }
            // Kept by the hub, from the stream alone.
            Subscription::Trade { .. } | Subscription::Ticker { .. } => {}
            Subscription::BookTicker { .. } => unreachable!("refused by plan"),
        }
    }
    let warmed = futures_util::future::join_all(
        by_source
            .into_iter()
            .map(|(source, topics)| warm_up_source(source, topics, limit)),
    )
    .await;
    let mut late = Vec::new();
    for (histories, failed) in warmed {
        for (topic, klines) in histories {
            let series = md.klines_mut(&topic).expect("tracked above");
            let kept = klines
                .into_iter()
                .filter(|k| series.seed(k.clone()))
                .count();
            tracing::info!(%topic, klines = kept, "kline history loaded");
        }
        late.extend(failed);
    }
    (md, late)
}

/// One source's kline topics, one after another; stops at the first
/// failure and leaves the rest [`Late`].
async fn warm_up_source(
    source: Arc<dyn Source>,
    topics: Vec<Topic>,
    limit: u16,
) -> (Vec<History>, Option<Late>) {
    let mut histories = Vec::new();
    for (i, topic) in topics.iter().enumerate() {
        let Subscription::KLine { symbol, interval } = &topic.channel else {
            unreachable!("only kline topics warm up")
        };
        let query = KLineQuery {
            limit: Some(limit),
            ..KLineQuery::default()
        };
        match source.query_klines(symbol.clone(), *interval, query).await {
            Ok(klines) => histories.push((topic.clone(), klines)),
            Err(error) => {
                tracing::warn!(
                    session = %source.id(),
                    %topic,
                    %error,
                    "kline warm-up failed; serving without this source's history, retrying in the background"
                );
                let late = Late {
                    source,
                    topics: topics[i..].to_vec(),
                    limit,
                };
                return (histories, Some(late));
            }
        }
    }
    (histories, None)
}

/// Fetches the history of `late`'s topics until every one has it, waiting
/// longer after each failure, and sends each to `done`. Ends early when
/// `done` is closed.
pub(crate) fn retry(late: Late, done: mpsc::UnboundedSender<History>) -> JoinHandle<()> {
    retry_with(late, done, RETRY_FIRST, RETRY_MAX)
}

fn retry_with(
    late: Late,
    done: mpsc::UnboundedSender<History>,
    first: Duration,
    max: Duration,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let Late {
            source,
            mut topics,
            limit,
        } = late;
        let mut wait = first;
        while !topics.is_empty() {
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                () = done.closed() => return,
            }
            while let Some(topic) = topics.first() {
                let Subscription::KLine { symbol, interval } = &topic.channel else {
                    unreachable!("only kline topics are late")
                };
                let query = KLineQuery {
                    limit: Some(limit),
                    ..KLineQuery::default()
                };
                match source.query_klines(symbol.clone(), *interval, query).await {
                    Ok(klines) => {
                        let topic = topics.remove(0);
                        if done.send((topic, klines)).is_err() {
                            return;
                        }
                        wait = first;
                    }
                    Err(error) => {
                        wait = (wait * 2).min(max);
                        tracing::warn!(
                            session = %source.id(),
                            %topic,
                            %error,
                            retry_in = ?wait,
                            "kline warm-up retry failed"
                        );
                        break;
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use arrakis_types::{
        Event, ExchangeError, ExchangeId, Interval, MarketType, Network, SessionId, Symbol, Venue,
    };

    use super::*;
    use crate::source::BoxFuture;

    /// Fails the first `failures` queries, then answers one kline.
    struct Flaky {
        id: SessionId,
        failures: Mutex<usize>,
    }

    impl Source for Flaky {
        fn id(&self) -> &SessionId {
            &self.id
        }

        fn venue(&self) -> Venue {
            Venue::new(ExchangeId::Binance, MarketType::Spot, Network::Mainnet)
        }

        fn check_subscription(&self, _: &Subscription) -> Result<(), ExchangeError> {
            Ok(())
        }

        fn query_klines(
            &self,
            _: Symbol,
            _: Interval,
            _: KLineQuery,
        ) -> BoxFuture<Result<Vec<KLine>, ExchangeError>> {
            let mut failures = self.failures.lock().unwrap();
            let result = if *failures > 0 {
                *failures -= 1;
                Err(ExchangeError::RateLimited { retry_after: None })
            } else {
                Ok(Vec::new())
            };
            Box::pin(async move { result })
        }

        fn spawn_stream(&self, _: Vec<Subscription>, _: mpsc::Sender<Event>) -> JoinHandle<()> {
            unreachable!()
        }
    }

    fn topic(symbol: &str) -> Topic {
        Topic::new(
            Venue::new(ExchangeId::Binance, MarketType::Spot, Network::Mainnet),
            Subscription::KLine {
                symbol: Symbol::new(symbol),
                interval: Interval::M1,
            },
        )
    }

    #[tokio::test(start_paused = true)]
    async fn retries_until_every_topic_has_history() {
        let source = Arc::new(Flaky {
            id: SessionId::new("flaky"),
            failures: Mutex::new(3),
        });
        let late = Late {
            source,
            topics: vec![topic("BTCUSDT"), topic("ETHUSDT")],
            limit: 10,
        };
        let (tx, mut rx) = mpsc::unbounded_channel();
        let started = tokio::time::Instant::now();
        let task = retry_with(late, tx, Duration::from_secs(1), Duration::from_secs(3));
        let (first, _) = rx.recv().await.unwrap();
        // Waits 1 s, fails; 2 s, fails; 3 s (capped), fails; 3 s, succeeds.
        assert_eq!(started.elapsed(), Duration::from_secs(9));
        assert_eq!(first, topic("BTCUSDT"));
        let (second, _) = rx.recv().await.unwrap();
        assert_eq!(second, topic("ETHUSDT"));
        task.await.unwrap();
        assert!(rx.recv().await.is_none(), "done once all have history");
    }

    #[tokio::test(start_paused = true)]
    async fn stops_when_the_hub_is_gone() {
        let source = Arc::new(Flaky {
            id: SessionId::new("flaky"),
            failures: Mutex::new(usize::MAX),
        });
        let late = Late {
            source,
            topics: vec![topic("BTCUSDT")],
            limit: 10,
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let task = retry(late, tx);
        drop(rx);
        task.await.unwrap();
    }
}
