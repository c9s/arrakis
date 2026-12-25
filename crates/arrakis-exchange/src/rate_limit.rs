//! Keeping REST requests under an exchange's rate limits.
//!
//! An adapter describes its exchange's limits as [`Limit`]s: so many
//! requests (or so much weight) per window, for every request or for the
//! paths that start with a prefix. [`HttpClient`](crate::HttpClient) waits
//! before sending until every limit the request falls under has room, so
//! requests queue instead of failing. Set limits below the documented ones:
//! other processes on the host share the IP, and restarts lose the count.
//!
//! An answer of 429 (or Binance's 418) pauses every request of that client
//! for the `Retry-After` time, or [`RateLimiter::cooldown`] without one:
//! exchanges block IPs that keep asking after being told to stop.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

/// How much a request costs under one limit, from its URL (e.g. Binance
/// weighs a depth snapshot by its `limit` parameter).
pub type Weigh = fn(&reqwest::Url) -> u32;

/// At most `amount` per `window` (a token bucket: up to `amount` at once,
/// refilled evenly over `window`).
#[derive(Debug, Clone)]
pub struct Limit {
    name: &'static str,
    amount: u32,
    window: Duration,
    prefix: Option<&'static str>,
    weigh: Option<Weigh>,
}

impl Limit {
    /// A limit on every request: `amount` per `window`.
    pub fn new(name: &'static str, amount: u32, window: Duration) -> Self {
        Self {
            name,
            amount: amount.max(1),
            window,
            prefix: None,
            weigh: None,
        }
    }

    /// Only for requests whose path starts with `prefix`.
    pub fn path(mut self, prefix: &'static str) -> Self {
        self.prefix = Some(prefix);
        self
    }

    /// Requests weigh `weigh(url)` instead of 1.
    pub fn weigh(mut self, weigh: Weigh) -> Self {
        self.weigh = Some(weigh);
        self
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    fn cost(&self, url: &reqwest::Url) -> Option<f64> {
        if self.prefix.is_some_and(|p| !url.path().starts_with(p)) {
            return None;
        }
        let cost = self.weigh.map_or(1, |w| w(url));
        // A request heavier than the whole bucket waits for a full one.
        Some(f64::from(cost.min(self.amount)))
    }
}

/// The limits of one exchange (one client), shared by its clones.
#[derive(Debug, Clone)]
pub struct RateLimiter {
    inner: Arc<Mutex<State>>,
    cooldown: Duration,
    /// Statuses besides 429 and 418 that mean "too many requests" here.
    also: Vec<u16>,
}

#[derive(Debug)]
struct State {
    buckets: Vec<Bucket>,
    /// No request leaves before this (after a 429).
    paused_until: Option<Instant>,
}

#[derive(Debug)]
struct Bucket {
    limit: Limit,
    /// May go negative: requests already promised the next tokens.
    tokens: f64,
    per_second: f64,
    updated: Instant,
}

/// Wait this long after a 429 that names no time.
const DEFAULT_COOLDOWN: Duration = Duration::from_secs(10);

impl RateLimiter {
    pub fn new(limits: Vec<Limit>) -> Self {
        let now = Instant::now();
        let buckets = limits
            .into_iter()
            .map(|limit| Bucket {
                tokens: f64::from(limit.amount),
                per_second: f64::from(limit.amount) / limit.window.as_secs_f64().max(1e-3),
                updated: now,
                limit,
            })
            .collect();
        Self {
            inner: Arc::new(Mutex::new(State {
                buckets,
                paused_until: None,
            })),
            cooldown: DEFAULT_COOLDOWN,
            also: Vec::new(),
        }
    }

    /// An exchange that answers `status` (e.g. Bybit's 403) when over its
    /// limit: that pauses requests too.
    pub fn pause_on(mut self, status: u16) -> Self {
        self.also.push(status);
        self
    }

    /// Whether an answer with `status` should pause requests.
    pub fn is_limit_status(&self, status: u16) -> bool {
        status == 429 || status == 418 || self.also.contains(&status)
    }

    /// How long a 429 without `Retry-After` pauses requests.
    pub fn cooldown(mut self, cooldown: Duration) -> Self {
        self.cooldown = cooldown;
        self
    }

    /// Waits until a request to `url` fits every limit it falls under, and
    /// takes its cost. Requests are served in the order they ask.
    pub async fn acquire(&self, url: &reqwest::Url) {
        let wait = self.reserve(url, Instant::now());
        if !wait.is_zero() {
            tracing::debug!(url = %url.path(), ?wait, "rate limit: waiting");
            tokio::time::sleep(wait).await;
        }
    }

    fn reserve(&self, url: &reqwest::Url, now: Instant) -> Duration {
        let mut state = self.inner.lock().expect("rate limiter lock");
        let mut wait = state
            .paused_until
            .map_or(Duration::ZERO, |until| until.saturating_duration_since(now));
        for bucket in &mut state.buckets {
            let Some(cost) = bucket.limit.cost(url) else {
                continue;
            };
            let elapsed = now.saturating_duration_since(bucket.updated).as_secs_f64();
            bucket.tokens =
                (bucket.tokens + elapsed * bucket.per_second).min(f64::from(bucket.limit.amount));
            bucket.updated = now;
            bucket.tokens -= cost;
            if bucket.tokens < 0.0 {
                wait = wait.max(Duration::from_secs_f64(-bucket.tokens / bucket.per_second));
            }
        }
        wait
    }

    /// The exchange said too many requests: nothing leaves for
    /// `retry_after`, or the cooldown.
    pub fn pause(&self, retry_after: Option<Duration>) {
        let until = Instant::now() + retry_after.unwrap_or(self.cooldown);
        let mut state = self.inner.lock().expect("rate limiter lock");
        if state.paused_until.is_none_or(|u| u < until) {
            state.paused_until = Some(until);
        }
        tracing::warn!(pause = ?retry_after.unwrap_or(self.cooldown), "rate limited by the exchange; pausing requests");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(path: &str) -> reqwest::Url {
        reqwest::Url::parse(&format!("https://x{path}")).unwrap()
    }

    fn depth_limit(url: &reqwest::Url) -> u32 {
        url.query_pairs()
            .find(|(k, _)| k == "limit")
            .and_then(|(_, v)| v.parse::<u32>().ok())
            .map_or(1, |l| l / 100)
    }

    #[tokio::test(start_paused = true)]
    async fn bursts_up_to_the_amount_then_paces() {
        let limiter = RateLimiter::new(vec![Limit::new("all", 4, Duration::from_secs(2))]);
        let start = Instant::now();
        for _ in 0..4 {
            limiter.acquire(&url("/a")).await;
        }
        assert_eq!(start.elapsed(), Duration::ZERO, "a full bucket bursts");
        limiter.acquire(&url("/a")).await;
        assert_eq!(
            start.elapsed(),
            Duration::from_millis(500),
            "then one per 2 s / 4"
        );
        limiter.acquire(&url("/a")).await;
        assert_eq!(start.elapsed(), Duration::from_millis(1000));
    }

    #[tokio::test(start_paused = true)]
    async fn path_limits_apply_with_the_global_one() {
        let limiter = RateLimiter::new(vec![
            Limit::new("all", 100, Duration::from_secs(1)),
            Limit::new("candles", 1, Duration::from_secs(1)).path("/candles"),
            Limit::new("depth", 10, Duration::from_secs(1))
                .path("/depth")
                .weigh(depth_limit),
        ]);
        let start = Instant::now();
        limiter.acquire(&url("/candles")).await;
        limiter.acquire(&url("/markets")).await;
        assert_eq!(start.elapsed(), Duration::ZERO, "other paths do not wait");
        limiter.acquire(&url("/candles")).await;
        assert_eq!(start.elapsed(), Duration::from_secs(1));

        let start = Instant::now();
        limiter.acquire(&url("/depth?limit=1000")).await; // weighs 10: all of it
        limiter.acquire(&url("/depth?limit=500")).await; // weighs 5
        assert_eq!(start.elapsed(), Duration::from_millis(500));
        // Heavier than the bucket: waits for a full one, no longer.
        limiter.acquire(&url("/depth?limit=5000")).await;
        assert_eq!(start.elapsed(), Duration::from_millis(1500));
    }

    #[tokio::test(start_paused = true)]
    async fn a_429_pauses_every_request() {
        let limiter = RateLimiter::new(vec![Limit::new("all", 100, Duration::from_secs(1))])
            .cooldown(Duration::from_secs(7));
        let start = Instant::now();
        limiter.pause(Some(Duration::from_secs(3)));
        limiter.acquire(&url("/a")).await;
        assert_eq!(start.elapsed(), Duration::from_secs(3));
        limiter.pause(None);
        limiter.acquire(&url("/b")).await;
        assert_eq!(start.elapsed(), Duration::from_secs(10));
        // A shorter pause does not cut a longer one.
        limiter.pause(Some(Duration::from_secs(20)));
        limiter.pause(Some(Duration::from_secs(1)));
        limiter.acquire(&url("/c")).await;
        assert_eq!(start.elapsed(), Duration::from_secs(30));
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_requests_queue_in_order() {
        let limiter = RateLimiter::new(vec![Limit::new("all", 1, Duration::from_secs(1))]);
        let start = Instant::now();
        let tasks: Vec<_> = (0..3)
            .map(|_| {
                let l = limiter.clone();
                tokio::spawn(async move {
                    l.acquire(&url("/a")).await;
                    start.elapsed()
                })
            })
            .collect();
        let mut done = Vec::new();
        for t in tasks {
            done.push(t.await.unwrap());
        }
        done.sort();
        assert_eq!(
            done,
            [
                Duration::ZERO,
                Duration::from_secs(1),
                Duration::from_secs(2)
            ]
        );
    }
}
