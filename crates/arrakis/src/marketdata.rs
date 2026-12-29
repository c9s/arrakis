//! `arrakis marketdata`: serve market data over gRPC, or read from a server.

use std::net::SocketAddr;

use anyhow::{Context as _, bail};
use arrakis_config::{Config, SessionConfig};
use arrakis_marketdata::Topic;
use arrakis_marketdata_proto::v1 as pb;
use arrakis_marketdata_proto::v1::market_data_client::MarketDataClient;
use arrakis_marketdata_service::stats::{Stats, TopicStats};
use arrakis_marketdata_service::{MarketDataService, ServiceOptions};
// ExchangeId, SessionConfig and the builders are named by with_public!.
use arrakis_types::{ExchangeId, SessionId, Timestamp};
use pb::update::Payload;
use tracing::info;

use crate::{
    Need, backpack, binance, bitfinex, bitget, bullish, bybit, coinbase, cryptocom, gate, htx,
    kraken, kucoin, max, okx, shutdown_signal, whitebit, with_exchange, with_public,
};

pub async fn serve(
    config: Config,
    listen: Option<SocketAddr>,
    only: &[String],
) -> anyhow::Result<()> {
    let md = config
        .marketdata
        .as_ref()
        .context("the config has no [marketdata] section")?;
    if let Some(unknown) = only.iter().find(|name| !md.feeds.contains_key(*name)) {
        bail!("--feeds {unknown}: the config has no [marketdata.feeds.{unknown}]");
    }
    let mut service = MarketDataService::with_options(ServiceOptions {
        kline_capacity: md.kline_capacity,
        broadcast_capacity: md.broadcast_capacity,
        trade_history: md.trade_history,
        ..ServiceOptions::default()
    });
    for (name, feed) in &md.feeds {
        if !only.is_empty() && !only.contains(name) {
            continue;
        }
        let session: &SessionConfig = &config.sessions[name];
        let id = SessionId::new(name);
        with_public!(name, session, |ex| service.add_source(id.clone(), ex));
        for subscription in feed.subscriptions() {
            service.publish(id.clone(), subscription);
        }
        info!(feed = %name, venue = %session.venue(), "feed configured");
    }
    let addr = listen.unwrap_or(md.listen);
    service.serve(addr, shutdown_signal()).await?;
    info!("stopped");
    Ok(())
}

async fn connect(url: &str) -> anyhow::Result<MarketDataClient<tonic::transport::Channel>> {
    MarketDataClient::connect(url.to_owned())
        .await
        .with_context(|| format!("connecting to {url}"))
}

pub async fn topics(url: &str) -> anyhow::Result<()> {
    let mut client = connect(url).await?;
    let topics = client
        .list_topics(pb::ListTopicsRequest {})
        .await?
        .into_inner()
        .topics;
    for t in topics {
        println!("{}", t.key);
    }
    Ok(())
}

pub async fn stats(url: &str, all: bool, json: bool) -> anyhow::Result<()> {
    let endpoint = format!("{}/stats", url.trim_end_matches('/'));
    let body = reqwest::get(&endpoint)
        .await
        .and_then(reqwest::Response::error_for_status)
        .with_context(|| format!("fetching {endpoint}"))?
        .text()
        .await?;
    if json {
        println!("{body}");
        return Ok(());
    }
    let stats: Stats =
        serde_json::from_str(&body).with_context(|| format!("parsing {endpoint}"))?;
    print!("{}", render_stats(&stats, all));
    Ok(())
}

/// A topic with no update for this long is listed as idle.
const IDLE_MS: i64 = 5 * 60_000;

fn render_stats(stats: &Stats, all: bool) -> String {
    use std::fmt::Write as _;
    let now = stats.now;
    let ago = |at: Option<i64>| at.map_or("-".to_owned(), |t| format!("{} ago", span(now - t)));
    let mut out = String::new();
    let _ = writeln!(out, "up {}", span(now - stats.started_at));
    let _ = writeln!(
        out,
        "\n{:<20} {:>8} {:>11}  LAST DISCONNECT",
        "SESSION", "CONNECTS", "DISCONNECTS"
    );
    for s in &stats.sessions {
        let _ = writeln!(
            out,
            "{:<20} {:>8} {:>11}  {}",
            s.session,
            s.connects,
            s.disconnects,
            ago(s.last_disconnected)
        );
    }

    // Quiet markets send nothing for a while after a start.
    let idle = |t: &TopicStats| {
        t.last_update
            .unwrap_or(stats.started_at)
            .lt(&(now - IDLE_MS))
    };
    let shown: Vec<&TopicStats> = stats
        .topics
        .iter()
        .filter(|t| all || t.resyncs() > 0 || idle(t))
        .collect();
    let books = stats.topics.iter().filter(|t| t.topic.contains(":depth:"));
    let most = books.clone().map(TopicStats::resyncs).max().unwrap_or(0);
    let resynced = books.filter(|t| t.resyncs() > 0).count();
    let _ = writeln!(
        out,
        "\n{} topics; {resynced} books resynced (at most {most} times); {} idle over {}",
        stats.topics.len(),
        stats.topics.iter().filter(|t| idle(t)).count(),
        span(IDLE_MS)
    );
    if shown.is_empty() {
        return out;
    }
    let width = shown.iter().map(|t| t.topic.len()).max().unwrap_or(0);
    let _ = writeln!(
        out,
        "\n{:<width$} {:>9} {:>5} {:>5}  {:<12}  LAST STALE",
        "TOPIC", "UPDATES", "GAPS", "DROPS", "LAST UPDATE"
    );
    for t in shown {
        let _ = writeln!(
            out,
            "{:<width$} {:>9} {:>5} {:>5}  {:<12}  {}",
            t.topic,
            t.updates,
            t.gaps,
            t.drops,
            ago(t.last_update),
            ago(t.last_stale)
        );
    }
    out
}

/// `90061000` -> `1d1h1m`; under a minute in seconds.
fn span(ms: i64) -> String {
    let s = ms.max(0) / 1000;
    let (d, h, m) = (s / 86_400, s / 3600 % 24, s / 60 % 60);
    match (d, h, m) {
        (0, 0, 0) => format!("{s}s"),
        (0, 0, m) => format!("{m}m"),
        (0, h, m) => format!("{h}h{m}m"),
        (d, h, m) => format!("{d}d{h}h{m}m"),
    }
}

pub async fn tail(url: &str, topics: &[Topic], history: u32) -> anyhow::Result<()> {
    let wire = topics
        .iter()
        .map(pb::Topic::try_from)
        .collect::<Result<Vec<_>, _>>()?;
    let mut client = connect(url).await?;
    let mut stream = client
        .subscribe(pb::SubscribeRequest {
            topics: wire,
            kline_history: history,
        })
        .await?
        .into_inner();
    while let Some(update) = stream.message().await? {
        for line in describe(&update)? {
            println!("{line}");
        }
    }
    bail!("the server ended the stream")
}

/// One line per update (a kline snapshot prints one line per kline).
fn describe(update: &pb::Update) -> anyhow::Result<Vec<String>> {
    let topic = Topic::try_from(update.topic.as_ref().context("update without a topic")?)?;
    let head = format!("{topic} #{}", update.seq);
    let kline = |k: &pb::KLine| {
        format!(
            "{} o={} h={} l={} c={} v={}",
            Timestamp::from_millis(k.start_time_ms),
            k.open,
            k.high,
            k.low,
            k.close,
            k.volume
        )
    };
    let levels = |b: &pb::BookLevels| {
        format!(
            "id={} bids={} asks={}",
            b.update_id,
            b.bids.len(),
            b.asks.len()
        )
    };
    let trade = |t: &pb::PublicTrade| {
        let side = match pb::Side::try_from(t.taker_side) {
            Ok(pb::Side::Sell) => "sell",
            Ok(pb::Side::Buy) => "buy",
            _ => "?",
        };
        format!(
            "{} {side} {}@{} id={}",
            Timestamp::from_millis(t.traded_at_ms),
            t.quantity,
            t.price,
            t.trade_id
        )
    };
    let ticker = |t: &pb::Ticker| {
        format!(
            "24h o={} h={} l={} last={} v={} qv={} n={}",
            t.open, t.high, t.low, t.last, t.volume, t.quote_volume, t.trade_count
        )
    };
    // Snapshots are sorted best first; deltas are not, so they show no best.
    let best = |b: &pb::BookLevels| {
        let top = |side: &[pb::PriceLevel]| {
            side.first()
                .map_or("-".to_owned(), |l| format!("{}x{}", l.price, l.quantity))
        };
        format!("best {} / {}", top(&b.bids), top(&b.asks))
    };
    let payload = update
        .payload
        .as_ref()
        .context("update without a payload")?;
    Ok(match payload {
        Payload::KlineSnapshot(s) if s.klines.is_empty() => {
            vec![format!("{head} klines: none")]
        }
        Payload::KlineSnapshot(s) => s
            .klines
            .iter()
            .map(|k| format!("{head} kline (history) {}", kline(k)))
            .collect(),
        Payload::Kline(k) => vec![format!("{head} kline {}", kline(k))],
        Payload::BookSnapshot(b) => {
            vec![format!("{head} snapshot {} {}", levels(b), best(b))]
        }
        Payload::BookDelta(b) => vec![format!("{head} delta {}", levels(b))],
        Payload::BookStale(_) => vec![format!("{head} stale (waiting for a snapshot)")],
        Payload::TradeSnapshot(s) if s.trades.is_empty() => {
            vec![format!("{head} trades: none")]
        }
        Payload::TradeSnapshot(s) => s
            .trades
            .iter()
            .map(|t| format!("{head} trade (history) {}", trade(t)))
            .collect(),
        Payload::Trade(t) => vec![format!("{head} trade {}", trade(t))],
        Payload::TickerSnapshot(pb::TickerSnapshot { ticker: None }) => {
            vec![format!("{head} ticker: none yet")]
        }
        Payload::TickerSnapshot(pb::TickerSnapshot { ticker: Some(t) }) | Payload::Ticker(t) => {
            vec![format!("{head} ticker {}", ticker(t))]
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describes_updates() {
        let topic: Topic = "binance:spot:depth:BTCUSDT".parse().unwrap();
        let update = pb::Update {
            topic: Some(pb::Topic::try_from(&topic).unwrap()),
            seq: 3,
            payload: Some(Payload::BookDelta(pb::BookLevels {
                bids: vec![pb::PriceLevel {
                    price: "100.5".into(),
                    quantity: "2".into(),
                }],
                asks: vec![],
                update_id: 9,
                event_time_ms: 0,
            })),
        };
        assert_eq!(
            describe(&update).unwrap(),
            ["binance:spot:depth:BTCUSDT #3 delta id=9 bids=1 asks=0"]
        );

        let topic: Topic = "binance:spot:trade:BTCUSDT".parse().unwrap();
        let update = pb::Update {
            topic: Some(pb::Topic::try_from(&topic).unwrap()),
            seq: 4,
            payload: Some(Payload::Trade(pb::PublicTrade {
                symbol: "BTCUSDT".into(),
                trade_id: "7".into(),
                price: "100.5".into(),
                quantity: "0.2".into(),
                taker_side: pb::Side::Sell.into(),
                traded_at_ms: 0,
            })),
        };
        let line = &describe(&update).unwrap()[0];
        assert!(
            line.starts_with("binance:spot:trade:BTCUSDT #4 trade "),
            "{line}"
        );
        assert!(line.ends_with(" sell 0.2@100.5 id=7"), "{line}");
    }

    #[test]
    fn spans_read_at_a_glance() {
        assert_eq!(span(42_000), "42s");
        assert_eq!(span(5 * 60_000), "5m");
        assert_eq!(span(90_061_000), "1d1h1m");
        assert_eq!(span(-5), "0s");
    }

    #[test]
    fn stats_list_only_resynced_or_idle_topics() {
        use arrakis_marketdata_service::stats::SessionStats;
        let now = 1_700_000_000_000;
        let topic = |name: &str, last: Option<i64>, gaps: u64| TopicStats {
            topic: name.into(),
            updates: 10,
            last_update: last,
            gaps,
            drops: 0,
            last_stale: (gaps > 0).then_some(now - 60_000),
        };
        let stats = Stats {
            started_at: now - 3_600_000,
            now,
            sessions: vec![SessionStats {
                session: "binance".into(),
                connects: 2,
                disconnects: 1,
                last_connected: Some(now - 60_000),
                last_disconnected: Some(now - 61_000),
            }],
            topics: vec![
                topic("binance:spot:depth:BTCUSDT", Some(now), 0),
                topic("binance:spot:depth:ETHUSDT", Some(now), 2),
                topic("binance:spot:trade:USDCUSDT", Some(now - 6 * 60_000), 0),
            ],
        };
        let out = render_stats(&stats, false);
        assert!(out.starts_with("up 1h0m\n"), "{out}");
        assert!(
            out.contains("binance                     2           1  1m ago"),
            "{out}"
        );
        assert!(
            out.contains("3 topics; 1 books resynced (at most 2 times); 1 idle over 5m"),
            "{out}"
        );
        assert!(
            !out.contains("depth:BTCUSDT"),
            "healthy topics are left out: {out}"
        );
        assert!(out.contains("depth:ETHUSDT"), "{out}");
        assert!(out.contains("trade:USDCUSDT"), "{out}");
        assert!(render_stats(&stats, true).contains("depth:BTCUSDT"));
    }
}
