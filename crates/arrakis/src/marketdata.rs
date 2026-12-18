//! `arrakis marketdata`: serve market data over gRPC, or read from a server.

use std::net::SocketAddr;

use anyhow::{Context as _, bail};
use arrakis_config::{Config, SessionConfig};
use arrakis_marketdata::Topic;
use arrakis_marketdata_proto::v1 as pb;
use arrakis_marketdata_proto::v1::market_data_client::MarketDataClient;
use arrakis_marketdata_service::{MarketDataService, ServiceOptions};
// ExchangeId, SessionConfig and the builders are named by with_exchange!.
use arrakis_types::{ExchangeId, SessionId, Timestamp};
use pb::update::Payload;
use tracing::info;

use crate::{
    Need, backpack, binance, bitfinex, bitget, bybit, coinbase, kucoin, max, okx, shutdown_signal,
    with_exchange,
};

pub async fn serve(config: Config, listen: Option<SocketAddr>) -> anyhow::Result<()> {
    let md = config
        .marketdata
        .as_ref()
        .context("the config has no [marketdata] section")?;
    let mut service = MarketDataService::with_options(ServiceOptions {
        kline_capacity: md.kline_capacity,
        broadcast_capacity: md.broadcast_capacity,
        ..ServiceOptions::default()
    });
    for (name, feed) in &md.feeds {
        let session: &SessionConfig = &config.sessions[name];
        let id = SessionId::new(name);
        with_exchange!(name, session, Need::PublicData, |ex| service
            .add_source(id.clone(), ex));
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
    }
}
