//! Subscribing to a market data service from Rust, over gRPC: the pricing
//! server, and later strategies running in their own process.
//!
//! [`run_feed`] keeps one `Subscribe` stream open (reconnecting with backoff)
//! and sends what arrives as [`FeedEvent`]s, in arrakis types. Each topic
//! starts from a snapshot; a server resync (a snapshot whose `seq` jumps)
//! is applied like any snapshot. A delta that does not follow on means
//! something was lost: the stream is dropped and opened again, so every
//! topic starts over from a snapshot. Consumers hear `Disconnected` first,
//! and treat what they hold as out of date until then.

use std::collections::HashMap;
use std::time::Duration;

use arrakis_marketdata::Topic;
use arrakis_marketdata_proto::v1::market_data_client::MarketDataClient;
use arrakis_marketdata_proto::v1::{self as pb, update::Payload};
use arrakis_marketdata_proto::{ConvertError, book_levels_from_proto, kline_from_proto};
use arrakis_types::{BookUpdate, KLine, PublicTrade, Ticker};
use tokio::sync::mpsc;

/// One thing a subscribed topic said.
#[derive(Debug, Clone, PartialEq)]
pub enum FeedEvent {
    Book {
        topic: Topic,
        update: BookUpdate,
    },
    /// Live trades, and the newest trade of a trade snapshot (so a consumer
    /// has a last price without waiting).
    Trade {
        topic: Topic,
        trade: PublicTrade,
    },
    KLine {
        topic: Topic,
        kline: KLine,
    },
    Ticker {
        topic: Topic,
        ticker: Ticker,
    },
    /// A stream is open: each topic's snapshot follows.
    Connected,
    /// The stream ended: everything held is out of date until each topic's
    /// next snapshot.
    Disconnected,
}

/// What [`SeqCheck::accept`] says about an update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Accept {
    Apply,
    /// Before the topic's first snapshot: nothing to apply it to.
    Ignore,
    /// A delta that does not follow the last `seq`.
    Gap {
        expected: u64,
        got: u64,
    },
}

/// Per topic `seq` bookkeeping over one stream.
#[derive(Debug, Default)]
pub struct SeqCheck {
    last: HashMap<Topic, u64>,
}

/// How an update may start a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Always starts (or restarts) the topic.
    Snapshot,
    /// `book_stale`: the snapshot of a book that is out of sync, so it starts
    /// the topic when it does not follow on; otherwise an ordinary update.
    Stale,
    Update,
}

impl Kind {
    pub fn of(payload: &Payload) -> Self {
        match payload {
            Payload::KlineSnapshot(_)
            | Payload::BookSnapshot(_)
            | Payload::TradeSnapshot(_)
            | Payload::TickerSnapshot(_) => Self::Snapshot,
            Payload::BookStale(_) => Self::Stale,
            _ => Self::Update,
        }
    }
}

impl SeqCheck {
    pub fn accept(&mut self, topic: &Topic, seq: u64, kind: Kind) -> Accept {
        let follows = self.last.get(topic).is_some_and(|last| seq == *last + 1);
        if kind == Kind::Snapshot || (kind == Kind::Stale && !follows) {
            self.last.insert(topic.clone(), seq);
            return Accept::Apply;
        }
        match self.last.get_mut(topic) {
            None => Accept::Ignore,
            Some(last) if seq == *last + 1 => {
                *last = seq;
                Accept::Apply
            }
            Some(last) => Accept::Gap {
                expected: *last + 1,
                got: seq,
            },
        }
    }
}

/// An update in arrakis types (a kline snapshot gives one event per kline).
pub fn decode(topic: &Topic, payload: &Payload) -> Result<Vec<FeedEvent>, ConvertError> {
    let symbol = topic.symbol().clone();
    let exchange = topic.venue.exchange;
    let book = |update| FeedEvent::Book {
        topic: topic.clone(),
        update,
    };
    let trade = |t: &pb::PublicTrade| -> Result<FeedEvent, ConvertError> {
        Ok(FeedEvent::Trade {
            topic: topic.clone(),
            trade: PublicTrade::try_from(t)?,
        })
    };
    let ticker = |t: &pb::Ticker| -> Result<FeedEvent, ConvertError> {
        Ok(FeedEvent::Ticker {
            topic: topic.clone(),
            ticker: Ticker::try_from(t)?,
        })
    };
    let kline = |k: &pb::KLine| -> Result<FeedEvent, ConvertError> {
        Ok(FeedEvent::KLine {
            topic: topic.clone(),
            kline: kline_from_proto(exchange, k)?,
        })
    };
    Ok(match payload {
        Payload::BookSnapshot(b) => vec![book(BookUpdate::Snapshot(book_levels_from_proto(
            symbol, b,
        )?))],
        Payload::BookDelta(b) => vec![book(BookUpdate::Delta(book_levels_from_proto(symbol, b)?))],
        Payload::BookStale(_) => vec![book(BookUpdate::Stale { symbol })],
        Payload::Trade(t) => vec![trade(t)?],
        Payload::TradeSnapshot(s) => s
            .trades
            .last()
            .map(trade)
            .transpose()?
            .into_iter()
            .collect(),
        Payload::Ticker(t) => vec![ticker(t)?],
        Payload::TickerSnapshot(s) => s
            .ticker
            .as_ref()
            .map(ticker)
            .transpose()?
            .into_iter()
            .collect(),
        Payload::Kline(k) => vec![kline(k)?],
        Payload::KlineSnapshot(s) => s.klines.iter().map(kline).collect::<Result<_, _>>()?,
    })
}

/// Why one stream ended.
#[derive(Debug, thiserror::Error)]
pub enum FeedError {
    #[error("connecting: {0}")]
    Connect(#[from] tonic::transport::Error),
    #[error("{0}")]
    Status(#[from] tonic::Status),
    #[error("bad update: {0}")]
    Convert(#[from] ConvertError),
    #[error("{topic}: seq {got}, expected {expected}")]
    Gap {
        topic: Topic,
        expected: u64,
        got: u64,
    },
    #[error("the server ended the stream")]
    Ended,
    /// The receiver is gone: stop for good.
    #[error("the consumer stopped")]
    Closed,
}

/// Subscribes `topics` at `url` (`http://127.0.0.1:50051`) and sends their
/// updates to `tx` until it is dropped, reconnecting after any failure
/// (1 s, doubling to 30 s; reset once a stream delivers).
pub async fn run_feed(
    url: String,
    topics: Vec<Topic>,
    kline_history: u32,
    tx: mpsc::Sender<FeedEvent>,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let mut progress = Progress::default();
        match stream_once(&url, &topics, kline_history, &tx, &mut progress).await {
            Err(FeedError::Closed) => return,
            Err(e) if progress.connected => {
                tracing::warn!(%url, error = %e, "market data feed lost; reconnecting");
            }
            Err(e) => {
                tracing::warn!(%url, error = %e, ?backoff, "market data feed unavailable; retrying")
            }
            Ok(()) => {}
        }
        // Only a stream that was open leaves anything out of date.
        if progress.connected && tx.send(FeedEvent::Disconnected).await.is_err() {
            return;
        }
        if progress.delivered {
            backoff = Duration::from_secs(1);
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

/// How far one stream got.
#[derive(Debug, Default)]
struct Progress {
    /// Subscribed, and `Connected` sent.
    connected: bool,
    /// At least one update went out.
    delivered: bool,
}

async fn stream_once(
    url: &str,
    topics: &[Topic],
    kline_history: u32,
    tx: &mpsc::Sender<FeedEvent>,
    progress: &mut Progress,
) -> Result<(), FeedError> {
    let mut client = MarketDataClient::connect(url.to_owned()).await?;
    let wire = topics
        .iter()
        .map(pb::Topic::try_from)
        .collect::<Result<Vec<_>, _>>()?;
    let mut stream = client
        .subscribe(pb::SubscribeRequest {
            topics: wire,
            kline_history,
        })
        .await?
        .into_inner();
    tracing::info!(%url, topics = topics.len(), "market data feed subscribed");
    tx.send(FeedEvent::Connected)
        .await
        .map_err(|_| FeedError::Closed)?;
    progress.connected = true;
    let mut seqs = SeqCheck::default();
    while let Some(update) = stream.message().await? {
        let (Some(t), Some(payload)) = (update.topic.as_ref(), update.payload.as_ref()) else {
            continue;
        };
        let topic = Topic::try_from(t)?;
        match seqs.accept(&topic, update.seq, Kind::of(payload)) {
            Accept::Apply => {}
            Accept::Ignore => continue,
            Accept::Gap { expected, got } => {
                return Err(FeedError::Gap {
                    topic,
                    expected,
                    got,
                });
            }
        }
        for event in decode(&topic, payload)? {
            tx.send(event).await.map_err(|_| FeedError::Closed)?;
        }
        progress.delivered = true;
    }
    Err(FeedError::Ended)
}

#[cfg(test)]
mod tests {
    use arrakis_types::{BookLevels, PriceLevel, Symbol, Timestamp};
    use rust_decimal_macros::dec;

    use super::*;

    fn topic(t: &str) -> Topic {
        t.parse().unwrap()
    }

    #[test]
    fn seq_check_waits_for_a_snapshot_and_reports_gaps() {
        let mut s = SeqCheck::default();
        let book = topic("binance:spot:depth:BTCUSDT");
        let other = topic("kraken:spot:depth:BTCUSD");
        use Kind::*;
        assert_eq!(s.accept(&book, 4, Update), Accept::Ignore);
        assert_eq!(s.accept(&book, 5, Snapshot), Accept::Apply);
        assert_eq!(s.accept(&book, 6, Update), Accept::Apply);
        assert_eq!(s.accept(&other, 1, Update), Accept::Ignore);
        assert_eq!(
            s.accept(&book, 8, Update),
            Accept::Gap {
                expected: 7,
                got: 8
            }
        );
        // A server resync: a snapshot further on starts the topic again.
        assert_eq!(s.accept(&book, 20, Snapshot), Accept::Apply);
        assert_eq!(s.accept(&book, 21, Update), Accept::Apply);
        // A book out of sync starts with `book_stale` (seq 0 when there is no book yet)...
        assert_eq!(s.accept(&other, 0, Stale), Accept::Apply);
        assert_eq!(s.accept(&other, 1, Snapshot), Accept::Apply);
        assert_eq!(s.accept(&other, 2, Update), Accept::Apply);
        // ...which in sequence is just the book going stale, and after a jump a resync.
        assert_eq!(s.accept(&other, 3, Stale), Accept::Apply);
        assert_eq!(s.accept(&other, 9, Stale), Accept::Apply);
        assert_eq!(s.accept(&other, 10, Update), Accept::Apply);
    }

    #[test]
    fn updates_decode_to_arrakis_types() {
        let book = topic("binance:spot:depth:BTCUSDT");
        let levels = BookLevels {
            symbol: Symbol::new("BTCUSDT"),
            bids: vec![PriceLevel {
                price: arrakis_types::Price::new(dec!(100)),
                quantity: arrakis_types::Quantity::new(dec!(2)),
            }],
            asks: vec![],
            update_id: 9,
            event_time: Timestamp::from_millis(5),
        };
        let wire = pb::BookLevels::from(&levels);
        assert_eq!(
            decode(&book, &Payload::BookSnapshot(wire.clone())).unwrap(),
            vec![FeedEvent::Book {
                topic: book.clone(),
                update: BookUpdate::Snapshot(levels.clone())
            }]
        );
        assert_eq!(
            decode(&book, &Payload::BookStale(pb::BookStale {})).unwrap(),
            vec![FeedEvent::Book {
                topic: book.clone(),
                update: BookUpdate::Stale {
                    symbol: Symbol::new("BTCUSDT")
                }
            }]
        );

        let trades = topic("binance:spot:trade:BTCUSDT");
        let trade = |id: &str| pb::PublicTrade {
            symbol: "BTCUSDT".into(),
            trade_id: id.into(),
            price: "100".into(),
            quantity: "1".into(),
            taker_side: pb::Side::Buy as i32,
            traded_at_ms: 1,
        };
        // A snapshot gives only its newest trade.
        let events = decode(
            &trades,
            &Payload::TradeSnapshot(pb::TradeSnapshot {
                trades: vec![trade("1"), trade("2")],
            }),
        )
        .unwrap();
        let [FeedEvent::Trade { trade: t, .. }] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(t.trade_id.as_str(), "2");
        assert!(
            decode(
                &trades,
                &Payload::TradeSnapshot(pb::TradeSnapshot { trades: vec![] })
            )
            .unwrap()
            .is_empty()
        );

        let mut bad = trade("3");
        bad.price = "x".into();
        assert!(decode(&trades, &Payload::Trade(bad)).is_err());
    }
}
