//! Order book depth: the diff stream (`<symbol>@depth@100ms`) kept in sync
//! with REST snapshots, following Binance's documented procedure.
//!
//! - Buffer diffs from the stream; fetch a snapshot (`lastUpdateId`).
//! - Drop buffered diffs the snapshot already includes (`u <= lastUpdateId`).
//! - The first diff applied must bridge the snapshot: `U <= lastUpdateId + 1`.
//! - After that, spot diffs must continue with `U <= previous u + 1`;
//!   futures diffs carry `pu`, which must equal the previous `u`.
//! - On a break the book is stale: buffer again and fetch a new snapshot.
//!
//! [`DepthSync`] is that procedure as a pure state machine; the stream task
//! feeds it diffs and snapshots and forwards the [`BookUpdate`]s it yields.

use std::collections::VecDeque;
use std::time::Duration;

use arrakis_types::{
    BookLevels, BookUpdate, ExchangeError, Price, PriceLevel, Quantity, Symbol, Timestamp,
};
use serde::Deserialize;

use crate::model::CombinedMessage;
use crate::rest::RestClient;

/// Diffs kept while waiting for a snapshot: 100s at 100ms. If a snapshot
/// takes longer, the oldest are dropped and the next snapshot bridges or
/// is retried.
const MAX_BUFFER: usize = 1_000;

/// Levels per snapshot (request weight 50 on spot, 20 on futures).
pub(crate) const SNAPSHOT_LIMIT: u16 = 1000;

/// Where a market stream gets depth snapshots from.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DepthSource<'a> {
    pub rest: &'a RestClient,
    /// `/api/v3/depth` or `/fapi/v1/depth`.
    pub path: &'static str,
    pub futures: bool,
}

impl DepthSource<'_> {
    /// A snapshot of `symbol`, after waiting `delay` (to back off retries).
    pub(crate) async fn fetch(
        self,
        symbol: Symbol,
        delay: Duration,
    ) -> (Symbol, Result<BookLevels, ExchangeError>) {
        tokio::time::sleep(delay).await;
        let params = vec![
            ("symbol", symbol.as_str().to_owned()),
            ("limit", SNAPSHOT_LIMIT.to_string()),
        ];
        let result = self
            .rest
            .public::<RestDepth>(self.path, params)
            .await
            .map(|d| d.into_levels(symbol.clone()));
        (symbol, result)
    }
}

/// One `depthUpdate` from the diff stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DepthDiff {
    /// `U`: first update id in the event.
    pub first: u64,
    /// `u`: final update id in the event; `levels.update_id` too.
    pub last: u64,
    /// `pu`: final update id of the previous event (futures only).
    pub prev: Option<u64>,
    pub levels: BookLevels,
}

#[derive(Debug)]
enum State {
    /// No usable book: diffs wait here for a snapshot.
    Buffering(VecDeque<DepthDiff>),
    /// In sync up to `last`. `fresh` until the first diff after the
    /// snapshot, which is checked against the snapshot rather than `pu`.
    Synced { last: u64, fresh: bool },
}

/// What to do after a diff.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OnDiff {
    Update(BookUpdate),
    /// Already included in the book.
    Ignored,
    /// Buffered: a snapshot is needed (unless one is being fetched).
    /// `stale` when the book was in sync until this diff broke the chain.
    NeedSnapshot {
        stale: bool,
    },
}

/// What to do after a snapshot.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OnSnapshot {
    /// In sync: forward these, the snapshot first. Empty if the book was in
    /// sync already (a late snapshot is dropped).
    Synced(Vec<BookUpdate>),
    /// The snapshot is older than the buffered diffs reach back: fetch
    /// another.
    Retry,
}

/// One symbol's diff stream, synchronised with snapshots.
#[derive(Debug)]
pub(crate) struct DepthSync {
    futures: bool,
    state: State,
}

impl DepthSync {
    pub(crate) fn new(futures: bool) -> Self {
        Self {
            futures,
            state: State::Buffering(VecDeque::new()),
        }
    }

    pub(crate) fn on_diff(&mut self, diff: DepthDiff) -> OnDiff {
        match &mut self.state {
            State::Buffering(buffer) => {
                buffer.push_back(diff);
                if buffer.len() > MAX_BUFFER {
                    buffer.pop_front();
                }
                OnDiff::NeedSnapshot { stale: false }
            }
            State::Synced { last, fresh } => {
                if diff.last <= *last {
                    return OnDiff::Ignored;
                }
                let continues = if self.futures && !*fresh {
                    diff.prev == Some(*last)
                } else {
                    diff.first <= *last + 1
                };
                if continues {
                    *last = diff.last;
                    *fresh = false;
                    OnDiff::Update(BookUpdate::Delta(diff.levels))
                } else {
                    tracing::warn!(
                        symbol = %diff.levels.symbol,
                        expected = *last + 1,
                        first = diff.first,
                        prev = ?diff.prev,
                        "binance depth gap; resyncing"
                    );
                    self.state = State::Buffering(VecDeque::from([diff]));
                    OnDiff::NeedSnapshot { stale: true }
                }
            }
        }
    }

    /// `snapshot.update_id` is the snapshot's `lastUpdateId`.
    pub(crate) fn on_snapshot(&mut self, snapshot: BookLevels) -> OnSnapshot {
        let State::Buffering(buffer) = &mut self.state else {
            return OnSnapshot::Synced(Vec::new());
        };
        let mut buffered = std::mem::take(buffer);
        self.state = State::Synced {
            last: snapshot.update_id,
            fresh: true,
        };
        let mut out = vec![BookUpdate::Snapshot(snapshot)];
        while let Some(diff) = buffered.pop_front() {
            match self.on_diff(diff) {
                OnDiff::Update(update) => out.push(update),
                OnDiff::Ignored => {}
                OnDiff::NeedSnapshot { .. } => {
                    // Back to buffering, with the rest behind the failed diff.
                    if let State::Buffering(buffer) = &mut self.state {
                        buffer.extend(buffered);
                    }
                    return OnSnapshot::Retry;
                }
            }
        }
        OnSnapshot::Synced(out)
    }
}

#[derive(Debug, Deserialize)]
struct WsDepthUpdate {
    #[serde(rename = "E")]
    event_time: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "U")]
    first: u64,
    #[serde(rename = "u")]
    last: u64,
    #[serde(rename = "pu", default)]
    prev: Option<u64>,
    #[serde(rename = "b")]
    bids: Vec<(Price, Quantity)>,
    #[serde(rename = "a")]
    asks: Vec<(Price, Quantity)>,
}

/// `GET /api/v3/depth` and `GET /fapi/v1/depth`.
#[derive(Debug, Deserialize)]
pub(crate) struct RestDepth {
    #[serde(rename = "lastUpdateId")]
    last_update_id: u64,
    /// Futures only: message time.
    #[serde(rename = "E", default)]
    event_time: Option<i64>,
    bids: Vec<(Price, Quantity)>,
    asks: Vec<(Price, Quantity)>,
}

fn levels(raw: Vec<(Price, Quantity)>) -> Vec<PriceLevel> {
    raw.into_iter()
        .map(|(price, quantity)| PriceLevel { price, quantity })
        .collect()
}

impl RestDepth {
    pub(crate) fn into_levels(self, symbol: Symbol) -> BookLevels {
        BookLevels {
            symbol,
            bids: levels(self.bids),
            asks: levels(self.asks),
            update_id: self.last_update_id,
            event_time: self
                .event_time
                .map_or_else(Timestamp::now, Timestamp::from_millis),
        }
    }
}

/// A diff from the combined stream, or `None` for any other stream.
pub(crate) fn parse_depth_message(text: &str) -> Result<Option<DepthDiff>, String> {
    let msg: CombinedMessage<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
    if !msg.stream.contains("@depth") {
        return Ok(None);
    }
    let u: WsDepthUpdate = serde_json::from_str(msg.data.get()).map_err(|e| e.to_string())?;
    Ok(Some(DepthDiff {
        first: u.first,
        last: u.last,
        prev: u.prev,
        levels: BookLevels {
            symbol: Symbol::new(&u.symbol),
            bids: levels(u.bids),
            asks: levels(u.asks),
            update_id: u.last,
            event_time: Timestamp::from_millis(u.event_time),
        },
    }))
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    fn diff(first: u64, last: u64, prev: Option<u64>) -> DepthDiff {
        DepthDiff {
            first,
            last,
            prev,
            levels: BookLevels {
                symbol: Symbol::new("BNBBTC"),
                bids: vec![],
                asks: vec![],
                update_id: last,
                event_time: Timestamp::from_millis(0),
            },
        }
    }

    fn snapshot(id: u64) -> BookLevels {
        BookLevels {
            symbol: Symbol::new("BNBBTC"),
            bids: vec![],
            asks: vec![],
            update_id: id,
            event_time: Timestamp::from_millis(0),
        }
    }

    /// The update ids of what came out, `0` standing for the snapshot.
    fn ids(updates: &[BookUpdate]) -> Vec<u64> {
        updates
            .iter()
            .map(|u| match u {
                BookUpdate::Snapshot(_) => 0,
                BookUpdate::Delta(l) => l.update_id,
                BookUpdate::Stale { .. } => panic!("unexpected stale"),
            })
            .collect()
    }

    #[test]
    fn spot_buffers_until_a_bridging_snapshot() {
        let mut s = DepthSync::new(false);
        for (first, last) in [(100, 105), (106, 110), (111, 115)] {
            assert_eq!(
                s.on_diff(diff(first, last, None)),
                OnDiff::NeedSnapshot { stale: false }
            );
        }
        // lastUpdateId 107: drop 100..105, apply 106..110 (bridges 108), 111..115.
        let OnSnapshot::Synced(out) = s.on_snapshot(snapshot(107)) else {
            panic!("expected sync");
        };
        assert_eq!(ids(&out), [0, 110, 115]);
        assert!(matches!(s.on_diff(diff(116, 120, None)), OnDiff::Update(_)));
        assert_eq!(s.on_diff(diff(116, 120, None)), OnDiff::Ignored);
    }

    #[test]
    fn snapshot_older_than_the_buffer_is_retried() {
        let mut s = DepthSync::new(false);
        s.on_diff(diff(200, 210, None));
        s.on_diff(diff(211, 220, None));
        assert_eq!(s.on_snapshot(snapshot(150)), OnSnapshot::Retry);
        // Nothing was lost: a newer snapshot bridges the same buffer.
        let OnSnapshot::Synced(out) = s.on_snapshot(snapshot(205)) else {
            panic!("expected sync");
        };
        assert_eq!(ids(&out), [0, 210, 220]);
        // A late duplicate snapshot changes nothing.
        assert_eq!(s.on_snapshot(snapshot(300)), OnSnapshot::Synced(vec![]));
    }

    #[test]
    fn spot_gap_goes_stale_and_resyncs() {
        let mut s = DepthSync::new(false);
        s.on_diff(diff(1, 10, None));
        s.on_snapshot(snapshot(5));
        assert_eq!(
            s.on_diff(diff(15, 20, None)),
            OnDiff::NeedSnapshot { stale: true }
        );
        assert_eq!(
            s.on_diff(diff(21, 25, None)),
            OnDiff::NeedSnapshot { stale: false }
        );
        let OnSnapshot::Synced(out) = s.on_snapshot(snapshot(18)) else {
            panic!("expected sync");
        };
        assert_eq!(ids(&out), [0, 20, 25]);
    }

    #[test]
    fn futures_chain_by_previous_id() {
        let mut s = DepthSync::new(true);
        s.on_diff(diff(90, 100, Some(89)));
        // First after the snapshot is checked against lastUpdateId (95).
        let OnSnapshot::Synced(out) = s.on_snapshot(snapshot(95)) else {
            panic!("expected sync");
        };
        assert_eq!(ids(&out), [0, 100]);
        // Futures ids are not contiguous; `pu` links events.
        assert!(matches!(
            s.on_diff(diff(130, 140, Some(100))),
            OnDiff::Update(_)
        ));
        assert_eq!(
            s.on_diff(diff(150, 160, Some(145))),
            OnDiff::NeedSnapshot { stale: true }
        );
    }

    #[test]
    fn buffer_is_bounded() {
        let mut s = DepthSync::new(false);
        for i in 0..(MAX_BUFFER as u64 + 10) {
            s.on_diff(diff(i * 10 + 1, i * 10 + 10, None));
        }
        let State::Buffering(buffer) = &s.state else {
            panic!("expected buffering");
        };
        assert_eq!(buffer.len(), MAX_BUFFER);
        assert_eq!(buffer[0].first, 101);
    }

    #[test]
    fn parses_spot_and_futures_diffs() {
        // From Binance's API docs (spot) and bbgo's futures fixture.
        let spot = r#"{"stream":"bnbbtc@depth@100ms","data":{"e":"depthUpdate","E":1672515782136,"s":"BNBBTC","U":157,"u":160,"b":[["0.0024","10"]],"a":[["0.0026","100"],["0.0027","0"]]}}"#;
        let d = parse_depth_message(spot).unwrap().unwrap();
        assert_eq!((d.first, d.last, d.prev), (157, 160, None));
        assert_eq!(d.levels.symbol.as_str(), "BNBBTC");
        assert_eq!(d.levels.bids[0].price, Price::new(dec!(0.0024)));
        assert_eq!(d.levels.asks[1].quantity, Quantity::new(dec!(0)));
        assert_eq!(d.levels.update_id, 160);

        let futures = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":123456789,"T":123456788,"s":"BTCUSDT","U":157,"u":160,"pu":149,"b":[["7403.89","0.002"]],"a":[["7405.96","3.340"]]}}"#;
        let d = parse_depth_message(futures).unwrap().unwrap();
        assert_eq!(d.prev, Some(149));

        let other = r#"{"stream":"btcusdt@trade","data":{}}"#;
        assert_eq!(parse_depth_message(other).unwrap(), None);
    }

    #[test]
    fn parses_rest_snapshot() {
        let body = r#"{"lastUpdateId":1027024,"bids":[["4.00000000","431.00000000"]],"asks":[["4.00000200","12.00000000"]]}"#;
        let raw: RestDepth = serde_json::from_str(body).unwrap();
        let l = raw.into_levels(Symbol::new("BNBBTC"));
        assert_eq!(l.update_id, 1027024);
        assert_eq!(l.bids[0].quantity, Quantity::new(dec!(431)));
        assert_eq!(l.asks[0].price, Price::new(dec!(4.000002)));
    }
}
