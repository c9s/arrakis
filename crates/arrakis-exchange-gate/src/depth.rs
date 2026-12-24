//! Order book depth: the `spot.order_book_update` diff stream (100 ms)
//! kept in sync with `GET /spot/order_book?with_id=true` snapshots by
//! [`arrakis_exchange::diff_book`]. Gate follows Binance's procedure: diffs
//! carry contiguous ids (`U`, `u`), the snapshot its last id (`id`).
//!
//! Depth: 100 levels a side. The 100 ms stream is the diff of the top 100
//! levels (levels leaving that window are sent as removed, levels entering
//! it as added), so a 100-level snapshot plus the diffs stays exactly the
//! top 100: replayed live for 40 s it matched the top 100 of Gate's
//! 400-level `spot.obu` book at every common update id. A deeper snapshot
//! would not help: levels past 100 never get diffs, and REST serves
//! `limit` above 100 from a cache minutes old (checked: the same `id` for
//! over a minute, older than the stream), which no diff bridges.
//!
//! The stream sends nothing while a book does not change, so each book's
//! first snapshot is fetched a few seconds after its subscription is
//! acknowledged
//! ([`DiffBooks::expect`](arrakis_exchange::diff_book::DiffBooks::expect)),
//! not on its first diff; the wait covers the REST book's lag behind the
//! stream (`stream.rs`, `FIRST_SNAPSHOT_DELAY`).

use std::time::Duration;

use arrakis_exchange::diff_book::DepthDiff;
use arrakis_types::{BookLevels, ExchangeError, Symbol, Timestamp};

use crate::convert;
use crate::model::{RestBook, WsBookUpdate};
use crate::rest::RestClient;

/// Levels a side, of snapshots and of the diff stream.
pub(crate) const BOOK_DEPTH: usize = 100;

/// The diff stream's interval; 100 ms streams the top 100 levels (20 ms
/// only the top 20).
pub(crate) const UPDATE_INTERVAL: &str = "100ms";

/// A diff, or a whole book when Gate sets `full`.
pub(crate) enum Diff {
    Diff(DepthDiff),
    Full(BookLevels),
}

pub(crate) fn diff(d: WsBookUpdate) -> Diff {
    let levels = BookLevels {
        symbol: convert::symbol(&d.s),
        bids: d.b.into_iter().map(convert::level).collect(),
        asks: d.a.into_iter().map(convert::level).collect(),
        update_id: d.u,
        event_time: Timestamp::from_millis(d.t),
    };
    if d.full {
        return Diff::Full(levels);
    }
    Diff::Diff(DepthDiff {
        first: d.first,
        last: d.u,
        prev: None,
        levels,
    })
}

pub(crate) fn snapshot(symbol: Symbol, b: RestBook) -> BookLevels {
    BookLevels {
        symbol,
        bids: b.bids.into_iter().map(convert::level).collect(),
        asks: b.asks.into_iter().map(convert::level).collect(),
        update_id: b.id,
        event_time: b.update.map_or_else(Timestamp::now, Timestamp::from_millis),
    }
}

/// A snapshot of `symbol` (Gate pair `pair`), after waiting `delay`.
pub(crate) async fn fetch(
    rest: &RestClient,
    symbol: Symbol,
    pair: String,
    delay: Duration,
) -> (Symbol, Result<BookLevels, ExchangeError>) {
    tokio::time::sleep(delay).await;
    let params = [
        ("currency_pair", pair),
        ("limit", BOOK_DEPTH.to_string()),
        ("with_id", "true".to_owned()),
    ];
    let result = rest
        .public::<RestBook>("/spot/order_book", &params)
        .await
        .map(|b| snapshot(symbol.clone(), b));
    (symbol, result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn snapshots_and_diffs() {
        let body = r#"{"id":43278053460,"current":1798124504190,"update":1798124504183,
            "asks":[["49078.2","0.000703"],["49079.8","0.0002"]],"bids":[["49078.1","0.041806"],["49075.4","0.020389"]]}"#;
        let raw: RestBook = serde_json::from_str(body).unwrap();
        let s = snapshot(Symbol::new("BTCUSDT"), raw);
        assert_eq!(
            (s.update_id, s.event_time.as_millis()),
            (43278053460, 1798124504183)
        );
        assert_eq!(s.bids[1].price.get(), dec!(49075.4));
        assert_eq!(s.asks[0].quantity.get(), dec!(0.000703));

        let update = r#"{"t":1798124634427,"e":"depthUpdate","E":1798124634,"s":"BTC_USDT","U":43278152748,"u":43278152914,
            "b":[["49200.5","0"],["49199","0.041694"]],"a":[["49291.9","0"]],"l":"100"}"#;
        let Diff::Diff(d) = diff(serde_json::from_str(update).unwrap()) else {
            panic!("expected a diff")
        };
        assert_eq!((d.first, d.last, d.prev), (43278152748, 43278152914, None));
        assert_eq!(d.levels.symbol.as_str(), "BTCUSDT");
        assert_eq!(d.levels.bids[0].quantity.get(), dec!(0));
        assert_eq!(d.levels.event_time.as_millis(), 1798124634427);

        let full = update.replace(r#""l":"100""#, r#""l":"100","full":true"#);
        let Diff::Full(b) = diff(serde_json::from_str(&full).unwrap()) else {
            panic!("expected a full book")
        };
        assert_eq!(b.update_id, 43278152914);
    }
}
