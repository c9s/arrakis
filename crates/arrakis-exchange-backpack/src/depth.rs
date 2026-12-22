//! Order book depth: the `depth.<symbol>` diff stream kept in sync with
//! `GET /api/v1/depth` snapshots by [`arrakis_exchange::diff_book`]. Backpack
//! follows Binance's procedure: diffs carry contiguous ids (`U`, `u`), the
//! snapshot a `lastUpdateId`. This module parses diffs and fetches snapshots.

use std::time::Duration;

use arrakis_exchange::diff_book::DepthDiff;
use arrakis_types::{BookLevels, ExchangeError, Price, PriceLevel, Quantity, Symbol, Timestamp};
use rust_decimal::Decimal;

use crate::convert;
use crate::model::{RestDepth, WsDepth};
use crate::rest::RestClient;

fn levels(raw: Vec<(Decimal, Decimal)>) -> Vec<PriceLevel> {
    raw.into_iter()
        .map(|(price, quantity)| PriceLevel {
            price: Price::new(price),
            quantity: Quantity::new(quantity),
        })
        .collect()
}

pub(crate) fn diff(d: WsDepth) -> DepthDiff {
    DepthDiff {
        first: d.first,
        last: d.last,
        prev: None,
        levels: BookLevels {
            symbol: convert::symbol(&d.symbol),
            bids: levels(d.bids),
            asks: levels(d.asks),
            update_id: d.last,
            event_time: convert::micros(d.time),
        },
    }
}

pub(crate) fn snapshot(symbol: Symbol, d: RestDepth) -> Result<BookLevels, ExchangeError> {
    let update_id = d.last_update_id.parse().map_err(|e| {
        ExchangeError::Other(format!(
            "bad Backpack lastUpdateId {:?}: {e}",
            d.last_update_id
        ))
    })?;
    Ok(BookLevels {
        symbol,
        bids: levels(d.bids),
        asks: levels(d.asks),
        update_id,
        event_time: d.timestamp.map_or_else(Timestamp::now, convert::micros),
    })
}

/// A snapshot of `symbol` (Backpack name `local`), after waiting `delay`.
pub(crate) async fn fetch(
    rest: &RestClient,
    symbol: Symbol,
    local: String,
    delay: Duration,
) -> (Symbol, Result<BookLevels, ExchangeError>) {
    tokio::time::sleep(delay).await;
    let result = rest
        .public::<RestDepth>("/api/v1/depth", &[("symbol", local)])
        .await
        .and_then(|d| snapshot(symbol.clone(), d));
    (symbol, result)
}
