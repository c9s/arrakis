//! The generated `arrakis.pricing.v1` code, and prices in its terms.

use arrakis_pricing::PriceUpdate;
use arrakis_pricing::depth::Sweep;
use arrakis_pricing::output::{BookQuote, IndexPrice, MarkPrice, SourceStatus};
use arrakis_types::{Amount, Price};

/// Generated code for `arrakis.pricing.v1`.
#[allow(clippy::all, missing_docs)]
pub mod v1 {
    tonic::include_proto!("arrakis.pricing.v1");

    /// The encoded `FileDescriptorSet` of the schema, for gRPC server reflection.
    pub const FILE_DESCRIPTOR_SET: &[u8] =
        include_bytes!(concat!(env!("OUT_DIR"), "/descriptor.bin"));
}

use v1 as pb;

fn price(p: Option<Price>) -> String {
    p.map(|p| p.get().normalize().to_string())
        .unwrap_or_default()
}

fn amount(a: Option<Amount>) -> String {
    a.map(|a| a.get().normalize().to_string())
        .unwrap_or_default()
}

fn decimal(d: Option<rust_decimal::Decimal>) -> String {
    d.map(|d| d.normalize().to_string()).unwrap_or_default()
}

fn sweep(s: Option<Sweep>) -> Option<pb::Sweep> {
    s.map(|s| pb::Sweep {
        average: price(Some(s.average)),
        worst: price(Some(s.worst)),
        quantity: decimal(Some(s.quantity.get())),
    })
}

pub fn book(q: &BookQuote) -> pb::BookQuote {
    pb::BookQuote {
        book: q.topic.clone(),
        quote: q.quote.clone(),
        synced: q.synced,
        at_ms: q.at.as_millis(),
        book_time_ms: q.book_time.as_millis(),
        bid: price(q.bid),
        ask: price(q.ask),
        mid: price(q.mid),
        fee: decimal(Some(q.fee)),
        bid_after_fee: price(q.bid_after_fee),
        ask_after_fee: price(q.ask_after_fee),
        depth_notional: decimal(Some(q.depth.notional)),
        depth_currency: q.depth.currency.clone(),
        depth_notional_in_quote: amount(q.depth.notional_in_quote),
        sell: sweep(q.depth.sell),
        buy: sweep(q.depth.buy),
        sell_after_fee: price(q.depth.sell_after_fee),
        buy_after_fee: price(q.depth.buy_after_fee),
        band: decimal(Some(q.liquidity.band)),
        bid_liquidity: amount(q.liquidity.bid),
        ask_liquidity: amount(q.liquidity.ask),
        bid_liquidity_in_currency: decimal(q.liquidity.bid_in_currency),
        ask_liquidity_in_currency: decimal(q.liquidity.ask_in_currency),
    }
}

fn status(s: SourceStatus) -> pb::SourceStatus {
    match s {
        SourceStatus::Included => pb::SourceStatus::Included,
        SourceStatus::NoBook => pb::SourceStatus::NoBook,
        SourceStatus::NoRate => pb::SourceStatus::NoRate,
        SourceStatus::Outlier => pb::SourceStatus::Outlier,
    }
}

pub fn index(i: &IndexPrice) -> pb::IndexPrice {
    pb::IndexPrice {
        name: i.name.clone(),
        quote: i.quote.clone(),
        at_ms: i.at.as_millis(),
        median: price(i.median),
        index: price(i.index),
        converted: i
            .converted
            .iter()
            .map(|(c, p)| (c.clone(), price(Some(*p))))
            .collect(),
        sources: i
            .sources
            .iter()
            .map(|s| pb::IndexSource {
                book: s.topic.clone(),
                price: price(s.price),
                weight: decimal(Some(s.weight)),
                status: status(s.status) as i32,
            })
            .collect(),
    }
}

pub fn mark(m: &MarkPrice) -> pb::MarkPrice {
    pb::MarkPrice {
        name: m.name.clone(),
        quote: m.quote.clone(),
        at_ms: m.at.as_millis(),
        mark: price(m.mark),
        index: price(m.index),
        contract_mid: price(m.contract_mid),
        last_trade: price(m.last_trade),
        basis: price(m.basis),
    }
}

pub fn value(update: &PriceUpdate) -> pb::update::Value {
    match update {
        PriceUpdate::Book(b) => pb::update::Value::Book(book(b)),
        PriceUpdate::Index(i) => pb::update::Value::Index(index(i)),
        PriceUpdate::Mark(m) => pb::update::Value::Mark(mark(m)),
    }
}
