//! The engine end to end: a config, books and trades in, prices out.

use arrakis_marketdata::Topic;
use arrakis_pricing::output::{IndexPrice, MarkPrice, SourceStatus};
use arrakis_pricing::{PriceUpdate, PricingConfig, PricingEngine};
use arrakis_types::{
    BookLevels, BookUpdate, Price, PriceLevel, PublicTrade, Quantity, Side, Symbol, Timestamp,
    TradeId,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

const CONFIG: &str = r#"
    min_interval_ms = 100
    pegs = [["USD", "USDT"]]

    [depth]
    notional = 1000
    currency = "USD"
    band = 0.01

    [fees]
    "binance:spot" = 0.001

    [[fx]]
    book = "binance:spot:depth:USDCUSDT"
    [[fx]]
    book = "max:spot:depth:USDTTWD"

    [[indexes]]
    name = "BTCUSDT"
    quote = "USDT"
    sources = [
        "binance:spot:depth:BTCUSDT",
        "kraken:spot:depth:BTCUSD",
        "backpack:spot:depth:BTCUSDC",
        "max:spot:depth:BTCUSDT",
    ]
    max_deviation = 0.01
    also = ["TWD"]

    [[marks]]
    name = "BTCUSDT-PERP"
    index = "BTCUSDT"
    book = "binance:usdt_futures:depth:BTCUSDT"
    trades = "binance:usdt_futures:trade:BTCUSDT"
    basis_half_life_secs = 60
"#;

fn engine() -> PricingEngine {
    let cfg: PricingConfig = toml::from_str(CONFIG).unwrap();
    PricingEngine::new(cfg.plan().unwrap())
}

fn topic(t: &str) -> Topic {
    t.parse().unwrap()
}

fn levels(side: &[(Decimal, Decimal)]) -> Vec<PriceLevel> {
    side.iter()
        .map(|&(p, q)| PriceLevel {
            price: Price::new(p),
            quantity: Quantity::new(q),
        })
        .collect()
}

/// A book of one level a side around `mid`, `half` either way, deep enough
/// for any notional in these tests.
fn snapshot(e: &mut PricingEngine, t: &str, mid: Decimal, half: Decimal) {
    let topic = topic(t);
    e.apply_book(
        &topic,
        &BookUpdate::Snapshot(BookLevels {
            symbol: topic.symbol().clone(),
            bids: levels(&[(mid - half, dec!(1000))]),
            asks: levels(&[(mid + half, dec!(1000))]),
            update_id: 1,
            event_time: Timestamp::from_millis(1),
        }),
    );
}

fn at(ms: i64) -> Timestamp {
    Timestamp::from_millis(ms)
}

fn index(updates: &[PriceUpdate]) -> IndexPrice {
    updates
        .iter()
        .find_map(|u| match u {
            PriceUpdate::Index(i) => Some(i.clone()),
            _ => None,
        })
        .expect("an index update")
}

fn mark(updates: &[PriceUpdate]) -> MarkPrice {
    updates
        .iter()
        .find_map(|u| match u {
            PriceUpdate::Mark(m) => Some(m.clone()),
            _ => None,
        })
        .expect("a mark update")
}

fn usual_books(e: &mut PricingEngine) {
    snapshot(e, "binance:spot:depth:USDCUSDT", dec!(0.999), dec!(0.0001));
    snapshot(e, "max:spot:depth:USDTTWD", dec!(32), dec!(0.01));
    snapshot(e, "binance:spot:depth:BTCUSDT", dec!(100000), dec!(1));
    snapshot(e, "kraken:spot:depth:BTCUSD", dec!(100100), dec!(5));
    // 100,000 USDC is 99,900 USDT.
    snapshot(e, "backpack:spot:depth:BTCUSDC", dec!(100000), dec!(2));
    // 3% off: an outlier.
    snapshot(e, "max:spot:depth:BTCUSDT", dec!(103000), dec!(50));
}

#[test]
fn inputs_are_every_book_and_trade_topic() {
    let names: Vec<String> = engine().inputs().iter().map(Topic::to_string).collect();
    assert_eq!(names.len(), 8);
    assert!(names.contains(&"binance:usdt_futures:trade:BTCUSDT".to_string()));
    assert!(names.contains(&"max:spot:depth:USDTTWD".to_string()));
}

#[test]
fn every_output_has_a_topic() {
    let mut e = engine();
    let topics = e.topics();
    assert_eq!(
        topics.len(),
        4 + 1 + 1 + 1,
        "four source books, the contract book, one index, one mark"
    );
    assert_eq!(topics[0], "quote:binance:spot:BTCUSDT");
    assert!(topics.contains(&"quote:binance:usdt_futures:BTCUSDT".to_string()));
    assert_eq!(
        topics[5..],
        ["index:BTCUSDT".to_string(), "mark:BTCUSDT-PERP".to_string()][..]
    );
    usual_books(&mut e);
    snapshot(
        &mut e,
        "binance:usdt_futures:depth:BTCUSDT",
        dec!(100050),
        dec!(0.5),
    );
    for u in e.take_updates(at(0)) {
        assert!(topics.contains(&u.topic()), "{}", u.topic());
    }
}

#[test]
fn index_converts_sources_drops_outliers_and_converts_out() {
    let mut e = engine();
    usual_books(&mut e);
    let i = index(&e.take_updates(at(1000)));

    let usdc_in_usdt = dec!(100000) * dec!(0.999);
    let status: Vec<_> = i.sources.iter().map(|s| s.status).collect();
    assert_eq!(
        status,
        [
            SourceStatus::Included,
            SourceStatus::Included,
            SourceStatus::Included,
            SourceStatus::Outlier
        ]
    );
    assert_eq!(i.sources[2].price.unwrap().get(), usdc_in_usdt);
    // Median of 100,000, 100,100, 99,900 and 103,000.
    assert_eq!(i.median.unwrap().get(), dec!(100050));
    let expected = (dec!(100000) + dec!(100100) + usdc_in_usdt) / dec!(3);
    assert_eq!(i.index.unwrap().get(), expected);
    assert_eq!(i.sources[3].weight, dec!(0));
    assert_eq!(i.converted["TWD"].get(), expected * dec!(32));

    // A source out of sync leaves; the rate book out of sync takes TWD away.
    e.invalidate(&topic("kraken:spot:depth:BTCUSD"));
    e.invalidate(&topic("max:spot:depth:USDTTWD"));
    let i = index(&e.take_updates(at(2000)));
    assert_eq!(i.sources[1].status, SourceStatus::NoBook);
    assert_eq!(
        i.index.unwrap().get(),
        (dec!(100000) + usdc_in_usdt) / dec!(2)
    );
    assert!(i.converted.is_empty());

    // Without the USDC rate the Backpack book cannot be counted.
    e.invalidate(&topic("binance:spot:depth:USDCUSDT"));
    let i = index(&e.take_updates(at(3000)));
    assert_eq!(i.sources[2].status, SourceStatus::NoRate);
}

#[test]
fn book_quotes_depth_liquidity_and_fees() {
    let mut e = engine();
    let book = topic("binance:spot:depth:BTCUSDT");
    e.apply_book(
        &book,
        &BookUpdate::Snapshot(BookLevels {
            symbol: Symbol::new("BTCUSDT"),
            bids: levels(&[
                (dec!(100), dec!(5)),
                (dec!(99.5), dec!(10)),
                (dec!(90), dec!(100)),
            ]),
            asks: levels(&[
                (dec!(101), dec!(2)),
                (dec!(102), dec!(20)),
                (dec!(120), dec!(100)),
            ]),
            update_id: 7,
            event_time: at(5),
        }),
    );
    let updates = e.take_updates(at(10));
    let q = updates
        .iter()
        .find_map(|u| match u {
            PriceUpdate::Book(b) if b.topic == "binance:spot:depth:BTCUSDT" => Some((**b).clone()),
            _ => None,
        })
        .unwrap();
    assert!(q.synced);
    assert_eq!(
        (
            q.bid.unwrap().get(),
            q.ask.unwrap().get(),
            q.mid.unwrap().get()
        ),
        (dec!(100), dec!(101), dec!(100.5))
    );
    assert_eq!(
        (
            q.fee,
            q.bid_after_fee.unwrap().get(),
            q.ask_after_fee.unwrap().get()
        ),
        (dec!(0.001), dec!(99.9), dec!(101.101))
    );

    // 1,000 USD = 1,000 USDT (pegged): 500 at 100, then 500 at 99.5.
    assert_eq!(q.depth.notional_in_quote.unwrap().get(), dec!(1000));
    let sell = q.depth.sell.unwrap();
    assert_eq!(sell.worst.get(), dec!(99.5));
    assert_eq!(
        sell.average.get(),
        dec!(1000) / (dec!(5) + dec!(500) / dec!(99.5))
    );
    // 202 at 101, then 798 at 102.
    let buy = q.depth.buy.unwrap();
    assert_eq!(buy.worst.get(), dec!(102));
    assert_eq!(
        q.depth.buy_after_fee.unwrap().get(),
        buy.average.get() * dec!(1.001)
    );

    // Within 1% of 100.5: bids down to 99.495, asks up to 101.505.
    assert_eq!(q.liquidity.bid.unwrap().get(), dec!(500) + dec!(995));
    assert_eq!(q.liquidity.ask.unwrap().get(), dec!(202));
    assert_eq!(q.liquidity.bid_in_currency, Some(dec!(1495)));

    // Out of sync: nothing priced.
    e.invalidate(&book);
    let updates = e.take_updates(at(1000));
    let PriceUpdate::Book(q) = &updates[0] else {
        panic!()
    };
    assert!(!q.synced && q.bid.is_none() && q.depth.sell.is_none() && q.liquidity.bid.is_none());
}

#[test]
fn outputs_go_out_at_most_once_per_interval_with_the_newest_state() {
    let mut e = engine();
    usual_books(&mut e);
    assert_eq!(e.next_due(), Some(at(0)));
    assert!(!e.take_updates(at(1000)).is_empty());
    assert_eq!(e.next_due(), None);

    snapshot(&mut e, "binance:spot:depth:BTCUSDT", dec!(100010), dec!(1));
    // Held until 100 ms after the last one.
    assert!(e.take_updates(at(1050)).is_empty());
    assert_eq!(e.next_due(), Some(at(1100)));
    snapshot(&mut e, "binance:spot:depth:BTCUSDT", dec!(100020), dec!(1));
    let updates = e.take_updates(at(1100));
    let names: Vec<&str> = updates.iter().map(PriceUpdate::name).collect();
    // The book, the index it feeds and the mark that follows the index.
    assert_eq!(
        names,
        ["binance:spot:depth:BTCUSDT", "BTCUSDT", "BTCUSDT-PERP"]
    );
    assert_eq!(
        index(&updates).sources[0].price.unwrap().get(),
        dec!(100020)
    );
}

#[test]
fn mark_is_the_median_of_index_plus_basis_contract_mid_and_last_trade() {
    let mut e = engine();
    usual_books(&mut e);
    let index_value = (dec!(100000) + dec!(100100) + dec!(99900)) / dec!(3);
    assert_eq!(index_value, dec!(100000));
    snapshot(
        &mut e,
        "binance:usdt_futures:depth:BTCUSDT",
        dec!(100050),
        dec!(0.5),
    );

    // First sample: the basis is the current one, 50.
    let m = mark(&e.take_updates(at(0)));
    assert_eq!(m.index.unwrap().get(), index_value);
    assert_eq!(m.basis.unwrap().get(), dec!(50));
    // index + basis and contract mid agree: 100,050.
    assert_eq!(m.mark.unwrap().get(), dec!(100050));

    // The contract jumps to 100,250; one half-life later the basis is halfway.
    snapshot(
        &mut e,
        "binance:usdt_futures:depth:BTCUSDT",
        dec!(100250),
        dec!(0.5),
    );
    let trade = topic("binance:usdt_futures:trade:BTCUSDT");
    e.apply_trade(
        &trade,
        &PublicTrade {
            symbol: Symbol::new("BTCUSDT"),
            trade_id: TradeId::new("1"),
            price: Price::new(dec!(100300)),
            quantity: Quantity::new(dec!(1)),
            taker_side: Side::Buy,
            traded_at: at(60_000),
        },
    );
    let m = mark(&e.take_updates(at(60_000)));
    assert_eq!(m.basis.unwrap().get(), dec!(150));
    assert_eq!(m.last_trade.unwrap().get(), dec!(100300));
    // Median of 100,150 (index + basis), 100,250 (mid) and 100,300 (trade).
    assert_eq!(m.mark.unwrap().get(), dec!(100250));

    // No index (every source out of sync): no mark.
    for t in [
        "binance:spot:depth:BTCUSDT",
        "kraken:spot:depth:BTCUSD",
        "backpack:spot:depth:BTCUSDC",
        "max:spot:depth:BTCUSDT",
    ] {
        e.invalidate(&topic(t));
    }
    let m = mark(&e.take_updates(at(70_000)));
    assert!(m.index.is_none() && m.mark.is_none());
}

#[test]
fn liquidity_weighting_favours_the_deeper_book() {
    let text = CONFIG.replace(
        "max_deviation = 0.01",
        "max_deviation = 0.01\n    weighting = \"liquidity\"",
    );
    let cfg: PricingConfig = toml::from_str(&text).unwrap();
    let mut e = PricingEngine::new(cfg.plan().unwrap());
    snapshot(&mut e, "binance:spot:depth:BTCUSDT", dec!(100000), dec!(1));
    let deep = topic("kraken:spot:depth:BTCUSD");
    e.apply_book(
        &deep,
        &BookUpdate::Snapshot(BookLevels {
            symbol: Symbol::new("BTCUSD"),
            bids: levels(&[(dec!(100095), dec!(3000))]),
            asks: levels(&[(dec!(100105), dec!(3000))]),
            update_id: 1,
            event_time: at(1),
        }),
    );
    let i = index(&e.take_updates(at(0)));
    // Kraken holds three times the value: weight 3/4.
    assert!(i.sources[1].weight > dec!(0.74) && i.sources[1].weight < dec!(0.76));
    let v = i.index.unwrap().get();
    assert!(v > dec!(100070) && v < dec!(100080), "{v}");
    let json = serde_json::to_string(&PriceUpdate::Index(i)).unwrap();
    assert!(
        json.starts_with(r#"{"type":"index","name":"BTCUSDT""#),
        "{json}"
    );
}

#[test]
fn a_weight_cap_holds_the_deepest_book_back() {
    let text = CONFIG.replace(
        "max_deviation = 0.01",
        "max_deviation = 0.01\n    weighting = \"liquidity\"\n    max_weight = 0.6",
    );
    let cfg: PricingConfig = toml::from_str(&text).unwrap();
    let mut e = PricingEngine::new(cfg.plan().unwrap());
    snapshot(&mut e, "binance:spot:depth:BTCUSDT", dec!(100000), dec!(1));
    e.apply_book(
        &topic("kraken:spot:depth:BTCUSD"),
        &BookUpdate::Snapshot(BookLevels {
            symbol: Symbol::new("BTCUSD"),
            bids: levels(&[(dec!(100095), dec!(3000))]),
            asks: levels(&[(dec!(100105), dec!(3000))]),
            update_id: 1,
            event_time: at(1),
        }),
    );
    let i = index(&e.take_updates(at(0)));
    // 3/4 by liquidity, held to 60%; Binance gets the other 40%.
    assert_eq!(i.sources[1].weight, dec!(0.6));
    assert_eq!(i.sources[0].weight, dec!(0.4));
    let binance = i.sources[0].price.unwrap().get();
    let kraken = i.sources[1].price.unwrap().get();
    assert_eq!(
        i.index.unwrap().get(),
        binance * dec!(0.4) + kraken * dec!(0.6)
    );
}
