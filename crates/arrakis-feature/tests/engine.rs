//! The engine end to end: plans from TOML, market data in, feature values
//! out, through the graph and across reconfigurations.

use arrakis_feature::{FeatureConfig, FeatureEngine, FeatureUpdate, Plan, Status, registered};
use arrakis_marketdata::Topic;
use arrakis_types::{
    Amount, BookLevels, BookUpdate, ExchangeId, Interval, KLine, Price, PriceLevel, PublicTrade,
    Quantity, Side, Symbol, Timestamp, TradeId,
};
use rust_decimal::Decimal;

fn config(text: &str) -> FeatureConfig {
    toml::from_str(text).expect("config parses")
}

fn plan(text: &str) -> Plan {
    config(text).plan().expect("config plans")
}

fn plan_err(text: &str) -> String {
    config(text)
        .plan()
        .expect_err("config is refused")
        .to_string()
}

fn topic(s: &str) -> Topic {
    s.parse().unwrap()
}

fn d(x: f64) -> Decimal {
    Decimal::try_from(x).unwrap()
}

fn snapshot(bid: f64, ask: f64) -> BookUpdate {
    BookUpdate::Snapshot(BookLevels {
        symbol: Symbol::new("BTCUSDT"),
        bids: vec![PriceLevel {
            price: Price::new(d(bid)),
            quantity: Quantity::new(Decimal::ONE),
        }],
        asks: vec![PriceLevel {
            price: Price::new(d(ask)),
            quantity: Quantity::new(Decimal::ONE),
        }],
        update_id: 1,
        event_time: Timestamp::from_millis(0),
    })
}

fn kline(minute: i64, close: f64, closed: bool) -> KLine {
    let p = Price::new(d(close));
    KLine {
        exchange: ExchangeId::Binance,
        symbol: Symbol::new("BTCUSDT"),
        interval: Interval::M1,
        start_time: Timestamp::from_millis(minute * 60_000),
        end_time: Timestamp::from_millis(minute * 60_000 + 59_999),
        open: p,
        high: p,
        low: p,
        close: p,
        volume: Quantity::new(Decimal::ONE),
        quote_volume: Amount::new(d(close)),
        trade_count: 1,
        closed,
    }
}

fn trade(id: u64, at: i64) -> PublicTrade {
    PublicTrade {
        symbol: Symbol::new("BTCUSDT"),
        trade_id: TradeId::from(id),
        price: Price::new(d(100.0)),
        quantity: Quantity::new(Decimal::ONE),
        taker_side: Side::Buy,
        traded_at: Timestamp::from_millis(at),
    }
}

fn at(ms: i64) -> Timestamp {
    Timestamp::from_millis(ms)
}

fn find<'a>(updates: &'a [FeatureUpdate], topic: &str) -> Option<&'a FeatureUpdate> {
    updates.iter().find(|u| &*u.topic == topic)
}

const SPREAD: &str = "feature:spread:binance:spot:BTCUSDT";

#[test]
fn every_built_in_kind_is_registered_once() {
    let names: Vec<&str> = registered().iter().map(|k| k.name).collect();
    for kind in [
        "atr",
        "bollinger",
        "book_depth",
        "book_shape",
        "change",
        "correlation",
        "cross_spread",
        "ema",
        "ewm",
        "expr",
        "impact_bps",
        "kline_vwap",
        "kyle_lambda",
        "lead_lag",
        "macd",
        "microprice",
        "ofi",
        "range_vol",
        "realized_vol",
        "returns",
        "rolling",
        "rsi",
        "sma",
        "spread_bps",
        "stochastic",
        "threshold",
        "trade_flow",
        "venue_premium",
        "vpin",
        "zscore",
    ] {
        assert!(names.contains(&kind), "{kind} missing from {names:?}");
    }
    let mut dedup = names.clone();
    dedup.dedup();
    assert_eq!(names, dedup);
}

#[test]
fn a_plan_expands_markets_venues_and_features_in_order() {
    let plan = plan(
        r#"
        [[features]]
        name = "z"
        kind = "zscore"
        of = "micro.imbalance"

        [[features]]
        name = "micro"
        kind = "microprice"
        venues = ["binance:spot", "okx:spot"]
        symbols = ["BTCUSDT", "ETHUSDT"]

        [[features]]
        name = "premium"
        kind = "venue_premium"
        venues = ["binance:spot", "okx:spot"]
        symbols = ["BTCUSDT"]
        "#,
    );
    let topics: Vec<&str> = plan.topics().collect();
    assert_eq!(
        topics,
        [
            "feature:micro:binance:spot:BTCUSDT",
            "feature:micro:okx:spot:BTCUSDT",
            "feature:micro:binance:spot:ETHUSDT",
            "feature:micro:okx:spot:ETHUSDT",
            // Read by z, so planned before it although written after.
            "feature:z:binance:spot:BTCUSDT",
            "feature:z:okx:spot:BTCUSDT",
            "feature:z:binance:spot:ETHUSDT",
            "feature:z:okx:spot:ETHUSDT",
            "feature:premium:BTCUSDT",
        ]
    );
}

#[test]
fn unavailable_markets_are_left_out() {
    let text = r#"
        [[features]]
        name = "spread"
        kind = "spread_bps"
        venues = ["binance:spot", "kraken:spot"]
        symbols = ["BTCUSDT"]

        [[features]]
        name = "premium"
        kind = "venue_premium"
        venues = ["binance:spot", "kraken:spot"]
        symbols = ["BTCUSDT"]
    "#;
    let plan = config(text)
        .plan_with(|t| t.venue.exchange == ExchangeId::Binance)
        .unwrap();
    let topics: Vec<&str> = plan.topics().collect();
    assert_eq!(topics, [SPREAD, "feature:premium:BTCUSDT"]);
    assert_eq!(plan.missing, [topic("kraken:spot:depth:BTCUSDT")]);
    let engine = FeatureEngine::new(plan);
    assert_eq!(engine.inputs(), [topic("binance:spot:depth:BTCUSDT")]);
}

#[test]
fn mistakes_are_refused() {
    let market = r#"venues = ["binance:spot"]
        symbols = ["BTCUSDT"]"#;
    for (text, expected) in [
        (format!("[[features]]\nname = \"a\"\nkind = \"nope\"\n{market}"), "unknown kind \"nope\""),
        (
            format!("[[features]]\nname = \"a\"\nkind = \"spread_bps\"\n{market}\n[[features]]\nname = \"a\"\nkind = \"spread_bps\"\n{market}"),
            "defined twice",
        ),
        ("[[features]]\nname = \"a\"\nkind = \"spread_bps\"".into(), "needs venues and symbols"),
        (format!("[[features]]\nname = \"a\"\nkind = \"ema\"\nwindow = 3\n{market}"), "give `interval`"),
        (
            format!("[[features]]\nname = \"a\"\nkind = \"spread_bps\"\ninterval = \"1m\"\n{market}"),
            "takes no `interval`",
        ),
        (
            format!("[[features]]\nname = \"a\"\nkind = \"spread_bps\"\nwindow = 3\n{market}"),
            "unknown field `window`",
        ),
        ("[[features]]\nname = \"a\"\nkind = \"zscore\"".into(), "give `of`"),
        ("[[features]]\nname = \"a\"\nkind = \"zscore\"\nof = \"b\"".into(), "not defined"),
        (
            "[[features]]\nname = \"a\"\nkind = \"zscore\"\nof = \"b\"\n[[features]]\nname = \"b\"\nkind = \"zscore\"\nof = \"a\"".into(),
            "cycle",
        ),
        (
            format!("[[features]]\nname = \"m\"\nkind = \"microprice\"\n{market}\n[[features]]\nname = \"z\"\nkind = \"zscore\"\nof = \"m\""),
            "is a record: read one field (m.mid, m.microprice, m.imbalance)",
        ),
        (
            format!("[[features]]\nname = \"m\"\nkind = \"microprice\"\n{market}\n[[features]]\nname = \"z\"\nkind = \"zscore\"\nof = \"m.nope\""),
            "has no field \"nope\"",
        ),
        (
            format!("[[features]]\nname = \"s\"\nkind = \"spread_bps\"\n{market}\n[[features]]\nname = \"z\"\nkind = \"zscore\"\nof = \"s.x\""),
            "is a number, it has no field",
        ),
        (format!("[[features]]\nname = \"a:b\"\nkind = \"spread_bps\"\n{market}"), "without ':'"),
        (
            format!("[[features]]\nname = \"a\"\nkind = \"book_depth\"\nbands_bps = []\n{market}"),
            "bands_bps",
        ),
        (
            format!("[[features]]\nname = \"a\"\nkind = \"trade_flow\"\nevery_ms = 0\n{market}"),
            "every_ms must be above 0",
        ),
    ] {
        let err = plan_err(&text);
        assert!(err.contains(expected), "{text}\n-> {err}\nexpected {expected:?}");
    }
}

#[test]
fn a_book_change_is_computed_at_most_once_per_min_interval() {
    let mut engine = FeatureEngine::new(plan(
        r#"
        min_interval_ms = 100
        [[features]]
        name = "spread"
        kind = "spread_bps"
        venues = ["binance:spot"]
        symbols = ["BTCUSDT"]
        "#,
    ));
    let book = topic("binance:spot:depth:BTCUSDT");
    // Due at once: never computed.
    assert_eq!(engine.next_due(), Some(at(0)));
    let first = engine.take_updates(at(1000));
    assert_eq!(find(&first, SPREAD).unwrap().status, Status::Warming);

    engine.apply_book(&book, &snapshot(99.0, 101.0));
    assert_eq!(engine.next_due(), Some(at(1100)));
    assert!(engine.take_updates(at(1050)).is_empty());
    let updates = engine.take_updates(at(1100));
    let spread = find(&updates, SPREAD).unwrap();
    assert_eq!(spread.status, Status::Ready);
    assert!((spread.number(None).unwrap() - 200.0).abs() < 1e-9);
    assert_eq!(engine.next_due(), None);

    // Same book again: computed, unchanged, not published.
    engine.apply_book(&book, &snapshot(99.0, 101.0));
    assert!(engine.take_updates(at(1300)).is_empty());
}

#[test]
fn values_flow_through_the_graph_and_go_stale_with_their_input() {
    let mut engine = FeatureEngine::new(plan(
        r#"
        min_interval_ms = 0
        [[features]]
        name = "spread"
        kind = "spread_bps"
        venues = ["binance:spot"]
        symbols = ["BTCUSDT"]

        [[features]]
        name = "z"
        kind = "zscore"
        of = "spread"
        window = 2
        every_ms = 1000
        "#,
    ));
    let z = "feature:z:binance:spot:BTCUSDT";
    let book = topic("binance:spot:depth:BTCUSDT");
    engine.take_updates(at(500)); // the timer starts: next run at 1000

    engine.apply_book(&book, &snapshot(99.0, 101.0)); // 200 bps
    let updates = engine.take_updates(at(1000));
    assert_eq!(find(&updates, SPREAD).unwrap().status, Status::Ready);
    assert_eq!(find(&updates, z).unwrap().status, Status::Warming);

    engine.apply_book(&book, &snapshot(99.5, 100.5)); // 100 bps
    let updates = engine.take_updates(at(2000));
    // Samples 200 and 100: z of 100 is −1/√2.
    let value = find(&updates, z).unwrap().number(None).unwrap();
    assert!((value + 0.5f64.sqrt()).abs() < 1e-9, "{value}");

    engine.disconnected();
    let updates = engine.take_updates(at(3000));
    assert_eq!(find(&updates, SPREAD).unwrap().status, Status::Stale);
    assert_eq!(find(&updates, z).unwrap().status, Status::Stale);
}

#[test]
fn klines_and_trades_sent_again_count_once() {
    let mut engine = FeatureEngine::new(plan(
        r#"
        min_interval_ms = 0
        [[features]]
        name = "ema"
        kind = "ema"
        venues = ["binance:spot"]
        symbols = ["BTCUSDT"]
        interval = "1m"
        window = 2

        [[features]]
        name = "flow"
        kind = "trade_flow"
        venues = ["binance:spot"]
        symbols = ["BTCUSDT"]
        window_ms = 10000
        "#,
    ));
    assert_eq!(engine.kline_history(), 6);
    let klines = topic("binance:spot:kline:BTCUSDT:1m");
    let trades = topic("binance:spot:trade:BTCUSDT");
    let ema = "feature:ema:binance:spot:BTCUSDT";

    for (m, c) in [(0, 10.0), (1, 20.0), (2, 30.0)] {
        engine.apply_kline(&klines, &kline(m, c, true));
    }
    // A forming candle and, after a reconnect, the same history again.
    engine.apply_kline(&klines, &kline(3, 1000.0, false));
    for (m, c) in [(0, 10.0), (1, 20.0), (2, 30.0)] {
        engine.apply_kline(&klines, &kline(m, c, true));
    }
    let updates = engine.take_updates(at(0));
    // Seeded with (10 + 20) / 2, then 15 + 2/3 × (30 − 15).
    assert!((find(&updates, ema).unwrap().number(None).unwrap() - 25.0).abs() < 1e-9);

    engine.take_updates(at(1000)); // the flow timer runs first: its window starts
    engine.apply_trade(&trades, &trade(1, 5000));
    engine.apply_trade(&trades, &trade(1, 5000)); // the snapshot's newest trade, again
    engine.apply_trade(&trades, &trade(2, 5000));
    let updates = engine.take_updates(at(11_000));
    let flow = find(&updates, "feature:flow:binance:spot:BTCUSDT").unwrap();
    assert_eq!(flow.number(Some("trades")), Some(2.0));
}

#[test]
fn reconfiguring_keeps_unchanged_nodes_and_warms_new_ones() {
    let base = r#"
        min_interval_ms = 0
        [[features]]
        name = "ema"
        kind = "ema"
        venues = ["binance:spot"]
        symbols = ["BTCUSDT"]
        interval = "1m"
        window = 2

        [[features]]
        name = "spread"
        kind = "spread_bps"
        venues = ["binance:spot"]
        symbols = ["BTCUSDT"]
    "#;
    let mut engine = FeatureEngine::new(plan(base));
    let klines = topic("binance:spot:kline:BTCUSDT:1m");
    for (m, c) in [(0, 10.0), (1, 20.0), (2, 30.0)] {
        engine.apply_kline(&klines, &kline(m, c, true));
    }
    engine.take_updates(at(0));

    // ema kept; spread gone; a slower ema on the same klines added.
    let next = r#"
        min_interval_ms = 0
        [[features]]
        name = "ema"
        kind = "ema"
        venues = ["binance:spot"]
        symbols = ["BTCUSDT"]
        interval = "1m"
        window = 2

        [[features]]
        name = "ema3"
        kind = "ema"
        venues = ["binance:spot"]
        symbols = ["BTCUSDT"]
        interval = "1m"
        window = 3
    "#;
    let changes = engine.reconfigure(plan(next));
    assert_eq!(changes.kept, 1);
    assert_eq!(&*changes.added[0], "feature:ema3:binance:spot:BTCUSDT");
    assert_eq!(&*changes.removed[0], SPREAD);
    assert_eq!(engine.inputs(), std::slice::from_ref(&klines));

    let updates = engine.take_updates(at(1));
    // The kept ema has nothing new; the new one warmed up from the klines
    // the engine held: (10 + 20 + 30) / 3.
    assert!(find(&updates, "feature:ema:binance:spot:BTCUSDT").is_none());
    let ema3 = find(&updates, "feature:ema3:binance:spot:BTCUSDT").unwrap();
    assert!((ema3.number(None).unwrap() - 20.0).abs() < 1e-9);

    // New settings on the same topic: rebuilt, so warming again.
    let changed = next.replace("window = 2", "window = 5");
    let changes = engine.reconfigure(plan(&changed));
    assert_eq!(&*changes.rebuilt[0], "feature:ema:binance:spot:BTCUSDT");
    let updates = engine.take_updates(at(2));
    assert_eq!(
        find(&updates, "feature:ema:binance:spot:BTCUSDT")
            .unwrap()
            .status,
        Status::Warming
    );
}

#[test]
fn the_example_config_plans() {
    let plan = plan(include_str!("../../../examples/features.toml"));
    assert!(
        plan.topics()
            .any(|t| t == "feature:binance_premium_z:BTCUSDT")
    );
    assert!(
        plan.topics()
            .any(|t| t == "feature:imbalance_z:okx:spot:ETHUSDT")
    );
}

#[test]
fn the_deployed_config_plans() {
    // Checked here so a bad deploy/features.toml fails CI, not a reload on
    // the host (which would keep the previous config).
    let plan = plan(include_str!("../../../deploy/features.toml"));
    for topic in [
        "feature:premium:BTCUSDT",
        "feature:basis:BTCUSDT",
        "feature:beta_btc:ETHUSDT",
        "feature:leadlag:SOLUSDT",
        "feature:impact:coinbase:spot:BTCUSDT",
        "feature:premium_signal:BTCUSDT",
    ] {
        assert!(plan.topics().any(|t| t == topic), "{topic} not planned");
    }
}

#[test]
fn several_features_meet_on_their_keys() {
    let plan = plan(
        r#"
        [[features]]
        name = "micro"
        kind = "microprice"
        venues = ["binance:spot", "binance:usdt_futures", "okx:spot"]
        symbols = ["BTCUSDT", "ETHUSDT"]

        [[features]]
        name = "premium"
        kind = "venue_premium"
        venues = ["binance:spot", "okx:spot"]
        symbols = ["BTCUSDT"]

        # Venue keys as symbols: one node per symbol.
        [[features]]
        name = "basis"
        kind = "expr"
        of = { perp = "micro.mid@binance:usdt_futures", spot = "micro.mid@binance:spot" }
        expr = "(perp - spot) / spot * 1e4"

        # A market key meets a symbol key: one node per market of BTCUSDT.
        [[features]]
        name = "lean"
        kind = "expr"
        of = { m = "micro.imbalance", p = "premium.median" }
        expr = "m * p"
        "#,
    );
    let topics: Vec<&str> = plan.topics().collect();
    assert!(topics.contains(&"feature:basis:BTCUSDT"));
    assert!(topics.contains(&"feature:basis:ETHUSDT"));
    assert!(topics.contains(&"feature:lean:binance:spot:BTCUSDT"));
    assert!(topics.contains(&"feature:lean:okx:spot:BTCUSDT"));
    assert!(topics.contains(&"feature:lean:binance:usdt_futures:BTCUSDT"));
    assert!(
        !topics
            .iter()
            .any(|t| t.starts_with("feature:lean:") && t.ends_with("ETHUSDT"))
    );
}

#[test]
fn an_expression_computes_from_both_books() {
    let mut engine = FeatureEngine::new(plan(
        r#"
        min_interval_ms = 0
        [[features]]
        name = "micro"
        kind = "microprice"
        venues = ["binance:spot", "binance:usdt_futures"]
        symbols = ["BTCUSDT"]

        [[features]]
        name = "basis"
        kind = "expr"
        of = { perp = "micro.mid@binance:usdt_futures", spot = "micro.mid@binance:spot" }
        expr = "(perp - spot) / spot * 1e4"
        "#,
    ));
    let basis = "feature:basis:BTCUSDT";
    engine.apply_book(&topic("binance:spot:depth:BTCUSDT"), &snapshot(99.0, 101.0));
    let updates = engine.take_updates(at(0));
    assert_eq!(find(&updates, basis).unwrap().status, Status::Warming);
    engine.apply_book(
        &topic("binance:usdt_futures:depth:BTCUSDT"),
        &snapshot(100.0, 102.0),
    );
    let updates = engine.take_updates(at(1));
    let x = find(&updates, basis).unwrap().number(None).unwrap();
    assert!((x - 100.0).abs() < 1e-9, "{x}");
}

#[test]
fn several_feature_mistakes_are_refused() {
    let base = r#"
        [[features]]
        name = "micro"
        kind = "microprice"
        venues = ["binance:spot"]
        symbols = ["BTCUSDT"]
    "#;
    let err = |extra: &str| plan_err(&format!("{base}{extra}"));
    assert!(
        err(r#"
        [[features]]
        name = "e"
        kind = "expr"
        of = "micro.mid"
        expr = "a"
    "#)
        .contains("several features")
    );
    assert!(
        err(r#"
        [[features]]
        name = "z"
        kind = "zscore"
        of = { a = "micro.mid" }
    "#)
        .contains("one feature")
    );
    assert!(
        err(r#"
        [[features]]
        name = "e"
        kind = "expr"
        of = { a = "micro.mid", b = "micro.nope" }
        expr = "a + b"
    "#)
        .contains("no field")
    );
    assert!(
        err(r#"
        [[features]]
        name = "e"
        kind = "expr"
        of = { a = "micro.mid@okx:spot" }
        expr = "a"
    "#)
        .contains("has no venue")
    );
    assert!(
        err(r#"
        [[features]]
        name = "e"
        kind = "expr"
        of = { a = "micro.mid", b = "f" }
        expr = "a + b"

        [[features]]
        name = "f"
        kind = "expr"
        of = { a = "e" }
        expr = "a"
    "#)
        .contains("cycle")
    );
}

#[test]
fn a_feature_may_have_its_own_min_interval() {
    let mut engine = FeatureEngine::new(plan(
        r#"
        min_interval_ms = 1000
        [[features]]
        name = "spread"
        kind = "spread_bps"
        venues = ["binance:spot"]
        symbols = ["BTCUSDT"]

        [[features]]
        name = "fast"
        kind = "spread_bps"
        venues = ["binance:spot"]
        symbols = ["BTCUSDT"]
        min_interval_ms = 0
        "#,
    ));
    let book = topic("binance:spot:depth:BTCUSDT");
    let fast = "feature:fast:binance:spot:BTCUSDT";
    engine.apply_book(&book, &snapshot(99.0, 101.0));
    assert_eq!(engine.take_updates(at(0)).len(), 2);
    engine.apply_book(&book, &snapshot(99.5, 100.5));
    let updates = engine.take_updates(at(10));
    assert!(find(&updates, fast).is_some());
    assert!(find(&updates, SPREAD).is_none());
    assert_eq!(engine.next_due(), Some(at(1000)));
}

#[test]
fn one_exact_key_meets_every_key() {
    let plan = plan(
        r#"
        [[features]]
        name = "micro"
        kind = "microprice"
        venues = ["binance:spot", "okx:spot"]
        symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]

        [[features]]
        name = "beta"
        kind = "correlation"
        of = { x = "micro.mid@binance:spot:BTCUSDT", y = "micro.mid@binance:spot" }
        changes = true
        "#,
    );
    let beta: Vec<&str> = plan
        .topics()
        .filter(|t| t.starts_with("feature:beta:"))
        .collect();
    assert_eq!(
        beta,
        [
            "feature:beta:BTCUSDT",
            "feature:beta:ETHUSDT",
            "feature:beta:SOLUSDT"
        ]
    );
}

#[test]
fn a_venue_the_server_lacks_leaves_its_joins_out() {
    let text = r#"
        [[features]]
        name = "micro"
        kind = "microprice"
        venues = ["binance:spot", "binance:usdt_futures"]
        symbols = ["BTCUSDT"]

        [[features]]
        name = "basis"
        kind = "expr"
        of = { perp = "micro.mid@binance:usdt_futures", spot = "micro.mid@binance:spot" }
        expr = "perp - spot"
    "#;
    let plan = config(text)
        .plan_with(|t| !t.to_string().starts_with("binance:usdt_futures"))
        .expect("plans without futures");
    assert!(!plan.topics().any(|t| t.starts_with("feature:basis:")));
    assert!(
        plan.topics()
            .any(|t| t == "feature:micro:binance:spot:BTCUSDT")
    );
}
