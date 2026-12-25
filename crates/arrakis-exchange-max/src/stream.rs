//! MAX WebSocket: public market data and the authenticated user stream,
//! both on `wss://max-stream.maicoin.com/ws`.
//!
//! Order books: the `book` channel sends a snapshot of the subscribed depth,
//! then updates numbered `fi..=li`; MAX keeps the depth itself (levels that
//! leave it are deleted). An update whose `fi` is not the previous `li` + 1,
//! or a new book version `v`, is a gap: the book is reported stale and that
//! market's book is resubscribed for a fresh snapshot.
//!
//! 24h tickers: the `ticker` channel, a snapshot and then an update every
//! few seconds; MAX gives no quote volume or trade count (both 0).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use arrakis_exchange::auth::hmac_sha256_hex;
use arrakis_exchange::depth_symbols;
use arrakis_exchange::reconnect_books;
use arrakis_exchange::{
    Credentials, EventSink, Heartbeat, StreamError, WsConnection, WsOptions, reconnect_loop,
};
use arrakis_types::{
    AccountEvent, Amount, Balance, BookLevels, BookTicker, BookUpdate, MarketEvent, MarketType,
    Price, PriceLevel, PublicTrade, Quantity, Side, Subscription, Ticker, Timestamp, TradeId,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::convert;
use crate::model::{
    Envelope, WsAccountEvent, WsBookEvent, WsError, WsKLineEvent, WsOrderEvent, WsTickerEvent,
    WsTradeEvent, WsTradeUpdateEvent,
};

fn options() -> WsOptions {
    // MAX drops connections that stay silent; ping every 30 s.
    WsOptions::new(
        Duration::from_secs(90),
        Heartbeat::PingFrame(Duration::from_secs(30)),
    )
}

/// Levels per side of a depth subscription.
pub(crate) const BOOK_DEPTH: u32 = 50;

/// Markets with a depth subscription (their book also gives the top).
fn depth_markets(subs: &[Subscription]) -> HashSet<String> {
    subs.iter()
        .filter(|s| matches!(s, Subscription::Depth { .. }))
        .map(|s| convert::local_symbol(s.symbol()))
        .collect()
}

fn book_channel(market: &str, depth: u32) -> Value {
    json!({"channel": "book", "market": market, "depth": depth})
}

pub(crate) fn subscribe_message(subs: &[Subscription]) -> Value {
    let depth = depth_markets(subs);
    let subscriptions: Vec<Value> = subs
        .iter()
        .filter_map(|sub| {
            let market = convert::local_symbol(sub.symbol());
            Some(match sub {
                Subscription::KLine { interval, .. } => {
                    json!({"channel": "kline", "market": market, "resolution": interval.as_str()})
                }
                // One book per market: the depth one serves the top too.
                Subscription::BookTicker { .. } if depth.contains(&market) => return None,
                Subscription::BookTicker { .. } => book_channel(&market, 1),
                Subscription::Trade { .. } => json!({"channel": "trade", "market": market}),
                Subscription::Depth { .. } => book_channel(&market, BOOK_DEPTH),
                Subscription::Ticker { .. } => json!({"channel": "ticker", "market": market}),
            })
        })
        .collect();
    json!({"action": "sub", "subscriptions": subscriptions, "id": "arrakis"})
}

pub(crate) async fn run_market_stream(url: &str, subs: Vec<Subscription>, sink: EventSink) {
    if subs.is_empty() {
        return;
    }
    let books = depth_symbols(&subs);
    reconnect_books("max-market", &sink, &books, || {
        market_connection(url, &subs, &sink)
    })
    .await;
}

async fn market_connection(
    url: &str,
    subs: &[Subscription],
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    ws.send_json(&subscribe_message(subs)).await?;
    let mut books = Books::new(subs);
    loop {
        let text = ws.recv(sink).await?;
        match parse_market_message(&text, &mut books) {
            // Resubscriptions are acknowledged too; only the first counts.
            Ok(Parsed::Subscribed) if ws.is_connected() => {}
            Ok(Parsed::Subscribed) => {
                tracing::info!(session = %sink.session(), "max market stream subscribed");
                ws.mark_connected(sink).await?;
            }
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.market(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => return Err(ws.error(format!("MAX error: {message}"))),
            Ok(Parsed::Ignored) => {}
            Err(e) => tracing::warn!(error = %e, message = %text, "bad MAX market message"),
        }
        for channel in books.take_resubscribe() {
            ws.send_json(
                &json!({"action": "unsub", "subscriptions": [channel], "id": "arrakis-resync"}),
            )
            .await?;
            ws.send_json(
                &json!({"action": "sub", "subscriptions": [channel], "id": "arrakis-resync"}),
            )
            .await?;
        }
    }
}

#[derive(Debug, PartialEq)]
pub(crate) enum Parsed<T> {
    Subscribed,
    Events(Vec<T>),
    Error(String),
    Ignored,
}

/// Order books per market, rebuilt from `book` snapshots and updates.
/// Markets with a depth subscription report the book itself; every market
/// reports its top of book unless only depth was asked for.
#[derive(Default)]
pub(crate) struct Books {
    books: HashMap<String, Book>,
    /// Markets whose depth (not just the top) is wanted.
    depth: HashSet<String>,
    /// Markets whose top of book is wanted; with none listed, every market's.
    top: HashSet<String>,
    resubscribe: Vec<String>,
}

#[derive(Default)]
struct Book {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    /// The last update id applied; `None` while waiting for a snapshot.
    last_id: Option<i64>,
    version: Option<i64>,
    synced: bool,
}

impl Books {
    pub(crate) fn new(subs: &[Subscription]) -> Self {
        let top = subs
            .iter()
            .filter(|s| matches!(s, Subscription::BookTicker { .. }))
            .map(|s| convert::local_symbol(s.symbol()))
            .collect();
        Self {
            depth: depth_markets(subs),
            top,
            ..Self::default()
        }
    }

    /// Book channels to resubscribe (at the depth first asked for).
    pub(crate) fn take_resubscribe(&mut self) -> Vec<Value> {
        std::mem::take(&mut self.resubscribe)
            .into_iter()
            .map(|market| {
                let depth = if self.depth.contains(&market) {
                    BOOK_DEPTH
                } else {
                    1
                };
                book_channel(&market, depth)
            })
            .collect()
    }

    fn wants_top(&self, market: &str) -> bool {
        self.top.contains(market) || (self.top.is_empty() && !self.depth.contains(market))
    }

    fn on_event(&mut self, e: &WsBookEvent, snapshot: bool) -> Vec<MarketEvent> {
        let symbol = convert::symbol(&e.market);
        let depth = self.depth.contains(&e.market);
        let top = self.wants_top(&e.market);
        let book = self.books.entry(e.market.clone()).or_default();
        if snapshot {
            book.bids.clear();
            book.asks.clear();
            book.synced = true;
        } else if !book.synced {
            return Vec::new();
        } else if let (Some(last), Some(fi)) = (book.last_id, e.fi)
            && (fi != last + 1 || (e.v.is_some() && e.v != book.version))
        {
            tracing::warn!(market = %e.market, last, fi, "MAX book update gap; resubscribing");
            book.synced = false;
            book.last_id = None;
            self.resubscribe.push(e.market.clone());
            return if depth {
                vec![MarketEvent::Book(BookUpdate::Stale { symbol })]
            } else {
                Vec::new()
            };
        }
        book.apply(e);
        book.last_id = e.li.or(book.last_id);
        book.version = e.v.or(book.version);
        let mut events = Vec::new();
        if depth {
            let levels = |side: &[(Decimal, Decimal)]| -> Vec<PriceLevel> {
                side.iter().map(|&(p, q)| level(p, q)).collect()
            };
            let levels = if snapshot {
                BookLevels {
                    symbol: symbol.clone(),
                    bids: book.bids.iter().rev().map(|(&p, &q)| level(p, q)).collect(),
                    asks: book.asks.iter().map(|(&p, &q)| level(p, q)).collect(),
                    update_id: book.last_id.map_or(0, |id| id.unsigned_abs()),
                    event_time: Timestamp::from_millis(e.time),
                }
            } else {
                BookLevels {
                    symbol: symbol.clone(),
                    bids: levels(&e.b),
                    asks: levels(&e.a),
                    update_id: book.last_id.map_or(0, |id| id.unsigned_abs()),
                    event_time: Timestamp::from_millis(e.time),
                }
            };
            events.push(MarketEvent::Book(if snapshot {
                BookUpdate::Snapshot(levels)
            } else {
                BookUpdate::Delta(levels)
            }));
        }
        if top && let Some((bid, ask)) = book.top() {
            events.push(MarketEvent::BookTicker(BookTicker {
                symbol,
                bid,
                ask,
                updated_at: Timestamp::from_millis(e.time),
            }));
        }
        events
    }
}

fn level(price: Decimal, quantity: Decimal) -> PriceLevel {
    PriceLevel {
        price: Price::new(price),
        quantity: Quantity::new(quantity),
    }
}

impl Book {
    fn apply(&mut self, e: &WsBookEvent) {
        for (side, levels) in [(&mut self.bids, &e.b), (&mut self.asks, &e.a)] {
            for &(price, volume) in levels {
                if volume.is_zero() {
                    side.remove(&price);
                } else {
                    side.insert(price, volume);
                }
            }
        }
    }

    fn top(&self) -> Option<(PriceLevel, PriceLevel)> {
        let (&bp, &bq) = self.bids.last_key_value()?;
        let (&ap, &aq) = self.asks.first_key_value()?;
        Some((level(bp, bq), level(ap, aq)))
    }
}

fn ticker(e: &WsTickerEvent) -> Ticker {
    let t = &e.tk;
    let updated_at = Timestamp::from_millis(e.time);
    Ticker {
        symbol: convert::symbol(&t.market),
        open: Price::new(t.open),
        high: Price::new(t.high),
        low: Price::new(t.low),
        last: Price::new(t.close),
        volume: Quantity::new(t.v),
        // Not sent (`V` is the volume in BTC).
        quote_volume: Amount::ZERO,
        trade_count: 0,
        window_start: updated_at - Duration::from_secs(24 * 60 * 60),
        updated_at,
    }
}

pub(crate) fn parse_market_message(
    text: &str,
    books: &mut Books,
) -> Result<Parsed<MarketEvent>, String> {
    let env: Envelope<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let event = env.e.unwrap_or_default();
    let events = match env.c {
        Some("kline") => {
            let e: WsKLineEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            vec![MarketEvent::KLine(
                convert::ws_kline(&e.k).map_err(|e| e.to_string())?,
            )]
        }
        // The snapshot repeats recent trades from before we connected.
        Some("trade") if event == "snapshot" => vec![],
        Some("trade") => {
            let e: WsTradeEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            let symbol = convert::symbol(&e.market);
            e.t.iter()
                .enumerate()
                .map(|(i, t)| {
                    MarketEvent::Trade(PublicTrade {
                        symbol: symbol.clone(),
                        // MAX public trades carry no id: time and position
                        // identify them within this stream.
                        trade_id: TradeId::new(format!("{}-{i}", t.time)),
                        price: Price::new(t.p),
                        quantity: Quantity::new(t.v),
                        taker_side: if t.tr == "up" { Side::Buy } else { Side::Sell },
                        traded_at: Timestamp::from_millis(t.time),
                    })
                })
                .collect()
        }
        Some("ticker") => {
            let e: WsTickerEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            vec![MarketEvent::Ticker(ticker(&e))]
        }
        Some("book") => {
            let e: WsBookEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            books.on_event(&e, event == "snapshot")
        }
        _ => {
            return Ok(match event {
                "subscribed" => Parsed::Subscribed,
                "error" => Parsed::Error(error_text(text)),
                _ => Parsed::Ignored,
            });
        }
    };
    Ok(Parsed::Events(events))
}

fn error_text(text: &str) -> String {
    serde_json::from_str::<WsError>(text)
        .ok()
        .filter(|e| !e.errors.is_empty())
        .map_or_else(|| text.to_owned(), |e| e.errors.join("; "))
}

pub(crate) fn auth_message(
    credentials: &Credentials,
    nonce: i64,
    market_type: MarketType,
) -> Value {
    let filters: &[&str] = if market_type.is_margin() {
        &["mwallet_order", "mwallet_trade", "mwallet_account"]
    } else {
        &["order", "trade", "account"]
    };
    json!({
        "action": "auth",
        "apiKey": credentials.api_key,
        "nonce": nonce,
        "signature": hmac_sha256_hex(credentials.secret(), &nonce.to_string()),
        "id": "arrakis-user",
        "filters": filters,
    })
}

pub(crate) async fn run_user_stream(
    url: &str,
    credentials: &Credentials,
    market_type: MarketType,
    sink: EventSink,
) {
    reconnect_loop("max-user", &sink, || {
        user_connection(url, credentials, market_type, &sink)
    })
    .await;
}

async fn user_connection(
    url: &str,
    credentials: &Credentials,
    market_type: MarketType,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    // The WebSocket nonce only has to be fresh; MAX allows 30 s of drift.
    ws.send_json(&auth_message(
        credentials,
        Timestamp::now().as_millis(),
        market_type,
    ))
    .await?;
    loop {
        let text = ws.recv(sink).await?;
        match parse_user_message(&text, market_type) {
            Ok(Parsed::Subscribed) => {
                tracing::info!(session = %sink.session(), "max user stream authenticated");
                ws.mark_connected(sink).await?;
            }
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.account(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => return Err(ws.error(format!("MAX error: {message}"))),
            Ok(Parsed::Ignored) => {}
            Err(e) => tracing::error!(error = %e, message = %text, "bad MAX user message"),
        }
    }
}

pub(crate) fn parse_user_message(
    text: &str,
    market_type: MarketType,
) -> Result<Parsed<AccountEvent>, String> {
    let env: Envelope<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let event = env.e.unwrap_or_default();
    if env.c != Some("user") {
        return Ok(match event {
            "authenticated" => Parsed::Subscribed,
            "error" => Parsed::Error(error_text(text)),
            _ => Parsed::Ignored,
        });
    }
    let kind = event.strip_prefix("mwallet_").unwrap_or(event);
    let events = match kind {
        "order_snapshot" | "order_update" => {
            let e: WsOrderEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            e.o.iter()
                .map(|o| convert::ws_order(o, market_type).map(AccountEvent::Order))
                .collect::<Result<_, _>>()
                .map_err(|e| e.to_string())?
        }
        "trade_snapshot" | "trade_update" | "fast_trade_update" | "trade_fast_update" => {
            let e: WsTradeUpdateEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            e.t.iter()
                .map(|t| convert::ws_trade(t, market_type).map(AccountEvent::Trade))
                .collect::<Result<_, _>>()
                .map_err(|e| e.to_string())?
        }
        "account_snapshot" | "account_update" => {
            let e: WsAccountEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            let balances = e
                .balances
                .iter()
                .map(|b| Balance {
                    available: b.av,
                    locked: b.l,
                    ..Balance::new(
                        arrakis_types::Currency::new(b.cu.to_ascii_uppercase()),
                        b.av,
                    )
                })
                .collect();
            vec![AccountEvent::Balances(balances)]
        }
        _ => return Ok(Parsed::Ignored),
    };
    Ok(Parsed::Events(events))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{Interval, OrderStatus};
    use rust_decimal_macros::dec;

    #[test]
    fn subscribe_message_per_subscription() {
        let symbol = arrakis_types::Symbol::new("BTCUSDT");
        let msg = subscribe_message(&[
            Subscription::KLine {
                symbol: symbol.clone(),
                interval: Interval::M5,
            },
            Subscription::BookTicker {
                symbol: symbol.clone(),
            },
            Subscription::Trade { symbol },
        ]);
        assert_eq!(msg["action"], "sub");
        assert_eq!(
            msg["subscriptions"][0],
            json!({"channel": "kline", "market": "btcusdt", "resolution": "5m"})
        );
        assert_eq!(
            msg["subscriptions"][1],
            json!({"channel": "book", "market": "btcusdt", "depth": 1})
        );
        assert_eq!(
            msg["subscriptions"][2],
            json!({"channel": "trade", "market": "btcusdt"})
        );
    }

    #[test]
    fn ticker_subscription_and_messages() {
        let msg = subscribe_message(&[Subscription::Ticker {
            symbol: arrakis_types::Symbol::new("MAXTWD"),
        }]);
        assert_eq!(
            msg["subscriptions"],
            json!([{"channel": "ticker", "market": "maxtwd"}])
        );

        // Captured from wss://max-stream.maicoin.com/ws (2026-12-23).
        let snapshot = r#"{"c":"ticker","M":"maxtwd","e":"snapshot","tk":{"M":"maxtwd","O":"1.9635","H":"2.0372","L":"1.851","C":"1.8928","v":"363608.33","V":"0.44365221"},"T":1798035979988}"#;
        let update = r#"{"c":"ticker","M":"btcusdt","e":"update","tk":{"M":"btcusdt","O":"45324.1","H":"49540.2","L":"44971.42","C":"46761.72","v":"17.6509","V":"17.6509"},"T":1798035982379}"#;
        let parse = |text| match parse_market_message(text, &mut Books::default()).unwrap() {
            Parsed::Events(events) => match &events[..] {
                [MarketEvent::Ticker(t)] => t.clone(),
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        };
        let t = parse(snapshot);
        assert_eq!(t.symbol.as_str(), "MAXTWD");
        assert_eq!(
            (t.open.get(), t.high.get(), t.low.get(), t.last.get()),
            (dec!(1.9635), dec!(2.0372), dec!(1.851), dec!(1.8928))
        );
        // `V` is the volume in BTC, not a quote volume: neither is taken from it.
        assert_eq!(t.volume.get(), dec!(363608.33));
        assert_eq!((t.quote_volume.get(), t.trade_count), (dec!(0), 0));
        assert_eq!(t.updated_at.as_millis(), 1798035979988);
        assert_eq!(
            t.updated_at.as_millis() - t.window_start.as_millis(),
            24 * 60 * 60 * 1000
        );
        let t = parse(update);
        assert_eq!(
            (t.symbol.as_str(), t.last.get()),
            ("BTCUSDT", dec!(46761.72))
        );
    }

    #[test]
    fn kline_from_the_documented_sample() {
        // From bbgo's maxapi/public_parser.go.
        let text = r#"{"c":"kline","M":"btcusdt","e":"update","T":1602999650179,
            "k":{"ST":1602999900000,"ET":1602999900000,"M":"btcusdt","R":"5m","O":"11417.21",
                 "H":"11417.21","L":"11417.21","C":"11417.21","v":"0","ti":0,"x":false}}"#;
        let Parsed::Events(events) = parse_market_message(text, &mut Books::default()).unwrap()
        else {
            panic!("expected events")
        };
        let MarketEvent::KLine(k) = &events[0] else {
            panic!("{events:?}")
        };
        assert_eq!(k.symbol.as_str(), "BTCUSDT");
        assert_eq!(k.interval, Interval::M5);
        assert_eq!(k.close.get(), dec!(11417.21));
        assert_eq!(k.end_time.as_millis(), 1602999900000 + 300_000 - 1);
        assert!(!k.closed);
    }

    #[test]
    fn book_snapshot_and_updates_give_the_top_of_book() {
        let mut books = Books::default();
        let top = |text: &str, books: &mut Books| match parse_market_message(text, books).unwrap() {
            Parsed::Events(e) => match e.as_slice() {
                [MarketEvent::BookTicker(t)] => Some((t.bid.price.get(), t.ask.price.get())),
                [] => None,
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        };
        let snapshot = r#"{"c":"book","M":"btcusdt","e":"snapshot","T":1,
            "a":[["101","1"],["102","2"]],"b":[["99","1"],["98","3"]]}"#;
        assert_eq!(top(snapshot, &mut books), Some((dec!(99), dec!(101))));
        // The best ask is taken, a better bid arrives.
        let update = r#"{"c":"book","M":"btcusdt","e":"update","T":2,"a":[["101","0"]],"b":[["100","0.5"]]}"#;
        assert_eq!(top(update, &mut books), Some((dec!(100), dec!(102))));
        // A one-sided book has no top.
        let empty = r#"{"c":"book","M":"ethusdt","e":"snapshot","T":3,"a":[],"b":[["1","1"]]}"#;
        assert_eq!(top(empty, &mut books), None);
    }

    fn book_events(text: &str, books: &mut Books) -> Vec<MarketEvent> {
        match parse_market_message(text, books).unwrap() {
            Parsed::Events(e) => e,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn depth_subscriptions_share_the_book_with_the_top() {
        let symbol = arrakis_types::Symbol::new("USDTTWD");
        let subs = [
            Subscription::Depth {
                symbol: symbol.clone(),
            },
            Subscription::BookTicker { symbol },
        ];
        let msg = subscribe_message(&subs);
        assert_eq!(
            msg["subscriptions"],
            json!([{"channel": "book", "market": "usdttwd", "depth": 50}])
        );
    }

    #[test]
    fn depth_snapshot_deltas_and_gaps() {
        let symbol = arrakis_types::Symbol::new("USDTTWD");
        let mut books = Books::new(&[Subscription::Depth {
            symbol: symbol.clone(),
        }]);
        // Updates before the snapshot are dropped.
        let early = r#"{"c":"book","M":"usdttwd","e":"update","T":1,"a":[["33.1","1"]],"b":[],"fi":9,"li":9,"v":7}"#;
        assert!(book_events(early, &mut books).is_empty());
        let snapshot = r#"{"c":"book","M":"usdttwd","e":"snapshot","T":2,"fi":10,"li":10,"v":7,
            "a":[["33.05","100"],["33.06","5"]],"b":[["33.04","20"],["33.03","1"]]}"#;
        let events = book_events(snapshot, &mut books);
        let [MarketEvent::Book(BookUpdate::Snapshot(b))] = events.as_slice() else {
            panic!()
        };
        assert_eq!(
            (b.update_id, b.bids[0].price.get(), b.asks[0].price.get()),
            (10, dec!(33.04), dec!(33.05))
        );
        let next = r#"{"c":"book","M":"usdttwd","e":"update","T":3,"a":[["33.05","0"]],"b":[["33.045","2"]],"fi":11,"li":12,"v":7}"#;
        let events = book_events(next, &mut books);
        let [MarketEvent::Book(BookUpdate::Delta(d))] = events.as_slice() else {
            panic!()
        };
        assert_eq!(
            (d.update_id, d.asks[0].quantity.get(), d.bids[0].price.get()),
            (12, dec!(0), dec!(33.045))
        );
        // 13 is missing.
        let gap = r#"{"c":"book","M":"usdttwd","e":"update","T":4,"a":[],"b":[["33.0","1"]],"fi":14,"li":14,"v":7}"#;
        assert_eq!(
            book_events(gap, &mut books),
            vec![MarketEvent::Book(BookUpdate::Stale { symbol })]
        );
        assert_eq!(
            books.take_resubscribe(),
            vec![json!({"channel": "book", "market": "usdttwd", "depth": 50})]
        );
        assert!(book_events(next, &mut books).is_empty());
        // A new version is a gap too.
        book_events(snapshot, &mut books);
        let version = next.replace(r#""v":7"#, r#""v":8"#);
        assert!(matches!(
            book_events(&version, &mut books).as_slice(),
            [MarketEvent::Book(BookUpdate::Stale { .. })]
        ));
    }

    #[test]
    fn top_of_book_gaps_resubscribe_at_depth_one() {
        let symbol = arrakis_types::Symbol::new("BTCUSDT");
        let mut books = Books::new(&[Subscription::BookTicker { symbol }]);
        let snapshot = r#"{"c":"book","M":"btcusdt","e":"snapshot","T":1,"fi":1,"li":1,"a":[["2","1"]],"b":[["1","1"]]}"#;
        assert!(matches!(
            book_events(snapshot, &mut books).as_slice(),
            [MarketEvent::BookTicker(_)]
        ));
        let gap = r#"{"c":"book","M":"btcusdt","e":"update","T":2,"a":[],"b":[["1.5","1"]],"fi":5,"li":5}"#;
        assert!(book_events(gap, &mut books).is_empty());
        assert_eq!(
            books.take_resubscribe(),
            vec![json!({"channel": "book", "market": "btcusdt", "depth": 1})]
        );
    }

    #[test]
    fn public_trades_skip_the_snapshot() {
        let mut books = Books::default();
        let snapshot = r#"{"c":"trade","M":"btcusdt","e":"snapshot","T":1,"t":[{"p":"1","v":"1","T":1,"tr":"up"}]}"#;
        assert_eq!(
            parse_market_message(snapshot, &mut books).unwrap(),
            Parsed::Events(vec![])
        );
        let update = r#"{"c":"trade","M":"btcusdt","e":"update","T":5,"t":[{"p":"30000.5","v":"0.1","T":5,"tr":"down"}]}"#;
        let Parsed::Events(events) = parse_market_message(update, &mut books).unwrap() else {
            panic!()
        };
        let MarketEvent::Trade(t) = &events[0] else {
            panic!()
        };
        assert_eq!((t.taker_side, t.price.get()), (Side::Sell, dec!(30000.5)));
        assert_eq!(
            parse_market_message(
                r#"{"e":"subscribed","s":[],"i":"arrakis","T":1}"#,
                &mut books
            )
            .unwrap(),
            Parsed::Subscribed
        );
        assert_eq!(
            parse_market_message(r#"{"e":"error","E":["invalid channel"],"T":1}"#, &mut books)
                .unwrap(),
            Parsed::Error("invalid channel".into())
        );
    }

    #[test]
    fn user_trade_snapshot_from_bbgo_sample() {
        // From bbgo's maxapi/userdata_test.go.
        let text = r#"{"c":"user","e":"trade_snapshot","t":[{"i":68444,"p":"21499.0","v":"0.2658",
            "M":"ethtwd","T":1521726960357,"sd":"bid","f":"3.2","fc":"twd","fd":false,"m":true,
            "oi":7423,"ci":"client-oid-1","gi":123}],"T":1591786735192}"#;
        let Parsed::Events(events) = parse_user_message(text, MarketType::Spot).unwrap() else {
            panic!()
        };
        let AccountEvent::Trade(t) = &events[0] else {
            panic!("{events:?}")
        };
        assert_eq!(t.trade_id.as_str(), "68444");
        assert_eq!(t.order_id.as_str(), "7423");
        assert_eq!(
            t.client_order_id.as_ref().map(|c| c.as_str()),
            Some("client-oid-1")
        );
        assert_eq!((t.side, t.is_maker), (Side::Buy, true));
        assert_eq!((t.fee, t.fee_currency.as_str()), (dec!(3.2), "TWD"));
        assert_eq!(t.quote_quantity.get(), dec!(21499.0) * dec!(0.2658));
    }

    #[test]
    fn margin_order_update_and_account_update() {
        let order = r#"{"c":"user","e":"mwallet_order_update","T":1700000000100,"o":[{"i":42,"sd":"ask",
            "ot":"limit","p":"30000","sp":null,"v":"0.5","ap":"30000","S":"wait","M":"btcusdt",
            "rv":"0.3","ev":"0.2","tc":1,"ci":"ak1-1","T":1700000000000,"TU":1700000000100}]}"#;
        let market_type = MarketType::Margin { isolated: false };
        let Parsed::Events(events) = parse_user_message(order, market_type).unwrap() else {
            panic!()
        };
        let AccountEvent::Order(o) = &events[0] else {
            panic!()
        };
        assert_eq!(
            (o.order_id.as_str(), o.side, o.status),
            ("42", Side::Sell, OrderStatus::PartiallyFilled)
        );
        assert_eq!(o.market_type, market_type);
        assert_eq!(o.updated_at.as_millis(), 1700000000100);

        let account =
            r#"{"c":"user","e":"account_update","B":[{"cu":"btc","av":"1.5","l":"0.5"}],"T":1}"#;
        let Parsed::Events(events) = parse_user_message(account, MarketType::Spot).unwrap() else {
            panic!()
        };
        let AccountEvent::Balances(b) = &events[0] else {
            panic!()
        };
        assert_eq!(
            (b[0].currency.as_str(), b[0].available, b[0].locked),
            ("BTC", dec!(1.5), dec!(0.5))
        );

        assert_eq!(
            parse_user_message(
                r#"{"e":"authenticated","i":"arrakis-user","T":1}"#,
                MarketType::Spot
            )
            .unwrap(),
            Parsed::Subscribed
        );
    }

    #[test]
    fn auth_signs_the_nonce() {
        let creds = Credentials::new("key", "secret");
        let msg = auth_message(&creds, 1700000000000, MarketType::Spot);
        assert_eq!(msg["signature"], hmac_sha256_hex("secret", "1700000000000"));
        assert_eq!(msg["filters"], json!(["order", "trade", "account"]));
        let margin = auth_message(&creds, 1, MarketType::Margin { isolated: false });
        assert_eq!(margin["filters"][0], "mwallet_order");
    }
}
