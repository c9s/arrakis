//! Kraken WebSocket v2 (`wss://ws.kraken.com/v2`): public channels `ohlc`,
//! `trade`, `ticker` and `book` on one connection.
//!
//! Requests are `{"method": "subscribe", "params": {"channel": ...,
//! "symbol": ["BTC/USD", ...]}}`, acknowledged once per symbol. Channel
//! messages are `{"channel": ..., "type": "snapshot"|"update", "data":
//! [...]}`.
//!
//! - `ohlc` never marks a candle closed: the previous one is closed when
//!   the next one starts. It sends nothing for an interval without trades
//!   (REST does send those, flat): they are sent here as flat candles
//!   ([`kline::flat_between`]), in snapshots and when the next one starts.
//! - `book` is kept locally and checked against Kraken's checksum
//!   ([`LocalBook`]); on a mismatch the symbol's book goes stale and is
//!   resubscribed for a fresh snapshot.
//! - Book tickers are the top of that book.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use arrakis_exchange::depth_symbols;
use arrakis_exchange::reconnect_books;
use arrakis_exchange::{EventSink, Heartbeat, StreamError, WsConnection, WsOptions, kline};
use arrakis_types::{
    BookLevels, BookTicker, BookUpdate, Interval, KLine, MarketEvent, Price, PriceLevel, Quantity,
    Subscription, Symbol, Timestamp,
};
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::book::LocalBook;
use crate::convert;
use crate::model::{WsBook, WsMessage, WsOhlc, WsTicker, WsTrade};

/// Levels per side of a book subscription (Kraken offers 10, 25, 100, 500
/// and 1000). The most: 100 levels of BTC/USD span about 0.1% of the price,
/// too little for liquidity within 1% (pricing) or a grouped book (web).
pub(crate) const BOOK_DEPTH: usize = 1000;

/// A pair resolved from the REST pair list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Pair {
    pub symbol: Symbol,
    /// Kraken's name, `BTC/USD`.
    pub local: String,
    pub price_decimals: u32,
    pub qty_decimals: u32,
}

fn options() -> WsOptions {
    // A heartbeat arrives every second while subscribed; ping on top so a
    // stalled connection is noticed.
    WsOptions::new(
        Duration::from_secs(30),
        Heartbeat::Text {
            every: Duration::from_secs(15),
            message: r#"{"method":"ping"}"#.into(),
        },
    )
}

/// What one message produced.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Outcome {
    pub events: Vec<MarketEvent>,
    /// Subscription acknowledgements, successful or not.
    pub acks: usize,
    /// Why a subscription failed.
    pub failure: Option<String>,
    /// Book symbols (Kraken names) to resubscribe after a checksum mismatch.
    pub resubscribe: Vec<String>,
}

#[derive(Debug, Clone)]
struct BookState {
    symbol: Symbol,
    book: LocalBook,
    depth: bool,
    top: bool,
    synced: bool,
    last_top: Option<(PriceLevel, PriceLevel)>,
}

/// Per-connection state, built from the subscriptions.
#[derive(Debug, Clone, Default)]
pub(crate) struct MarketState {
    symbols: HashMap<String, Symbol>,
    /// (Kraken name, minutes) -> (interval, forming candle).
    klines: HashMap<(String, u32), (Interval, Option<KLine>)>,
    trades: HashSet<String>,
    tickers: HashSet<String>,
    books: HashMap<String, BookState>,
}

impl MarketState {
    /// The state and the subscribe requests for `subs`, and how many
    /// acknowledgements to expect. Unsupported subscriptions are left out
    /// with an error each.
    pub(crate) fn new(subs: &[(Subscription, Pair)]) -> (Self, Vec<Value>, Vec<String>) {
        let mut state = Self::default();
        let mut errors = Vec::new();
        let mut ohlc: Vec<(u32, Vec<String>)> = Vec::new();
        let mut trades = Vec::new();
        let mut tickers = Vec::new();
        let mut books = Vec::new();
        for (sub, pair) in subs {
            let local = pair.local.clone();
            state.symbols.insert(local.clone(), pair.symbol.clone());
            match sub {
                Subscription::KLine { interval, .. } => {
                    match convert::interval_minutes(*interval) {
                        Ok(minutes) => {
                            state
                                .klines
                                .insert((local.clone(), minutes), (*interval, None));
                            match ohlc.iter_mut().find(|(m, _)| *m == minutes) {
                                Some((_, symbols)) => push_unique(symbols, &local),
                                None => ohlc.push((minutes, vec![local])),
                            }
                        }
                        Err(e) => errors.push(e.to_string()),
                    }
                }
                Subscription::Trade { .. } => {
                    state.trades.insert(local.clone());
                    push_unique(&mut trades, &local);
                }
                Subscription::Ticker { .. } => {
                    state.tickers.insert(local.clone());
                    push_unique(&mut tickers, &local);
                }
                Subscription::Depth { .. } | Subscription::BookTicker { .. } => {
                    let book = state
                        .books
                        .entry(local.clone())
                        .or_insert_with(|| BookState {
                            symbol: pair.symbol.clone(),
                            book: LocalBook::new(
                                BOOK_DEPTH,
                                pair.price_decimals,
                                pair.qty_decimals,
                            ),
                            depth: false,
                            top: false,
                            synced: false,
                            last_top: None,
                        });
                    if matches!(sub, Subscription::Depth { .. }) {
                        book.depth = true;
                    } else {
                        book.top = true;
                    }
                    push_unique(&mut books, &local);
                }
            }
        }
        let mut requests = Vec::new();
        for (minutes, symbols) in ohlc {
            requests.push(subscribe(json!({
                "channel": "ohlc", "symbol": symbols, "interval": minutes, "snapshot": true,
            })));
        }
        if !trades.is_empty() {
            requests.push(subscribe(
                json!({"channel": "trade", "symbol": trades, "snapshot": false}),
            ));
        }
        if !tickers.is_empty() {
            requests.push(subscribe(json!({"channel": "ticker", "symbol": tickers})));
        }
        if !books.is_empty() {
            requests.push(book_request("subscribe", &books));
        }
        (state, requests, errors)
    }

    pub(crate) fn parse(&mut self, text: &str, now: Timestamp) -> Result<Outcome, String> {
        let msg: WsMessage<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let mut out = Outcome::default();
        if let Some(method) = msg.method {
            if method == "subscribe" {
                out.acks = 1;
                if msg.success == Some(false) {
                    let symbol = msg
                        .symbol
                        .or_else(|| msg.result.and_then(|r| r.symbol))
                        .unwrap_or_default();
                    let error = msg.error.unwrap_or_else(|| "unknown error".into());
                    out.failure = Some(format!("{symbol}: {error}"));
                }
            }
            return Ok(out);
        }
        let (Some(channel), Some(data)) = (msg.channel, msg.data) else {
            return Ok(out);
        };
        let snapshot = msg.kind == Some("snapshot");
        match channel {
            "ohlc" => {
                let mut rows: Vec<WsOhlc> = rows(data.get())?;
                rows.sort_by(|a, b| a.interval_begin.cmp(&b.interval_begin));
                if snapshot {
                    self.ohlc_snapshot(&rows, &mut out)?;
                } else {
                    for row in &rows {
                        self.ohlc_update(row, &mut out)?;
                    }
                }
            }
            "trade" => {
                for t in rows::<WsTrade>(data.get())? {
                    if self.trades.contains(&t.symbol) {
                        let symbol = &self.symbols[&t.symbol];
                        out.events
                            .push(MarketEvent::Trade(convert::trade(symbol, &t)?));
                    }
                }
            }
            "ticker" => {
                for t in rows::<WsTicker>(data.get())? {
                    if self.tickers.contains(&t.symbol) {
                        let symbol = &self.symbols[&t.symbol];
                        out.events
                            .push(MarketEvent::Ticker(convert::ticker(symbol, &t, now)?));
                    }
                }
            }
            "book" => {
                for b in rows::<WsBook>(data.get())? {
                    self.book(&b, snapshot, now, &mut out)?;
                }
            }
            _ => {}
        }
        Ok(out)
    }

    fn ohlc_snapshot(&mut self, rows: &[WsOhlc], out: &mut Outcome) -> Result<(), String> {
        let mut last: HashMap<(String, u32), usize> = HashMap::new();
        let mut previous: HashMap<(String, u32), KLine> = HashMap::new();
        for (i, row) in rows.iter().enumerate() {
            last.insert((row.symbol.clone(), row.interval), i);
        }
        for (i, row) in rows.iter().enumerate() {
            let key = (row.symbol.clone(), row.interval);
            let Some((interval, current)) = self.klines.get_mut(&key) else {
                continue;
            };
            let forming = last[&key] == i;
            let k = convert::ws_kline(&self.symbols[&row.symbol], *interval, row, !forming)?;
            if let Some(prev) = previous.get(&key) {
                let flats = kline::flat_between(prev, k.start_time);
                out.events.extend(flats.into_iter().map(MarketEvent::KLine));
            }
            previous.insert(key, k.clone());
            if forming {
                *current = Some(k.clone());
            }
            out.events.push(MarketEvent::KLine(k));
        }
        Ok(())
    }

    fn ohlc_update(&mut self, row: &WsOhlc, out: &mut Outcome) -> Result<(), String> {
        let key = (row.symbol.clone(), row.interval);
        let Some((interval, current)) = self.klines.get_mut(&key) else {
            return Ok(());
        };
        let next = convert::ws_kline(&self.symbols[&row.symbol], *interval, row, false)?;
        match current {
            Some(k) if next.start_time < k.start_time => return Ok(()),
            Some(k) if next.start_time > k.start_time => {
                let mut closed = k.clone();
                closed.closed = true;
                let flats = kline::flat_between(&closed, next.start_time);
                out.events.push(MarketEvent::KLine(closed));
                out.events.extend(flats.into_iter().map(MarketEvent::KLine));
            }
            _ => {}
        }
        *current = Some(next.clone());
        out.events.push(MarketEvent::KLine(next));
        Ok(())
    }

    fn book(
        &mut self,
        b: &WsBook,
        snapshot: bool,
        now: Timestamp,
        out: &mut Outcome,
    ) -> Result<(), String> {
        let Some(state) = self.books.get_mut(&b.symbol) else {
            return Ok(());
        };
        let event_time = match &b.timestamp {
            Some(ts) => convert::timestamp(ts)?,
            None => now,
        };
        let changes = if snapshot {
            state.book.snapshot(&b.bids, &b.asks);
            state.synced = true;
            None
        } else if state.synced {
            Some(state.book.update(&b.bids, &b.asks))
        } else {
            // Waiting for the snapshot of a resubscription.
            return Ok(());
        };
        if state.book.checksum() != b.checksum {
            tracing::warn!(symbol = %state.symbol, "Kraken book checksum mismatch; resubscribing");
            state.synced = false;
            state.book.clear();
            state.last_top = None;
            if state.depth {
                out.events.push(MarketEvent::Book(BookUpdate::Stale {
                    symbol: state.symbol.clone(),
                }));
            }
            out.resubscribe.push(b.symbol.clone());
            return Ok(());
        }
        if state.depth {
            let update = match changes {
                None => BookUpdate::Snapshot(BookLevels {
                    symbol: state.symbol.clone(),
                    bids: state.book.bids().map(level).collect(),
                    asks: state.book.asks().map(level).collect(),
                    update_id: 0,
                    event_time,
                }),
                Some(c) if c.bids.is_empty() && c.asks.is_empty() => return Ok(()),
                Some(c) => BookUpdate::Delta(BookLevels {
                    symbol: state.symbol.clone(),
                    bids: c.bids.into_iter().map(level).collect(),
                    asks: c.asks.into_iter().map(level).collect(),
                    update_id: 0,
                    event_time,
                }),
            };
            out.events.push(MarketEvent::Book(update));
        }
        if state.top {
            let top = state.book.bids().next().zip(state.book.asks().next());
            if let Some((bid, ask)) = top {
                let top = (level(bid), level(ask));
                if state.last_top.as_ref() != Some(&top) {
                    state.last_top = Some(top);
                    out.events.push(MarketEvent::BookTicker(BookTicker {
                        symbol: state.symbol.clone(),
                        bid: top.0,
                        ask: top.1,
                        updated_at: event_time,
                    }));
                }
            }
        }
        Ok(())
    }
}

fn push_unique(list: &mut Vec<String>, local: &str) {
    if !list.iter().any(|l| l == local) {
        list.push(local.to_owned());
    }
}

fn level((price, qty): (Decimal, Decimal)) -> PriceLevel {
    PriceLevel {
        price: Price::new(price),
        quantity: Quantity::new(qty),
    }
}

fn rows<T: DeserializeOwned>(data: &str) -> Result<Vec<T>, String> {
    serde_json::from_str(data).map_err(|e| e.to_string())
}

fn subscribe(params: Value) -> Value {
    json!({"method": "subscribe", "params": params})
}

pub(crate) fn book_request(method: &str, symbols: &[String]) -> Value {
    let mut params = json!({"channel": "book", "symbol": symbols, "depth": BOOK_DEPTH});
    if method == "subscribe" {
        params["snapshot"] = json!(true);
    }
    json!({"method": method, "params": params})
}

/// How many acknowledgements `requests` will get: one per symbol.
fn expected_acks(requests: &[Value]) -> usize {
    requests
        .iter()
        .map(|r| r["params"]["symbol"].as_array().map_or(0, Vec::len))
        .sum()
}

pub(crate) async fn run_market_stream(url: &str, subs: Vec<(Subscription, Pair)>, sink: EventSink) {
    let (state, requests, errors) = MarketState::new(&subs);
    for e in errors {
        tracing::error!(session = %sink.session(), error = %e, "not subscribed");
    }
    if requests.is_empty() {
        return;
    }
    let (state, requests, sink) = (&state, &requests, &sink);
    let books = depth_symbols(subs.iter().map(|(s, _)| s));
    reconnect_books("kraken-market", sink, &books, move || {
        market_connection(url, requests, state.clone(), sink)
    })
    .await;
}

async fn market_connection(
    url: &str,
    requests: &[Value],
    mut state: MarketState,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    for request in requests {
        ws.send_json(request).await?;
    }
    let expected = expected_acks(requests);
    let mut acked = 0;
    loop {
        let text = ws.recv(sink).await?;
        let out = match state.parse(&text, Timestamp::now()) {
            Ok(out) => out,
            Err(e) => {
                tracing::warn!(error = %e, message = %text, "bad Kraken market message");
                continue;
            }
        };
        if let Some(failure) = &out.failure {
            tracing::error!(session = %sink.session(), "Kraken subscription failed: {failure}");
        }
        if out.acks > 0 && !ws.is_connected() {
            acked += out.acks;
            if acked >= expected {
                tracing::info!(session = %sink.session(), "kraken market stream subscribed");
                ws.mark_connected(sink).await?;
            }
        }
        for event in out.events {
            sink.market(event).await?;
        }
        if !out.resubscribe.is_empty() {
            ws.send_json(&book_request("unsubscribe", &out.resubscribe))
                .await?;
            ws.send_json(&book_request("subscribe", &out.resubscribe))
                .await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn pair() -> Pair {
        Pair {
            symbol: Symbol::new("BTCUSD"),
            local: "BTC/USD".into(),
            price_decimals: 1,
            qty_decimals: 8,
        }
    }

    fn state(subs: Vec<Subscription>) -> (MarketState, Vec<Value>) {
        let subs: Vec<_> = subs.into_iter().map(|s| (s, pair())).collect();
        let (state, requests, errors) = MarketState::new(&subs);
        assert!(errors.is_empty(), "{errors:?}");
        (state, requests)
    }

    fn sym() -> Symbol {
        Symbol::new("BTCUSD")
    }

    #[test]
    fn requests_group_symbols_per_channel() {
        let (_, requests) = state(vec![
            Subscription::KLine {
                symbol: sym(),
                interval: Interval::M1,
            },
            Subscription::Trade { symbol: sym() },
            Subscription::Ticker { symbol: sym() },
            Subscription::Depth { symbol: sym() },
            Subscription::BookTicker { symbol: sym() },
        ]);
        let channels: Vec<_> = requests
            .iter()
            .map(|r| r["params"]["channel"].clone())
            .collect();
        assert_eq!(channels, vec!["ohlc", "trade", "ticker", "book"]);
        assert_eq!(requests[0]["params"]["interval"], 1);
        assert_eq!(requests[3]["params"]["depth"], 1000);
        assert_eq!(expected_acks(&requests), 4);
    }

    #[test]
    fn unsupported_intervals_are_left_out() {
        let subs = vec![(
            Subscription::KLine {
                symbol: sym(),
                interval: Interval::M3,
            },
            pair(),
        )];
        let (_, requests, errors) = MarketState::new(&subs);
        assert!(requests.is_empty());
        assert_eq!(errors.len(), 1);
    }

    #[test]
    fn acks_and_failures() {
        let (mut s, _) = state(vec![Subscription::Trade { symbol: sym() }]);
        let ok = r#"{"method":"subscribe","req_id":2,"result":{"channel":"trade","snapshot":false,"symbol":"BTC/USD"},"success":true}"#;
        assert_eq!(s.parse(ok, Timestamp::from_millis(0)).unwrap().acks, 1);
        let bad = r#"{"error":"Currency pair not supported NOPE/USD","method":"subscribe","success":false,"symbol":"NOPE/USD"}"#;
        let out = s.parse(bad, Timestamp::from_millis(0)).unwrap();
        assert_eq!(out.acks, 1);
        assert_eq!(
            out.failure.unwrap(),
            "NOPE/USD: Currency pair not supported NOPE/USD"
        );
        let quiet = s
            .parse(r#"{"channel":"heartbeat"}"#, Timestamp::from_millis(0))
            .unwrap();
        assert_eq!(quiet, Outcome::default());
    }

    fn ohlc(kind: &str, rows: &[(&str, &str)]) -> String {
        let data: Vec<String> = rows
            .iter()
            .map(|(begin, close)| {
                format!(
                    r#"{{"symbol":"BTC/USD","open":1.0,"high":2.0,"low":0.5,"close":{close},"trades":3,"volume":4.0,"vwap":1.5,"interval_begin":"{begin}","interval":1,"timestamp":"x"}}"#
                )
            })
            .collect();
        format!(
            r#"{{"channel":"ohlc","type":"{kind}","data":[{}]}}"#,
            data.join(",")
        )
    }

    fn klines(out: &Outcome) -> Vec<(i64, bool, Decimal)> {
        out.events
            .iter()
            .map(|e| match e {
                MarketEvent::KLine(k) => (k.start_time.as_millis() / 1000, k.closed, k.close.get()),
                other => panic!("{other:?}"),
            })
            .collect()
    }

    #[test]
    fn candles_close_when_the_next_starts() {
        let (mut s, _) = state(vec![Subscription::KLine {
            symbol: sym(),
            interval: Interval::M1,
        }]);
        let now = Timestamp::from_millis(0);
        let snap = ohlc(
            "snapshot",
            &[
                ("1970-01-01T00:01:00Z", "1.1"),
                ("1970-01-01T00:00:00Z", "1.0"),
            ],
        );
        assert_eq!(
            klines(&s.parse(&snap, now).unwrap()),
            vec![(0, true, dec!(1.0)), (60, false, dec!(1.1))]
        );
        let same = ohlc("update", &[("1970-01-01T00:01:00Z", "1.2")]);
        assert_eq!(
            klines(&s.parse(&same, now).unwrap()),
            vec![(60, false, dec!(1.2))]
        );
        let next = ohlc("update", &[("1970-01-01T00:02:00Z", "1.3")]);
        assert_eq!(
            klines(&s.parse(&next, now).unwrap()),
            vec![(60, true, dec!(1.2)), (120, false, dec!(1.3))]
        );
        let late = ohlc("update", &[("1970-01-01T00:01:00Z", "9")]);
        assert!(s.parse(&late, now).unwrap().events.is_empty());
    }

    #[test]
    fn minutes_without_trades_come_as_flat_candles() {
        let (mut s, _) = state(vec![Subscription::KLine {
            symbol: sym(),
            interval: Interval::M1,
        }]);
        let now = Timestamp::from_millis(0);
        // Kraken leaves the minutes nobody traded in out of the stream,
        // snapshots included.
        let snap = ohlc(
            "snapshot",
            &[
                ("1970-01-01T00:03:00Z", "1.3"),
                ("1970-01-01T00:00:00Z", "1.0"),
            ],
        );
        assert_eq!(
            klines(&s.parse(&snap, now).unwrap()),
            vec![
                (0, true, dec!(1.0)),
                (60, true, dec!(1.0)),
                (120, true, dec!(1.0)),
                (180, false, dec!(1.3)),
            ]
        );
        let next = ohlc("update", &[("1970-01-01T00:06:00Z", "1.6")]);
        let out = s.parse(&next, now).unwrap();
        assert_eq!(
            klines(&out),
            vec![
                (180, true, dec!(1.3)),
                (240, true, dec!(1.3)),
                (300, true, dec!(1.3)),
                (360, false, dec!(1.6)),
            ]
        );
        let MarketEvent::KLine(flat) = &out.events[1] else {
            unreachable!()
        };
        assert_eq!(
            (
                flat.open.get(),
                flat.high.get(),
                flat.low.get(),
                flat.volume.get(),
                flat.trade_count
            ),
            (dec!(1.3), dec!(1.3), dec!(1.3), dec!(0), 0)
        );
    }

    #[test]
    fn trades_and_tickers() {
        let (mut s, _) = state(vec![
            Subscription::Trade { symbol: sym() },
            Subscription::Ticker { symbol: sym() },
        ]);
        let now = Timestamp::from_millis(0);
        let trades = r#"{"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","side":"buy","price":45014.8,"qty":0.00052500,"ord_type":"limit","trade_id":1,"timestamp":"2026-12-21T17:19:40.110259Z"},{"symbol":"BTC/USD","side":"sell","price":45014.7,"qty":0.1,"ord_type":"market","trade_id":2,"timestamp":"2026-12-21T17:19:40.110259Z"}]}"#;
        assert_eq!(s.parse(trades, now).unwrap().events.len(), 2);
        let ticker = r#"{"channel":"ticker","type":"snapshot","data":[{"symbol":"BTC/USD","bid":1,"bid_qty":1,"ask":2,"ask_qty":1,"last":45014.7,"volume":4564.9,"vwap":45584.5,"low":44569.1,"high":46953.7,"change":-1748.1,"change_pct":-3.74,"trades":157004}]}"#;
        let out = s.parse(ticker, Timestamp::from_millis(5)).unwrap();
        let [MarketEvent::Ticker(t)] = out.events.as_slice() else {
            panic!("{out:?}")
        };
        assert_eq!((t.open.get(), t.updated_at.as_millis()), (dec!(46762.8), 5));
    }

    const SNAPSHOT: &str = r#"{"channel":"book","type":"snapshot","data":[{"symbol":"BTC/USD","bids":[{"price":45014.7,"qty":0.01183231},{"price":45014.6,"qty":0.00006000},{"price":45014.5,"qty":0.30478956},{"price":45014.4,"qty":0.30047397},{"price":45013.4,"qty":0.25609149},{"price":45013.3,"qty":0.53872074},{"price":45012.5,"qty":0.12429779},{"price":45012.4,"qty":0.50048025},{"price":45012.1,"qty":0.00174042},{"price":45011.3,"qty":0.00010000}],"asks":[{"price":45014.8,"qty":1.81170823},{"price":45015.2,"qty":0.36735412},{"price":45015.5,"qty":0.52731825},{"price":45016.5,"qty":0.54176373},{"price":45016.8,"qty":0.00006000},{"price":45018.0,"qty":0.52520401},{"price":45019.0,"qty":0.00006000},{"price":45020.0,"qty":0.02669293},{"price":45020.6,"qty":0.00010000},{"price":45021.0,"qty":0.06727200}],"checksum":1683994893,"timestamp":"2026-12-21T17:19:39.965508Z"}]}"#;
    const UPDATE: &str = r#"{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":[],"asks":[{"price":45018.0,"qty":0.00000000},{"price":45021.3,"qty":0.00006000}],"checksum":1665774183,"timestamp":"2026-12-21T17:19:40.017756Z"}]}"#;

    #[test]
    fn books_snapshot_then_delta_and_top_of_book() {
        let (mut s, _) = state(vec![
            Subscription::Depth { symbol: sym() },
            Subscription::BookTicker { symbol: sym() },
        ]);
        let now = Timestamp::from_millis(0);
        let out = s.parse(SNAPSHOT, now).unwrap();
        let [
            MarketEvent::Book(BookUpdate::Snapshot(b)),
            MarketEvent::BookTicker(t),
        ] = out.events.as_slice()
        else {
            panic!("{out:?}")
        };
        assert_eq!(
            (b.bids.len(), b.asks.len(), b.event_time.as_millis()),
            (10, 10, 1797873579965)
        );
        assert_eq!(
            (t.bid.price.get(), t.ask.price.get()),
            (dec!(45014.7), dec!(45014.8))
        );
        let out = s.parse(UPDATE, now).unwrap();
        // The top did not change: a delta only.
        let [MarketEvent::Book(BookUpdate::Delta(d))] = out.events.as_slice() else {
            panic!("{out:?}")
        };
        let asks: Vec<_> = d
            .asks
            .iter()
            .map(|l| (l.price.get(), l.quantity.get()))
            .collect();
        assert_eq!(
            asks,
            vec![(dec!(45018.0), dec!(0)), (dec!(45021.3), dec!(0.00006000))]
        );
    }

    #[test]
    fn a_checksum_mismatch_goes_stale_and_resubscribes() {
        let (mut s, _) = state(vec![Subscription::Depth { symbol: sym() }]);
        let now = Timestamp::from_millis(0);
        s.parse(SNAPSHOT, now).unwrap();
        let wrong = UPDATE.replace("1665774183", "1");
        let out = s.parse(&wrong, now).unwrap();
        assert_eq!(
            out.events,
            vec![MarketEvent::Book(BookUpdate::Stale { symbol: sym() })]
        );
        assert_eq!(out.resubscribe, vec!["BTC/USD".to_owned()]);
        // Updates wait for the new snapshot.
        assert!(s.parse(UPDATE, now).unwrap().events.is_empty());
        let out = s.parse(SNAPSHOT, now).unwrap();
        assert!(matches!(
            out.events.as_slice(),
            [MarketEvent::Book(BookUpdate::Snapshot(_))]
        ));
    }
}
