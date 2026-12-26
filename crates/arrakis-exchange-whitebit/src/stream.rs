//! WhiteBIT public WebSocket (`wss://wss.whitebit.com/ws`): JSON-RPC
//! requests `{"id", "method", "params"}`, answered `{"id", "result",
//! "error"}`; updates come as `{"method": "<channel>_update", "params":
//! [...], "id": null}`. The server drops a connection after 60 s without a
//! client message, so a `ping` goes out every 15 s.
//!
//! A subscribe *replaces* the channel's previous subscription on the
//! connection, except for `depth` (with the multiple subscription flag) and
//! `bookTicker` (both add a market). Hence:
//!
//! - `candles_subscribe` takes one market and one interval and its updates
//!   do not name the interval, so each kline subscription needs its own
//!   connection: connection *i* carries the *i*-th one.
//! - `trades_subscribe` takes at most 100 markets: connection *i* carries
//!   the *i*-th hundred.
//! - `market_subscribe` (24h statistics -> tickers) takes every market in
//!   one request; it, `bookTicker` and `depth` ride on the first connection.
//!
//! Channels:
//!
//! - `candles_update` never marks a candle closed: the previous one is
//!   closed when the next one starts. Intervals without candles are sent
//!   as flat candles ([`kline::flat_between`]), as a guard: REST already
//!   sends empty intervals as flat candles.
//! - `trades_update`: the first message per market after subscribing is a
//!   replay of the latest 100 trades (newest first); it is dropped, so a
//!   reconnect does not repeat trades. Trades are sent oldest first.
//! - `depth_update` (100 levels, WhiteBIT's most): a snapshot, then deltas
//!   chained by `past_update_id` == the previous `update_id`, kept in a
//!   [`LocalBook`]. A broken chain makes the book stale and resubscribes the
//!   market; a snapshot also arrives after 10 s without a delta (a
//!   keepalive) and resets the book. WhiteBIT may refuse a subscribe
//!   (`internal error`, code 2, seen for all of them at once after a gap on
//!   every book): a book still without a snapshot 10 s after asking is asked
//!   again (20, 40, then every 60 s), and after five tries the connection is
//!   dropped and opened again ([`MarketState::overdue`]).
//! - `bookTicker_update`: WhiteBIT's own top of book, sent on each change.
//! - `market_update`: rolling 24h statistics every second.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use arrakis_exchange::reconnect_books;
use arrakis_exchange::{EventSink, Heartbeat, StreamError, WsConnection, WsOptions, kline};
use arrakis_types::{
    BookLevels, BookTicker, BookUpdate, Interval, KLine, MarketEvent, Price, PriceLevel, Quantity,
    Subscription, Symbol, Timestamp,
};
use futures_util::future::join_all;
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::book::LocalBook;
use crate::convert;
use crate::model::{WsBookTicker, WsCandle, WsDepth, WsMarketStats, WsMessage, WsTrade};

/// Levels per side of a depth subscription: WhiteBIT's most (101 and up
/// are refused as an invalid argument).
pub(crate) const BOOK_DEPTH: usize = 100;

/// The most markets one `trades_subscribe` may carry.
const TRADE_MARKETS: usize = 100;

const PING: &str = r#"{"id":0,"method":"ping","params":[]}"#;

/// A market resolved from the REST market list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Pair {
    pub symbol: Symbol,
    /// WhiteBIT's name, `BTC_USDT`.
    pub local: String,
}

fn options() -> WsOptions {
    WsOptions::new(
        Duration::from_secs(30),
        Heartbeat::Text {
            every: Duration::from_secs(15),
            message: PING.into(),
        },
    )
}

/// What one message produced.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Outcome {
    pub events: Vec<MarketEvent>,
    /// Answers to this connection's subscribe requests, successful or not.
    pub acks: usize,
    /// Why a request failed.
    pub failure: Option<String>,
    /// Depth markets (WhiteBIT names) to resubscribe after a gap.
    pub resubscribe: Vec<String>,
}

#[derive(Debug, Clone)]
struct KlineState {
    local: String,
    interval: Interval,
    forming: Option<KLine>,
}

#[derive(Debug, Clone)]
struct BookState {
    symbol: Symbol,
    book: LocalBook,
    /// The last applied `update_id`; `None` while waiting for a snapshot.
    last_update: Option<u64>,
    /// While waiting for a snapshot: since when, and how many times asked.
    waiting: Option<(Timestamp, u32)>,
}

/// How long a book waits for a snapshot before asking again: 10 s, doubling
/// to 60 s.
fn snapshot_wait(attempts: u32) -> i64 {
    (10_000i64 << attempts.saturating_sub(1).min(3)).min(60_000)
}

/// Subscribes without a snapshot before the connection is opened again.
const SNAPSHOT_TRIES: u32 = 5;

/// The state of one connection, built from its subscriptions.
#[derive(Debug, Clone, Default)]
pub(crate) struct MarketState {
    symbols: HashMap<String, Symbol>,
    kline: Option<KlineState>,
    /// Market -> whether its replayed snapshot has arrived.
    trades: HashMap<String, bool>,
    tickers: HashSet<String>,
    book_tickers: HashSet<String>,
    books: HashMap<String, BookState>,
    next_id: u64,
    /// Subscribe requests not answered yet: id -> what was asked.
    pending: HashMap<u64, String>,
    /// Resubscriptions not answered yet, for naming a refused one.
    asked: HashMap<u64, String>,
}

/// What [`MarketState::overdue`] says.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Overdue {
    /// Depth markets to ask for a snapshot again.
    pub resubscribe: Vec<String>,
    /// A book went without a snapshot through every try: open the
    /// connection again.
    pub give_up: Option<String>,
}

/// One connection: its state and the requests that set it up.
#[derive(Debug, Clone)]
pub(crate) struct Connection {
    pub state: MarketState,
    pub requests: Vec<Value>,
}

/// Splits `subs` into connections (see the module docs). Empty when there
/// is nothing to subscribe.
pub(crate) fn plan(subs: &[(Subscription, Pair)]) -> Vec<Connection> {
    let mut candles: Vec<(&Pair, Interval)> = Vec::new();
    let mut trades: Vec<&Pair> = Vec::new();
    let mut tickers: Vec<&Pair> = Vec::new();
    let mut tops: Vec<&Pair> = Vec::new();
    let mut depths: Vec<&Pair> = Vec::new();
    fn push<'a>(list: &mut Vec<&'a Pair>, pair: &'a Pair) {
        if !list.iter().any(|p| p.local == pair.local) {
            list.push(pair);
        }
    }
    for (sub, pair) in subs {
        match sub {
            Subscription::KLine { interval, .. } => {
                if !candles
                    .iter()
                    .any(|(p, i)| p.local == pair.local && i == interval)
                {
                    candles.push((pair, *interval));
                }
            }
            Subscription::Trade { .. } => push(&mut trades, pair),
            Subscription::Ticker { .. } => push(&mut tickers, pair),
            Subscription::BookTicker { .. } => push(&mut tops, pair),
            Subscription::Depth { .. } => push(&mut depths, pair),
        }
    }
    let trade_chunks: Vec<&[&Pair]> = trades.chunks(TRADE_MARKETS).collect();
    let others = !(tickers.is_empty() && tops.is_empty() && depths.is_empty());
    let count = candles
        .len()
        .max(trade_chunks.len())
        .max(usize::from(others));
    (0..count)
        .map(|i| {
            let mut state = MarketState::default();
            let mut requests = Vec::new();
            if let Some((pair, interval)) = candles.get(i) {
                state.add_symbol(pair);
                state.kline = Some(KlineState {
                    local: pair.local.clone(),
                    interval: *interval,
                    forming: None,
                });
                let params = json!([pair.local, convert::interval_seconds(*interval)]);
                requests.push(state.request("candles_subscribe", params, true));
            }
            if let Some(chunk) = trade_chunks.get(i) {
                for pair in *chunk {
                    state.add_symbol(pair);
                    state.trades.insert(pair.local.clone(), false);
                }
                let markets: Vec<&str> = chunk.iter().map(|p| p.local.as_str()).collect();
                requests.push(state.request("trades_subscribe", json!(markets), true));
            }
            if i == 0 {
                if !tickers.is_empty() {
                    for pair in &tickers {
                        state.add_symbol(pair);
                        state.tickers.insert(pair.local.clone());
                    }
                    let markets: Vec<&str> = tickers.iter().map(|p| p.local.as_str()).collect();
                    requests.push(state.request("market_subscribe", json!(markets), true));
                }
                for pair in &tops {
                    state.add_symbol(pair);
                    state.book_tickers.insert(pair.local.clone());
                    requests.push(state.request("bookTicker_subscribe", json!([pair.local]), true));
                }
                for pair in &depths {
                    state.add_symbol(pair);
                    state.books.insert(
                        pair.local.clone(),
                        BookState {
                            symbol: pair.symbol.clone(),
                            book: LocalBook::new(BOOK_DEPTH),
                            last_update: None,
                            waiting: None,
                        },
                    );
                    requests.push(state.request(
                        "depth_subscribe",
                        depth_params(&pair.local),
                        true,
                    ));
                }
            }
            Connection { state, requests }
        })
        .collect()
}

/// `[market, limit, price interval ("0": none), multiple subscription]`.
fn depth_params(local: &str) -> Value {
    json!([local, BOOK_DEPTH, "0", true])
}

impl MarketState {
    fn add_symbol(&mut self, pair: &Pair) {
        self.symbols.insert(pair.local.clone(), pair.symbol.clone());
    }

    /// A request with the next id; `initial` ones are counted as acks.
    fn request(&mut self, method: &str, params: Value, initial: bool) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        if initial {
            self.pending.insert(id, format!("{method} {params}"));
        } else {
            self.asked.insert(id, format!("{method} {params}"));
        }
        json!({"id": id, "method": method, "params": params})
    }

    /// Whether every subscribe request has been answered.
    pub(crate) fn subscribed(&self) -> bool {
        self.pending.is_empty()
    }

    /// Books waiting too long for a snapshot (after a gap, or since the
    /// connection opened): to ask again, or, after [`SNAPSHOT_TRIES`], to
    /// give up on the connection. A waiting book's clock starts at the first
    /// call that sees it waiting; asking again counts as a try.
    pub(crate) fn overdue(&mut self, now: Timestamp) -> Overdue {
        let mut out = Overdue::default();
        let mut markets: Vec<String> = self.books.keys().cloned().collect();
        markets.sort();
        for market in markets {
            let book = self.books.get_mut(&market).expect("listed");
            if book.last_update.is_some() {
                continue;
            }
            let (since, attempts) = *book.waiting.get_or_insert((now, 1));
            if now.as_millis() - since.as_millis() < snapshot_wait(attempts) {
                continue;
            }
            if attempts >= SNAPSHOT_TRIES {
                out.give_up.get_or_insert_with(|| book.symbol.to_string());
                continue;
            }
            book.waiting = Some((now, attempts + 1));
            out.resubscribe.push(market);
        }
        out
    }

    /// Drops the depth subscription of `local` and asks for it again, which
    /// starts with a snapshot.
    pub(crate) fn depth_resubscribe(&mut self, local: &str) -> [Value; 2] {
        [
            self.request("depth_unsubscribe", json!([local]), false),
            self.request("depth_subscribe", depth_params(local), false),
        ]
    }

    pub(crate) fn parse(&mut self, text: &str, now: Timestamp) -> Result<Outcome, String> {
        let msg: WsMessage<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let mut out = Outcome::default();
        let Some(method) = msg.method else {
            // A response: to a subscribe request, a resubscription or a ping.
            let asked = msg.id.and_then(|id| self.pending.remove(&id));
            if asked.is_some() {
                out.acks = 1;
            }
            let asked = asked.or_else(|| msg.id.and_then(|id| self.asked.remove(&id)));
            if let Some(e) = msg.error {
                let asked = asked.unwrap_or_else(|| format!("request {}", msg.id.unwrap_or(0)));
                out.failure = Some(format!("{asked}: {} (code {})", e.message, e.code));
            }
            return Ok(out);
        };
        let Some(params) = msg.params else {
            return Ok(out);
        };
        let params = params.get();
        match method {
            "candles_update" => {
                for c in decode::<Vec<WsCandle>>(params)? {
                    self.candle(&c, &mut out);
                }
            }
            "trades_update" => {
                let (market, trades): (String, Vec<WsTrade>) = decode(params)?;
                let Some(seen) = self.trades.get_mut(&market) else {
                    return Ok(out);
                };
                if !*seen {
                    // The replay of the latest trades.
                    *seen = true;
                    return Ok(out);
                }
                let symbol = &self.symbols[&market];
                for t in trades.iter().rev() {
                    out.events
                        .push(MarketEvent::Trade(convert::trade(symbol, t)?));
                }
            }
            "depth_update" => {
                let (full, depth, market): (bool, WsDepth, String) = decode(params)?;
                self.depth(full, &depth, &market, now, &mut out)?;
            }
            "bookTicker_update" => {
                for t in decode::<Vec<WsBookTicker>>(params)? {
                    if self.book_tickers.contains(&t.2) {
                        out.events.push(MarketEvent::BookTicker(BookTicker {
                            symbol: self.symbols[&t.2].clone(),
                            bid: level((t.4, t.5)),
                            ask: level((t.6, t.7)),
                            updated_at: convert::seconds(t.1.0)?,
                        }));
                    }
                }
            }
            "market_update" => {
                let (market, stats): (String, WsMarketStats) = decode(params)?;
                if self.tickers.contains(&market) && stats.period == 86_400 {
                    let symbol = &self.symbols[&market];
                    out.events
                        .push(MarketEvent::Ticker(convert::ticker(symbol, &stats, now)));
                }
            }
            _ => {}
        }
        Ok(out)
    }

    fn candle(&mut self, c: &WsCandle, out: &mut Outcome) {
        let Some(state) = self.kline.as_mut().filter(|k| k.local == c.7) else {
            return;
        };
        let symbol = &self.symbols[&c.7];
        let next = convert::ws_kline(symbol, state.interval, c, false);
        match &state.forming {
            Some(k) if next.start_time < k.start_time => return,
            Some(k) if next.start_time > k.start_time => {
                let mut closed = k.clone();
                closed.closed = true;
                let flats = kline::flat_between(&closed, next.start_time);
                out.events.push(MarketEvent::KLine(closed));
                out.events.extend(flats.into_iter().map(MarketEvent::KLine));
            }
            _ => {}
        }
        state.forming = Some(next.clone());
        out.events.push(MarketEvent::KLine(next));
    }

    fn depth(
        &mut self,
        full: bool,
        d: &WsDepth,
        market: &str,
        now: Timestamp,
        out: &mut Outcome,
    ) -> Result<(), String> {
        let Some(state) = self.books.get_mut(market) else {
            return Ok(());
        };
        let event_time = convert::seconds(d.event_time.unwrap_or(d.timestamp).0)?;
        if full || d.past_update_id.is_none() {
            // The first message, or a keepalive after 10 s without a delta.
            state.book.snapshot(&d.bids, &d.asks);
            state.last_update = Some(d.update_id);
            state.waiting = None;
            out.events
                .push(MarketEvent::Book(BookUpdate::Snapshot(BookLevels {
                    symbol: state.symbol.clone(),
                    bids: state.book.bids().map(level).collect(),
                    asks: state.book.asks().map(level).collect(),
                    update_id: d.update_id,
                    event_time,
                })));
            return Ok(());
        }
        let Some(last) = state.last_update else {
            // Waiting for the snapshot of a resubscription.
            return Ok(());
        };
        if d.past_update_id != Some(last) {
            tracing::warn!(
                symbol = %state.symbol,
                expected = last,
                past_update_id = ?d.past_update_id,
                "WhiteBIT depth gap; resubscribing"
            );
            state.last_update = None;
            state.waiting = Some((now, 1));
            state.book.clear();
            out.events.push(MarketEvent::Book(BookUpdate::Stale {
                symbol: state.symbol.clone(),
            }));
            out.resubscribe.push(market.to_owned());
            return Ok(());
        }
        state.last_update = Some(d.update_id);
        let changes = state.book.update(&d.bids, &d.asks);
        if changes.is_empty() {
            return Ok(());
        }
        out.events
            .push(MarketEvent::Book(BookUpdate::Delta(BookLevels {
                symbol: state.symbol.clone(),
                bids: changes.bids.into_iter().map(level).collect(),
                asks: changes.asks.into_iter().map(level).collect(),
                update_id: d.update_id,
                event_time,
            })));
        Ok(())
    }
}

fn level((price, quantity): (Decimal, Decimal)) -> PriceLevel {
    PriceLevel {
        price: Price::new(price),
        quantity: Quantity::new(quantity),
    }
}

fn decode<T: DeserializeOwned>(params: &str) -> Result<T, String> {
    serde_json::from_str(params).map_err(|e| e.to_string())
}

pub(crate) async fn run_market_stream(url: &str, subs: Vec<(Subscription, Pair)>, sink: EventSink) {
    let connections = plan(&subs);
    if connections.is_empty() {
        return;
    }
    let sink = &sink;
    join_all(connections.iter().map(|connection| async move {
        let mut books: Vec<Symbol> = connection
            .state
            .books
            .values()
            .map(|b| b.symbol.clone())
            .collect();
        books.sort();
        reconnect_books("whitebit-market", sink, &books, move || {
            market_connection(url, connection, sink)
        })
        .await;
    }))
    .await;
}

async fn market_connection(
    url: &str,
    connection: &Connection,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut state = connection.state.clone();
    let mut ws = WsConnection::connect(url, options()).await?;
    for request in &connection.requests {
        ws.send_json(request).await?;
    }
    loop {
        let text = ws.recv(sink).await?;
        let out = match state.parse(&text, Timestamp::now()) {
            Ok(out) => out,
            Err(e) => {
                tracing::warn!(error = %e, message = %text, "bad WhiteBIT market message");
                continue;
            }
        };
        if let Some(failure) = &out.failure {
            tracing::error!(session = %sink.session(), "WhiteBIT request failed: {failure}");
        }
        if out.acks > 0 && !ws.is_connected() && state.subscribed() {
            tracing::info!(session = %sink.session(), "whitebit market stream subscribed");
            ws.mark_connected(sink).await?;
        }
        for event in out.events {
            sink.market(event).await?;
        }
        // Checked on every message: the first connection always has some
        // (24h statistics every second, pongs every 15 s).
        let overdue = state.overdue(Timestamp::now());
        if let Some(symbol) = overdue.give_up {
            return Err(ws.error(format!(
                "no WhiteBIT depth snapshot for {symbol} after {SNAPSHOT_TRIES} subscribes"
            )));
        }
        for market in &overdue.resubscribe {
            tracing::warn!(session = %sink.session(), %market, "no WhiteBIT depth snapshot yet; subscribing again");
        }
        for market in out.resubscribe.iter().chain(&overdue.resubscribe) {
            for request in state.depth_resubscribe(market) {
                ws.send_json(&request).await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn pair(local: &str) -> Pair {
        Pair {
            symbol: Symbol::new(local.replace('_', "")),
            local: local.into(),
        }
    }

    fn btc() -> Symbol {
        Symbol::new("BTCUSDT")
    }

    fn one(subs: Vec<Subscription>) -> MarketState {
        let subs: Vec<_> = subs.into_iter().map(|s| (s, pair("BTC_USDT"))).collect();
        let mut connections = plan(&subs);
        assert_eq!(connections.len(), 1);
        connections.remove(0).state
    }

    const T0: Timestamp = Timestamp::from_millis(0);

    #[test]
    fn klines_get_a_connection_each_and_the_rest_rides_on_the_first() {
        let subs = vec![
            (
                Subscription::KLine {
                    symbol: btc(),
                    interval: Interval::M1,
                },
                pair("BTC_USDT"),
            ),
            (
                Subscription::KLine {
                    symbol: Symbol::new("ETHUSDT"),
                    interval: Interval::H1,
                },
                pair("ETH_USDT"),
            ),
            (Subscription::Trade { symbol: btc() }, pair("BTC_USDT")),
            (Subscription::Ticker { symbol: btc() }, pair("BTC_USDT")),
            (Subscription::BookTicker { symbol: btc() }, pair("BTC_USDT")),
            (Subscription::Depth { symbol: btc() }, pair("BTC_USDT")),
            (
                Subscription::Depth {
                    symbol: Symbol::new("ETHUSDT"),
                },
                pair("ETH_USDT"),
            ),
        ];
        let connections = plan(&subs);
        let requests: Vec<Vec<String>> = connections
            .iter()
            .map(|c| c.requests.iter().map(|r| r.to_string()).collect())
            .collect();
        assert_eq!(
            requests,
            vec![
                vec![
                    r#"{"id":1,"method":"candles_subscribe","params":["BTC_USDT",60]}"#,
                    r#"{"id":2,"method":"trades_subscribe","params":["BTC_USDT"]}"#,
                    r#"{"id":3,"method":"market_subscribe","params":["BTC_USDT"]}"#,
                    r#"{"id":4,"method":"bookTicker_subscribe","params":["BTC_USDT"]}"#,
                    r#"{"id":5,"method":"depth_subscribe","params":["BTC_USDT",100,"0",true]}"#,
                    r#"{"id":6,"method":"depth_subscribe","params":["ETH_USDT",100,"0",true]}"#,
                ],
                vec![r#"{"id":1,"method":"candles_subscribe","params":["ETH_USDT",3600]}"#],
            ]
        );
        assert!(plan(&[]).is_empty());
    }

    #[test]
    fn trades_take_a_hundred_markets_per_connection() {
        let subs: Vec<_> = (0..150)
            .map(|i| {
                let p = pair(&format!("C{i}_USDT"));
                (
                    Subscription::Trade {
                        symbol: p.symbol.clone(),
                    },
                    p,
                )
            })
            .collect();
        let connections = plan(&subs);
        let sizes: Vec<usize> = connections
            .iter()
            .map(|c| c.requests[0]["params"].as_array().unwrap().len())
            .collect();
        assert_eq!(sizes, vec![100, 50]);
    }

    #[test]
    fn acks_failures_and_pongs() {
        let mut s = one(vec![
            Subscription::Trade { symbol: btc() },
            Subscription::Ticker { symbol: btc() },
        ]);
        let ok = r#"{"error": null, "result": {"status": "success"}, "id": 1}"#;
        let out = s.parse(ok, T0).unwrap();
        assert_eq!((out.acks, out.failure), (1, None));
        assert!(!s.subscribed());
        let bad = r#"{"error": {"code": 9, "message": "market NOPE_USDT does not exist"}, "result": null, "id": 2}"#;
        let out = s.parse(bad, T0).unwrap();
        assert_eq!(out.acks, 1);
        assert_eq!(
            out.failure.unwrap(),
            r#"market_subscribe ["BTC_USDT"]: market NOPE_USDT does not exist (code 9)"#
        );
        assert!(s.subscribed());
        let pong = r#"{"error": null, "result": "pong", "id": 0}"#;
        assert_eq!(s.parse(pong, T0).unwrap(), Outcome::default());
    }

    fn candle(start: i64, close: &str) -> String {
        format!(
            r#"{{"method": "candles_update", "params": [[{start}, "1.0", "{close}", "2.0", "0.5", "4.0", "5.0", "BTC_USDT"]], "id": null}}"#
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
    fn candles_close_when_the_next_starts_and_gaps_are_flat() {
        let mut s = one(vec![Subscription::KLine {
            symbol: btc(),
            interval: Interval::M1,
        }]);
        assert_eq!(
            klines(&s.parse(&candle(60, "1.1"), T0).unwrap()),
            vec![(60, false, dec!(1.1))]
        );
        assert_eq!(
            klines(&s.parse(&candle(60, "1.2"), T0).unwrap()),
            vec![(60, false, dec!(1.2))]
        );
        assert_eq!(
            klines(&s.parse(&candle(120, "1.3"), T0).unwrap()),
            vec![(60, true, dec!(1.2)), (120, false, dec!(1.3))]
        );
        // A late update of a closed candle is dropped.
        assert!(s.parse(&candle(60, "9"), T0).unwrap().events.is_empty());
        // Minutes skipped come as flat candles at the last close.
        let out = s.parse(&candle(300, "1.6"), T0).unwrap();
        assert_eq!(
            klines(&out),
            vec![
                (120, true, dec!(1.3)),
                (180, true, dec!(1.3)),
                (240, true, dec!(1.3)),
                (300, false, dec!(1.6)),
            ]
        );
        let MarketEvent::KLine(flat) = &out.events[1] else {
            unreachable!()
        };
        assert_eq!(
            (flat.open.get(), flat.high.get(), flat.volume.get()),
            (dec!(1.3), dec!(1.3), dec!(0))
        );
        let MarketEvent::KLine(k) = &out.events[3] else {
            unreachable!()
        };
        assert_eq!(
            (
                k.open.get(),
                k.high.get(),
                k.low.get(),
                k.quote_volume.get()
            ),
            (dec!(1.0), dec!(2.0), dec!(0.5), dec!(5.0))
        );
    }

    const TRADES: &str = r#"{"method": "trades_update", "params": ["BTC_USDT", [{"id": 3, "time": 1798124533.381959, "price": "49062.09", "amount": "0.034383", "type": "sell", "rpi": false}, {"id": 2, "time": 1798124533.3808889, "price": "49064.38", "amount": "0.027312", "type": "buy", "rpi": false}]], "id": null}"#;

    #[test]
    fn the_trade_replay_is_dropped_and_trades_go_oldest_first() {
        let mut s = one(vec![Subscription::Trade { symbol: btc() }]);
        assert!(s.parse(TRADES, T0).unwrap().events.is_empty());
        let out = s.parse(TRADES, T0).unwrap();
        let trades: Vec<_> = out
            .events
            .iter()
            .map(|e| match e {
                MarketEvent::Trade(t) => (t.trade_id.as_str().to_owned(), t.taker_side),
                other => panic!("{other:?}"),
            })
            .collect();
        use arrakis_types::Side;
        assert_eq!(
            trades,
            vec![("2".to_owned(), Side::Buy), ("3".to_owned(), Side::Sell)]
        );
        let other = TRADES.replace("BTC_USDT", "ETH_USDT");
        assert!(s.parse(&other, T0).unwrap().events.is_empty());
    }

    #[test]
    fn tickers_and_book_tickers() {
        let mut s = one(vec![
            Subscription::Ticker { symbol: btc() },
            Subscription::BookTicker { symbol: btc() },
        ]);
        let stats = r#"{"method": "market_update", "params": ["BTC_USDT", {"open": "46827.73", "close": "49062.09", "high": "49174.21", "low": "46132.31", "volume": "4876.778846", "deal": "232210452.85274986", "last": "49062.09", "period": 86400}], "id": null}"#;
        let out = s.parse(stats, Timestamp::from_millis(86_400_007)).unwrap();
        let [MarketEvent::Ticker(t)] = out.events.as_slice() else {
            panic!("{out:?}")
        };
        assert_eq!(
            (t.open.get(), t.last.get(), t.volume.get()),
            (dec!(46827.73), dec!(49062.09), dec!(4876.778846))
        );
        assert_eq!(t.window_start.as_millis(), 7);
        let top = r#"{"method": "bookTicker_update", "params": [[1798124538.358494, 1798124538.4449029, "BTC_USDT", 16485308529, "49067.98", "0.021409", "49067.99", "0.5"]], "id": null}"#;
        let out = s.parse(top, T0).unwrap();
        let [MarketEvent::BookTicker(b)] = out.events.as_slice() else {
            panic!("{out:?}")
        };
        assert_eq!(
            (b.bid.price.get(), b.ask.price.get(), b.ask.quantity.get()),
            (dec!(49067.98), dec!(49067.99), dec!(0.5))
        );
        assert_eq!(b.updated_at.as_millis(), 1798124538444);
    }

    fn depth(full: bool, update: u64, past: Option<u64>, asks: &str, bids: &str) -> String {
        let past = past.map_or(String::new(), |p| format!(r#""past_update_id": {p}, "#));
        format!(
            r#"{{"method": "depth_update", "params": [{full}, {{"timestamp": 1798124550.636577, "update_id": {update}, {past}"asks": {asks}, "bids": {bids}, "event_time": 1798124550.696085}}, "BTC_USDT"], "id": null}}"#
        )
    }

    fn levels(levels: &[PriceLevel]) -> Vec<(Decimal, Decimal)> {
        levels
            .iter()
            .map(|l| (l.price.get(), l.quantity.get()))
            .collect()
    }

    #[test]
    fn books_snapshot_then_chained_deltas() {
        let mut s = one(vec![Subscription::Depth { symbol: btc() }]);
        let snap = depth(
            true,
            10,
            None,
            r#"[["101", "1"], ["102", "2"]]"#,
            r#"[["99", "1"], ["98", "2"]]"#,
        );
        let out = s.parse(&snap, T0).unwrap();
        let [MarketEvent::Book(BookUpdate::Snapshot(b))] = out.events.as_slice() else {
            panic!("{out:?}")
        };
        assert_eq!(
            (
                b.bids.len(),
                b.asks.len(),
                b.update_id,
                b.event_time.as_millis()
            ),
            (2, 2, 10, 1798124550696)
        );
        assert_eq!(b.bids[0].price.get(), dec!(99));
        let delta = depth(
            false,
            12,
            Some(10),
            r#"[["101", "0"]]"#,
            r#"[["99.5", "3"]]"#,
        );
        let out = s.parse(&delta, T0).unwrap();
        let [MarketEvent::Book(BookUpdate::Delta(d))] = out.events.as_slice() else {
            panic!("{out:?}")
        };
        assert_eq!(d.update_id, 12);
        assert_eq!(levels(&d.asks), vec![(dec!(101), dec!(0))]);
        assert_eq!(levels(&d.bids), vec![(dec!(99.5), dec!(3))]);
        // A keepalive snapshot (update id jumps) resets the book.
        let keepalive = depth(true, 40, None, r#"[["103", "1"]]"#, r#"[["97", "1"]]"#);
        let out = s.parse(&keepalive, T0).unwrap();
        let [MarketEvent::Book(BookUpdate::Snapshot(b))] = out.events.as_slice() else {
            panic!("{out:?}")
        };
        assert_eq!(
            (levels(&b.asks), b.update_id),
            (vec![(dec!(103), dec!(1))], 40)
        );
        let next = depth(false, 41, Some(40), r#"[["104", "1"]]"#, "[]");
        assert!(matches!(
            s.parse(&next, T0).unwrap().events.as_slice(),
            [MarketEvent::Book(BookUpdate::Delta(_))]
        ));
    }

    #[test]
    fn a_gap_goes_stale_and_resubscribes() {
        let mut s = one(vec![Subscription::Depth { symbol: btc() }]);
        s.parse(
            &depth(true, 10, None, r#"[["101", "1"]]"#, r#"[["99", "1"]]"#),
            T0,
        )
        .unwrap();
        let skipped = depth(false, 14, Some(12), r#"[["101", "2"]]"#, "[]");
        let out = s.parse(&skipped, T0).unwrap();
        assert_eq!(
            out.events,
            vec![MarketEvent::Book(BookUpdate::Stale { symbol: btc() })]
        );
        assert_eq!(out.resubscribe, vec!["BTC_USDT".to_owned()]);
        let [unsub, sub] = s.depth_resubscribe("BTC_USDT");
        assert_eq!(
            (unsub.to_string(), sub.to_string()),
            (
                r#"{"id":2,"method":"depth_unsubscribe","params":["BTC_USDT"]}"#.to_owned(),
                r#"{"id":3,"method":"depth_subscribe","params":["BTC_USDT",100,"0",true]}"#
                    .to_owned()
            )
        );
        // Their answers are not subscribe acks.
        let ok = r#"{"error": null, "result": {"status": "success"}, "id": 3}"#;
        assert_eq!(s.parse(ok, T0).unwrap().acks, 0);
        // Deltas wait for the new snapshot.
        let late = depth(false, 15, Some(14), r#"[["101", "3"]]"#, "[]");
        assert!(s.parse(&late, T0).unwrap().events.is_empty());
        let out = s
            .parse(&depth(true, 20, None, r#"[["101", "1"]]"#, "[]"), T0)
            .unwrap();
        assert!(matches!(
            out.events.as_slice(),
            [MarketEvent::Book(BookUpdate::Snapshot(_))]
        ));
    }

    #[test]
    fn a_refused_resubscription_is_asked_again_then_the_connection_given_up() {
        let at = |s: i64| Timestamp::from_millis(T0.as_millis() + s * 1000);
        let mut s = one(vec![Subscription::Depth { symbol: btc() }]);
        // The first snapshot is overdue too: the clock starts when first seen.
        assert_eq!(s.overdue(at(0)), Overdue::default());
        s.parse(&depth(true, 10, None, r#"[["101", "1"]]"#, "[]"), at(1))
            .unwrap();
        assert_eq!(s.overdue(at(30)), Overdue::default());

        let gap = depth(false, 14, Some(12), r#"[["101", "2"]]"#, "[]");
        assert_eq!(s.parse(&gap, at(100)).unwrap().resubscribe, ["BTC_USDT"]);
        let [_, sub] = s.depth_resubscribe("BTC_USDT");
        let refused = format!(
            r#"{{"error": {{"message": "internal error", "code": 2}}, "result": null, "id": {}}}"#,
            sub["id"]
        );
        let failure = s.parse(&refused, at(100)).unwrap().failure.unwrap();
        assert!(
            failure.starts_with("depth_subscribe [\"BTC_USDT\""),
            "{failure}"
        );

        // Asked again 10, 20, 40, 60 s apart, then given up.
        let mut t = 100;
        for wait in [10, 20, 40, 60] {
            assert_eq!(s.overdue(at(t + wait - 1)), Overdue::default());
            t += wait;
            assert_eq!(s.overdue(at(t)).resubscribe, ["BTC_USDT"]);
        }
        assert_eq!(s.overdue(at(t + 60)).give_up.as_deref(), Some("BTCUSDT"));

        // A snapshot in time stops the asking.
        let mut s = one(vec![Subscription::Depth { symbol: btc() }]);
        s.parse(&depth(true, 10, None, "[]", "[]"), at(0)).unwrap();
        s.parse(&gap, at(1)).unwrap();
        s.parse(&depth(true, 20, None, "[]", "[]"), at(5)).unwrap();
        assert_eq!(s.overdue(at(100)), Overdue::default());
    }

    #[test]
    fn deltas_past_the_depth_truncate() {
        let mut s = one(vec![Subscription::Depth { symbol: btc() }]);
        let asks: Vec<String> = (0..100)
            .map(|i| format!(r#"["{}", "1"]"#, 200 + i))
            .collect();
        let snap = depth(true, 1, None, &format!("[{}]", asks.join(",")), "[]");
        s.parse(&snap, T0).unwrap();
        let out = s
            .parse(&depth(false, 2, Some(1), r#"[["199", "1"]]"#, "[]"), T0)
            .unwrap();
        let [MarketEvent::Book(BookUpdate::Delta(d))] = out.events.as_slice() else {
            panic!("{out:?}")
        };
        assert_eq!(
            levels(&d.asks),
            vec![(dec!(199), dec!(1)), (dec!(299), dec!(0))]
        );
    }
}
