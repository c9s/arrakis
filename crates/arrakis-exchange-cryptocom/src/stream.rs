//! Crypto.com market stream (`wss://stream.crypto.com/exchange/v1/market`):
//! channels `candlestick.{tf}.{inst}`, `trade.{inst}`, `ticker.{inst}` and
//! `book.{inst}.50` on one connection.
//!
//! - The docs ask clients to wait a second after connecting before sending
//!   requests (requests sent earlier may be rate limited), and to answer
//!   the server's `public/heartbeat` (every 30 s) with
//!   `public/respond-heartbeat` carrying its id, or be disconnected.
//! - Requests are `{"id", "method": "subscribe", "params": {"channels":
//!   [...]}, "nonce"}`. Each channel is answered once with the request's
//!   id: `book` with a bare acknowledgement, the others with their first
//!   data (a candle history, the recent trades, the ticker). Pushed data
//!   has id -1.
//! - `candlestick` never marks a candle closed: the previous one is closed
//!   when the next one starts. Unlike Kraken's, the stream sends minutes
//!   without trades as flat candles; [`kline::flat_between`] only guards
//!   against holes. The subscription's answer carries the last 300 candles,
//!   the newest forming.
//! - `trade`: the subscription's answer is the recent trades (newest
//!   first); they are skipped, being history rather than live trades.
//! - `book` (`SNAPSHOT_AND_UPDATE`, 10 ms) is kept locally ([`LocalBook`])
//!   and checked by update id; on a gap the book goes stale and the channel
//!   is resubscribed for a fresh snapshot. Book tickers are the top of
//!   that book, which moves every 10 ms, rather than the `ticker` channel's
//!   best bid and ask, published only about every 300 ms.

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

use crate::book::{LocalBook, Skip};
use crate::convert;
use crate::model::{Candle, WsBook, WsMessage, WsTicker, WsTrade};

/// Levels per side of a book subscription: the most Crypto.com offers
/// (it serves 10 and 50; a larger depth is answered as 50).
pub(crate) const BOOK_DEPTH: usize = 50;

/// Book update interval in ms (10, 100 or 500).
const BOOK_UPDATE_MS: u32 = 10;

/// Channels per subscribe request.
const CHANNELS_PER_REQUEST: usize = 100;

/// How long the docs ask to wait after connecting before sending requests.
const SUBSCRIBE_DELAY: Duration = Duration::from_secs(1);

/// A spot pair resolved from the instrument list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Pair {
    pub symbol: Symbol,
    /// Crypto.com's name, `BTC_USDT`.
    pub local: String,
    pub quote: String,
    pub price_decimals: u32,
}

fn options() -> WsOptions {
    // The server sends a heartbeat every 30 s (answered in `parse`).
    WsOptions::new(Duration::from_secs(65), Heartbeat::Passive)
}

/// What one message produced.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Outcome {
    pub events: Vec<MarketEvent>,
    /// The channel a subscription answer was for, successful or not.
    pub acked: Option<String>,
    /// Why a subscription failed.
    pub failure: Option<String>,
    /// Book channels to resubscribe after a gap.
    pub resubscribe: Vec<String>,
    /// A message to send back (the heartbeat answer).
    pub reply: Option<Value>,
}

#[derive(Debug, Clone)]
struct BookState {
    symbol: Symbol,
    channel: String,
    book: LocalBook,
    depth: bool,
    top: bool,
    last_top: Option<(PriceLevel, PriceLevel)>,
}

#[derive(Debug, Clone)]
struct KLineState {
    symbol: Symbol,
    interval: Interval,
    /// The forming candle.
    current: Option<KLine>,
}

/// Per-connection state, built from the subscriptions.
#[derive(Debug, Clone, Default)]
pub(crate) struct MarketState {
    pairs: HashMap<String, Pair>,
    /// Keyed by channel (`candlestick.1m.BTC_USDT`).
    klines: HashMap<String, KLineState>,
    trades: HashSet<String>,
    tickers: HashSet<String>,
    /// Keyed by Crypto.com name.
    books: HashMap<String, BookState>,
}

impl MarketState {
    /// The state and the channels to subscribe, books last. Unsupported
    /// subscriptions are left out with an error each.
    pub(crate) fn new(subs: &[(Subscription, Pair)]) -> (Self, Vec<String>, Vec<String>) {
        let mut state = Self::default();
        let mut errors = Vec::new();
        let mut channels = Vec::new();
        let mut book_channels = Vec::new();
        for (sub, pair) in subs {
            let local = pair.local.clone();
            state.pairs.insert(local.clone(), pair.clone());
            match sub {
                Subscription::KLine { interval, .. } => match convert::timeframe(*interval) {
                    Ok(tf) => {
                        let channel = format!("candlestick.{tf}.{local}");
                        state.klines.insert(
                            channel.clone(),
                            KLineState {
                                symbol: pair.symbol.clone(),
                                interval: *interval,
                                current: None,
                            },
                        );
                        push_unique(&mut channels, channel);
                    }
                    Err(e) => errors.push(e.to_string()),
                },
                Subscription::Trade { .. } => {
                    state.trades.insert(local.clone());
                    push_unique(&mut channels, format!("trade.{local}"));
                }
                Subscription::Ticker { .. } => {
                    state.tickers.insert(local.clone());
                    push_unique(&mut channels, format!("ticker.{local}"));
                }
                Subscription::Depth { .. } | Subscription::BookTicker { .. } => {
                    let channel = book_channel(&local);
                    let book = state
                        .books
                        .entry(local.clone())
                        .or_insert_with(|| BookState {
                            symbol: pair.symbol.clone(),
                            channel: channel.clone(),
                            book: LocalBook::new(BOOK_DEPTH),
                            depth: false,
                            top: false,
                            last_top: None,
                        });
                    if matches!(sub, Subscription::Depth { .. }) {
                        book.depth = true;
                    } else {
                        book.top = true;
                    }
                    push_unique(&mut book_channels, channel);
                }
            }
        }
        channels.extend(book_channels);
        (state, channels, errors)
    }

    pub(crate) fn parse(&mut self, text: &str) -> Result<Outcome, String> {
        let msg: WsMessage<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let mut out = Outcome::default();
        let method = msg.method.unwrap_or_default();
        if method == "public/heartbeat" {
            out.reply = Some(json!({"id": msg.id, "method": "public/respond-heartbeat"}));
            return Ok(out);
        }
        if method != "subscribe" {
            return Ok(out);
        }
        // An answer to our request, not pushed data.
        let answer = msg.id != -1;
        let Some(result) = msg.result else {
            if answer {
                let channel = msg.channel.unwrap_or_default();
                if msg.code != 0 {
                    let message = msg.message.unwrap_or_default();
                    out.failure = Some(format!("{channel}: {} {message}", msg.code));
                }
                out.acked = Some(channel);
            }
            return Ok(out);
        };
        if answer {
            out.acked = Some(result.subscription.clone());
        }
        let data = result.data.get();
        let local = result.instrument_name.as_str();
        match result.channel {
            "candlestick" => {
                let mut rows: Vec<Candle> = rows(data)?;
                rows.sort_by_key(|c| c.t);
                self.candles(&result.subscription, &rows, answer, &mut out);
            }
            "trade" if !answer && self.trades.contains(local) => {
                let symbol = &self.pairs[local].symbol;
                let mut trades: Vec<WsTrade> = rows(data)?;
                // Newest first on the wire.
                trades.reverse();
                trades.sort_by_key(|t| t.t);
                for t in &trades {
                    out.events
                        .push(MarketEvent::Trade(convert::trade(symbol, t)?));
                }
            }
            "ticker" if self.tickers.contains(local) => {
                let pair = &self.pairs[local];
                for t in rows::<WsTicker>(data)? {
                    if let Some(t) =
                        convert::ticker(&pair.symbol, &pair.quote, pair.price_decimals, &t)
                    {
                        out.events.push(MarketEvent::Ticker(t));
                    }
                }
            }
            "book" | "book.update" => {
                let snapshot = result.channel == "book";
                for b in rows::<WsBook>(data)? {
                    self.book(local, &b, snapshot, &mut out);
                }
            }
            _ => {}
        }
        Ok(out)
    }

    /// Candles of one channel, oldest first. A subscription answer is the
    /// history: all but the newest closed.
    fn candles(&mut self, channel: &str, rows: &[Candle], history: bool, out: &mut Outcome) {
        let Some(state) = self.klines.get_mut(channel) else {
            return;
        };
        if history {
            let mut previous: Option<KLine> = None;
            for (i, row) in rows.iter().enumerate() {
                let forming = i + 1 == rows.len();
                let k = convert::kline(&state.symbol, state.interval, row, !forming);
                if let Some(prev) = &previous {
                    let flats = kline::flat_between(prev, k.start_time);
                    out.events.extend(flats.into_iter().map(MarketEvent::KLine));
                }
                previous = Some(k.clone());
                if forming {
                    state.current = Some(k.clone());
                }
                out.events.push(MarketEvent::KLine(k));
            }
            return;
        }
        for row in rows {
            let next = convert::kline(&state.symbol, state.interval, row, false);
            match &state.current {
                Some(k) if next.start_time < k.start_time => continue,
                Some(k) if next.start_time > k.start_time => {
                    let mut closed = k.clone();
                    closed.closed = true;
                    let flats = kline::flat_between(&closed, next.start_time);
                    out.events.push(MarketEvent::KLine(closed));
                    out.events.extend(flats.into_iter().map(MarketEvent::KLine));
                }
                _ => {}
            }
            state.current = Some(next.clone());
            out.events.push(MarketEvent::KLine(next));
        }
    }

    fn book(&mut self, local: &str, b: &WsBook, snapshot: bool, out: &mut Outcome) {
        let Some(state) = self.books.get_mut(local) else {
            return;
        };
        let event_time = Timestamp::from_millis(b.tt.unwrap_or(b.t));
        let changes = if snapshot {
            state.book.snapshot(&b.bids, &b.asks, b.u);
            None
        } else {
            let update = b.update.as_ref();
            let (bids, asks) = update.map_or((&[][..], &[][..]), |u| (&u.bids[..], &u.asks[..]));
            match state.book.update(bids, asks, b.u, b.pu.unwrap_or_default()) {
                Ok(changes) => Some(changes),
                // Waiting for the snapshot of a resubscription.
                Err(Skip::NotSynced) => return,
                Err(Skip::Gap { expected, previous }) => {
                    tracing::warn!(
                        symbol = %state.symbol, expected, previous,
                        "Crypto.com book update gap; resubscribing"
                    );
                    state.last_top = None;
                    if state.depth {
                        out.events.push(MarketEvent::Book(BookUpdate::Stale {
                            symbol: state.symbol.clone(),
                        }));
                    }
                    out.resubscribe.push(state.channel.clone());
                    return;
                }
            }
        };
        if state.depth {
            let update = match changes {
                None => BookUpdate::Snapshot(BookLevels {
                    symbol: state.symbol.clone(),
                    bids: state.book.bids().map(level).collect(),
                    asks: state.book.asks().map(level).collect(),
                    update_id: b.u,
                    event_time,
                }),
                Some(c) if c.bids.is_empty() && c.asks.is_empty() => return,
                Some(c) => BookUpdate::Delta(BookLevels {
                    symbol: state.symbol.clone(),
                    bids: c.bids.into_iter().map(level).collect(),
                    asks: c.asks.into_iter().map(level).collect(),
                    update_id: b.u,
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
    }
}

fn push_unique(list: &mut Vec<String>, channel: String) {
    if !list.contains(&channel) {
        list.push(channel);
    }
}

fn book_channel(local: &str) -> String {
    format!("book.{local}.{BOOK_DEPTH}")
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

/// A subscribe or unsubscribe request; book channels get the book options
/// (ignored for other channels).
pub(crate) fn request(id: u64, method: &str, channels: &[String], nonce: Timestamp) -> Value {
    let mut params = json!({ "channels": channels });
    if method == "subscribe" && channels.iter().any(|c| c.starts_with("book.")) {
        params["book_subscription_type"] = json!("SNAPSHOT_AND_UPDATE");
        params["book_update_frequency"] = json!(BOOK_UPDATE_MS);
    }
    json!({"id": id, "method": method, "params": params, "nonce": nonce.as_millis()})
}

pub(crate) async fn run_market_stream(url: &str, subs: Vec<(Subscription, Pair)>, sink: EventSink) {
    let (state, channels, errors) = MarketState::new(&subs);
    for e in errors {
        tracing::error!(session = %sink.session(), error = %e, "not subscribed");
    }
    if channels.is_empty() {
        return;
    }
    let (state, channels, sink) = (&state, &channels, &sink);
    let books = depth_symbols(subs.iter().map(|(s, _)| s));
    reconnect_books("cryptocom-market", sink, &books, move || {
        market_connection(url, channels, state.clone(), sink)
    })
    .await;
}

async fn market_connection(
    url: &str,
    channels: &[String],
    mut state: MarketState,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    tokio::select! {
        () = tokio::time::sleep(SUBSCRIBE_DELAY) => {}
        () = sink.closed() => return Err(StreamError::SinkClosed),
    }
    let mut next_id = 1;
    for chunk in channels.chunks(CHANNELS_PER_REQUEST) {
        ws.send_json(&request(next_id, "subscribe", chunk, Timestamp::now()))
            .await?;
        next_id += 1;
    }
    let mut acked = HashSet::new();
    loop {
        let text = ws.recv(sink).await?;
        let out = match state.parse(&text) {
            Ok(out) => out,
            Err(e) => {
                tracing::warn!(error = %e, message = %text, "bad Crypto.com market message");
                continue;
            }
        };
        if let Some(reply) = &out.reply {
            ws.send_json(reply).await?;
        }
        if let Some(failure) = &out.failure {
            tracing::error!(session = %sink.session(), "Crypto.com subscription failed: {failure}");
        }
        if let Some(channel) = out.acked
            && !ws.is_connected()
        {
            acked.insert(channel);
            if acked.len() >= channels.len() {
                tracing::info!(session = %sink.session(), "cryptocom market stream subscribed");
                ws.mark_connected(sink).await?;
            }
        }
        for event in out.events {
            sink.market(event).await?;
        }
        if !out.resubscribe.is_empty() {
            let now = Timestamp::now();
            ws.send_json(&request(next_id, "unsubscribe", &out.resubscribe, now))
                .await?;
            ws.send_json(&request(next_id + 1, "subscribe", &out.resubscribe, now))
                .await?;
            next_id += 2;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn pair() -> Pair {
        Pair {
            symbol: Symbol::new("BTCUSDT"),
            local: "BTC_USDT".into(),
            quote: "USDT".into(),
            price_decimals: 2,
        }
    }

    fn sym() -> Symbol {
        Symbol::new("BTCUSDT")
    }

    fn state(subs: Vec<Subscription>) -> (MarketState, Vec<String>) {
        let subs: Vec<_> = subs.into_iter().map(|s| (s, pair())).collect();
        let (state, channels, errors) = MarketState::new(&subs);
        assert!(errors.is_empty(), "{errors:?}");
        (state, channels)
    }

    #[test]
    fn channels_and_requests() {
        let (_, channels) = state(vec![
            Subscription::Depth { symbol: sym() },
            Subscription::KLine {
                symbol: sym(),
                interval: Interval::M1,
            },
            Subscription::Trade { symbol: sym() },
            Subscription::Ticker { symbol: sym() },
            Subscription::BookTicker { symbol: sym() },
        ]);
        assert_eq!(
            channels,
            vec![
                "candlestick.1m.BTC_USDT",
                "trade.BTC_USDT",
                "ticker.BTC_USDT",
                "book.BTC_USDT.50"
            ]
        );
        let r = request(3, "subscribe", &channels, Timestamp::from_millis(7));
        assert_eq!(r["id"], 3);
        assert_eq!(r["nonce"], 7);
        assert_eq!(r["params"]["channels"].as_array().unwrap().len(), 4);
        assert_eq!(r["params"]["book_subscription_type"], "SNAPSHOT_AND_UPDATE");
        assert_eq!(r["params"]["book_update_frequency"], 10);
        let r = request(4, "unsubscribe", &channels[3..], Timestamp::from_millis(7));
        assert_eq!(r["method"], "unsubscribe");
        assert!(r["params"].get("book_subscription_type").is_none());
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
        let (_, channels, errors) = MarketState::new(&subs);
        assert!(channels.is_empty());
        assert_eq!(errors.len(), 1);
    }

    #[test]
    fn heartbeats_are_answered() {
        let (mut s, _) = state(vec![Subscription::Trade { symbol: sym() }]);
        let out = s
            .parse(r#"{"id":1798124756029,"method":"public/heartbeat","code":0}"#)
            .unwrap();
        assert_eq!(
            out.reply,
            Some(json!({"id": 1798124756029_i64, "method": "public/respond-heartbeat"}))
        );
        assert!(out.events.is_empty() && out.acked.is_none());
    }

    #[test]
    fn acks_and_failures() {
        let (mut s, _) = state(vec![Subscription::Depth { symbol: sym() }]);
        let ok = r#"{"id":1,"method":"subscribe","code":0,"channel":"book.BTC_USDT.50"}"#;
        let out = s.parse(ok).unwrap();
        assert_eq!(
            (out.acked.as_deref(), out.failure),
            (Some("book.BTC_USDT.50"), None)
        );
        let bad = r#"{"id":1,"method":"subscribe","code":40003,"channel":"book.NOPE_USDT.50","message":"Invalid depth"}"#;
        let out = s.parse(bad).unwrap();
        assert_eq!(out.acked.as_deref(), Some("book.NOPE_USDT.50"));
        assert_eq!(
            out.failure.unwrap(),
            "book.NOPE_USDT.50: 40003 Invalid depth"
        );
        let unsub = r#"{"id":5,"method":"unsubscribe","code":0}"#;
        assert_eq!(s.parse(unsub).unwrap(), Outcome::default());
    }

    fn candles(id: i64, rows: &[(i64, &str, &str)]) -> String {
        let data: Vec<String> = rows
            .iter()
            .map(|(minute, close, volume)| {
                format!(
                    r#"{{"o":"1.0","h":"2.0","l":"0.5","c":"{close}","v":"{volume}","t":{},"ut":1}}"#,
                    minute * 60_000
                )
            })
            .collect();
        format!(
            r#"{{"id":{id},"method":"subscribe","code":0,"result":{{"instrument_name":"BTC_USDT","subscription":"candlestick.1m.BTC_USDT","channel":"candlestick","interval":"1m","data":[{}]}}}}"#,
            data.join(",")
        )
    }

    fn klines(out: &Outcome) -> Vec<(i64, bool, Decimal)> {
        out.events
            .iter()
            .map(|e| match e {
                MarketEvent::KLine(k) => {
                    (k.start_time.as_millis() / 60_000, k.closed, k.close.get())
                }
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
        let out = s
            .parse(&candles(1, &[(1, "1.1", "1"), (0, "1.0", "1")]))
            .unwrap();
        assert_eq!(out.acked.as_deref(), Some("candlestick.1m.BTC_USDT"));
        assert_eq!(
            klines(&out),
            vec![(0, true, dec!(1.0)), (1, false, dec!(1.1))]
        );
        let same = candles(-1, &[(1, "1.2", "2")]);
        assert_eq!(
            klines(&s.parse(&same).unwrap()),
            vec![(1, false, dec!(1.2))]
        );
        let next = candles(-1, &[(2, "1.3", "1")]);
        assert_eq!(
            klines(&s.parse(&next).unwrap()),
            vec![(1, true, dec!(1.2)), (2, false, dec!(1.3))]
        );
        let late = candles(-1, &[(1, "9", "1")]);
        assert!(s.parse(&late).unwrap().events.is_empty());
    }

    #[test]
    fn skipped_minutes_come_as_flat_candles() {
        let (mut s, _) = state(vec![Subscription::KLine {
            symbol: sym(),
            interval: Interval::M1,
        }]);
        let out = s
            .parse(&candles(1, &[(0, "1.0", "1"), (3, "1.3", "1")]))
            .unwrap();
        assert_eq!(
            klines(&out),
            vec![
                (0, true, dec!(1.0)),
                (1, true, dec!(1.0)),
                (2, true, dec!(1.0)),
                (3, false, dec!(1.3)),
            ]
        );
        let out = s.parse(&candles(-1, &[(6, "1.6", "1")])).unwrap();
        assert_eq!(
            klines(&out),
            vec![
                (3, true, dec!(1.3)),
                (4, true, dec!(1.3)),
                (5, true, dec!(1.3)),
                (6, false, dec!(1.6)),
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
                flat.volume.get()
            ),
            (dec!(1.3), dec!(1.3), dec!(1.3), dec!(0))
        );
    }

    const TRADES: &str = r#"{"id":ID,"method":"subscribe","code":0,"result":{"instrument_name":"BTC_USDT","subscription":"trade.BTC_USDT","channel":"trade","data":[{"d":"1798124634870914229","t":1798124634870,"p":"49325.31","q":"0.05910","s":"SELL","i":"BTC_USDT","m":"4611686018703834972"},{"d":"1798124634865560252","t":1798124634865,"p":"49329.14","q":"0.05910","s":"BUY","i":"BTC_USDT","m":"4611686018703834971"}]}}"#;

    #[test]
    fn trades_skip_the_history_and_come_oldest_first() {
        let (mut s, _) = state(vec![Subscription::Trade { symbol: sym() }]);
        let history = s.parse(&TRADES.replace("ID", "1")).unwrap();
        assert_eq!(history.acked.as_deref(), Some("trade.BTC_USDT"));
        assert!(history.events.is_empty());
        let out = s.parse(&TRADES.replace("ID", "-1")).unwrap();
        let ids: Vec<_> = out
            .events
            .iter()
            .map(|e| match e {
                MarketEvent::Trade(t) => t.trade_id.as_str().to_owned(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(ids, vec!["1798124634865560252", "1798124634870914229"]);
        assert!(out.acked.is_none());
    }

    #[test]
    fn tickers() {
        let (mut s, _) = state(vec![Subscription::Ticker { symbol: sym() }]);
        let text = r#"{"id":-1,"method":"subscribe","code":0,"result":{"instrument_name":"BTC_USDT","subscription":"ticker.BTC_USDT","channel":"ticker","data":[{"h":"49352.56","l":"46127.28","a":"49325.31","c":"0.0531","b":"49301.14","bs":"0.10216","k":"49302.63","ks":"0.04402","i":"BTC_USDT","v":"574.6433","vv":"27305118.15","oi":"0","t":1798124635262}]}}"#;
        let out = s.parse(text).unwrap();
        let [MarketEvent::Ticker(t)] = out.events.as_slice() else {
            panic!("{out:?}")
        };
        assert_eq!(
            (t.last.get(), t.open.get(), t.updated_at.as_millis()),
            (dec!(49325.31), dec!(46838.20), 1798124635262)
        );
    }

    const SNAPSHOT: &str = r#"{"id":-1,"method":"subscribe","code":0,"result":{"instrument_name":"BTC_USDT","subscription":"book.BTC_USDT.50","channel":"book","depth":50,"data":[{"asks":[["49266.99","0.08465","1"],["49267.00","0.00005","1"],["49267.66","0.02320","1"]],"bids":[["49266.98","0.10000","1"],["49260.00","0.50000","2"]],"t":1798124679451,"tt":1798124679450,"u":408536680798048,"cs":1441864663}]}}"#;
    const UPDATE: &str = r#"{"id":-1,"method":"subscribe","code":0,"result":{"instrument_name":"BTC_USDT","subscription":"book.BTC_USDT.50","channel":"book.update","depth":50,"data":[{"update":{"asks":[["49267.66","0","0"],["49366.59","0.00297","1"]],"bids":[]},"t":1798124679461,"tt":1798124679451,"u":408536680894912,"pu":408536680798048,"cs":1241872957}]}}"#;
    const NEXT: &str = r#"{"id":-1,"method":"subscribe","code":0,"result":{"instrument_name":"BTC_USDT","subscription":"book.BTC_USDT.50","channel":"book.update","depth":50,"data":[{"update":{"asks":[],"bids":[["49266.99","0.2","1"]]},"t":1798124679471,"tt":1798124679464,"u":408536681058112,"pu":408536680894912,"cs":146019941}]}}"#;

    #[test]
    fn books_snapshot_then_deltas_and_top_of_book() {
        let (mut s, _) = state(vec![
            Subscription::Depth { symbol: sym() },
            Subscription::BookTicker { symbol: sym() },
        ]);
        let out = s.parse(SNAPSHOT).unwrap();
        let [
            MarketEvent::Book(BookUpdate::Snapshot(b)),
            MarketEvent::BookTicker(t),
        ] = out.events.as_slice()
        else {
            panic!("{out:?}")
        };
        assert_eq!(
            (
                b.bids.len(),
                b.asks.len(),
                b.update_id,
                b.event_time.as_millis()
            ),
            (2, 3, 408536680798048, 1798124679450)
        );
        assert_eq!(
            (t.bid.price.get(), t.ask.price.get()),
            (dec!(49266.98), dec!(49266.99))
        );
        // The top did not change: a delta only.
        let out = s.parse(UPDATE).unwrap();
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
            vec![(dec!(49267.66), dec!(0)), (dec!(49366.59), dec!(0.00297))]
        );
        assert_eq!(d.update_id, 408536680894912);
        // A new best bid: delta and book ticker.
        let out = s.parse(NEXT).unwrap();
        assert!(matches!(
            out.events.as_slice(),
            [
                MarketEvent::Book(BookUpdate::Delta(_)),
                MarketEvent::BookTicker(_)
            ]
        ));
    }

    #[test]
    fn a_gap_goes_stale_and_resubscribes() {
        let (mut s, _) = state(vec![Subscription::Depth { symbol: sym() }]);
        s.parse(SNAPSHOT).unwrap();
        // NEXT follows UPDATE, which is lost.
        let out = s.parse(NEXT).unwrap();
        assert_eq!(
            out.events,
            vec![MarketEvent::Book(BookUpdate::Stale { symbol: sym() })]
        );
        assert_eq!(out.resubscribe, vec!["book.BTC_USDT.50".to_owned()]);
        // Updates wait for the new snapshot.
        assert!(s.parse(UPDATE).unwrap().events.is_empty());
        let out = s.parse(SNAPSHOT).unwrap();
        assert!(matches!(
            out.events.as_slice(),
            [MarketEvent::Book(BookUpdate::Snapshot(_))]
        ));
        assert!(matches!(
            s.parse(UPDATE).unwrap().events.as_slice(),
            [MarketEvent::Book(BookUpdate::Delta(_))]
        ));
    }

    #[test]
    fn book_tickers_alone_emit_no_depth() {
        let (mut s, _) = state(vec![Subscription::BookTicker { symbol: sym() }]);
        let out = s.parse(SNAPSHOT).unwrap();
        assert!(matches!(
            out.events.as_slice(),
            [MarketEvent::BookTicker(_)]
        ));
        assert!(s.parse(UPDATE).unwrap().events.is_empty());
    }
}
