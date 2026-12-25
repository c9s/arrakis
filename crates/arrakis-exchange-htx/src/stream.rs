//! HTX market WebSocket streams.
//!
//! Two connections, as HTX splits them: `wss://api.huobi.pro/ws` for
//! klines, trades, best bid/offer and 24h tickers, and
//! `wss://api.huobi.pro/feed` for incremental order books (MBP). Both send
//! every message as a GZIP-compressed binary frame ([`decode_frame`]) and
//! ping with `{"ping": n}` every 5 s; the client answers `{"pong": n}` or
//! is dropped after two unanswered pings.
//!
//! Requests are `{"sub": "market.btcusdt.kline.1min", "id": ...}`, each
//! acknowledged (`{"id", "status": "ok", "subbed"}`) or refused
//! (`{"id", "status": "error", "err-msg"}`); pushes are `{"ch", "ts",
//! "tick"}`.
//!
//! - `kline.1min` pushes the forming candle on every change, and a flat one
//!   when a minute starts without trades. The previous candle is closed
//!   when the next starts; skipped intervals are filled flat
//!   ([`kline::flat_between`]) in case one is ever left out.
//! - `trade.detail` batches trades newest first; they are sent oldest first.
//! - `mbp.400` sends changed levels every 100 ms, chained by `seqNum` /
//!   `prevSeqNum`; the full book is the answer to a `req` on the same
//!   channel. [`DiffBooks`] (`Chain::PrevId`) buffers updates until the
//!   full book bridges them and goes stale on a broken chain. The full book
//!   is asked for a second after the update that needs it: HTX's answer
//!   lags the updates.

use std::collections::HashMap;
use std::io::Read;
use std::time::Duration;

use arrakis_exchange::depth_symbols;
use arrakis_exchange::diff_book::{Chain, DepthDiff, DiffBooks, Step};
use arrakis_exchange::reconnect_books;
use arrakis_exchange::{
    EventSink, Heartbeat, StreamError, WsConnection, WsFrame, WsOptions, kline, reconnect_loop,
};
use arrakis_types::{ExchangeError, Interval, KLine, MarketEvent, Subscription, Symbol, Timestamp};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::convert;
use crate::model::{Candle, WsBbo, WsDetail, WsMbp, WsMessage, WsTrades};

/// Levels of the incremental book (HTX offers 5, 20, 150 and 400): the
/// most.
pub(crate) const BOOK_DEPTH: usize = 400;

/// The `id` prefix of full book requests, telling their answers (and
/// failures) from subscription acknowledgements.
const REQ_PREFIX: &str = "req:";

/// The least wait before requesting a full book. HTX answers a `req` with
/// a book a few hundred milliseconds behind the updates, so one asked for
/// at the first update is older than it (and would be asked for again).
const REQ_DELAY: Duration = Duration::from_secs(1);

fn options() -> WsOptions {
    // HTX pings every 5 s and we answer; a silent connection is dead.
    WsOptions::new(Duration::from_secs(30), Heartbeat::Passive)
}

/// The text of a frame: GZIP-decoded if binary (HTX sends nothing else).
pub(crate) fn decode_frame(frame: WsFrame) -> Result<String, String> {
    match frame {
        WsFrame::Text(text) => Ok(text),
        WsFrame::Binary(bytes) => {
            let mut text = String::new();
            flate2::read::GzDecoder::new(bytes.as_slice())
                .read_to_string(&mut text)
                .map_err(|e| format!("bad GZIP frame: {e}"))?;
            Ok(text)
        }
    }
}

/// What one message produced.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Outcome {
    pub events: Vec<MarketEvent>,
    /// Answer `{"pong": n}`.
    pub pong: Option<u64>,
    /// Subscription acknowledgements, successful or not.
    pub acks: usize,
    /// Why a subscription failed.
    pub failure: Option<String>,
    /// Full books to request (channel names), after the delay.
    pub fetch: Vec<(String, Duration)>,
}

/// A message, with what every connection handles alike handled: pings,
/// acknowledgements and refusals.
enum Message<'a> {
    Handled(Outcome),
    /// A refused `req` for this channel.
    ReqFailed {
        channel: String,
        error: String,
    },
    /// The answer to a `req`.
    Reply {
        channel: &'a str,
        ts: Timestamp,
        data: &'a str,
    },
    Push {
        channel: &'a str,
        ts: Timestamp,
        tick: &'a str,
    },
}

fn message<'a>(msg: WsMessage<'a>, now: Timestamp) -> Message<'a> {
    let mut out = Outcome::default();
    if let Some(ping) = msg.ping {
        out.pong = Some(ping);
        return Message::Handled(out);
    }
    let ts = msg.ts.map_or(now, Timestamp::from_millis);
    if msg.status == Some("error") {
        let error = format!(
            "{}: {}",
            msg.err_code.as_deref().unwrap_or_default(),
            msg.err_msg.as_deref().unwrap_or("unknown error")
        );
        let id = msg.id.unwrap_or_default();
        if let Some(channel) = id.strip_prefix(REQ_PREFIX) {
            return Message::ReqFailed {
                channel: channel.to_owned(),
                error,
            };
        }
        out.acks = 1;
        out.failure = Some(format!("{id}: {error}"));
        return Message::Handled(out);
    }
    if msg.subbed.is_some() {
        out.acks = 1;
        return Message::Handled(out);
    }
    if let (Some(channel), Some(data)) = (msg.rep, msg.data) {
        return Message::Reply {
            channel,
            ts,
            data: data.get(),
        };
    }
    if let (Some(channel), Some(tick)) = (msg.ch, msg.tick) {
        return Message::Push {
            channel,
            ts,
            tick: tick.get(),
        };
    }
    Message::Handled(out)
}

fn decode<T: DeserializeOwned>(text: &str) -> Result<T, String> {
    serde_json::from_str(text).map_err(|e| e.to_string())
}

fn sub_request(channel: &str) -> Value {
    json!({"sub": channel, "id": channel})
}

fn req_request(channel: &str) -> Value {
    json!({"req": channel, "id": format!("{REQ_PREFIX}{channel}")})
}

#[derive(Debug, Clone)]
enum Channel {
    KLine {
        symbol: Symbol,
        interval: Interval,
        forming: Option<KLine>,
    },
    Trade(Symbol),
    Bbo(Symbol),
    Detail(Symbol),
}

/// The `/ws` connection's state: klines, trades, best bid/offer, tickers.
#[derive(Debug, Clone, Default)]
pub(crate) struct MarketState {
    channels: HashMap<String, Channel>,
}

impl MarketState {
    /// The state for the non-depth subscriptions in `subs`, and errors for
    /// those HTX cannot stream (left out).
    pub(crate) fn new(subs: &[Subscription]) -> (Self, Vec<String>) {
        let mut state = Self::default();
        let mut errors = Vec::new();
        for sub in subs {
            let symbol = sub.symbol().clone();
            let local = convert::local_symbol(&symbol);
            let (name, channel) = match sub {
                Subscription::KLine { interval, .. } => match convert::period(*interval) {
                    Ok(period) => (
                        format!("market.{local}.kline.{period}"),
                        Channel::KLine {
                            symbol,
                            interval: *interval,
                            forming: None,
                        },
                    ),
                    Err(e) => {
                        errors.push(e.to_string());
                        continue;
                    }
                },
                Subscription::Trade { .. } => (
                    format!("market.{local}.trade.detail"),
                    Channel::Trade(symbol),
                ),
                Subscription::BookTicker { .. } => {
                    (format!("market.{local}.bbo"), Channel::Bbo(symbol))
                }
                Subscription::Ticker { .. } => {
                    (format!("market.{local}.detail"), Channel::Detail(symbol))
                }
                Subscription::Depth { .. } => continue,
            };
            state.channels.entry(name).or_insert(channel);
        }
        (state, errors)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.channels.is_empty()
    }

    /// One subscribe request per channel; each is acknowledged.
    pub(crate) fn requests(&self) -> Vec<Value> {
        let mut names: Vec<&String> = self.channels.keys().collect();
        names.sort();
        names.into_iter().map(|c| sub_request(c)).collect()
    }

    pub(crate) fn parse(&mut self, text: &str, now: Timestamp) -> Result<Outcome, String> {
        let msg: WsMessage<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let (channel, ts, tick) = match message(msg, now) {
            Message::Handled(out) => return Ok(out),
            Message::ReqFailed { channel, error } => {
                return Err(format!("unexpected req failure {channel}: {error}"));
            }
            Message::Reply { .. } => return Ok(Outcome::default()),
            Message::Push { channel, ts, tick } => (channel, ts, tick),
        };
        let mut out = Outcome::default();
        let Some(state) = self.channels.get_mut(channel) else {
            return Ok(out);
        };
        match state {
            Channel::KLine {
                symbol,
                interval,
                forming,
            } => {
                let candle: Candle = decode(tick)?;
                let next = convert::kline(symbol, *interval, &candle, false);
                match forming {
                    Some(k) if next.start_time < k.start_time => return Ok(out),
                    Some(k) if next.start_time > k.start_time => {
                        let mut closed = k.clone();
                        closed.closed = true;
                        let flats = kline::flat_between(&closed, next.start_time);
                        out.events.push(MarketEvent::KLine(closed));
                        out.events.extend(flats.into_iter().map(MarketEvent::KLine));
                    }
                    _ => {}
                }
                *forming = Some(next.clone());
                out.events.push(MarketEvent::KLine(next));
            }
            Channel::Trade(symbol) => {
                let mut trades = decode::<WsTrades>(tick)?.data;
                trades.sort_by_key(|t| (t.ts, t.trade_id));
                for t in &trades {
                    out.events
                        .push(MarketEvent::Trade(convert::trade(symbol, t)?));
                }
            }
            Channel::Bbo(symbol) => {
                let bbo: WsBbo = decode(tick)?;
                out.events
                    .push(MarketEvent::BookTicker(convert::book_ticker(symbol, &bbo)));
            }
            Channel::Detail(symbol) => {
                let detail: WsDetail = decode(tick)?;
                out.events
                    .push(MarketEvent::Ticker(convert::ticker(symbol, &detail, ts)));
            }
        }
        Ok(out)
    }
}

/// The `/feed` connection's state: one [`DiffBooks`] for its books. A new
/// one per connection: updates from before it cannot be bridged.
#[derive(Debug)]
pub(crate) struct DepthState {
    /// Channel (`market.btcusdt.mbp.400`) -> symbol, and back.
    channels: HashMap<String, Symbol>,
    by_symbol: HashMap<Symbol, String>,
    books: DiffBooks,
}

impl Clone for DepthState {
    /// The same channels, with fresh books.
    fn clone(&self) -> Self {
        Self {
            channels: self.channels.clone(),
            by_symbol: self.by_symbol.clone(),
            books: DiffBooks::new("htx", Chain::PrevId),
        }
    }
}

impl DepthState {
    pub(crate) fn new(subs: &[Subscription]) -> Self {
        let mut channels = HashMap::new();
        let mut by_symbol = HashMap::new();
        for sub in subs {
            if let Subscription::Depth { symbol } = sub {
                let local = convert::local_symbol(symbol);
                let name = format!("market.{local}.mbp.{BOOK_DEPTH}");
                channels.insert(name.clone(), symbol.clone());
                by_symbol.insert(symbol.clone(), name);
            }
        }
        Self {
            channels,
            by_symbol,
            books: DiffBooks::new("htx", Chain::PrevId),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.channels.is_empty()
    }

    pub(crate) fn requests(&self) -> Vec<Value> {
        let mut names: Vec<&String> = self.channels.keys().collect();
        names.sort();
        names.into_iter().map(|c| sub_request(c)).collect()
    }

    pub(crate) fn parse(&mut self, text: &str, now: Timestamp) -> Result<Outcome, String> {
        let msg: WsMessage<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let step = match message(msg, now) {
            Message::Handled(out) => return Ok(out),
            Message::ReqFailed { channel, error } => {
                let Some(symbol) = self.channels.get(&channel) else {
                    return Ok(Outcome::default());
                };
                let error = ExchangeError::Network(format!("HTX full book: {error}"));
                self.books.on_snapshot(symbol.clone(), Err(error))
            }
            Message::Reply { channel, ts, data } => {
                let Some(symbol) = self.channels.get(channel) else {
                    return Ok(Outcome::default());
                };
                let book: WsMbp = decode(data)?;
                let levels = convert::levels(symbol, &book.bids, &book.asks, book.seq_num, ts);
                self.books.on_snapshot(symbol.clone(), Ok(levels))
            }
            Message::Push { channel, ts, tick } => {
                let Some(symbol) = self.channels.get(channel) else {
                    return Ok(Outcome::default());
                };
                let update: WsMbp = decode(tick)?;
                let levels =
                    convert::levels(symbol, &update.bids, &update.asks, update.seq_num, ts);
                self.books.on_diff(DepthDiff {
                    // An update covers the changes after `prevSeqNum`.
                    first: update.prev_seq_num.map_or(update.seq_num, |p| p + 1),
                    last: update.seq_num,
                    prev: update.prev_seq_num,
                    levels,
                })
            }
        };
        Ok(self.outcome(step))
    }

    fn outcome(&self, step: Step) -> Outcome {
        let Step { updates, fetch } = step;
        Outcome {
            events: updates.into_iter().map(MarketEvent::Book).collect(),
            fetch: fetch
                .and_then(|(symbol, delay)| {
                    Some((self.by_symbol.get(&symbol)?.clone(), delay.max(REQ_DELAY)))
                })
                .into_iter()
                .collect(),
            ..Outcome::default()
        }
    }
}

pub(crate) async fn run_market_stream(
    ws_url: &str,
    feed_url: &str,
    subs: Vec<Subscription>,
    sink: EventSink,
) {
    let (market, errors) = MarketState::new(&subs);
    for e in errors {
        tracing::error!(session = %sink.session(), error = %e, "not subscribed");
    }
    let depth = DepthState::new(&subs);
    let sink = &sink;
    let market_stream = async {
        if market.is_empty() {
            return;
        }
        let (market, requests) = (&market, market.requests());
        reconnect_loop("htx-market", sink, || {
            connection(ws_url, &requests, Parser::Market(market.clone()), sink)
        })
        .await;
    };
    let depth_stream = async {
        if depth.is_empty() {
            return;
        }
        let (depth, requests) = (&depth, depth.requests());
        let books = depth_symbols(&subs);
        reconnect_books("htx-depth", sink, &books, || {
            connection(feed_url, &requests, Parser::Depth(depth.clone()), sink)
        })
        .await;
    };
    tokio::join!(market_stream, depth_stream);
}

enum Parser {
    Market(MarketState),
    Depth(DepthState),
}

impl Parser {
    fn parse(&mut self, text: &str, now: Timestamp) -> Result<Outcome, String> {
        match self {
            Self::Market(s) => s.parse(text, now),
            Self::Depth(s) => s.parse(text, now),
        }
    }
}

async fn connection(
    url: &str,
    requests: &[Value],
    mut parser: Parser,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    for request in requests {
        ws.send_json(request).await?;
    }
    let mut acked = 0;
    // Full book requests waiting for their time.
    let mut pending: Vec<(Instant, String)> = Vec::new();
    loop {
        let next_due = pending.iter().map(|(at, _)| *at).min();
        let frame = tokio::select! {
            frame = ws.recv_frame(sink) => frame?,
            () = sleep_until(next_due) => {
                let now = Instant::now();
                let (due, rest): (Vec<_>, Vec<_>) =
                    pending.drain(..).partition(|(at, _)| *at <= now);
                pending = rest;
                for (_, channel) in due {
                    ws.send_json(&req_request(&channel)).await?;
                }
                continue;
            }
        };
        let text = match decode_frame(frame) {
            Ok(text) => text,
            Err(e) => {
                tracing::warn!(error = %e, "bad HTX frame");
                continue;
            }
        };
        let out = match parser.parse(&text, Timestamp::now()) {
            Ok(out) => out,
            Err(e) => {
                tracing::warn!(error = %e, message = %text, "bad HTX market message");
                continue;
            }
        };
        if let Some(ping) = out.pong {
            ws.send_json(&json!({ "pong": ping })).await?;
        }
        if let Some(failure) = &out.failure {
            tracing::error!(session = %sink.session(), "HTX subscription failed: {failure}");
        }
        if out.acks > 0 && !ws.is_connected() {
            acked += out.acks;
            if acked >= requests.len() {
                tracing::info!(session = %sink.session(), %url, "htx market stream subscribed");
                ws.mark_connected(sink).await?;
            }
        }
        for event in out.events {
            sink.market(event).await?;
        }
        for (channel, delay) in out.fetch {
            pending.push((Instant::now() + delay, channel));
        }
    }
}

/// Waits until `at`, or forever without one.
async fn sleep_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    use arrakis_types::{BookLevels, BookUpdate};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn sym() -> Symbol {
        Symbol::new("BTCUSDT")
    }

    fn now() -> Timestamp {
        Timestamp::from_millis(0)
    }

    fn gzip(text: &str) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(text.as_bytes()).unwrap();
        encoder.finish().unwrap()
    }

    #[test]
    fn frames_are_gzip() {
        let text = r#"{"ping":1798124608346}"#;
        assert_eq!(decode_frame(WsFrame::Binary(gzip(text))).unwrap(), text);
        assert_eq!(decode_frame(WsFrame::Text(text.into())).unwrap(), text);
        assert!(decode_frame(WsFrame::Binary(b"not gzip".to_vec())).is_err());
    }

    fn market(subs: Vec<Subscription>) -> MarketState {
        let (state, errors) = MarketState::new(&subs);
        assert!(errors.is_empty(), "{errors:?}");
        state
    }

    #[test]
    fn requests_one_channel_each() {
        let state = market(vec![
            Subscription::KLine {
                symbol: sym(),
                interval: Interval::M1,
            },
            Subscription::Trade { symbol: sym() },
            Subscription::Ticker { symbol: sym() },
            Subscription::BookTicker { symbol: sym() },
            Subscription::Depth { symbol: sym() },
        ]);
        let subs: Vec<_> = state
            .requests()
            .iter()
            .map(|r| r["sub"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            subs,
            vec![
                "market.btcusdt.bbo",
                "market.btcusdt.detail",
                "market.btcusdt.kline.1min",
                "market.btcusdt.trade.detail",
            ]
        );
        assert_eq!(state.requests()[0]["id"], "market.btcusdt.bbo");
        let depth = DepthState::new(&[Subscription::Depth { symbol: sym() }]);
        assert_eq!(
            depth.requests(),
            vec![json!({"sub": "market.btcusdt.mbp.400", "id": "market.btcusdt.mbp.400"})]
        );
        let (_, errors) = MarketState::new(&[Subscription::KLine {
            symbol: sym(),
            interval: Interval::D1,
        }]);
        assert_eq!(errors.len(), 1);
    }

    #[test]
    fn pings_acks_and_failures() {
        let mut s = market(vec![Subscription::Trade { symbol: sym() }]);
        let out = s.parse(r#"{"ping":1798124608346}"#, now()).unwrap();
        assert_eq!(out.pong, Some(1798124608346));
        let ok = r#"{"id":"market.btcusdt.trade.detail","status":"ok","subbed":"market.btcusdt.trade.detail","ts":1798124607327}"#;
        assert_eq!(s.parse(ok, now()).unwrap().acks, 1);
        let bad = r#"{"status":"error","ts":1798124607327,"id":"market.nopenope.bbo","err-code":"bad-request","err-msg":"invalid symbol nopenope"}"#;
        let out = s.parse(bad, now()).unwrap();
        assert_eq!(out.acks, 1);
        assert_eq!(
            out.failure.unwrap(),
            "market.nopenope.bbo: bad-request: invalid symbol nopenope"
        );
    }

    fn candle(minute: i64, close: &str, count: u64) -> String {
        format!(
            r#"{{"ch":"market.btcusdt.kline.1min","ts":1,"tick":{{"id":{},"open":1.0,"close":{close},"low":0.5,"high":2.0,"amount":{count}.0,"vol":3.0,"count":{count}}}}}"#,
            minute * 60
        )
    }

    fn klines(out: &Outcome) -> Vec<(i64, bool, Decimal, u64)> {
        out.events
            .iter()
            .map(|e| match e {
                MarketEvent::KLine(k) => (
                    k.start_time.as_millis() / 60_000,
                    k.closed,
                    k.close.get(),
                    k.trade_count,
                ),
                other => panic!("{other:?}"),
            })
            .collect()
    }

    #[test]
    fn candles_close_when_the_next_starts() {
        let mut s = market(vec![Subscription::KLine {
            symbol: sym(),
            interval: Interval::M1,
        }]);
        let out = s.parse(&candle(1, "1.1", 2), now()).unwrap();
        assert_eq!(klines(&out), vec![(1, false, dec!(1.1), 2)]);
        let out = s.parse(&candle(1, "1.2", 3), now()).unwrap();
        assert_eq!(klines(&out), vec![(1, false, dec!(1.2), 3)]);
        // HTX starts a minute without trades with a flat candle.
        let out = s.parse(&candle(2, "1.2", 0), now()).unwrap();
        assert_eq!(
            klines(&out),
            vec![(1, true, dec!(1.2), 3), (2, false, dec!(1.2), 0)]
        );
        // A late push of a closed minute is dropped.
        assert!(
            s.parse(&candle(1, "9", 9), now())
                .unwrap()
                .events
                .is_empty()
        );
    }

    #[test]
    fn skipped_minutes_are_filled_flat() {
        let mut s = market(vec![Subscription::KLine {
            symbol: sym(),
            interval: Interval::M1,
        }]);
        s.parse(&candle(1, "1.1", 2), now()).unwrap();
        let out = s.parse(&candle(4, "1.4", 1), now()).unwrap();
        assert_eq!(
            klines(&out),
            vec![
                (1, true, dec!(1.1), 2),
                (2, true, dec!(1.1), 0),
                (3, true, dec!(1.1), 0),
                (4, false, dec!(1.4), 1),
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
            (dec!(1.1), dec!(1.1), dec!(1.1), dec!(0))
        );
    }

    #[test]
    fn trades_oldest_first_tickers_and_bbo() {
        let mut s = market(vec![
            Subscription::Trade { symbol: sym() },
            Subscription::Ticker { symbol: sym() },
            Subscription::BookTicker { symbol: sym() },
        ]);
        let trades = r#"{"ch":"market.btcusdt.trade.detail","ts":1798124652816,"tick":{"id":1,"ts":1798124652815,"data":[{"id":1968776967431763221665944005,"ts":1798124652815,"tradeId":102513009501,"amount":0.1,"price":2.0,"direction":"buy"},{"id":2,"ts":1798124652815,"tradeId":102513009500,"amount":0.2,"price":2.0,"direction":"sell"}]}}"#;
        let ids: Vec<_> = s
            .parse(trades, now())
            .unwrap()
            .events
            .iter()
            .map(|e| match e {
                MarketEvent::Trade(t) => t.trade_id.as_str().to_owned(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(ids, vec!["102513009500", "102513009501"]);

        let detail = r#"{"ch":"market.btcusdt.detail","ts":1798124603539,"tick":{"id":393725765907,"low":46135.29,"high":49180.84,"open":46755.27,"close":49180.84,"vol":2.268389770243146E8,"amount":4769.617931918871,"version":393725765907,"count":19348}}"#;
        let out = s.parse(detail, now()).unwrap();
        let [MarketEvent::Ticker(t)] = out.events.as_slice() else {
            panic!("{out:?}")
        };
        assert_eq!(
            (t.last.get(), t.updated_at.as_millis()),
            (dec!(49180.84), 1798124603539)
        );

        let bbo = r#"{"ch":"market.btcusdt.bbo","ts":1798124607369,"tick":{"seqId":196877698401,"ask":49182.72,"askSize":0.036268,"bid":49182.71,"bidSize":0.001017,"quoteTime":1798124607368,"symbol":"btcusdt"}}"#;
        let out = s.parse(bbo, now()).unwrap();
        assert!(matches!(
            out.events.as_slice(),
            [MarketEvent::BookTicker(b)] if b.ask.price.get() == dec!(49182.72)
        ));
    }

    fn mbp_push(prev: u64, seq: u64, bids: &str) -> String {
        format!(
            r#"{{"ch":"market.btcusdt.mbp.400","ts":{seq},"tick":{{"seqNum":{seq},"prevSeqNum":{prev},"bids":{bids},"asks":[]}}}}"#
        )
    }

    fn mbp_reply(seq: u64) -> String {
        format!(
            r#"{{"id":"req:market.btcusdt.mbp.400","status":"ok","ts":7,"rep":"market.btcusdt.mbp.400","data":{{"seqNum":{seq},"bids":[[49164.41,0.037285],[49164.09,3.06E-4]],"asks":[[49164.5,1.0]]}}}}"#
        )
    }

    fn books(out: &Outcome) -> Vec<String> {
        out.events
            .iter()
            .map(|e| match e {
                MarketEvent::Book(BookUpdate::Snapshot(b)) => format!("snapshot {}", b.update_id),
                MarketEvent::Book(BookUpdate::Delta(b)) => format!("delta {}", b.update_id),
                MarketEvent::Book(BookUpdate::Stale { .. }) => "stale".into(),
                other => panic!("{other:?}"),
            })
            .collect()
    }

    const CHANNEL: &str = "market.btcusdt.mbp.400";

    #[test]
    fn books_buffer_until_the_full_book_bridges_them() {
        let mut s = DepthState::new(&[Subscription::Depth { symbol: sym() }]);
        let ack = r#"{"id":"market.btcusdt.mbp.400","status":"ok","subbed":"market.btcusdt.mbp.400","ts":1}"#;
        assert_eq!(s.parse(ack, now()).unwrap().acks, 1);
        // The first update asks for the full book, once, a little later.
        let out = s.parse(&mbp_push(100, 110, "[]"), now()).unwrap();
        assert_eq!(out.fetch, vec![(CHANNEL.to_owned(), REQ_DELAY)]);
        assert!(out.events.is_empty());
        let out = s.parse(&mbp_push(110, 120, "[[1.0,0.0]]"), now()).unwrap();
        assert!(out.fetch.is_empty() && out.events.is_empty());
        // A full book older than the first update: asked again later.
        let out = s.parse(&mbp_reply(90), now()).unwrap();
        assert_eq!(out.fetch.len(), 1);
        assert!(out.fetch[0].1 > Duration::ZERO);
        assert!(out.events.is_empty());
        // One within the second update (115): the first is dropped, the
        // second applied over it.
        let out = s.parse(&mbp_reply(115), now()).unwrap();
        assert_eq!(books(&out), vec!["snapshot 115", "delta 120"]);
        let MarketEvent::Book(BookUpdate::Snapshot(BookLevels {
            bids,
            asks,
            event_time,
            ..
        })) = &out.events[0]
        else {
            unreachable!()
        };
        assert_eq!((bids.len(), asks.len(), event_time.as_millis()), (2, 1, 7));
        assert_eq!(bids[1].quantity.get(), dec!(0.000306));
        let out = s.parse(&mbp_push(120, 125, "[]"), now()).unwrap();
        assert_eq!(books(&out), vec!["delta 125"]);
    }

    #[test]
    fn a_broken_chain_goes_stale_and_resyncs() {
        let mut s = DepthState::new(&[Subscription::Depth { symbol: sym() }]);
        s.parse(&mbp_push(100, 110, "[]"), now()).unwrap();
        assert_eq!(
            books(&s.parse(&mbp_reply(110), now()).unwrap()),
            vec!["snapshot 110"]
        );
        // 110 -> 130 is missing 120.
        let out = s.parse(&mbp_push(120, 130, "[]"), now()).unwrap();
        assert_eq!(books(&out), vec!["stale"]);
        assert_eq!(out.fetch, vec![(CHANNEL.to_owned(), REQ_DELAY)]);
        let out = s.parse(&mbp_push(130, 140, "[]"), now()).unwrap();
        assert!(out.events.is_empty());
        assert_eq!(
            books(&s.parse(&mbp_reply(135), now()).unwrap()),
            vec!["snapshot 135", "delta 140"]
        );
    }

    #[test]
    fn a_refused_full_book_request_is_retried() {
        let mut s = DepthState::new(&[Subscription::Depth { symbol: sym() }]);
        s.parse(&mbp_push(100, 110, "[]"), now()).unwrap();
        let refused = r#"{"status":"error","ts":1,"id":"req:market.btcusdt.mbp.400","err-code":"bad-request","err-msg":"too frequent"}"#;
        let out = s.parse(refused, now()).unwrap();
        assert_eq!(out.acks, 0);
        assert_eq!(out.fetch.len(), 1);
        assert!(out.fetch[0].1 > Duration::ZERO);
        // Each connection starts with fresh books, and asks again.
        let mut fresh = s.clone();
        let out = fresh.parse(&mbp_push(200, 210, "[]"), now()).unwrap();
        assert_eq!(out.fetch, vec![(CHANNEL.to_owned(), REQ_DELAY)]);
    }
}
