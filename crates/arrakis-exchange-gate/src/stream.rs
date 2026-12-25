//! Gate spot WebSocket v4 (`wss://api.gateio.ws/ws/v4/`): public channels
//! `spot.candlesticks`, `spot.trades`, `spot.book_ticker`,
//! `spot.order_book_update` and `spot.tickers` on one connection.
//!
//! Requests are `{"time": <s>, "channel": ..., "event": "subscribe",
//! "payload": [...]}`, each answered once (`error` set on failure, with
//! the request's payload). Channel messages are `{"channel": ..., "event":
//! "update", "result": {...}}`.
//!
//! - Candles: Gate sends the forming candle every 2 s and the closed one
//!   with `w: true`. A candle is also closed when the next one starts
//!   without that (a missed `w`), and any interval skipped in between is
//!   sent flat ([`kline::flat_between`]): the 1m stream of a pair without
//!   trades was seen silent for minutes (its 10s stream does send flat
//!   candles, closed), so nothing comes until the next trade.
//! - Order books: see `depth.rs`. Book tickers come from `spot.book_ticker`
//!   (Gate's own top of book, 10 ms), not from the depth stream.
//! - Keepalive: the application ping `{"channel": "spot.ping"}`.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use arrakis_exchange::depth_symbols;
use arrakis_exchange::diff_book::{Chain, DiffBooks, Step};
use arrakis_exchange::reconnect_books;
use arrakis_exchange::{EventSink, Heartbeat, StreamError, WsConnection, WsOptions, kline};
use arrakis_types::{Interval, KLine, MarketEvent, Subscription, Symbol, Timestamp};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::convert;
use crate::depth::{self, Diff};
use crate::model::{WsBookTicker, WsBookUpdate, WsCandle, WsFrame, WsTicker, WsTrade};
use crate::rest::RestClient;

const CANDLES: &str = "spot.candlesticks";
const TRADES: &str = "spot.trades";
const BOOK_TICKER: &str = "spot.book_ticker";
const BOOK_UPDATE: &str = "spot.order_book_update";
const TICKERS: &str = "spot.tickers";

/// Wait after a book's subscription is acknowledged before its first
/// snapshot; diffs that arrive meanwhile wait for it.
///
/// Gate's REST book lags the stream by up to about 2 s (its `current`
/// time, checked live). A quiet book has no diff buffered to show that a
/// snapshot predates the stream's start, so an early snapshot is taken
/// as in sync and its first diff then breaks the chain (seen live, 1 s
/// after the ack: snapshot id 707, first diff 709). Waiting longer than
/// the lag makes the snapshot newer than the stream's start.
const FIRST_SNAPSHOT_DELAY: Duration = Duration::from_secs(5);

fn options() -> WsOptions {
    // Gate answers the ping with a `spot.pong` frame, so a quiet but live
    // connection still receives something.
    WsOptions::new(
        Duration::from_secs(30),
        Heartbeat::Text {
            every: Duration::from_secs(10),
            message: r#"{"channel":"spot.ping"}"#.into(),
        },
    )
}

/// One subscribe request, without its time (set when sent).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Request {
    pub channel: &'static str,
    pub payload: Vec<String>,
}

impl Request {
    pub(crate) fn message(&self, now: Timestamp) -> Value {
        json!({
            "time": now.as_millis() / 1000,
            "channel": self.channel,
            "event": "subscribe",
            "payload": self.payload,
        })
    }
}

/// What one frame produced.
#[derive(Default)]
pub(crate) struct Outcome {
    pub events: Vec<MarketEvent>,
    pub depth: Option<Diff>,
    /// A subscription answer: `Err` with why it failed.
    pub ack: Option<Result<(), String>>,
    /// The book whose subscription was just acknowledged.
    pub book_subscribed: Option<Symbol>,
}

/// Per-connection state, built from the subscriptions.
#[derive(Debug, Clone, Default)]
pub(crate) struct MarketState {
    /// (Gate pair, interval) -> the newest candle sent.
    klines: HashMap<(String, Interval), Option<KLine>>,
    trades: HashSet<String>,
    book_tickers: HashSet<String>,
    tickers: HashSet<String>,
    /// Gate pair -> symbol, for books.
    books: HashMap<String, Symbol>,
}

impl MarketState {
    /// The state and the subscribe requests for `subs` (each with its Gate
    /// pair). Unsupported subscriptions are left out with an error each.
    pub(crate) fn new(subs: &[(Subscription, String)]) -> (Self, Vec<Request>, Vec<String>) {
        let mut state = Self::default();
        let mut errors = Vec::new();
        let mut requests = Vec::new();
        let (mut trades, mut tops, mut tickers) = (Vec::new(), Vec::new(), Vec::new());
        for (sub, pair) in subs {
            match sub {
                Subscription::KLine { interval, .. } => match convert::interval(*interval) {
                    Ok(name) => {
                        if state
                            .klines
                            .insert((pair.clone(), *interval), None)
                            .is_none()
                        {
                            requests.push(Request {
                                channel: CANDLES,
                                payload: vec![name.into(), pair.clone()],
                            });
                        }
                    }
                    Err(e) => errors.push(e.to_string()),
                },
                Subscription::Trade { .. } => {
                    if state.trades.insert(pair.clone()) {
                        trades.push(pair.clone());
                    }
                }
                Subscription::BookTicker { .. } => {
                    if state.book_tickers.insert(pair.clone()) {
                        tops.push(pair.clone());
                    }
                }
                Subscription::Ticker { .. } => {
                    if state.tickers.insert(pair.clone()) {
                        tickers.push(pair.clone());
                    }
                }
                Subscription::Depth { symbol } => {
                    if state.books.insert(pair.clone(), symbol.clone()).is_none() {
                        requests.push(Request {
                            channel: BOOK_UPDATE,
                            payload: vec![pair.clone(), depth::UPDATE_INTERVAL.into()],
                        });
                    }
                }
            }
        }
        for (channel, pairs) in [(TRADES, trades), (BOOK_TICKER, tops), (TICKERS, tickers)] {
            if !pairs.is_empty() {
                requests.push(Request {
                    channel,
                    payload: pairs,
                });
            }
        }
        (state, requests, errors)
    }

    pub(crate) fn parse(&mut self, text: &str) -> Result<Outcome, String> {
        let frame: WsFrame<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let mut out = Outcome::default();
        let channel = frame.channel.unwrap_or_default();
        match frame.event {
            Some("subscribe") => {
                let payload = frame.payload.unwrap_or_default();
                out.ack = Some(match frame.error {
                    Some(e) => Err(format!(
                        "{channel} {payload:?}: {} (code {})",
                        e.message, e.code
                    )),
                    None => {
                        if channel == BOOK_UPDATE
                            && let Some(symbol) = payload.first().and_then(|p| self.books.get(p))
                        {
                            out.book_subscribed = Some(symbol.clone());
                        }
                        Ok(())
                    }
                });
                return Ok(out);
            }
            Some("update") => {}
            _ => return Ok(out),
        }
        let Some(result) = frame.result else {
            return Ok(out);
        };
        let result = result.get();
        match channel {
            CANDLES => {
                let (pair, k) = convert::ws_kline(&decode::<WsCandle>(result)?)?;
                self.kline(pair, k, &mut out);
            }
            TRADES => {
                let t: WsTrade = decode(result)?;
                if self.trades.contains(&t.currency_pair) {
                    out.events.push(MarketEvent::Trade(convert::trade(&t)?));
                }
            }
            BOOK_TICKER => {
                let t: WsBookTicker = decode(result)?;
                if self.book_tickers.contains(&t.s) {
                    out.events
                        .push(MarketEvent::BookTicker(convert::book_ticker(&t)));
                }
            }
            BOOK_UPDATE => {
                let d: WsBookUpdate = decode(result)?;
                if self.books.contains_key(&d.s) {
                    out.depth = Some(depth::diff(d));
                }
            }
            TICKERS => {
                let t: WsTicker = decode(result)?;
                if self.tickers.contains(&t.currency_pair) {
                    let at = frame
                        .time_ms
                        .map_or_else(Timestamp::now, Timestamp::from_millis);
                    out.events
                        .push(MarketEvent::Ticker(convert::ticker(&t, at)));
                }
            }
            _ => {}
        }
        Ok(out)
    }

    fn kline(&mut self, pair: String, k: KLine, out: &mut Outcome) {
        let Some(current) = self.klines.get_mut(&(pair, k.interval)) else {
            return;
        };
        if let Some(cur) = current {
            if k.start_time < cur.start_time || (k.start_time == cur.start_time && cur.closed) {
                // Late, or after its close.
                return;
            }
            if k.start_time > cur.start_time {
                if !cur.closed {
                    cur.closed = true;
                    out.events.push(MarketEvent::KLine(cur.clone()));
                }
                let flats = kline::flat_between(cur, k.start_time);
                out.events.extend(flats.into_iter().map(MarketEvent::KLine));
            }
        }
        *current = Some(k.clone());
        out.events.push(MarketEvent::KLine(k));
    }
}

fn decode<T: DeserializeOwned>(text: &str) -> Result<T, String> {
    serde_json::from_str(text).map_err(|e| e.to_string())
}

pub(crate) async fn run_market_stream(
    url: &str,
    rest: &RestClient,
    subs: Vec<(Subscription, String)>,
    sink: EventSink,
) {
    let (state, requests, errors) = MarketState::new(&subs);
    for e in errors {
        tracing::error!(session = %sink.session(), error = %e, "not subscribed");
    }
    if requests.is_empty() {
        return;
    }
    let (state, requests, sink) = (&state, &requests, &sink);
    let books = depth_symbols(subs.iter().map(|(s, _)| s));
    reconnect_books("gate-market", sink, &books, move || {
        market_connection(url, rest, requests, state.clone(), sink)
    })
    .await;
}

async fn market_connection(
    url: &str,
    rest: &RestClient,
    requests: &[Request],
    mut state: MarketState,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    for request in requests {
        ws.send_json(&request.message(Timestamp::now())).await?;
    }
    let pairs: HashMap<Symbol, String> = state
        .books
        .iter()
        .map(|(pair, symbol)| (symbol.clone(), pair.clone()))
        .collect();
    let mut books = DiffBooks::new("gate", Chain::FirstId);
    let mut snapshots = FuturesUnordered::new();
    let mut acked = 0;
    loop {
        let step: Step = tokio::select! {
            text = ws.recv(sink) => {
                let text = text?;
                let out = match state.parse(&text) {
                    Ok(out) => out,
                    Err(e) => {
                        tracing::warn!(error = %e, message = %text, "bad Gate market message");
                        continue;
                    }
                };
                if let Some(ack) = out.ack {
                    if let Err(failure) = ack {
                        tracing::error!(session = %sink.session(), "Gate subscription failed: {failure}");
                    }
                    acked += 1;
                    if acked == requests.len() {
                        tracing::info!(session = %sink.session(), "gate market stream subscribed");
                        ws.mark_connected(sink).await?;
                    }
                }
                for event in out.events {
                    sink.market(event).await?;
                }
                match (out.depth, out.book_subscribed) {
                    (Some(Diff::Diff(diff)), _) => books.on_diff(diff),
                    (Some(Diff::Full(book)), _) => books.on_full(book),
                    (None, Some(symbol)) => books.expect(symbol, FIRST_SNAPSHOT_DELAY),
                    (None, None) => continue,
                }
            }
            Some((symbol, result)) = snapshots.next(), if !snapshots.is_empty() => {
                books.on_snapshot(symbol, result)
            }
        };
        for update in step.updates {
            sink.market(MarketEvent::Book(update)).await?;
        }
        if let Some((symbol, delay)) = step.fetch {
            match pairs.get(&symbol) {
                Some(pair) => snapshots.push(depth::fetch(rest, symbol, pair.clone(), delay)),
                None => tracing::warn!(%symbol, "Gate depth diff for an unsubscribed symbol"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{BookUpdate, Side};
    use rust_decimal_macros::dec;

    fn btc() -> Symbol {
        Symbol::new("BTCUSDT")
    }

    fn all_subs() -> Vec<(Subscription, String)> {
        let pair = || "BTC_USDT".to_owned();
        vec![
            (
                Subscription::KLine {
                    symbol: btc(),
                    interval: Interval::M1,
                },
                pair(),
            ),
            (Subscription::Trade { symbol: btc() }, pair()),
            (Subscription::BookTicker { symbol: btc() }, pair()),
            (Subscription::Depth { symbol: btc() }, pair()),
            (Subscription::Ticker { symbol: btc() }, pair()),
        ]
    }

    fn candle(start: i64, close: &str, closed: Option<bool>) -> String {
        let w = closed.map_or(String::new(), |w| format!(r#","w":{w}"#));
        format!(
            r#"{{"time":1798124634,"time_ms":1798124634420,"channel":"spot.candlesticks","event":"update",
               "result":{{"t":"{start}","v":"2078796.4716162","c":"{close}","h":"49347.3","l":"49135.4","o":"49139.5",
               "n":"1m_BTC_USDT","a":"42.256664"{w}}}}}"#
        )
    }

    fn klines(out: &Outcome) -> Vec<(i64, rust_decimal::Decimal, bool)> {
        out.events
            .iter()
            .map(|e| match e {
                MarketEvent::KLine(k) => (k.start_time.as_millis() / 1000, k.close.get(), k.closed),
                other => panic!("{other:?}"),
            })
            .collect()
    }

    #[test]
    fn requests_and_acks() {
        let (mut state, requests, errors) = MarketState::new(&all_subs());
        assert!(errors.is_empty());
        let messages: Vec<Value> = requests
            .iter()
            .map(|r| r.message(Timestamp::from_millis(1_798_124_634_420)))
            .collect();
        assert_eq!(
            messages,
            [
                json!({"time": 1798124634, "channel": "spot.candlesticks", "event": "subscribe", "payload": ["1m", "BTC_USDT"]}),
                json!({"time": 1798124634, "channel": "spot.order_book_update", "event": "subscribe", "payload": ["BTC_USDT", "100ms"]}),
                json!({"time": 1798124634, "channel": "spot.trades", "event": "subscribe", "payload": ["BTC_USDT"]}),
                json!({"time": 1798124634, "channel": "spot.book_ticker", "event": "subscribe", "payload": ["BTC_USDT"]}),
                json!({"time": 1798124634, "channel": "spot.tickers", "event": "subscribe", "payload": ["BTC_USDT"]}),
            ]
        );

        let ok = r#"{"time":1798124634,"time_ms":1798124634444,"id":1,"conn_id":"3ad271a7bc1e3385","channel":"spot.order_book_update",
            "event":"subscribe","payload":["BTC_USDT","100ms"],"result":{"status":"success"}}"#;
        let out = state.parse(ok).unwrap();
        assert_eq!(out.ack, Some(Ok(())));
        assert_eq!(out.book_subscribed, Some(btc()));

        let failed = r#"{"time":1798124855,"time_ms":1798124855467,"id":1,"channel":"spot.candlesticks","event":"subscribe",
            "payload":["1s","BTC_USDT"],"error":{"code":2,"message":"invalid interval provided: 1s"},"result":{"status":"fail"}}"#;
        let out = state.parse(failed).unwrap();
        assert_eq!(
            out.ack,
            Some(Err(
                r#"spot.candlesticks ["1s", "BTC_USDT"]: invalid interval provided: 1s (code 2)"#
                    .into()
            ))
        );
        assert!(out.book_subscribed.is_none());

        let pong = r#"{"time":1798124634,"time_ms":1798124634444,"conn_id":"3ad271a7bc1e3385","channel":"spot.pong","event":"","result":null}"#;
        let out = state.parse(pong).unwrap();
        assert!(out.ack.is_none() && out.events.is_empty() && out.depth.is_none());

        let (_, _, errors) = MarketState::new(&[(
            Subscription::KLine {
                symbol: btc(),
                interval: Interval::S1,
            },
            "BTC_USDT".into(),
        )]);
        assert_eq!(errors.len(), 1);
    }

    #[test]
    fn candles_close_on_w_or_when_the_next_starts() {
        let (mut state, _, _) = MarketState::new(&all_subs());
        let out = state.parse(&candle(1798124580, "1", Some(false))).unwrap();
        assert_eq!(klines(&out), [(1798124580, dec!(1), false)]);
        // Gate closes it.
        let out = state.parse(&candle(1798124580, "2", Some(true))).unwrap();
        assert_eq!(klines(&out), [(1798124580, dec!(2), true)]);
        // Nothing after the close, nor late.
        assert!(
            state
                .parse(&candle(1798124580, "3", Some(true)))
                .unwrap()
                .events
                .is_empty()
        );
        assert!(
            state
                .parse(&candle(1798124520, "3", None))
                .unwrap()
                .events
                .is_empty()
        );
        // Next window, `w` absent: forming.
        let out = state.parse(&candle(1798124640, "4", None)).unwrap();
        assert_eq!(klines(&out), [(1798124640, dec!(4), false)]);
        // Two windows later without its close: closed, the skipped one flat.
        let out = state.parse(&candle(1798124760, "5", Some(false))).unwrap();
        assert_eq!(
            klines(&out),
            [
                (1798124640, dec!(4), true),
                (1798124700, dec!(4), true),
                (1798124760, dec!(5), false)
            ]
        );
        let MarketEvent::KLine(flat) = &out.events[1] else {
            panic!()
        };
        assert_eq!(
            (
                flat.open.get(),
                flat.high.get(),
                flat.low.get(),
                flat.volume.get()
            ),
            (dec!(4), dec!(4), dec!(4), dec!(0))
        );
        // Other pairs and intervals: not subscribed.
        let other = candle(1798124760, "5", None).replace("1m_BTC_USDT", "5m_BTC_USDT");
        assert!(state.parse(&other).unwrap().events.is_empty());
    }

    #[test]
    fn trades_tickers_and_book_tickers() {
        let (mut state, _, _) = MarketState::new(&all_subs());
        let trade = r#"{"time":1798124634,"time_ms":1798124634495,"channel":"spot.trades","event":"update","result":{"id":244641398,
            "id_market":244641398,"create_time":1798124634,"create_time_ms":"1798124634492.028000","side":"buy","currency_pair":"BTC_USDT",
            "amount":"0.004132","price":"49301.5","range":"244641398-244641398","stock":"BTC","money":"USDT","trade_mode":0}}"#;
        let out = state.parse(trade).unwrap();
        let [MarketEvent::Trade(t)] = out.events.as_slice() else {
            panic!()
        };
        assert_eq!((t.taker_side, t.price.get()), (Side::Buy, dec!(49301.5)));

        let ticker = r#"{"time":1798124634,"time_ms":1798124634451,"channel":"spot.tickers","event":"update","result":{"currency_pair":"BTC_USDT",
            "last":"49310.6","lowest_ask":"49301.8","highest_bid":"49294.4","change_percentage":"5.3729","base_volume":"16884.2981",
            "quote_volume":"804004458.8497048","high_24h":"49347.3","low_24h":"46136.3"}}"#;
        let out = state.parse(ticker).unwrap();
        let [MarketEvent::Ticker(t)] = out.events.as_slice() else {
            panic!()
        };
        assert_eq!(t.updated_at.as_millis(), 1798124634451);
        assert_eq!(t.last.get(), dec!(49310.6));

        let top = r#"{"time":1798124634,"time_ms":1798124634446,"channel":"spot.book_ticker","event":"update","result":{"t":1798124634441,
            "u":43278152959,"s":"BTC_USDT","b":"49294.3","B":"0.0122","a":"49294.4","A":"0.011978"}}"#;
        let out = state.parse(top).unwrap();
        let [MarketEvent::BookTicker(t)] = out.events.as_slice() else {
            panic!()
        };
        assert!(t.bid.price < t.ask.price);
        // Another pair: not subscribed.
        let other = top.replace("BTC_USDT", "ETH_USDT");
        assert!(state.parse(&other).unwrap().events.is_empty());
    }

    fn book_update(first: u64, last: u64) -> String {
        format!(
            r#"{{"time":1798124634,"time_ms":1798124634430,"channel":"spot.order_book_update","event":"update","result":{{
               "t":1798124634427,"e":"depthUpdate","E":1798124634,"s":"BTC_USDT","U":{first},"u":{last},
               "b":[["49199","0.041694"]],"a":[["49291.9","0"]],"l":"100"}}}}"#
        )
    }

    fn snapshot(id: u64) -> crate::model::RestBook {
        serde_json::from_str(&format!(
            r#"{{"id":{id},"current":1798124634000,"update":1798124633990,"asks":[["49291.9","0.1"]],"bids":[["49199","0.2"]]}}"#
        ))
        .unwrap()
    }

    /// The parsed frames through [`DiffBooks`], as the connection does.
    fn feed(state: &mut MarketState, books: &mut DiffBooks, text: &str) -> Step {
        match state.parse(text).unwrap().depth {
            Some(Diff::Diff(d)) => books.on_diff(d),
            Some(Diff::Full(b)) => books.on_full(b),
            None => panic!("no depth in {text}"),
        }
    }

    fn kinds(updates: &[BookUpdate]) -> Vec<&'static str> {
        updates
            .iter()
            .map(|u| match u {
                BookUpdate::Snapshot(_) => "snapshot",
                BookUpdate::Delta(_) => "delta",
                BookUpdate::Stale { .. } => "stale",
            })
            .collect()
    }

    #[test]
    fn books_sync_from_snapshots_and_resync_on_gaps() {
        let (mut state, _, _) = MarketState::new(&all_subs());
        let mut books = DiffBooks::new("gate", Chain::FirstId);
        let start = books.expect(btc(), FIRST_SNAPSHOT_DELAY);
        assert_eq!(start.fetch, Some((btc(), FIRST_SNAPSHOT_DELAY)));
        // Diffs before the snapshot wait; the one it covers is dropped,
        // the one spanning its id applies.
        assert!(
            feed(&mut state, &mut books, &book_update(90, 100))
                .updates
                .is_empty()
        );
        assert!(
            feed(&mut state, &mut books, &book_update(101, 120))
                .updates
                .is_empty()
        );
        let synced = books.on_snapshot(btc(), Ok(depth::snapshot(btc(), snapshot(110))));
        assert_eq!(kinds(&synced.updates), ["snapshot", "delta"]);
        let BookUpdate::Delta(d) = &synced.updates[1] else {
            panic!()
        };
        assert_eq!(d.update_id, 120);
        // Contiguous: applied.
        let next = feed(&mut state, &mut books, &book_update(121, 130));
        assert_eq!(kinds(&next.updates), ["delta"]);
        // A gap: stale, and a fresh snapshot.
        let gap = feed(&mut state, &mut books, &book_update(140, 150));
        assert_eq!(kinds(&gap.updates), ["stale"]);
        assert_eq!(gap.fetch, Some((btc(), Duration::ZERO)));
        let resynced = books.on_snapshot(btc(), Ok(depth::snapshot(btc(), snapshot(145))));
        assert_eq!(kinds(&resynced.updates), ["snapshot", "delta"]);
    }

    #[test]
    fn a_quiet_book_syncs_from_its_snapshot_alone() {
        let mut books = DiffBooks::new("gate", Chain::FirstId);
        books.expect(btc(), FIRST_SNAPSHOT_DELAY);
        let synced = books.on_snapshot(btc(), Ok(depth::snapshot(btc(), snapshot(110))));
        assert_eq!(kinds(&synced.updates), ["snapshot"]);
        let BookUpdate::Snapshot(b) = &synced.updates[0] else {
            panic!()
        };
        assert_eq!((b.bids.len(), b.asks.len(), b.update_id), (1, 1, 110));
    }
}
