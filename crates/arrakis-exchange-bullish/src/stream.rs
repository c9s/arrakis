//! Bullish market data WebSockets, public, no JWT. One connection per
//! endpoint used, each with all its symbols:
//!
//! - `/market-data/orderbook`: `l2Orderbook` (depth, see `book.rs`) and
//!   `l1Orderbook` (best bid and ask: book tickers).
//! - `/market-data/trades`: `anonymousTrades`, for trades and klines (see
//!   `kline.rs`). The subscription's first message is a snapshot of the
//!   latest 100 trades: history, skipped.
//! - `/market-data/tick`: `tick`, the rolling 24h ticker, every 2 s.
//!
//! Commands are JSON-RPC 2.0, `{"jsonrpc": "2.0", "type": "command",
//! "method": "subscribe", "params": {"topic", "symbol"}, "id"}`, answered
//! with the same id and `result` (`"Successfully subscribed ( BTCUSD 2)"`)
//! or `error` (`"'NOPEUSD' is not a valid symbol"`). An idle connection is
//! closed after 5 minutes: a `keepalivePing` command every 30 s keeps it,
//! and its pong keeps the idle timeout here from firing on quiet markets.
//! At most 100 unauthenticated connections per IP.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use arrakis_exchange::reconnect_books;
use arrakis_exchange::{EventSink, Heartbeat, StreamError, WsConnection, WsOptions};
use arrakis_types::{
    BookTicker, BookUpdate, Interval, MarketEvent, PriceLevel, Subscription, Symbol, Timestamp,
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::book::{Applied, FullBook};
use crate::convert;
use crate::kline::KLineBuilder;
use crate::model::{Tick, WsLevel1, WsLevel2, WsMessage, WsTrades};

const L2: &str = "l2Orderbook";
const L1: &str = "l1Orderbook";
const TRADES: &str = "anonymousTrades";
const TICK: &str = "tick";

const KEEPALIVE_ID: &str = "keepalive";

fn options() -> WsOptions {
    let ping = json!({
        "jsonrpc": "2.0", "type": "command", "method": "keepalivePing",
        "params": {}, "id": KEEPALIVE_ID,
    });
    WsOptions::new(
        Duration::from_secs(90),
        Heartbeat::Text {
            every: Duration::from_secs(30),
            message: ping.to_string(),
        },
    )
}

/// One of the market data WebSockets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Endpoint {
    Orderbook,
    Trades,
    Tick,
}

impl Endpoint {
    const ALL: [Self; 3] = [Self::Orderbook, Self::Trades, Self::Tick];

    fn path(self) -> &'static str {
        match self {
            Self::Orderbook => "orderbook",
            Self::Trades => "trades",
            Self::Tick => "tick",
        }
    }
}

/// What the subscriptions ask for, per symbol.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Plan {
    depth: Vec<Symbol>,
    tops: Vec<Symbol>,
    trades: Vec<Symbol>,
    klines: Vec<(Symbol, Interval)>,
    tickers: Vec<Symbol>,
}

fn push_unique<T: PartialEq>(list: &mut Vec<T>, item: T) {
    if !list.contains(&item) {
        list.push(item);
    }
}

impl Plan {
    /// The plan, and an error for each subscription left out.
    pub(crate) fn new(subs: &[Subscription]) -> (Self, Vec<String>) {
        let mut plan = Self::default();
        let mut errors = Vec::new();
        for sub in subs {
            match sub {
                Subscription::Depth { symbol } => push_unique(&mut plan.depth, symbol.clone()),
                Subscription::BookTicker { symbol } => push_unique(&mut plan.tops, symbol.clone()),
                Subscription::Trade { symbol } => push_unique(&mut plan.trades, symbol.clone()),
                Subscription::Ticker { symbol } => push_unique(&mut plan.tickers, symbol.clone()),
                Subscription::KLine { symbol, interval } => match convert::time_bucket(*interval) {
                    Ok(_) => push_unique(&mut plan.klines, (symbol.clone(), *interval)),
                    Err(e) => errors.push(e.to_string()),
                },
            }
        }
        (plan, errors)
    }

    /// The topics to subscribe on `endpoint`, as (topic, symbol).
    pub(crate) fn topics(&self, endpoint: Endpoint) -> Vec<(&'static str, Symbol)> {
        let mut out = Vec::new();
        match endpoint {
            Endpoint::Orderbook => {
                out.extend(self.depth.iter().map(|s| (L2, s.clone())));
                out.extend(self.tops.iter().map(|s| (L1, s.clone())));
            }
            Endpoint::Trades => {
                let symbols = self.trades.iter().chain(self.klines.iter().map(|(s, _)| s));
                for s in symbols {
                    push_unique(&mut out, (TRADES, s.clone()));
                }
            }
            Endpoint::Tick => out.extend(self.tickers.iter().map(|s| (TICK, s.clone()))),
        }
        out
    }
}

/// What one message produced.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Outcome {
    pub events: Vec<MarketEvent>,
    /// The id of the command answered (not the keepalive's).
    pub answered: Option<String>,
    /// Why a command failed.
    pub failure: Option<String>,
    /// Books to resubscribe.
    pub resubscribe: Vec<Symbol>,
}

/// Per-connection state.
#[derive(Debug, Clone)]
pub(crate) struct MarketState {
    books: HashMap<Symbol, FullBook>,
    tops: HashSet<Symbol>,
    last_top: HashMap<Symbol, (PriceLevel, PriceLevel)>,
    trades: HashSet<Symbol>,
    klines: Vec<KLineBuilder>,
    tickers: HashSet<Symbol>,
}

impl MarketState {
    /// Kline builders skip the interval of `connected_at`.
    pub(crate) fn new(plan: &Plan, connected_at: Timestamp) -> Self {
        Self {
            books: plan
                .depth
                .iter()
                .map(|s| (s.clone(), FullBook::default()))
                .collect(),
            tops: plan.tops.iter().cloned().collect(),
            last_top: HashMap::new(),
            trades: plan.trades.iter().cloned().collect(),
            klines: plan
                .klines
                .iter()
                .map(|(s, i)| KLineBuilder::new(s.clone(), *i, connected_at))
                .collect(),
            tickers: plan.tickers.iter().cloned().collect(),
        }
    }

    pub(crate) fn parse(&mut self, text: &str) -> Result<Outcome, String> {
        let msg: WsMessage<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let mut out = Outcome::default();
        if let Some(id) = msg.id {
            if id != KEEPALIVE_ID {
                if let Some(e) = &msg.error {
                    out.failure = Some(format!(
                        "{} {}",
                        e.error_code.as_deref().unwrap_or_default(),
                        e.error_code_name.as_deref().unwrap_or_default()
                    ));
                }
                out.answered = Some(id);
            }
            return Ok(out);
        }
        let (Some(kind), Some(data_type), Some(data)) = (msg.kind, msg.data_type, msg.data) else {
            return Ok(out);
        };
        let data = data.get();
        match data_type {
            "V1TALevel2" => self.level2(kind, decode(data)?, &mut out)?,
            "V1TALevel1" => self.level1(decode(data)?, &mut out)?,
            "V1TAAnonymousTradeUpdate" if kind == "update" => {
                self.trades(decode(data)?, &mut out)?
            }
            "V1TATickerResponse" => {
                let tick: Tick = decode(data)?;
                let symbol = Symbol::new(&tick.symbol);
                if self.tickers.contains(&symbol)
                    && let Some(t) = convert::ticker(&symbol, &tick)
                {
                    out.events.push(MarketEvent::Ticker(t));
                }
            }
            _ => {}
        }
        Ok(out)
    }

    fn level2(&mut self, kind: &str, b: WsLevel2, out: &mut Outcome) -> Result<(), String> {
        let symbol = Symbol::new(&b.symbol);
        let Some(book) = self.books.get_mut(&symbol) else {
            return Ok(());
        };
        if kind != "snapshot" {
            // Never seen: every L2 message so far is a whole book. Not
            // knowing what an update holds, start over.
            tracing::warn!(%symbol, kind, "unexpected Bullish L2 message; resubscribing");
            book.reset();
            out.events.push(MarketEvent::Book(BookUpdate::Stale {
                symbol: symbol.clone(),
            }));
            out.resubscribe.push(symbol);
            return Ok(());
        }
        let bids = convert::levels(&b.bids)?;
        let asks = convert::levels(&b.asks)?;
        let time = Timestamp::from_millis(b.timestamp);
        let update = match book.apply(&symbol, b.sequence_number_range, bids, asks, time) {
            Applied::Snapshot(levels) => BookUpdate::Snapshot(levels),
            Applied::Resync {
                expected,
                first,
                book,
            } => {
                tracing::warn!(
                    %symbol, expected, first,
                    "Bullish L2 sequence gap; the whole book is sent, so taken as a snapshot"
                );
                BookUpdate::Snapshot(book)
            }
            Applied::Delta(levels) => BookUpdate::Delta(levels),
            Applied::Whole(levels) => BookUpdate::Snapshot(levels),
            Applied::Unchanged | Applied::Repeat => return Ok(()),
        };
        out.events.push(MarketEvent::Book(update));
        Ok(())
    }

    fn level1(&mut self, b: WsLevel1, out: &mut Outcome) -> Result<(), String> {
        let symbol = Symbol::new(&b.symbol);
        if !self.tops.contains(&symbol) {
            return Ok(());
        }
        // An empty side (no bids or asks): no book ticker.
        let (Some(bid), Some(ask)) = (
            convert::levels(&b.bid)?.first().copied(),
            convert::levels(&b.ask)?.first().copied(),
        ) else {
            return Ok(());
        };
        if self.last_top.get(&symbol) == Some(&(bid, ask)) {
            return Ok(());
        }
        self.last_top.insert(symbol.clone(), (bid, ask));
        out.events.push(MarketEvent::BookTicker(BookTicker {
            symbol,
            bid,
            ask,
            updated_at: Timestamp::from_millis(b.timestamp),
        }));
        Ok(())
    }

    fn trades(&mut self, mut t: WsTrades, out: &mut Outcome) -> Result<(), String> {
        let symbol = Symbol::new(&t.symbol);
        t.trades.sort_by_key(|t| t.created_at_timestamp);
        let publish = self.trades.contains(&symbol);
        let mut touched = Vec::new();
        for trade in &t.trades {
            let public = convert::trade(&symbol, trade)?;
            for (i, b) in self.klines.iter_mut().enumerate() {
                if b.symbol() == &symbol {
                    let closed = b.on_trade(trade.price, trade.quantity, public.traded_at);
                    out.events
                        .extend(closed.into_iter().map(MarketEvent::KLine));
                    push_unique(&mut touched, i);
                }
            }
            if publish {
                out.events.push(MarketEvent::Trade(public));
            }
        }
        // The forming candles, once per message.
        for i in touched {
            if let Some(k) = self.klines[i].current() {
                out.events.push(MarketEvent::KLine(k.clone()));
            }
        }
        Ok(())
    }

    /// Klines due at `now` (closed after the grace, flat intervals).
    pub(crate) fn on_tick(&mut self, now: Timestamp) -> Vec<MarketEvent> {
        self.klines
            .iter_mut()
            .flat_map(|b| b.on_tick(now))
            .map(MarketEvent::KLine)
            .collect()
    }

    fn has_klines(&self) -> bool {
        !self.klines.is_empty()
    }

    /// Forgets `symbol`'s book before its resubscription.
    fn reset_book(&mut self, symbol: &Symbol) {
        if let Some(b) = self.books.get_mut(symbol) {
            b.reset();
        }
    }
}

fn decode<T: DeserializeOwned>(data: &str) -> Result<T, String> {
    serde_json::from_str(data).map_err(|e| e.to_string())
}

pub(crate) fn command(id: &str, method: &str, topic: &str, symbol: &Symbol) -> Value {
    json!({
        "jsonrpc": "2.0", "type": "command", "method": method,
        "params": {"topic": topic, "symbol": symbol.as_str()}, "id": id,
    })
}

pub(crate) async fn run_market_stream(base_url: &str, subs: Vec<Subscription>, sink: EventSink) {
    let (plan, errors) = Plan::new(&subs);
    for e in errors {
        tracing::error!(session = %sink.session(), error = %e, "not subscribed");
    }
    let base = base_url.trim_end_matches('/');
    let connections = Endpoint::ALL.into_iter().filter_map(|endpoint| {
        let topics = plan.topics(endpoint);
        if topics.is_empty() {
            return None;
        }
        let url = format!("{base}/{}", endpoint.path());
        let (plan, sink) = (&plan, &sink);
        Some(async move {
            let (url, topics) = (&url, &topics);
            let name = format!("bullish-{}", endpoint.path());
            let books: Vec<Symbol> = topics
                .iter()
                .filter(|(topic, _)| *topic == L2)
                .map(|(_, symbol)| symbol.clone())
                .collect();
            reconnect_books(&name, sink, &books, move || {
                connection(url, topics, plan, sink)
            })
            .await;
        })
    });
    futures_util::future::join_all(connections).await;
}

async fn connection(
    url: &str,
    topics: &[(&'static str, Symbol)],
    plan: &Plan,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    let mut state = MarketState::new(plan, Timestamp::now());
    let mut pending: HashMap<String, String> = HashMap::new();
    let mut next_id = 1_u64;
    for (topic, symbol) in topics {
        let id = next_id.to_string();
        next_id += 1;
        ws.send_json(&command(&id, "subscribe", topic, symbol))
            .await?;
        pending.insert(id, format!("{topic} {symbol}"));
    }
    let mut clock = tokio::time::interval(Duration::from_secs(1));
    clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let out = tokio::select! {
            text = ws.recv(sink) => {
                let text = text?;
                match state.parse(&text) {
                    Ok(out) => out,
                    Err(e) => {
                        tracing::warn!(error = %e, message = %truncate(&text), "bad Bullish market message");
                        continue;
                    }
                }
            }
            _ = clock.tick(), if state.has_klines() => Outcome {
                events: state.on_tick(Timestamp::now()),
                ..Outcome::default()
            },
        };
        if let Some(id) = &out.answered
            && let Some(what) = pending.remove(id)
        {
            if let Some(failure) = &out.failure {
                tracing::error!(session = %sink.session(), "Bullish subscription {what} failed: {failure}");
            }
            if pending.is_empty() && !ws.is_connected() {
                tracing::info!(session = %sink.session(), url, "bullish market stream subscribed");
                ws.mark_connected(sink).await?;
            }
        }
        for event in out.events {
            sink.market(event).await?;
        }
        for symbol in out.resubscribe {
            state.reset_book(&symbol);
            let unsub = format!("u{next_id}");
            let sub = format!("s{next_id}");
            next_id += 1;
            ws.send_json(&command(&unsub, "unsubscribe", L2, &symbol))
                .await?;
            ws.send_json(&command(&sub, "subscribe", L2, &symbol))
                .await?;
        }
    }
}

fn truncate(text: &str) -> &str {
    arrakis_exchange::http::truncate(text, 500)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn testdata(name: &str) -> Vec<String> {
        let path = format!("{}/tests/testdata/{name}", env!("CARGO_MANIFEST_DIR"));
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn btc() -> Symbol {
        Symbol::new("BTCUSD")
    }

    fn state(subs: &[Subscription]) -> MarketState {
        let (plan, errors) = Plan::new(subs);
        assert!(errors.is_empty(), "{errors:?}");
        MarketState::new(&plan, Timestamp::from_millis(0))
    }

    #[test]
    fn topics_per_endpoint() {
        let x = Symbol::new("XRPUSDC");
        let subs = [
            Subscription::Depth { symbol: btc() },
            Subscription::BookTicker { symbol: btc() },
            Subscription::KLine {
                symbol: btc(),
                interval: Interval::M1,
            },
            Subscription::KLine {
                symbol: btc(),
                interval: Interval::H1,
            },
            Subscription::Trade { symbol: btc() },
            Subscription::Trade { symbol: x.clone() },
            Subscription::Ticker { symbol: x.clone() },
            Subscription::KLine {
                symbol: x.clone(),
                interval: Interval::M3,
            },
        ];
        let (plan, errors) = Plan::new(&subs);
        assert_eq!(errors.len(), 1, "no 3m candles");
        assert_eq!(plan.topics(Endpoint::Orderbook), [(L2, btc()), (L1, btc())]);
        assert_eq!(
            plan.topics(Endpoint::Trades),
            [(TRADES, btc()), (TRADES, x.clone())]
        );
        assert_eq!(plan.topics(Endpoint::Tick), [(TICK, x)]);
        let c = command("7", "subscribe", L2, &btc());
        assert_eq!(
            c,
            json!({"jsonrpc": "2.0", "type": "command", "method": "subscribe",
                   "params": {"topic": "l2Orderbook", "symbol": "BTCUSD"}, "id": "7"})
        );
        let ping: Value = match options().heartbeat {
            Heartbeat::Text { message, .. } => serde_json::from_str(&message).unwrap(),
            other => panic!("{other:?}"),
        };
        assert_eq!(ping["method"], "keepalivePing");
    }

    #[test]
    fn answers_and_failures() {
        let mut s = state(&[Subscription::Depth { symbol: btc() }]);
        let ok = r#"{"jsonrpc": "2.0","id": "1","result": {"responseCode": "200","responseCodeName": "OK","message": "Successfully subscribed ( BTCUSD 2)"}}"#;
        let out = s.parse(ok).unwrap();
        assert_eq!((out.answered.as_deref(), out.failure), (Some("1"), None));
        let bad = r#"{"jsonrpc": "2.0","id": "3","error": {"code": "-32602","errorCode": "29013","errorCodeName": "'NOPEUSD' is not a valid symbol"}}"#;
        let out = s.parse(bad).unwrap();
        assert_eq!(out.answered.as_deref(), Some("3"));
        assert_eq!(
            out.failure.as_deref(),
            Some("29013 'NOPEUSD' is not a valid symbol")
        );
        let pong = r#"{"id":"keepalive","jsonrpc":"2.0","result":{"responseCodeName":"OK","responseCode":200,"message":"Keep alive pong"}}"#;
        assert_eq!(s.parse(pong).unwrap(), Outcome::default());
    }

    #[test]
    fn captured_books_snapshot_then_deltas_and_tops() {
        let mut s = state(&[
            Subscription::Depth { symbol: btc() },
            Subscription::BookTicker { symbol: btc() },
        ]);
        let mut events = Vec::new();
        for line in testdata("l2_btcusd.jsonl") {
            events.extend(s.parse(&line).unwrap().events);
        }
        let mut it = events.iter();
        let Some(MarketEvent::Book(BookUpdate::Snapshot(b))) = it.next() else {
            panic!("{events:?}")
        };
        assert_eq!(
            (
                b.bids.len(),
                b.asks.len(),
                b.update_id,
                b.event_time.as_millis()
            ),
            (191, 200, 2779493680, 1798135351368)
        );
        assert_eq!(
            (b.bids[0].price.get(), b.asks[0].price.get()),
            (dec!(49437.6), dec!(49437.7))
        );
        let Some(MarketEvent::BookTicker(t)) = it.next() else {
            panic!("{events:?}")
        };
        assert_eq!(
            (t.bid.quantity.get(), t.ask.quantity.get()),
            (dec!(0.00959069), dec!(0.00224203))
        );
        let Some(MarketEvent::Book(BookUpdate::Delta(d))) = it.next() else {
            panic!("{events:?}")
        };
        assert_eq!(d.update_id, 2779493682);
        assert!(d.bids.len() + d.asks.len() < 391, "smaller than the book");
        assert!(d.bids.iter().any(|l| l.quantity.get() == dec!(0.00951636)));
        assert!(matches!(it.next(), Some(MarketEvent::BookTicker(_))));
        let Some(MarketEvent::Book(BookUpdate::Delta(d))) = it.next() else {
            panic!("{events:?}")
        };
        assert_eq!(d.update_id, 2779493685);
        assert!(it.next().is_none());
    }

    #[test]
    fn captured_book_gap_is_a_snapshot() {
        let mut s = state(&[Subscription::Depth { symbol: btc() }]);
        let lines = testdata("l2_btcusd.jsonl");
        let books: Vec<&String> = lines.iter().filter(|l| l.contains("V1TALevel2")).collect();
        s.parse(books[0]).unwrap();
        // The second book is lost.
        let out = s.parse(books[2]).unwrap();
        assert!(
            matches!(out.events.as_slice(), [MarketEvent::Book(BookUpdate::Snapshot(b))] if b.update_id == 2779493685),
            "{out:?}"
        );
        assert!(out.resubscribe.is_empty());
        // A repeat is dropped.
        assert!(s.parse(books[1]).unwrap().events.is_empty());
    }

    #[test]
    fn an_unknown_l2_update_resubscribes() {
        let mut s = state(&[Subscription::Depth { symbol: btc() }]);
        let line = testdata("l2_btcusd.jsonl")
            .into_iter()
            .find(|l| l.contains("V1TALevel2"))
            .unwrap()
            .replacen(r#""type":"snapshot""#, r#""type":"update""#, 1);
        let out = s.parse(&line).unwrap();
        assert_eq!(
            out.events,
            [MarketEvent::Book(BookUpdate::Stale { symbol: btc() })]
        );
        assert_eq!(out.resubscribe, [btc()]);
    }

    #[test]
    fn captured_trades_skip_the_snapshot() {
        let mut s = state(&[
            Subscription::Trade { symbol: btc() },
            Subscription::Trade {
                symbol: Symbol::new("XRPUSD"),
            },
        ]);
        let mut trades = Vec::new();
        for line in testdata("trades.jsonl") {
            for e in s.parse(&line).unwrap().events {
                match e {
                    MarketEvent::Trade(t) => trades.push(t),
                    other => panic!("{other:?}"),
                }
            }
        }
        let [t] = trades.as_slice() else {
            panic!("{trades:?}")
        };
        assert_eq!(
            (
                t.trade_id.as_str(),
                t.price.get(),
                t.quantity.get(),
                t.taker_side,
                t.traded_at.as_millis()
            ),
            (
                "100140000122496457",
                dec!(49387.1150),
                dec!(0.02504889),
                arrakis_types::Side::Buy,
                1798135388725
            )
        );
    }

    #[test]
    fn trades_feed_klines() {
        let mut s = state(&[Subscription::KLine {
            symbol: btc(),
            interval: Interval::M1,
        }]);
        let update = testdata("trades.jsonl")
            .into_iter()
            .find(|l| l.contains(r#""type":"update""#))
            .unwrap();
        let out = s.parse(&update).unwrap();
        let [MarketEvent::KLine(k)] = out.events.as_slice() else {
            panic!("{out:?}")
        };
        assert!(!k.closed);
        assert_eq!(
            (k.start_time.as_millis(), k.close.get(), k.trade_count),
            (1798135380000, dec!(49387.1150), 1)
        );
        let closed = s.on_tick(Timestamp::from_millis(1798135443000));
        assert!(
            matches!(closed.as_slice(), [MarketEvent::KLine(k)] if k.closed),
            "{closed:?}"
        );
    }

    #[test]
    fn captured_ticks() {
        let mut s = state(&[
            Subscription::Ticker { symbol: btc() },
            Subscription::Ticker {
                symbol: Symbol::new("XRPUSD"),
            },
        ]);
        let mut tickers = Vec::new();
        for line in testdata("tick.jsonl") {
            for e in s.parse(&line).unwrap().events {
                match e {
                    MarketEvent::Ticker(t) => tickers.push(t),
                    other => panic!("{other:?}"),
                }
            }
        }
        // XRPUSD has had no trades for a day: no ticker.
        assert_eq!(tickers.len(), 2);
        assert!(tickers.iter().all(|t| t.symbol == btc()));
        assert_eq!(
            (tickers[0].open.get(), tickers[0].last.get()),
            (dec!(46843.5289), dec!(49375.0884))
        );
    }
}
