//! OKX WebSocket: `public` (best bid/ask, trades, order books, tickers),
//! `business` (candles) and `private` (account, orders) endpoints.
//!
//! OKX closes a connection after 30 s without traffic; the client sends a
//! text `ping` and gets `pong` back.
//!
//! - Order books: the `books` channel (400 levels), kept locally and
//!   checked by sequence id and, when OKX sends one, checksum
//!   ([`LocalBook`]); out of sync, the book goes stale and the channel is
//!   resubscribed for a new snapshot. OKX itself deletes (size 0) levels
//!   that leave the top 400.
//!   Book tickers keep their own `bbo-tbt` channel.
//! - Candles: OKX sends intervals without trades as flat zero-volume
//!   candles, in the stream and over REST, so there is nothing to fill.

use std::collections::HashMap;
use std::time::Duration;

use arrakis_exchange::depth_symbols;
use arrakis_exchange::reconnect_books;
use arrakis_exchange::{
    EventSink, Heartbeat, StreamError, WsConnection, WsOptions, reconnect_loop,
};
use arrakis_types::{
    AccountEvent, BookLevels, BookTicker, BookUpdate, MarketEvent, MarketType, Price, PriceLevel,
    PublicTrade, Quantity, Subscription, Symbol, Timestamp, TradeId,
};
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::book::{Applied, LocalBook, RawLevel};
use crate::convert;
use crate::model::{
    AccountBalance, OrderDetail, WsBook, WsBookUpdate, WsMessage, WsTicker, WsTrade,
};
use crate::rest::{Keys, RestClient, sign};

/// The order book channel: 400 levels per side, updates every 100 ms.
const BOOK_CHANNEL: &str = "books";

fn options() -> WsOptions {
    WsOptions::new(
        Duration::from_secs(60),
        Heartbeat::Text {
            every: Duration::from_secs(20),
            message: "ping".into(),
        },
    )
}

#[derive(Debug, PartialEq)]
pub(crate) enum Parsed<T> {
    LoggedIn,
    Subscribed,
    Events(Vec<T>),
    Error(String),
    Ignored,
}

/// A subscription with its OKX instrument id.
pub(crate) type Resolved = (Subscription, String);

/// Channel arguments for one endpoint: candles go to `business`, the rest
/// to `public`.
pub(crate) fn subscribe_args(subs: &[Resolved], business: bool) -> Vec<Value> {
    let mut args: Vec<Value> = Vec::new();
    for (sub, inst_id) in subs {
        let arg = match sub {
            Subscription::KLine { interval, .. } if business => {
                // Resolved subscriptions have supported intervals.
                let Ok(bar) = convert::bar(*interval) else {
                    continue;
                };
                json!({"channel": format!("candle{bar}"), "instId": inst_id})
            }
            Subscription::BookTicker { .. } if !business => {
                json!({"channel": "bbo-tbt", "instId": inst_id})
            }
            Subscription::Trade { .. } if !business => {
                json!({"channel": "trades", "instId": inst_id})
            }
            Subscription::Depth { .. } if !business => book_arg(inst_id),
            Subscription::Ticker { .. } if !business => {
                json!({"channel": "tickers", "instId": inst_id})
            }
            _ => continue,
        };
        if !args.contains(&arg) {
            args.push(arg);
        }
    }
    args
}

fn book_arg(inst_id: &str) -> Value {
    json!({"channel": BOOK_CHANNEL, "instId": inst_id})
}

/// Unsubscribes and subscribes again the order books of `inst_ids`: OKX
/// answers the subscription with a fresh snapshot.
pub(crate) fn resubscribe_messages(inst_ids: &[String]) -> [Value; 2] {
    let args: Vec<Value> = inst_ids.iter().map(|id| book_arg(id)).collect();
    [
        json!({"op": "unsubscribe", "args": args}),
        json!({"op": "subscribe", "args": args}),
    ]
}

/// What one market message produced.
#[derive(Debug, PartialEq)]
pub(crate) struct Outcome {
    pub parsed: Parsed<MarketEvent>,
    /// Instrument ids whose order book is to be resubscribed.
    pub resubscribe: Vec<String>,
}

impl From<Parsed<MarketEvent>> for Outcome {
    fn from(parsed: Parsed<MarketEvent>) -> Self {
        Self {
            parsed,
            resubscribe: Vec::new(),
        }
    }
}

/// Per-connection state: the order books.
#[derive(Debug, Clone, Default)]
pub(crate) struct MarketState {
    /// Instrument id -> (symbol, book).
    books: HashMap<String, (Symbol, LocalBook)>,
}

impl MarketState {
    pub(crate) fn new(subs: &[Resolved]) -> Self {
        let books = subs
            .iter()
            .filter(|(sub, _)| matches!(sub, Subscription::Depth { .. }))
            .map(|(sub, id)| (id.clone(), (sub.symbol().clone(), LocalBook::default())))
            .collect();
        Self { books }
    }

    pub(crate) fn parse(&mut self, text: &str) -> Result<Outcome, String> {
        if text == "pong" {
            return Ok(Parsed::Ignored.into());
        }
        let msg: WsMessage = serde_json::from_str(text).map_err(|e| e.to_string())?;
        match msg.arg.as_ref() {
            Some(arg) if msg.event.is_none() && arg.channel == BOOK_CHANNEL => {
                let inst_id = arg.inst_id.clone();
                let snapshot = msg.action.as_deref() == Some("snapshot");
                let mut out = Outcome::from(Parsed::Events(Vec::new()));
                for update in data::<WsBookUpdate>(msg.data)? {
                    self.book(&inst_id, update, snapshot, &mut out)?;
                }
                Ok(out)
            }
            _ => parse_market(msg).map(Outcome::from),
        }
    }

    fn book(
        &mut self,
        inst_id: &str,
        update: WsBookUpdate,
        snapshot: bool,
        out: &mut Outcome,
    ) -> Result<(), String> {
        let Some((symbol, book)) = self.books.get_mut(inst_id) else {
            return Ok(());
        };
        let Parsed::Events(events) = &mut out.parsed else {
            unreachable!("book outcomes are events")
        };
        let parse = |rows: &[Vec<String>]| -> Result<Vec<RawLevel>, String> {
            rows.iter().map(|r| RawLevel::parse(r)).collect()
        };
        let bids = parse(&update.bids)?;
        let asks = parse(&update.asks)?;
        let levels = |bids: Vec<PriceLevel>, asks: Vec<PriceLevel>| BookLevels {
            symbol: symbol.clone(),
            bids,
            asks,
            // OKX ids are positive; a snapshot's is never negative.
            update_id: u64::try_from(update.seq_id).unwrap_or(0),
            event_time: Timestamp::from_millis(update.ts),
        };
        let result = if snapshot {
            book.snapshot(bids, asks, update.seq_id, update.checksum)
                .map(|()| None)
        } else if !book.is_synced() {
            // Waiting for the snapshot of a resubscription.
            return Ok(());
        } else {
            let delta = (
                bids.iter().map(price_level).collect::<Vec<_>>(),
                asks.iter().map(price_level).collect::<Vec<_>>(),
            );
            book.update(
                bids,
                asks,
                update.prev_seq_id,
                update.seq_id,
                update.checksum,
            )
            .map(|applied| Some((applied, delta)))
        };
        match result {
            // A snapshot, or a sequence reset: the whole book, so that the
            // smaller update ids that follow are not taken for repeats.
            Ok(None | Some((Applied::SequenceReset, _))) => {
                events.push(MarketEvent::Book(BookUpdate::Snapshot(levels(
                    book.bids().map(price_level).collect(),
                    book.asks().map(price_level).collect(),
                ))));
            }
            Ok(Some((Applied::Update, (bids, asks)))) => {
                // Heartbeats change nothing.
                if !bids.is_empty() || !asks.is_empty() {
                    events.push(MarketEvent::Book(BookUpdate::Delta(levels(bids, asks))));
                }
            }
            Err(e) => {
                tracing::warn!(%symbol, error = %e, "OKX order book out of sync; resubscribing");
                events.push(MarketEvent::Book(BookUpdate::Stale {
                    symbol: symbol.clone(),
                }));
                out.resubscribe.push(inst_id.to_owned());
            }
        }
        Ok(())
    }
}

fn price_level(l: &RawLevel) -> PriceLevel {
    PriceLevel {
        price: Price::new(l.price),
        quantity: Quantity::new(l.size),
    }
}

pub(crate) async fn run_market_stream(
    public_url: &str,
    business_url: &str,
    subs: Vec<Resolved>,
    sink: EventSink,
) {
    let public = subscribe_args(&subs, false);
    let business = subscribe_args(&subs, true);
    let state = MarketState::new(&subs);
    let run = |name: &'static str, url: &str, args: Vec<Value>, books: Vec<Symbol>| {
        let sink = sink.clone();
        let url = url.to_owned();
        let state = state.clone();
        async move {
            if args.is_empty() {
                return;
            }
            reconnect_books(name, &sink, &books, || {
                market_connection(&url, &args, state.clone(), &sink)
            })
            .await;
        }
    };
    tokio::join!(
        // Books are on the public connection.
        run(
            "okx-market-public",
            public_url,
            public,
            depth_symbols(subs.iter().map(|(s, _)| s)),
        ),
        run("okx-market-business", business_url, business, Vec::new()),
    );
}

async fn market_connection(
    url: &str,
    args: &[Value],
    mut state: MarketState,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    ws.send_json(&json!({"op": "subscribe", "args": args}))
        .await?;
    loop {
        let text = ws.recv(sink).await?;
        let out = match state.parse(&text) {
            Ok(out) => out,
            Err(e) => {
                tracing::warn!(error = %e, message = %text, "bad OKX market message");
                continue;
            }
        };
        match out.parsed {
            Parsed::Subscribed => {
                if !ws.is_connected() {
                    tracing::info!(session = %sink.session(), url, "okx market stream subscribed");
                }
                ws.mark_connected(sink).await?;
            }
            Parsed::Events(events) => {
                for event in events {
                    sink.market(event).await?;
                }
            }
            Parsed::Error(message) => return Err(ws.error(format!("OKX: {message}"))),
            Parsed::LoggedIn | Parsed::Ignored => {}
        }
        if !out.resubscribe.is_empty() {
            for message in resubscribe_messages(&out.resubscribe) {
                ws.send_json(&message).await?;
            }
        }
    }
}

fn data<T: DeserializeOwned>(data: Option<Value>) -> Result<Vec<T>, String> {
    serde_json::from_value(data.unwrap_or_default()).map_err(|e| e.to_string())
}

fn level(row: &[String]) -> Result<PriceLevel, String> {
    let [price, quantity, ..] = row else {
        return Err(format!("book level {row:?}"));
    };
    let parse = |s: &str| s.parse::<Decimal>().map_err(|e| format!("{s:?}: {e}"));
    Ok(PriceLevel {
        price: Price::new(parse(price)?),
        quantity: Quantity::new(parse(quantity)?),
    })
}

/// Events that are not data: subscription acks, errors, notices.
fn event_message<T>(msg: &WsMessage) -> Parsed<T> {
    match msg.event.as_deref() {
        Some("login") if msg.code == "0" || msg.code.is_empty() => Parsed::LoggedIn,
        Some("subscribe") => Parsed::Subscribed,
        Some("error" | "login") => Parsed::Error(format!("{} (code {})", msg.msg, msg.code)),
        // 64008: "The connection will soon be closed for a service
        // upgrade": reconnect now rather than lose updates. Other notices
        // (such as 64010, a deprecated port) are informational.
        Some("notice") if msg.code == "64008" => {
            Parsed::Error(format!("notice: {} (code {})", msg.msg, msg.code))
        }
        Some("notice") => {
            tracing::warn!(code = %msg.code, "OKX notice: {}", msg.msg);
            Parsed::Ignored
        }
        _ => Parsed::Ignored,
    }
}

/// Market messages that need no state (everything but order books).
fn parse_market(msg: WsMessage) -> Result<Parsed<MarketEvent>, String> {
    let Some(arg) = msg.arg.as_ref().filter(|_| msg.event.is_none()) else {
        return Ok(event_message(&msg));
    };
    let symbol = convert::symbol(&arg.inst_id);
    let events = match arg.channel.as_str() {
        "bbo-tbt" => data::<WsBook>(msg.data)?
            .iter()
            .filter_map(|book| match (book.bids.first(), book.asks.first()) {
                (Some(bid), Some(ask)) => Some((bid, ask, book.ts)),
                _ => None,
            })
            .map(|(bid, ask, ts)| {
                Ok(MarketEvent::BookTicker(BookTicker {
                    symbol: symbol.clone(),
                    bid: level(bid)?,
                    ask: level(ask)?,
                    updated_at: Timestamp::from_millis(ts),
                }))
            })
            .collect::<Result<_, String>>()?,
        "trades" => data::<WsTrade>(msg.data)?
            .iter()
            .map(|t| {
                Ok(MarketEvent::Trade(PublicTrade {
                    symbol: convert::symbol(&t.inst_id),
                    trade_id: TradeId::new(&t.trade_id),
                    price: Price::new(t.px),
                    quantity: Quantity::new(t.sz),
                    taker_side: convert::side(&t.side).map_err(|e| e.to_string())?,
                    traded_at: Timestamp::from_millis(t.ts),
                }))
            })
            .collect::<Result<_, String>>()?,
        "tickers" => data::<WsTicker>(msg.data)?
            .iter()
            .map(|t| MarketEvent::Ticker(convert::ticker(t)))
            .collect(),
        channel => match channel
            .strip_prefix("candle")
            .and_then(convert::interval_of_bar)
        {
            Some(interval) => data::<Vec<String>>(msg.data)?
                .iter()
                .map(|row| {
                    convert::kline(&symbol, interval, row)
                        .map(MarketEvent::KLine)
                        .map_err(|e| e.to_string())
                })
                .collect::<Result<_, String>>()?,
            None => return Ok(Parsed::Ignored),
        },
    };
    Ok(Parsed::Events(events))
}

/// The login request: the signature covers the timestamp (in seconds)
/// and `GET/users/self/verify`.
pub(crate) fn login_message(keys: &Keys, now: Timestamp) -> Value {
    let timestamp = (now.as_millis() / 1000).to_string();
    json!({
        "op": "login",
        "args": [{
            "apiKey": keys.credentials.api_key,
            "passphrase": keys.passphrase,
            "timestamp": timestamp,
            "sign": sign(keys.credentials.secret(), &timestamp, "GET", "/users/self/verify", ""),
        }]
    })
}

pub(crate) fn private_subscribe_message(market_type: MarketType) -> Value {
    json!({
        "op": "subscribe",
        "args": [
            {"channel": "account"},
            {"channel": "orders", "instType": convert::inst_type(market_type)},
        ]
    })
}

pub(crate) async fn run_user_stream(
    url: &str,
    keys: &Keys,
    rest: &RestClient,
    market_type: MarketType,
    sink: EventSink,
) {
    reconnect_loop("okx-user", &sink, || async {
        let now = rest.server_now().await;
        user_connection(url, keys, now, market_type, &sink).await
    })
    .await;
}

async fn user_connection(
    url: &str,
    keys: &Keys,
    now: Timestamp,
    market_type: MarketType,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    ws.send_json(&login_message(keys, now)).await?;
    loop {
        let text = ws.recv(sink).await?;
        match parse_user_message(&text, market_type) {
            Ok(Parsed::LoggedIn) => {
                ws.send_json(&private_subscribe_message(market_type))
                    .await?;
            }
            Ok(Parsed::Subscribed) => {
                if !ws.is_connected() {
                    tracing::info!(session = %sink.session(), "okx user stream subscribed");
                }
                ws.mark_connected(sink).await?;
            }
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.account(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => return Err(ws.error(format!("OKX: {message}"))),
            Ok(Parsed::Ignored) => {}
            Err(e) => tracing::error!(error = %e, message = %text, "bad OKX user message"),
        }
    }
}

pub(crate) fn parse_user_message(
    text: &str,
    market_type: MarketType,
) -> Result<Parsed<AccountEvent>, String> {
    if text == "pong" {
        return Ok(Parsed::Ignored);
    }
    let msg: WsMessage = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let Some(arg) = msg.arg.as_ref().filter(|_| msg.event.is_none()) else {
        return Ok(event_message(&msg));
    };
    let events = match arg.channel.as_str() {
        "account" => data::<AccountBalance>(msg.data)?
            .iter()
            .map(|a| AccountEvent::Balances(a.details.iter().map(convert::balance).collect()))
            .collect(),
        "orders" => {
            let mut events = Vec::new();
            for o in data::<OrderDetail>(msg.data)? {
                // The fill first, so the position moves before the order
                // is reported filled.
                if let Some(trade) = convert::fill(&o, market_type) {
                    events.push(AccountEvent::Trade(trade.map_err(|e| e.to_string())?));
                }
                let order = convert::order(&o, market_type).map_err(|e| e.to_string())?;
                events.push(AccountEvent::Order(order));
            }
            events
        }
        _ => return Ok(Parsed::Ignored),
    };
    Ok(Parsed::Events(events))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_exchange::Credentials;
    use arrakis_types::{Interval, OrderStatus, Side, Symbol};
    use rust_decimal_macros::dec;

    fn parse_market_message(text: &str) -> Result<Parsed<MarketEvent>, String> {
        MarketState::default().parse(text).map(|out| out.parsed)
    }

    fn resolved() -> Vec<Resolved> {
        let symbol = Symbol::new("BTCUSDT");
        let id = "BTC-USDT".to_owned();
        vec![
            (
                Subscription::KLine {
                    symbol: symbol.clone(),
                    interval: Interval::H6,
                },
                id.clone(),
            ),
            (
                Subscription::BookTicker {
                    symbol: symbol.clone(),
                },
                id.clone(),
            ),
            (Subscription::Trade { symbol }, id),
        ]
    }

    #[test]
    fn candles_go_to_business_the_rest_to_public() {
        let mut subs = resolved();
        let symbol = Symbol::new("BTCUSDT");
        subs.push((
            Subscription::Depth {
                symbol: symbol.clone(),
            },
            "BTC-USDT".into(),
        ));
        subs.push((Subscription::Ticker { symbol }, "BTC-USDT".into()));
        assert_eq!(
            subscribe_args(&subs, true),
            vec![json!({"channel": "candle6Hutc", "instId": "BTC-USDT"})]
        );
        assert_eq!(
            subscribe_args(&subs, false),
            vec![
                json!({"channel": "bbo-tbt", "instId": "BTC-USDT"}),
                json!({"channel": "trades", "instId": "BTC-USDT"}),
                json!({"channel": "books", "instId": "BTC-USDT"}),
                json!({"channel": "tickers", "instId": "BTC-USDT"}),
            ]
        );
    }

    fn depth_state() -> MarketState {
        MarketState::new(&[(
            Subscription::Depth {
                symbol: Symbol::new("BTCUSDT"),
            },
            "BTC-USDT".into(),
        )])
    }

    // Checksums: CRC32 (Python's `zlib.crc32`, read as a signed 32-bit
    // integer) of the documented string of the book after each message:
    // "8476:256:8476.98:415:8475.5:1.5:8477:7" -> 1608737148,
    // "8476:256:8476.98:400:8477:7:8478:2" -> 1286967380,
    // "8476:300:8476.98:400:8477:7:8478:2" -> -1802953250.
    const SNAPSHOT: &str = r#"{"arg":{"channel":"books","instId":"BTC-USDT"},"action":"snapshot","data":[{
        "asks":[["8476.98","415","0","13"],["8477","7","0","2"]],
        "bids":[["8476","256","0","12"],["8475.5","1.5","0","1"]],
        "ts":"1597026383085","checksum":1608737148,"prevSeqId":-1,"seqId":100}]}"#;
    const UPDATE: &str = r#"{"arg":{"channel":"books","instId":"BTC-USDT"},"action":"update","data":[{
        "asks":[["8476.98","400","0","12"],["8478","2","0","1"]],
        "bids":[["8475.5","0","0","0"]],
        "ts":"1597026383185","checksum":1286967380,"prevSeqId":100,"seqId":101}]}"#;
    const HEARTBEAT: &str = r#"{"arg":{"channel":"books","instId":"BTC-USDT"},"action":"update","data":[{
        "asks":[],"bids":[],"ts":"1597026443185","checksum":1286967380,"prevSeqId":101,"seqId":101}]}"#;
    const RESET: &str = r#"{"arg":{"channel":"books","instId":"BTC-USDT"},"action":"update","data":[{
        "asks":[],"bids":[["8476","300","0","3"]],
        "ts":"1597026443285","checksum":-1802953250,"prevSeqId":101,"seqId":5}]}"#;

    fn levels(levels: &[PriceLevel]) -> Vec<(Decimal, Decimal)> {
        levels
            .iter()
            .map(|l| (l.price.get(), l.quantity.get()))
            .collect()
    }

    fn book_events(s: &mut MarketState, text: &str) -> (Vec<MarketEvent>, Vec<String>) {
        let out = s.parse(text).unwrap();
        let Parsed::Events(events) = out.parsed else {
            panic!("{out:?}")
        };
        (events, out.resubscribe)
    }

    #[test]
    fn books_snapshot_deltas_heartbeats_and_resets() {
        let mut s = depth_state();
        let (evs, resub) = book_events(&mut s, SNAPSHOT);
        assert!(resub.is_empty());
        let [MarketEvent::Book(BookUpdate::Snapshot(b))] = evs.as_slice() else {
            panic!("{evs:?}")
        };
        assert_eq!(b.symbol.as_str(), "BTCUSDT");
        assert_eq!(
            levels(&b.bids),
            vec![(dec!(8476), dec!(256)), (dec!(8475.5), dec!(1.5))]
        );
        assert_eq!(
            levels(&b.asks),
            vec![(dec!(8476.98), dec!(415)), (dec!(8477), dec!(7))]
        );
        assert_eq!(
            (b.update_id, b.event_time.as_millis()),
            (100, 1597026383085)
        );

        let (evs, resub) = book_events(&mut s, UPDATE);
        assert!(resub.is_empty());
        let [MarketEvent::Book(BookUpdate::Delta(d))] = evs.as_slice() else {
            panic!("{evs:?}")
        };
        // A removed level is a zero quantity.
        assert_eq!(levels(&d.bids), vec![(dec!(8475.5), dec!(0))]);
        assert_eq!(
            levels(&d.asks),
            vec![(dec!(8476.98), dec!(400)), (dec!(8478), dec!(2))]
        );
        assert_eq!(
            (d.update_id, d.event_time.as_millis()),
            (101, 1597026383185)
        );

        // A heartbeat keeps the sequence and sends nothing.
        assert_eq!(book_events(&mut s, HEARTBEAT), (vec![], vec![]));

        // A sequence reset: the whole book again, with the new id.
        let (evs, resub) = book_events(&mut s, RESET);
        assert!(resub.is_empty());
        let [MarketEvent::Book(BookUpdate::Snapshot(b))] = evs.as_slice() else {
            panic!("{evs:?}")
        };
        assert_eq!(b.update_id, 5);
        assert_eq!(levels(&b.bids), vec![(dec!(8476), dec!(300))]);
        assert_eq!(b.asks.len(), 3);
    }

    #[test]
    fn a_sequence_gap_goes_stale_and_resubscribes() {
        let mut s = depth_state();
        book_events(&mut s, SNAPSHOT);
        let gap = UPDATE.replace(r#""prevSeqId":100"#, r#""prevSeqId":99"#);
        let (evs, resub) = book_events(&mut s, &gap);
        assert_eq!(
            evs,
            vec![MarketEvent::Book(BookUpdate::Stale {
                symbol: Symbol::new("BTCUSDT")
            })]
        );
        assert_eq!(resub, vec!["BTC-USDT".to_owned()]);
        assert_eq!(
            resubscribe_messages(&resub),
            [
                json!({"op": "unsubscribe", "args": [{"channel": "books", "instId": "BTC-USDT"}]}),
                json!({"op": "subscribe", "args": [{"channel": "books", "instId": "BTC-USDT"}]}),
            ]
        );
        // Updates wait for the snapshot of the new subscription.
        assert_eq!(book_events(&mut s, UPDATE), (vec![], vec![]));
        let (evs, _) = book_events(&mut s, SNAPSHOT);
        assert!(matches!(
            evs.as_slice(),
            [MarketEvent::Book(BookUpdate::Snapshot(_))]
        ));
        assert!(matches!(
            book_events(&mut s, UPDATE).0.as_slice(),
            [MarketEvent::Book(BookUpdate::Delta(_))]
        ));
    }

    #[test]
    fn a_checksum_mismatch_goes_stale_and_resubscribes() {
        let mut s = depth_state();
        book_events(&mut s, SNAPSHOT);
        let wrong = UPDATE.replace("1286967380", "1286967381");
        let (evs, resub) = book_events(&mut s, &wrong);
        assert!(matches!(
            evs.as_slice(),
            [MarketEvent::Book(BookUpdate::Stale { .. })]
        ));
        assert_eq!(resub, vec!["BTC-USDT".to_owned()]);
        // A snapshot that fails its own checksum too.
        let bad = SNAPSHOT.replace("1608737148", "1");
        let (evs, resub) = book_events(&mut s, &bad);
        assert!(matches!(
            evs.as_slice(),
            [MarketEvent::Book(BookUpdate::Stale { .. })]
        ));
        assert_eq!(resub.len(), 1);
        // Books not subscribed are ignored.
        assert_eq!(
            book_events(&mut MarketState::default(), SNAPSHOT),
            (vec![], vec![])
        );
    }

    #[test]
    fn tickers_from_the_channel() {
        let text = r#"{"arg":{"channel":"tickers","instId":"BTC-USDT"},"data":[{"instType":"SPOT",
            "instId":"BTC-USDT","last":"9999.99","lastSz":"0.1","askPx":"9999.99","askSz":"11",
            "bidPx":"8888.88","bidSz":"5","open24h":"9000","high24h":"10000","low24h":"8888.88",
            "volCcy24h":"2222","vol24h":"2222","sodUtc0":"2222","sodUtc8":"2222","ts":"1597026383085"}]}"#;
        let evs = events(text);
        let [MarketEvent::Ticker(t)] = evs.as_slice() else {
            panic!("{evs:?}")
        };
        assert_eq!(
            (t.open.get(), t.high.get(), t.last.get()),
            (dec!(9000), dec!(10000), dec!(9999.99))
        );
        assert_eq!(t.updated_at.as_millis(), 1597026383085);
    }

    fn events(text: &str) -> Vec<MarketEvent> {
        match parse_market_message(text).unwrap() {
            Parsed::Events(events) => events,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn bbo_and_trades() {
        // Shapes from the OKX v5 docs (bbo-tbt and trades channels).
        let bbo = r#"{"arg":{"channel":"bbo-tbt","instId":"BTC-USDT"},"data":[{
            "asks":[["8476.98","415","0","13"]],"bids":[["8476.97","256","0","12"]],
            "ts":"1597026383085","seqId":123456}]}"#;
        let evs = events(bbo);
        let [MarketEvent::BookTicker(t)] = evs.as_slice() else {
            panic!()
        };
        assert_eq!(t.symbol.as_str(), "BTCUSDT");
        assert_eq!(
            (t.bid.price.get(), t.bid.quantity.get()),
            (dec!(8476.97), dec!(256))
        );
        assert_eq!(t.ask.price.get(), dec!(8476.98));
        assert_eq!(t.updated_at.as_millis(), 1597026383085);

        let trades = r#"{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT",
            "tradeId":"130639474","px":"42219.9","sz":"0.12060306","side":"sell","ts":"1630048897897","count":"3"}]}"#;
        let evs = events(trades);
        let [MarketEvent::Trade(t)] = evs.as_slice() else {
            panic!()
        };
        assert_eq!(
            (t.trade_id.as_str(), t.taker_side),
            ("130639474", Side::Sell)
        );
        assert_eq!(
            (t.price.get(), t.quantity.get()),
            (dec!(42219.9), dec!(0.12060306))
        );
    }

    #[test]
    fn candles() {
        // From bbgo's okex parse_test.go.
        let text = r#"{"arg":{"channel":"candle1m","instId":"BTC-USDT"},"data":[["1597026383085",
            "8533.02","8553.74","8527.17","8548.26","45247","529.5858061","529.5858061","1"]]}"#;
        let evs = events(text);
        let [MarketEvent::KLine(k)] = evs.as_slice() else {
            panic!()
        };
        assert_eq!((k.interval, k.closed), (Interval::M1, true));
        assert_eq!(k.high.get(), dec!(8553.74));
        // Hong Kong-time candles are not an arrakis interval.
        let hk = text.replace("candle1m", "candle1D");
        assert_eq!(parse_market_message(&hk).unwrap(), Parsed::Ignored);
    }

    #[test]
    fn events_and_pong() {
        assert_eq!(parse_market_message("pong").unwrap(), Parsed::Ignored);
        assert_eq!(
            parse_market_message(
                r#"{"event":"subscribe","arg":{"channel":"trades","instId":"BTC-USDT"},"connId":"a4d3ae55"}"#
            )
            .unwrap(),
            Parsed::Subscribed
        );
        assert_eq!(
            parse_market_message(
                r#"{"event":"error","code":"60012","msg":"Invalid request","connId":"a4d3ae55"}"#
            )
            .unwrap(),
            Parsed::Error("Invalid request (code 60012)".into())
        );
        assert_eq!(
            parse_market_message(r#"{"event":"notice","code":"64010","msg":"WebSocket port 8443 will be retired soon. Please migrate to port 443.","connId":"a4d3ae55"}"#).unwrap(),
            Parsed::Ignored
        );
        assert!(matches!(
            parse_market_message(r#"{"event":"notice","code":"64008","msg":"The connection will soon be closed for a service upgrade.","connId":"a4d3ae55"}"#).unwrap(),
            Parsed::Error(_)
        ));
        assert_eq!(
            parse_user_message(
                r#"{"event":"login","code":"0","msg":"","connId":"a4d3ae55"}"#,
                MarketType::Spot
            )
            .unwrap(),
            Parsed::LoggedIn
        );
        assert!(matches!(
            parse_user_message(
                r#"{"event":"error","code":"60009","msg":"Login failed.","connId":"a4d3ae55"}"#,
                MarketType::Spot
            )
            .unwrap(),
            Parsed::Error(_)
        ));
    }

    #[test]
    fn login_signs_seconds_and_the_verify_path() {
        let keys = Keys {
            credentials: Credentials::new("key", "secret"),
            passphrase: "pass".into(),
        };
        let msg = login_message(&keys, Timestamp::from_millis(1_538_054_050_975));
        let arg = &msg["args"][0];
        assert_eq!(arg["timestamp"], "1538054050");
        assert_eq!(arg["passphrase"], "pass");
        // printf '%s' '1538054050GET/users/self/verify' | openssl dgst -sha256 -hmac secret -binary | base64
        assert_eq!(arg["sign"], "Gj2hQIVKFcXbiwCak8SmVOu5mxPCizWDdmUAhbx8Z+s=");
        assert_eq!(
            private_subscribe_message(MarketType::Margin { isolated: false })["args"][1],
            json!({"channel": "orders", "instType": "MARGIN"})
        );
    }

    #[test]
    fn account_push_from_bbgo() {
        let text = include_str!("../tests/testdata/ws_account.json");
        let Parsed::Events(events) = parse_user_message(text, MarketType::Spot).unwrap() else {
            panic!()
        };
        let [AccountEvent::Balances(b)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(b.len(), 2);
        assert_eq!((b[0].currency.as_str(), b[0].available), ("BTC", dec!(1)));
        assert_eq!(
            (b[1].currency.as_str(), b[1].available),
            ("USDT", dec!(41307))
        );
    }

    #[test]
    fn market_buy_lifecycle_from_bbgo() {
        // Three pushes of one quote-sized market buy: placed, filled, done.
        let lines: Vec<&str> = include_str!("../tests/testdata/ws_orders_market_buy.jsonl")
            .lines()
            .filter(|l| !l.trim().is_empty())
            .collect();
        let parse = |text: &str| match parse_user_message(text, MarketType::Spot).unwrap() {
            Parsed::Events(events) => events,
            other => panic!("{other:?}"),
        };

        let evs = parse(lines[0]);

        let [AccountEvent::Order(placed)] = evs.as_slice() else {
            panic!()
        };
        assert_eq!(
            (placed.order_id.as_str(), placed.status),
            ("667364871905857536", OrderStatus::New)
        );
        assert_eq!(placed.symbol.as_str(), "OKBUSDT");
        assert!(!placed.reduce_only);

        let events = parse(lines[1]);
        let [AccountEvent::Trade(t), AccountEvent::Order(o)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(
            (t.trade_id.as_str(), t.side, t.is_maker),
            ("590957341", Side::Buy, false)
        );
        assert_eq!(
            (t.price.get(), t.quantity.get()),
            (dec!(54), dec!(1.844337))
        );
        assert_eq!((t.fee, t.fee_currency.as_str()), (dec!(0.001844337), "OKB"));
        assert_eq!(t.traded_at.as_millis(), 1705384184503);
        assert_eq!(o.status, OrderStatus::PartiallyFilled);

        let evs = parse(lines[2]);

        let [AccountEvent::Order(done)] = evs.as_slice() else {
            panic!()
        };
        assert_eq!(done.status, OrderStatus::Filled);
        assert_eq!(done.executed_quantity.get(), dec!(1.84));
    }
}
