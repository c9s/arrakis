//! KuCoin WebSocket: public market data and the private user stream.
//!
//! Each connection starts with a token from `POST /api/v1/bullet-public`
//! (or the signed `bullet-private`), which also names the server and the
//! ping interval. The server greets with `welcome`, acknowledges each
//! subscription with an `ack` carrying its id, and drops clients that do not
//! send `{"type":"ping"}` within the ping timeout.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use arrakis_exchange::depth_symbols;
use arrakis_exchange::diff_book::DepthDiff;
use arrakis_exchange::http::query_string;
use arrakis_exchange::kline;
use arrakis_exchange::reconnect_books;
use arrakis_exchange::ws::connection_error;
use arrakis_exchange::{
    EventSink, Heartbeat, StreamError, WsConnection, WsOptions, reconnect_loop,
};
use arrakis_types::{
    AccountEvent, Amount, BookTicker, KLine, MarketEvent, MarketType, Price, PriceLevel,
    PublicTrade, Quantity, Subscription, Symbol, Ticker, Timestamp, TradeId,
};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use reqwest::Method;
use serde_json::{Value, json};

use crate::convert;
use crate::depth::{self, Books};
use crate::model::{
    Bullet, WsBalance, WsCandle, WsLevel2, WsMatch, WsMessage, WsOrderChange, WsSnapshotMessage,
    WsTicker,
};
use crate::rest::RestClient;
use crate::symbols::SymbolMap;

pub(crate) const ORDERS_TOPIC: &str = "/spotMarket/tradeOrders";
pub(crate) const BALANCE_TOPIC: &str = "/account/balance";

/// Connection URL and options from a bullet.
pub(crate) fn endpoint(bullet: &Bullet, connect_id: &str) -> Result<(String, WsOptions), String> {
    let server = bullet
        .instance_servers
        .first()
        .ok_or("the bullet lists no instance servers")?;
    let url = format!(
        "{}?{}",
        server.endpoint,
        query_string(&[("token", bullet.token.as_str()), ("connectId", connect_id)])
    );
    let interval = Duration::from_millis(server.ping_interval.max(1000));
    let timeout = Duration::from_millis(server.ping_timeout.max(1000));
    let options = WsOptions::new(
        interval + timeout,
        Heartbeat::Text {
            every: interval,
            message: json!({"id": "arrakis-ping", "type": "ping"}).to_string(),
        },
    );
    Ok((url, options))
}

/// One subscribe request per topic; the id is the topic's position, which
/// the `ack` echoes.
pub(crate) fn subscribe_messages(topics: &[String], private: bool) -> Vec<Value> {
    topics
        .iter()
        .enumerate()
        .map(|(i, topic)| {
            json!({
                "id": i.to_string(),
                "type": "subscribe",
                "topic": topic,
                "privateChannel": private,
                "response": true,
            })
        })
        .collect()
}

/// Market topics for `subs`, with `local` mapping symbols to KuCoin's.
/// Book tickers, matches, level-2 changes and 24h snapshots take many
/// symbols per topic; candles one each.
pub(crate) fn market_topics(
    subs: &[Subscription],
    local: impl Fn(&arrakis_types::Symbol) -> String,
) -> Result<Vec<String>, String> {
    let mut tickers = Vec::new();
    let mut matches = Vec::new();
    let mut level2 = Vec::new();
    let mut snapshots = Vec::new();
    let mut topics = Vec::new();
    for sub in subs {
        let symbol = local(sub.symbol());
        match sub {
            Subscription::KLine { interval, .. } => {
                let kind = convert::interval_type(*interval).map_err(|e| e.to_string())?;
                topics.push(format!("/market/candles:{symbol}_{kind}"));
            }
            Subscription::BookTicker { .. } => tickers.push(symbol),
            Subscription::Trade { .. } => matches.push(symbol),
            Subscription::Depth { .. } => level2.push(symbol),
            Subscription::Ticker { .. } => snapshots.push(symbol),
        }
    }
    for (prefix, mut symbols) in [
        ("/market/ticker:", tickers),
        ("/market/match:", matches),
        ("/market/level2:", level2),
        ("/market/snapshot:", snapshots),
    ] {
        symbols.sort();
        symbols.dedup();
        // KuCoin takes at most 100 symbols per topic.
        for chunk in symbols.chunks(100) {
            topics.push(format!("{prefix}{}", chunk.join(",")));
        }
    }
    topics.sort();
    topics.dedup();
    Ok(topics)
}

#[derive(Debug, PartialEq)]
pub(crate) enum Parsed<T> {
    Welcome,
    Ack(String),
    Pong,
    Events(Vec<T>),
    /// An order book change, for [`Books`] (market streams only).
    Depth(DepthDiff),
    Error(String),
    Ignored,
}

fn control<T>(msg: &WsMessage) -> Parsed<T> {
    match msg.kind.as_str() {
        "welcome" => Parsed::Welcome,
        "ack" => Parsed::Ack(msg.id.clone().unwrap_or_default()),
        "pong" => Parsed::Pong,
        "error" => Parsed::Error(match (&msg.code, &msg.data) {
            (Value::Null, Value::String(s)) => s.clone(),
            (code, Value::String(s)) => format!("{s} (code {code})"),
            (code, data) => format!("code {code}: {data}"),
        }),
        _ => Parsed::Ignored,
    }
}

/// The part of a topic after `:`, e.g. `BTC-USDT_1min`.
fn topic_arg(topic: Option<&str>) -> Option<&str> {
    topic?.split_once(':').map(|(_, arg)| arg)
}

/// Candles KuCoin pushes as they change, never marked closed: a candle
/// counts as closed when the next one starts. KuCoin pushes a candle only
/// when it trades, so the intervals between it and the next without trades
/// are filled with flat candles. Per connection: across a reconnect a
/// missing interval may have traded.
#[derive(Default)]
pub(crate) struct Candles(HashMap<String, KLine>);

impl Candles {
    fn update(&mut self, topic: &str, kline: KLine) -> Vec<KLine> {
        match self.0.get(topic) {
            Some(last) if kline.start_time < last.start_time => vec![],
            Some(last) if kline.start_time > last.start_time => {
                let closed = KLine {
                    closed: true,
                    ..last.clone()
                };
                let mut out = kline::flat_between(&closed, kline.start_time);
                out.insert(0, closed);
                out.push(kline.clone());
                self.0.insert(topic.to_owned(), kline);
                out
            }
            _ => {
                self.0.insert(topic.to_owned(), kline.clone());
                vec![kline]
            }
        }
    }
}

fn decode<T: serde::de::DeserializeOwned>(data: Value) -> Result<T, String> {
    serde_json::from_value(data).map_err(|e| e.to_string())
}

pub(crate) fn parse_market_message(
    text: &str,
    candles: &mut Candles,
) -> Result<Parsed<MarketEvent>, String> {
    let msg: WsMessage = serde_json::from_str(text).map_err(|e| e.to_string())?;
    if msg.kind != "message" {
        return Ok(control(&msg));
    }
    let topic = msg.topic.as_deref().unwrap_or_default();
    let events = match msg.subject.as_deref() {
        Some("trade.ticker") => {
            let local = topic_arg(Some(topic)).ok_or("ticker without symbol")?;
            let t: WsTicker = decode(msg.data)?;
            let level = |p, q| PriceLevel {
                price: Price::new(p),
                quantity: Quantity::new(q),
            };
            vec![MarketEvent::BookTicker(BookTicker {
                symbol: convert::symbol(local),
                bid: level(t.best_bid, t.best_bid_size),
                ask: level(t.best_ask, t.best_ask_size),
                updated_at: t.time.map_or_else(Timestamp::now, Timestamp::from_millis),
            })]
        }
        Some("trade.l3match") => {
            let m: WsMatch = decode(msg.data)?;
            vec![MarketEvent::Trade(PublicTrade {
                symbol: convert::symbol(&m.symbol),
                trade_id: TradeId::new(&m.trade_id),
                price: Price::new(m.price),
                quantity: Quantity::new(m.size),
                taker_side: convert::side(&m.side).map_err(|e| e.to_string())?,
                traded_at: Timestamp::from_millis(m.time / 1_000_000),
            })]
        }
        Some("trade.candles.update" | "trade.candles.add") => {
            let interval = topic_arg(Some(topic))
                .and_then(|arg| arg.rsplit_once('_'))
                .and_then(|(_, kind)| convert::interval_from_type(kind))
                .ok_or_else(|| format!("no interval in topic {topic:?}"))?;
            let c: WsCandle = decode(msg.data)?;
            let kline = convert::kline(&convert::symbol(&c.symbol), interval, &c.candles, false)
                .map_err(|e| e.to_string())?;
            candles
                .update(topic, kline)
                .into_iter()
                .map(MarketEvent::KLine)
                .collect()
        }
        Some("trade.l2update") => {
            let d: WsLevel2 = decode(msg.data)?;
            return depth::diff(d).map(Parsed::Depth);
        }
        Some("trade.snapshot") => {
            // Numbers here are JSON numbers: read them from the text.
            let m: WsSnapshotMessage = serde_json::from_str(text).map_err(|e| e.to_string())?;
            let t = m.data.data;
            let updated_at = Timestamp::from_millis(t.datetime);
            vec![MarketEvent::Ticker(Ticker {
                symbol: convert::symbol(&t.symbol),
                open: Price::new(t.open),
                high: Price::new(t.high),
                low: Price::new(t.low),
                last: Price::new(t.last_traded_price),
                volume: Quantity::new(t.vol),
                quote_volume: Amount::new(t.vol_value),
                trade_count: 0,
                window_start: updated_at - Duration::from_secs(24 * 3600),
                updated_at,
            })]
        }
        _ => return Ok(Parsed::Ignored),
    };
    Ok(Parsed::Events(events))
}

pub(crate) fn parse_user_message(
    text: &str,
    market_type: MarketType,
) -> Result<Parsed<AccountEvent>, String> {
    let msg: WsMessage = serde_json::from_str(text).map_err(|e| e.to_string())?;
    if msg.kind != "message" {
        return Ok(control(&msg));
    }
    let events = match msg.subject.as_deref() {
        Some("orderChange") => {
            let o: WsOrderChange = decode(msg.data)?;
            let mut events = Vec::with_capacity(2);
            // The fill first, so positions are up to date when the strategy
            // sees the order filled.
            if let Some(trade) = convert::ws_trade(&o, market_type).map_err(|e| e.to_string())? {
                events.push(AccountEvent::Trade(trade));
            }
            events.push(AccountEvent::Order(
                convert::ws_order(&o, market_type).map_err(|e| e.to_string())?,
            ));
            events
        }
        Some("account.balance") => {
            let b: WsBalance = decode(msg.data)?;
            convert::ws_balance(&b)
                .map(|b| AccountEvent::Balances(vec![b]))
                .into_iter()
                .collect()
        }
        _ => return Ok(Parsed::Ignored),
    };
    Ok(Parsed::Events(events))
}

/// A connection id unique within this process.
fn connect_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "arrakis{}{}",
        Timestamp::now().as_millis(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// Connects with a fresh bullet, waits for `welcome`, subscribes to
/// `topics` and returns once every subscription is acknowledged.
async fn open(
    bullet: Bullet,
    topics: &[String],
    private: bool,
    sink: &EventSink,
) -> Result<WsConnection, StreamError> {
    let (url, options) =
        endpoint(&bullet, &connect_id()).map_err(|e| connection_error(false, e))?;
    let mut ws = WsConnection::connect(&url, options).await?;
    loop {
        let text = ws.recv(sink).await?;
        let msg: WsMessage = serde_json::from_str(&text)
            .map_err(|e| ws.error(format!("bad KuCoin message: {e}")))?;
        match control::<()>(&msg) {
            Parsed::Welcome => break,
            Parsed::Error(e) => return Err(ws.error(format!("KuCoin error: {e}"))),
            _ => {}
        }
    }
    let mut pending: HashSet<String> = HashSet::new();
    for message in subscribe_messages(topics, private) {
        pending.insert(message["id"].as_str().unwrap_or_default().to_owned());
        ws.send_json(&message).await?;
    }
    while !pending.is_empty() {
        let text = ws.recv(sink).await?;
        let msg: WsMessage = serde_json::from_str(&text)
            .map_err(|e| ws.error(format!("bad KuCoin message: {e}")))?;
        match control::<()>(&msg) {
            Parsed::Ack(id) => {
                pending.remove(&id);
            }
            Parsed::Error(e) => return Err(ws.error(format!("KuCoin subscribe error: {e}"))),
            // Data may arrive for topics acknowledged already; the next
            // message of each topic carries the current state again.
            _ => {}
        }
    }
    ws.mark_connected(sink).await?;
    Ok(ws)
}

pub(crate) async fn run_market_stream(
    rest: &RestClient,
    symbols: &SymbolMap,
    subs: Vec<Subscription>,
    sink: EventSink,
) {
    if subs.is_empty() {
        return;
    }
    let books = depth_symbols(&subs);
    reconnect_books("kucoin-market", &sink, &books, || {
        market_connection(rest, symbols, &subs, &sink)
    })
    .await;
}

async fn market_connection(
    rest: &RestClient,
    symbols: &SymbolMap,
    subs: &[Subscription],
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut locals = HashMap::new();
    // KuCoin's name of each symbol with a depth subscription, by the symbol
    // its messages carry, for snapshots.
    let mut depth_symbols: HashMap<Symbol, String> = HashMap::new();
    for sub in subs {
        let local = symbols
            .local(rest, sub.symbol())
            .await
            .map_err(|e| connection_error(false, e))?;
        if matches!(sub, Subscription::Depth { .. }) {
            depth_symbols.insert(convert::symbol(&local), local.clone());
        }
        locals.insert(sub.symbol().clone(), local);
    }
    let topics =
        market_topics(subs, |s| locals[s].clone()).map_err(|e| connection_error(false, e))?;
    let bullet: Bullet = rest
        .public(Method::POST, "/api/v1/bullet-public", &[])
        .await
        .map_err(|e| connection_error(false, format!("KuCoin public bullet: {e}")))?;
    let mut ws = open(bullet, &topics, false, sink).await?;
    tracing::info!(session = %sink.session(), topics = topics.len(), "kucoin market stream subscribed");
    let mut candles = Candles::default();
    let mut books = Books::default();
    let mut snapshots = FuturesUnordered::new();
    loop {
        let step = tokio::select! {
            text = ws.recv(sink) => {
                let text = text?;
                match parse_market_message(&text, &mut candles) {
                    Ok(Parsed::Events(events)) => {
                        for event in events {
                            sink.market(event).await?;
                        }
                        continue;
                    }
                    Ok(Parsed::Depth(diff)) => books.on_diff(diff),
                    Ok(Parsed::Error(message)) => {
                        return Err(ws.error(format!("KuCoin error: {message}")));
                    }
                    Ok(_) => continue,
                    Err(e) => {
                        tracing::warn!(error = %e, message = %text, "bad KuCoin market message");
                        continue;
                    }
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
            match depth_symbols.get(&symbol) {
                Some(local) => snapshots.push(depth::fetch(rest, symbol, local.clone(), delay)),
                None => tracing::warn!(%symbol, "KuCoin level2 change for an unsubscribed symbol"),
            }
        }
    }
}

pub(crate) async fn run_user_stream(rest: &RestClient, market_type: MarketType, sink: EventSink) {
    reconnect_loop("kucoin-user", &sink, || {
        user_connection(rest, market_type, &sink)
    })
    .await;
}

async fn user_connection(
    rest: &RestClient,
    market_type: MarketType,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let bullet: Bullet = rest
        .signed(Method::POST, "/api/v1/bullet-private", &[], None)
        .await
        .map_err(|e| connection_error(false, format!("KuCoin private bullet: {e}")))?;
    let topics = [ORDERS_TOPIC.to_owned(), BALANCE_TOPIC.to_owned()];
    let mut ws = open(bullet, &topics, true, sink).await?;
    tracing::info!(session = %sink.session(), "kucoin user stream subscribed");
    loop {
        let text = ws.recv(sink).await?;
        match parse_user_message(&text, market_type) {
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.account(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => return Err(ws.error(format!("KuCoin error: {message}"))),
            Ok(_) => {}
            Err(e) => tracing::error!(error = %e, message = %text, "bad KuCoin user message"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{Interval, OrderKind, OrderStatus, Side, Symbol};
    use rust_decimal_macros::dec;

    fn user(text: &str) -> Vec<AccountEvent> {
        match parse_user_message(text, MarketType::Spot).unwrap() {
            Parsed::Events(events) => events,
            other => panic!("expected events, got {other:?}"),
        }
    }

    #[test]
    fn control_messages() {
        let mut candles = Candles::default();
        assert_eq!(
            parse_market_message(include_str!("../tests/testdata/welcome.json"), &mut candles),
            Ok(Parsed::Welcome)
        );
        assert_eq!(
            parse_market_message(include_str!("../tests/testdata/ack.json"), &mut candles),
            Ok(Parsed::Ack("1640198781304".into()))
        );
        assert_eq!(
            parse_market_message(
                r#"{"id":"1","type":"error","code":401,"data":"token is expired"}"#,
                &mut candles
            ),
            Ok(Parsed::Error("token is expired (code 401)".into()))
        );
        assert_eq!(
            parse_market_message(r#"{"id":"arrakis-ping","type":"pong"}"#, &mut candles),
            Ok(Parsed::Pong)
        );
    }

    #[test]
    fn btc_taker_buy() {
        // Funds on hold, then the match, then the filled order.
        let hold = user(include_str!(
            "../tests/testdata/btc-01-account-balance.json"
        ));
        let [AccountEvent::Balances(b)] = hold.as_slice() else {
            panic!("{hold:?}")
        };
        assert_eq!(b[0].currency.as_str(), "USDT");
        assert_eq!(b[0].available, dec!(42.240598061678));
        assert_eq!(b[0].locked, dec!(14.099267307125));

        let matched = user(include_str!("../tests/testdata/btc-02-trade-orders.json"));
        let [AccountEvent::Trade(t), AccountEvent::Order(o)] = matched.as_slice() else {
            panic!("{matched:?}")
        };
        assert_eq!(t.trade_id.as_str(), "61c3728c2e113d2923db40a3");
        assert_eq!(t.order_id.as_str(), "61c3728cfd0c3c0001a16a62");
        assert_eq!(t.symbol, Symbol::new("BTCUSDT"));
        assert_eq!(t.side, Side::Buy);
        assert_eq!(t.price.get(), dec!(48604.5));
        assert_eq!(t.quantity.get(), dec!(0.00028975));
        assert_eq!(t.quote_quantity.get(), dec!(48604.5) * dec!(0.00028975));
        assert!(!t.is_maker);
        assert_eq!(t.fee_currency.as_str(), "USDT");
        assert_eq!(t.traded_at.as_millis(), 1640198796191);
        // Fully matched: the order is filled already.
        assert_eq!(o.status, OrderStatus::Filled);
        assert_eq!(
            o.kind,
            OrderKind::Limit {
                price: Price::new(dec!(48611.5)),
                time_in_force: arrakis_types::TimeInForce::Gtc,
                post_only: false,
            }
        );

        let filled = user(include_str!("../tests/testdata/btc-03-trade-orders.json"));
        let [AccountEvent::Order(o)] = filled.as_slice() else {
            panic!("{filled:?}")
        };
        assert_eq!(o.status, OrderStatus::Filled);
        assert_eq!(o.executed_quantity.get(), dec!(0.00028975));
        assert_eq!(o.created_at.as_millis(), 1640198796191);

        let settled = user(include_str!(
            "../tests/testdata/btc-04-account-balance.json"
        ));
        let [AccountEvent::Balances(b)] = settled.as_slice() else {
            panic!("{settled:?}")
        };
        assert_eq!(b[0].currency.as_str(), "BTC");
        assert_eq!(b[0].available, dec!(0.00028975));
    }

    #[test]
    fn cro_maker_round_trip() {
        let files = [
            include_str!("../tests/testdata/cro-01-account-balance.json"),
            include_str!("../tests/testdata/cro-02-trade-orders.json"),
            include_str!("../tests/testdata/cro-03-trade-orders.json"),
            include_str!("../tests/testdata/cro-04-trade-orders.json"),
            include_str!("../tests/testdata/cro-05-account-balance.json"),
            include_str!("../tests/testdata/cro-06-account-balance.json"),
            include_str!("../tests/testdata/cro-07-account-balance.json"),
            include_str!("../tests/testdata/cro-08-trade-orders.json"),
            include_str!("../tests/testdata/cro-09-trade-orders.json"),
            include_str!("../tests/testdata/cro-10-trade-orders.json"),
            include_str!("../tests/testdata/cro-11-account-balance.json"),
            include_str!("../tests/testdata/cro-12-account-balance.json"),
        ];
        let events: Vec<AccountEvent> = files.iter().flat_map(|f| user(f)).collect();
        let statuses: Vec<(Side, OrderStatus)> = events
            .iter()
            .filter_map(|e| match e {
                AccountEvent::Order(o) => Some((o.side, o.status)),
                _ => None,
            })
            .collect();
        assert_eq!(
            statuses,
            [
                (Side::Buy, OrderStatus::New),
                (Side::Buy, OrderStatus::Filled),
                (Side::Buy, OrderStatus::Filled),
                (Side::Sell, OrderStatus::New),
                (Side::Sell, OrderStatus::Filled),
                (Side::Sell, OrderStatus::Filled),
            ]
        );
        let trades: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                AccountEvent::Trade(t) => Some(t),
                _ => None,
            })
            .collect();
        assert_eq!(trades.len(), 2);
        assert!(trades.iter().all(|t| t.is_maker));
        assert_eq!(trades[0].side, Side::Buy);
        assert_eq!(trades[1].price.get(), dec!(0.5382));
        assert_eq!(trades[1].quantity.get(), dec!(104.5639));
        let last_balances: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                AccountEvent::Balances(b) => Some((b[0].currency.as_str(), b[0].available)),
                _ => None,
            })
            .collect();
        assert_eq!(last_balances.len(), 6);
        assert_eq!(last_balances[4], ("USDT", dec!(56.220051225848)));
        assert_eq!(last_balances[5], ("CRO", dec!(0)));
    }

    #[test]
    fn other_accounts_are_skipped() {
        let text = include_str!("../tests/testdata/btc-04-account-balance.json")
            .replace("trade.setted", "main.deposit");
        assert_eq!(user(&text), vec![]);
    }

    #[test]
    fn partial_match_and_cancel() {
        let partial = include_str!("../tests/testdata/cro-03-trade-orders.json")
            .replace(r#""filledSize": "104.5639""#, r#""filledSize": "50""#)
            .replace(r#""matchSize": "104.5639""#, r#""matchSize": "50""#);
        let events = user(&partial);
        let [AccountEvent::Trade(t), AccountEvent::Order(o)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(t.quantity.get(), dec!(50));
        assert_eq!(o.status, OrderStatus::PartiallyFilled);

        let canceled = include_str!("../tests/testdata/cro-02-trade-orders.json")
            .replace(r#""type": "open""#, r#""type": "canceled""#);
        let events = user(&canceled);
        let [AccountEvent::Order(o)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(o.status, OrderStatus::Canceled);
    }

    fn candle(start: i64, close: &str) -> String {
        json!({
            "type": "message",
            "topic": "/market/candles:BTC-USDT_1min",
            "subject": "trade.candles.update",
            "data": {
                "symbol": "BTC-USDT",
                "candles": [start.to_string(), "100", close, "110", "90", "1.5", "150"],
                "time": start * 1_000_000_000 + 1,
            }
        })
        .to_string()
    }

    fn market(text: &str, candles: &mut Candles) -> Vec<MarketEvent> {
        match parse_market_message(text, candles).unwrap() {
            Parsed::Events(events) => events,
            other => panic!("expected events, got {other:?}"),
        }
    }

    #[test]
    fn candles_close_when_the_next_one_starts() {
        let mut candles = Candles::default();
        let first = market(&candle(1_700_000_040, "101"), &mut candles);
        let [MarketEvent::KLine(k)] = first.as_slice() else {
            panic!("{first:?}")
        };
        assert!(!k.closed);
        assert_eq!(k.interval, Interval::M1);
        assert_eq!(k.symbol, Symbol::new("BTCUSDT"));
        market(&candle(1_700_000_040, "102"), &mut candles);

        let next = market(&candle(1_700_000_100, "103"), &mut candles);
        let [MarketEvent::KLine(done), MarketEvent::KLine(open)] = next.as_slice() else {
            panic!("{next:?}")
        };
        assert!(done.closed && !open.closed);
        assert_eq!(done.close.get(), dec!(102), "the last update of the candle");
        assert_eq!(done.start_time.as_millis(), 1_700_000_040_000);
        assert_eq!(open.start_time.as_millis(), 1_700_000_100_000);

        // A late update for a closed candle is dropped.
        assert!(market(&candle(1_700_000_040, "99"), &mut candles).is_empty());

        // Two minutes without trades: flat candles at the last close.
        let next = market(&candle(1_700_000_280, "104"), &mut candles);
        let starts: Vec<_> = next
            .iter()
            .map(|e| match e {
                MarketEvent::KLine(k) => (
                    k.start_time.as_millis() / 1000,
                    k.close.get(),
                    k.volume.get(),
                    k.closed,
                ),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(
            starts,
            [
                (1_700_000_100, dec!(103), dec!(1.5), true),
                (1_700_000_160, dec!(103), dec!(0), true),
                (1_700_000_220, dec!(103), dec!(0), true),
                (1_700_000_280, dec!(104), dec!(1.5), false),
            ]
        );
    }

    #[test]
    fn level2_change_and_24h_snapshot() {
        let mut candles = Candles::default();
        let text = r#"{"topic":"/market/level2:BTC-USDT","type":"message","subject":"trade.l2update","data":{"changes":{"asks":[],"bids":[["48905","0","43098565644"]]},"sequenceEnd":43098565644,"sequenceStart":43098565644,"symbol":"BTC-USDT","time":1798124435642}}"#;
        let Ok(Parsed::Depth(d)) = parse_market_message(text, &mut candles) else {
            panic!("expected a depth diff")
        };
        assert_eq!((d.first, d.last), (43098565644, 43098565644));
        assert_eq!(d.levels.symbol, Symbol::new("BTCUSDT"));
        assert_eq!(d.levels.bids[0].price.get(), dec!(48905));
        assert!(d.levels.bids[0].quantity.is_zero());

        // Recorded 2026-12-24; numbers are JSON numbers.
        let text = r#"{"topic":"/market/snapshot:BTC-USDT","type":"message","subject":"trade.snapshot","data":{"sequence":"43098567351","data":{"symbol":"BTC-USDT","symbolCode":"BTC-USDT","buy":49146.5,"bidSize":0.55460753,"sell":49146.6,"askSize":0.00009607,"low":46018.3,"high":49144.1,"open":46532.9,"lastTradedPrice":49146.5,"marketChange1h":{"low":48182.5,"high":49144.1,"open":48589,"changeRate":0.0114,"changePrice":557.5,"vol":229.09959414,"volValue":11152143.945796252},"changeRate":0.0561,"changePrice":2613.6,"datetime":1798124441698,"vol":5208.17303646584468185844,"volValue":246122248.83362730109520031908,"close":49146.5,"lastSize":0.00050868,"baseCurrency":"BTC","quoteCurrency":"USDT","trading":true,"sort":100,"board":1,"mark":0,"market":"USDS","markets":["USDS","Majors","PoW","Layer1"],"averagePrice":46957.16803907,"takerFeeRate":0.001,"makerFeeRate":0.001,"takerCoefficient":1.0000,"makerCoefficient":1.0000,"siteTypes":["global"],"sequence":"43098567351","marginTrade":true}}}"#;
        let events = market(text, &mut candles);
        let [MarketEvent::Ticker(t)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(t.symbol, Symbol::new("BTCUSDT"));
        assert_eq!(
            (t.open.get(), t.high.get(), t.low.get(), t.last.get()),
            (dec!(46532.9), dec!(49144.1), dec!(46018.3), dec!(49146.5))
        );
        assert_eq!(t.volume.get(), dec!(5208.17303646584468185844));
        assert_eq!(t.quote_volume.get(), dec!(246122248.83362730109520031908));
        assert_eq!(t.trade_count, 0);
        assert_eq!(t.updated_at.as_millis(), 1798124441698);
        assert_eq!(t.window_start.as_millis(), 1798124441698 - 24 * 3600 * 1000);
    }

    #[test]
    fn ticker_and_match() {
        let mut candles = Candles::default();
        let ticker = r#"{"type":"message","topic":"/market/ticker:ETH-USDT","subject":"trade.ticker",
            "data":{"bestAsk":"2000.1","bestAskSize":"0.5","bestBid":"2000","bestBidSize":"1.2",
            "price":"2000","sequence":"1","size":"0.1","time":1700000000123}}"#;
        let events = market(ticker, &mut candles);
        let [MarketEvent::BookTicker(t)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(t.symbol, Symbol::new("ETHUSDT"));
        assert_eq!(t.bid.price.get(), dec!(2000));
        assert_eq!(t.ask.quantity.get(), dec!(0.5));
        assert_eq!(t.updated_at.as_millis(), 1700000000123);

        let fill = r#"{"type":"message","topic":"/market/match:BTC-USDT","subject":"trade.l3match",
            "data":{"makerOrderId":"a","price":"30000.5","sequence":"10","side":"sell","size":"0.01",
            "symbol":"BTC-USDT","takerOrderId":"b","time":"1700000000123456789","tradeId":"t1",
            "type":"match"}}"#;
        let events = market(fill, &mut candles);
        let [MarketEvent::Trade(t)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(t.trade_id.as_str(), "t1");
        assert_eq!(t.taker_side, Side::Sell);
        assert_eq!(t.price.get(), dec!(30000.5));
        assert_eq!(t.traded_at.as_millis(), 1700000000123);
    }

    #[test]
    fn topics_and_subscribe_messages() {
        let btc = Symbol::new("BTCUSDT");
        let eth = Symbol::new("ETHUSDT");
        let subs = vec![
            Subscription::BookTicker {
                symbol: btc.clone(),
            },
            Subscription::BookTicker {
                symbol: eth.clone(),
            },
            Subscription::Trade {
                symbol: btc.clone(),
            },
            Subscription::KLine {
                symbol: btc.clone(),
                interval: Interval::H1,
            },
            Subscription::Depth {
                symbol: btc.clone(),
            },
            Subscription::Depth {
                symbol: eth.clone(),
            },
            Subscription::Ticker {
                symbol: eth.clone(),
            },
        ];
        let local = |s: &Symbol| {
            let s = s.as_str();
            format!("{}-{}", &s[..3], &s[3..])
        };
        let topics = market_topics(&subs, local).unwrap();
        assert_eq!(
            topics,
            [
                "/market/candles:BTC-USDT_1hour",
                "/market/level2:BTC-USDT,ETH-USDT",
                "/market/match:BTC-USDT",
                "/market/snapshot:ETH-USDT",
                "/market/ticker:BTC-USDT,ETH-USDT",
            ]
        );
        let messages = subscribe_messages(&topics, false);
        assert_eq!(
            messages[4],
            json!({"id": "4", "type": "subscribe", "topic": "/market/ticker:BTC-USDT,ETH-USDT",
                   "privateChannel": false, "response": true})
        );
        let bad = vec![Subscription::KLine {
            symbol: btc,
            interval: Interval::S1,
        }];
        assert!(market_topics(&bad, local).is_err());
    }

    #[test]
    fn endpoint_from_bullet() {
        let bullet: Bullet = serde_json::from_value(json!({
            "token": "tok/en+",
            "instanceServers": [{"endpoint": "wss://ws-api-spot.kucoin.com/", "encrypt": true,
                "protocol": "websocket", "pingInterval": 18000, "pingTimeout": 10000}]
        }))
        .unwrap();
        let (url, options) = endpoint(&bullet, "c1").unwrap();
        assert_eq!(
            url,
            "wss://ws-api-spot.kucoin.com/?token=tok%2Fen%2B&connectId=c1"
        );
        assert_eq!(options.idle_timeout, Duration::from_secs(28));
        assert!(matches!(
            options.heartbeat,
            Heartbeat::Text { every, .. } if every == Duration::from_secs(18)
        ));
        let empty: Bullet =
            serde_json::from_value(json!({"token": "t", "instanceServers": []})).unwrap();
        assert!(endpoint(&empty, "c1").is_err());
    }
}
