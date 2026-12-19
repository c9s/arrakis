//! Bitfinex WebSocket v2: public channels on `api-pub.bitfinex.com`, the
//! authenticated account channel (channel 0) on `api.bitfinex.com`.
//!
//! Events are JSON objects (`{"event":"subscribed",...}`); data are arrays
//! whose first element is the channel id given at subscription:
//! `[CHAN_ID, DATA]`, `[CHAN_ID, "te", DATA]`, `[CHAN_ID, "hb"]`.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use arrakis_exchange::{
    Credentials, EventSink, Heartbeat, StreamError, WsConnection, WsOptions, reconnect_loop,
};
use arrakis_types::{
    AccountEvent, BookTicker, Interval, KLine, MarketEvent, Price, PriceLevel, PublicTrade,
    Quantity, Side, Subscription, Symbol, Timestamp, TradeId,
};
use futures_util::future::join_all;
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::convert;
use crate::model::{BookEntry, Candle, PublicTradeRow, WireOrder, WireTrade, WireWallet};
use crate::rest::{next_nonce, sign};
use crate::symbols::{self, ClientIds};

/// Bitfinex allows 25 channel subscriptions per public connection.
const CHANNELS_PER_CONNECTION: usize = 25;
/// Book depth subscribed for the top of book: the server keeps this many
/// levels per side, so the best level is always there.
const BOOK_LENGTH: &str = "25";
/// Info codes: the server restarts (reconnect now), and maintenance ended
/// (resubscribe).
const INFO_RECONNECT: i64 = 20051;
const INFO_MAINTENANCE_END: i64 = 20061;

fn options() -> WsOptions {
    // Bitfinex sends a heartbeat per channel every 15 s; ping on top so a
    // quiet account connection is checked too.
    WsOptions::new(
        Duration::from_secs(60),
        Heartbeat::Text {
            every: Duration::from_secs(30),
            message: r#"{"event":"ping"}"#.into(),
        },
    )
}

#[derive(Debug, PartialEq)]
pub(crate) enum Parsed<T> {
    Subscribed,
    Events(Vec<T>),
    Error(String),
    Ignored,
}

pub(crate) fn subscribe_message(sub: &Subscription, local: &str) -> Result<Value, String> {
    Ok(match sub {
        Subscription::BookTicker { .. } => json!({
            "event": "subscribe", "channel": "book", "symbol": local,
            "prec": "P0", "freq": "F0", "len": BOOK_LENGTH,
        }),
        Subscription::Trade { .. } => {
            json!({"event": "subscribe", "channel": "trades", "symbol": local})
        }
        Subscription::KLine { interval, .. } => {
            let tf = convert::time_frame(*interval).map_err(|e| e.to_string())?;
            json!({"event": "subscribe", "channel": "candles", "key": format!("trade:{tf}:{local}")})
        }
        Subscription::Depth { .. } => {
            return Err("Bitfinex order book depth is not supported yet".into());
        }
        Subscription::Ticker { .. } => {
            return Err("Bitfinex 24h tickers are not supported yet".into());
        }
    })
}

pub(crate) async fn run_market_stream(
    url: &str,
    subs: Vec<(Subscription, String)>,
    sink: EventSink,
) {
    let subs: Vec<(Value, Subscription)> = subs
        .into_iter()
        .filter_map(|(sub, local)| match subscribe_message(&sub, &local) {
            Ok(msg) => Some((msg, sub)),
            Err(e) => {
                tracing::error!(session = %sink.session(), error = %e, "not subscribed");
                None
            }
        })
        .collect();
    let chunks: Vec<&[(Value, Subscription)]> = subs.chunks(CHANNELS_PER_CONNECTION).collect();
    let sink = &sink;
    join_all(chunks.into_iter().map(|chunk| {
        reconnect_loop("bitfinex-market", sink, move || {
            market_connection(url, chunk, sink)
        })
    }))
    .await;
}

async fn market_connection(
    url: &str,
    subs: &[(Value, Subscription)],
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    for (msg, _) in subs {
        ws.send_json(msg).await?;
    }
    let mut state = MarketState::default();
    loop {
        let text = ws.recv(sink).await?;
        match state.parse(&text) {
            Ok(Parsed::Subscribed) => {
                if state.channels.len() == subs.len() && !ws.is_connected() {
                    tracing::info!(session = %sink.session(), "bitfinex market stream subscribed");
                    ws.mark_connected(sink).await?;
                }
            }
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.market(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => return Err(ws.error(format!("Bitfinex: {message}"))),
            Ok(Parsed::Ignored) => {}
            Err(e) => tracing::warn!(error = %e, message = %text, "bad Bitfinex market message"),
        }
    }
}

enum Channel {
    Book {
        symbol: Symbol,
        book: Book,
    },
    Trades {
        symbol: Symbol,
    },
    Candles {
        symbol: Symbol,
        interval: Interval,
        current: Option<KLine>,
    },
}

/// Public channels of one connection, by channel id.
#[derive(Default)]
pub(crate) struct MarketState {
    channels: HashMap<i64, Channel>,
}

#[derive(Default)]
struct Book {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    last_top: Option<(PriceLevel, PriceLevel)>,
}

impl Book {
    fn apply(&mut self, e: &BookEntry) {
        let side = if e.amount.is_sign_negative() {
            &mut self.asks
        } else {
            &mut self.bids
        };
        if e.count == 0 {
            side.remove(&e.price);
        } else {
            side.insert(e.price, e.amount.abs());
        }
    }

    /// The top of book, when it changed since last asked.
    fn new_top(&mut self) -> Option<(PriceLevel, PriceLevel)> {
        let level = |(p, q): (&Decimal, &Decimal)| PriceLevel {
            price: Price::new(*p),
            quantity: Quantity::new(*q),
        };
        let top = (
            level(self.bids.last_key_value()?),
            level(self.asks.first_key_value()?),
        );
        if self.last_top.as_ref() == Some(&top) {
            return None;
        }
        self.last_top = Some(top);
        Some(top)
    }
}

fn interval_of(time_frame: &str) -> Option<Interval> {
    Interval::ALL
        .into_iter()
        .find(|i| convert::time_frame(*i).is_ok_and(|tf| tf == time_frame))
}

/// The info and error events both streams share.
fn common_event(event: &Value) -> Parsed<()> {
    let code = event["code"].as_i64().unwrap_or(0);
    let msg = event["msg"].as_str().unwrap_or_default();
    match event["event"].as_str() {
        Some("error") => Parsed::Error(format!("{code}: {msg}")),
        Some("info") if code == INFO_RECONNECT => {
            Parsed::Error(format!("server restarting ({msg})"))
        }
        Some("info") if code == INFO_MAINTENANCE_END => {
            Parsed::Error(format!("maintenance ended, resubscribing ({msg})"))
        }
        Some("info") if code != 0 => {
            tracing::info!(code, msg, "Bitfinex info");
            Parsed::Ignored
        }
        _ => Parsed::Ignored,
    }
}

fn lift<T>(p: Parsed<()>) -> Parsed<T> {
    match p {
        Parsed::Subscribed => Parsed::Subscribed,
        Parsed::Error(e) => Parsed::Error(e),
        Parsed::Events(_) | Parsed::Ignored => Parsed::Ignored,
    }
}

impl MarketState {
    pub(crate) fn parse(&mut self, text: &str) -> Result<Parsed<MarketEvent>, String> {
        let v: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        if v.is_object() {
            return Ok(self
                .subscribed(&v)
                .unwrap_or_else(|| lift(common_event(&v))));
        }
        let msg = v.as_array().ok_or("not an array")?;
        let chan_id = msg.first().and_then(Value::as_i64).ok_or("no channel id")?;
        let payload = msg.get(1).ok_or("no payload")?;
        if payload == "hb" {
            return Ok(Parsed::Ignored);
        }
        let Some(channel) = self.channels.get_mut(&chan_id) else {
            return Ok(Parsed::Ignored);
        };
        let err = |e: arrakis_types::ExchangeError| e.to_string();
        let events = match channel {
            Channel::Book { symbol, book } => {
                match payload {
                    Value::Array(rows) if rows.first().is_some_and(Value::is_array) => {
                        book.bids.clear();
                        book.asks.clear();
                        for row in rows {
                            book.apply(&BookEntry::parse(row).map_err(err)?);
                        }
                    }
                    Value::Array(rows) if rows.is_empty() => {}
                    Value::Array(_) => book.apply(&BookEntry::parse(payload).map_err(err)?),
                    _ => return Ok(Parsed::Ignored),
                }
                match book.new_top() {
                    Some((bid, ask)) => vec![MarketEvent::BookTicker(BookTicker {
                        symbol: symbol.clone(),
                        bid,
                        ask,
                        // Book updates carry no time.
                        updated_at: Timestamp::now(),
                    })],
                    None => vec![],
                }
            }
            Channel::Trades { symbol } => match payload.as_str() {
                // `tu` repeats the trade `te` announced; the snapshot
                // (an array) holds trades from before we connected.
                Some("te") => {
                    let t = PublicTradeRow::parse(msg.get(2).ok_or("no trade")?).map_err(err)?;
                    vec![MarketEvent::Trade(PublicTrade {
                        symbol: symbol.clone(),
                        trade_id: TradeId::from(t.id.unsigned_abs()),
                        price: Price::new(t.price),
                        quantity: Quantity::new(t.amount.abs()),
                        taker_side: if t.amount.is_sign_negative() {
                            Side::Sell
                        } else {
                            Side::Buy
                        },
                        traded_at: Timestamp::from_millis(t.time),
                    })]
                }
                _ => vec![],
            },
            Channel::Candles {
                symbol,
                interval,
                current,
            } => match payload {
                // Snapshot, newest first: the newest is the forming candle.
                // It goes out right away; Bitfinex sends updates only when
                // someone trades, which on a quiet pair can take minutes.
                Value::Array(rows) if rows.first().is_some_and(Value::is_array) => {
                    let newest = Candle::parse_list(payload)
                        .map_err(err)?
                        .into_iter()
                        .max_by_key(|c| c.time);
                    *current = newest.map(|c| convert::kline(symbol, *interval, &c, false));
                    current.iter().cloned().map(MarketEvent::KLine).collect()
                }
                Value::Array(rows) if !rows.is_empty() => {
                    let c = Candle::parse(payload).map_err(err)?;
                    candle_update(symbol, *interval, current, &c)
                }
                _ => vec![],
            },
        };
        Ok(Parsed::Events(events))
    }

    fn subscribed(&mut self, v: &Value) -> Option<Parsed<MarketEvent>> {
        if v["event"].as_str()? != "subscribed" {
            return None;
        }
        let chan_id = v["chanId"].as_i64()?;
        let channel = match v["channel"].as_str()? {
            "book" => Channel::Book {
                symbol: symbols::symbol(v["symbol"].as_str()?),
                book: Book::default(),
            },
            "trades" => Channel::Trades {
                symbol: symbols::symbol(v["symbol"].as_str()?),
            },
            "candles" => {
                // trade:1m:tBTCUSD (the pair itself may contain a colon).
                let key = v["key"].as_str()?;
                let mut parts = key.splitn(3, ':');
                let (_, tf, pair) = (parts.next()?, parts.next()?, parts.next()?);
                Channel::Candles {
                    symbol: symbols::symbol(pair),
                    interval: interval_of(tf)?,
                    current: None,
                }
            }
            _ => return None,
        };
        self.channels.insert(chan_id, channel);
        Some(Parsed::Subscribed)
    }
}

/// Bitfinex never marks a candle closed: the previous one is closed when
/// the next one starts.
fn candle_update(
    symbol: &Symbol,
    interval: Interval,
    current: &mut Option<KLine>,
    c: &Candle,
) -> Vec<MarketEvent> {
    let start = Timestamp::from_millis(c.time);
    let mut events = Vec::new();
    match current {
        Some(k) if start < k.start_time => return events,
        Some(k) if start > k.start_time => {
            let mut closed = k.clone();
            closed.closed = true;
            events.push(MarketEvent::KLine(closed));
        }
        _ => {}
    }
    let kline = convert::kline(symbol, interval, c, false);
    *current = Some(kline.clone());
    events.push(MarketEvent::KLine(kline));
    events
}

pub(crate) fn auth_message(credentials: &Credentials, nonce: i64) -> Value {
    let payload = format!("AUTH{nonce}");
    json!({
        "event": "auth",
        "apiKey": credentials.api_key,
        "authSig": sign(credentials, &payload),
        "authPayload": payload,
        "authNonce": nonce,
        "filter": ["trading", "wallet"],
    })
}

/// Asks Bitfinex to compute the available balance of these wallets
/// (`wallet_exchange_UST`), which then arrive as `wu` messages.
pub(crate) fn calc_message(wallets: &[String]) -> Value {
    let requests: Vec<Value> = wallets.iter().map(|w| json!([w])).collect();
    json!([0, "calc", null, requests])
}

pub(crate) async fn run_user_stream(
    url: &str,
    credentials: &Credentials,
    ids: &ClientIds,
    sink: EventSink,
) {
    reconnect_loop("bitfinex-user", &sink, || {
        user_connection(url, credentials, ids, &sink)
    })
    .await;
}

async fn user_connection(
    url: &str,
    credentials: &Credentials,
    ids: &ClientIds,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    ws.send_json(&auth_message(credentials, next_nonce()))
        .await?;
    loop {
        let text = ws.recv(sink).await?;
        match parse_user_message(&text, ids) {
            Ok(UserMessage { parsed, calc }) => {
                match parsed {
                    Parsed::Subscribed => {
                        tracing::info!(session = %sink.session(), "bitfinex user stream authenticated");
                        ws.mark_connected(sink).await?;
                    }
                    Parsed::Events(events) => {
                        for event in events {
                            sink.account(event).await?;
                        }
                    }
                    Parsed::Error(message) => return Err(ws.error(format!("Bitfinex: {message}"))),
                    Parsed::Ignored => {}
                }
                if !calc.is_empty() {
                    ws.send_json(&calc_message(&calc)).await?;
                }
            }
            Err(e) => tracing::error!(error = %e, message = %text, "bad Bitfinex user message"),
        }
    }
}

#[derive(Debug, PartialEq)]
pub(crate) struct UserMessage {
    pub parsed: Parsed<AccountEvent>,
    /// Wallets whose available balance must be calculated first.
    pub calc: Vec<String>,
}

impl From<Parsed<AccountEvent>> for UserMessage {
    fn from(parsed: Parsed<AccountEvent>) -> Self {
        Self {
            parsed,
            calc: Vec::new(),
        }
    }
}

pub(crate) fn parse_user_message(text: &str, ids: &ClientIds) -> Result<UserMessage, String> {
    let v: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    if v.is_object() {
        if v["event"] == "auth" {
            return Ok(match v["status"].as_str() {
                Some("OK") => Parsed::Subscribed,
                _ => Parsed::Error(format!(
                    "authentication failed: {} {}",
                    v["code"].as_i64().unwrap_or(0),
                    v["msg"].as_str().unwrap_or_default()
                )),
            }
            .into());
        }
        return Ok(lift(common_event(&v)).into());
    }
    let msg = v.as_array().ok_or("not an array")?;
    if msg.first().and_then(Value::as_i64) != Some(0) {
        return Ok(Parsed::Ignored.into());
    }
    let Some(kind) = msg.get(1).and_then(Value::as_str) else {
        return Ok(Parsed::Ignored.into());
    };
    let data = msg.get(2).unwrap_or(&Value::Null);
    let err = |e: arrakis_types::ExchangeError| e.to_string();
    let orders = |list: Vec<WireOrder>| -> Result<Vec<AccountEvent>, String> {
        let mut events = Vec::new();
        for o in &list {
            if let Some(order) = convert::order(o, ids).map_err(err)? {
                events.push(AccountEvent::Order(order));
            }
        }
        Ok(events)
    };
    let events = match kind {
        "os" => orders(WireOrder::parse_list(data).map_err(err)?)?,
        "on" | "ou" | "oc" => orders(vec![WireOrder::parse(data).map_err(err)?])?,
        // `te` comes first without the fee; `tu` repeats it with the fee.
        "tu" => {
            let t = WireTrade::parse(data).map_err(err)?;
            convert::trade(&t, ids)
                .map(AccountEvent::Trade)
                .into_iter()
                .collect()
        }
        "ws" | "wu" => {
            let wallets = if kind == "ws" {
                WireWallet::parse_list(data).map_err(err)?
            } else {
                vec![WireWallet::parse(data).map_err(err)?]
            };
            let mut balances = Vec::new();
            let mut calc = Vec::new();
            for w in wallets.iter().filter(|w| w.wallet_type == "exchange") {
                if w.available.is_some() {
                    balances.extend(convert::balance(w));
                } else {
                    calc.push(format!("wallet_exchange_{}", w.currency));
                }
            }
            let parsed = if balances.is_empty() {
                Parsed::Ignored
            } else {
                Parsed::Events(vec![AccountEvent::Balances(balances)])
            };
            return Ok(UserMessage { parsed, calc });
        }
        _ => return Ok(Parsed::Ignored.into()),
    };
    Ok(Parsed::Events(events).into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{ClientOrderId, OrderStatus};
    use rust_decimal_macros::dec;

    fn events(state: &mut MarketState, text: &str) -> Vec<MarketEvent> {
        match state.parse(text).unwrap() {
            Parsed::Events(e) => e,
            other => panic!("{other:?} for {text}"),
        }
    }

    #[test]
    fn subscribe_messages() {
        let symbol = Symbol::new("BTCUSDT");
        assert_eq!(
            subscribe_message(
                &Subscription::KLine {
                    symbol: symbol.clone(),
                    interval: Interval::M5
                },
                "tBTCUST"
            )
            .unwrap(),
            json!({"event": "subscribe", "channel": "candles", "key": "trade:5m:tBTCUST"})
        );
        assert_eq!(
            subscribe_message(
                &Subscription::BookTicker {
                    symbol: symbol.clone()
                },
                "tBTCUST"
            )
            .unwrap()["len"],
            "25"
        );
        assert_eq!(
            subscribe_message(
                &Subscription::Trade {
                    symbol: symbol.clone()
                },
                "tBTCUST"
            )
            .unwrap(),
            json!({"event": "subscribe", "channel": "trades", "symbol": "tBTCUST"})
        );
        assert!(
            subscribe_message(
                &Subscription::KLine {
                    symbol,
                    interval: Interval::H4
                },
                "tBTCUST"
            )
            .is_err()
        );
    }

    #[test]
    fn book_snapshot_and_updates() {
        let mut s = MarketState::default();
        let sub = r#"{"event":"subscribed","channel":"book","chanId":10,"symbol":"tBTCUST","prec":"P0","freq":"F0","len":"25","pair":"BTCUST"}"#;
        assert_eq!(s.parse(sub).unwrap(), Parsed::Subscribed);
        let top = |e: &[MarketEvent]| match e {
            [MarketEvent::BookTicker(t)] => {
                assert_eq!(t.symbol.as_str(), "BTCUSDT");
                Some((t.bid.price.get(), t.ask.price.get(), t.ask.quantity.get()))
            }
            [] => None,
            other => panic!("{other:?}"),
        };
        let snapshot = r#"[10,[[100,2,1.5],[99,1,2],[101,1,-0.5],[102,3,-4]]]"#;
        assert_eq!(
            top(&events(&mut s, snapshot)),
            Some((dec!(100), dec!(101), dec!(0.5)))
        );
        // A deeper level changes: same top, nothing sent.
        assert_eq!(top(&events(&mut s, "[10,[98,1,3]]")), None);
        // The best ask goes (count 0, amount -1): the next one is the top.
        assert_eq!(
            top(&events(&mut s, "[10,[101,0,-1]]")),
            Some((dec!(100), dec!(102), dec!(4)))
        );
        assert_eq!(s.parse("[10,\"hb\"]").unwrap(), Parsed::Ignored);
        assert_eq!(s.parse("[99,[1,1,1]]").unwrap(), Parsed::Ignored);
    }

    #[test]
    fn public_trades_from_bbgo_samples() {
        // Samples from bbgo's bfxapi/websocket_test.go.
        let mut s = MarketState::default();
        s.parse(r#"{"event":"subscribed","channel":"trades","chanId":17470,"symbol":"tBTCUSD","pair":"BTCUSD"}"#).unwrap();
        let snapshot = r#"[17470,[[401597393,1574694475039,0.005,7244.9],[401597394,1574694476000,-0.002,7245.0]]]"#;
        assert_eq!(events(&mut s, snapshot), vec![]);
        let te = events(
            &mut s,
            r#"[17470,"te",[401597395,1574694478808,0.005,7245.3]]"#,
        );
        let [MarketEvent::Trade(t)] = te.as_slice() else {
            panic!("{te:?}")
        };
        assert_eq!(
            (
                t.trade_id.as_str(),
                t.taker_side,
                t.price.get(),
                t.quantity.get()
            ),
            ("401597395", Side::Buy, dec!(7245.3), dec!(0.005))
        );
        assert_eq!(t.symbol.as_str(), "BTCUSD");
        assert_eq!(
            events(
                &mut s,
                r#"[17470,"tu",[401597395,1574694478808,0.005,7245.3]]"#
            ),
            vec![]
        );
        let sell = events(
            &mut s,
            r#"[17470,"te",[401597396,1574694478809,-0.1,7245.0]]"#,
        );
        assert!(matches!(sell.as_slice(), [MarketEvent::Trade(t)] if t.taker_side == Side::Sell));
    }

    #[test]
    fn candles_close_when_the_next_starts() {
        let mut s = MarketState::default();
        s.parse(
            r#"{"event":"subscribed","channel":"candles","chanId":5,"key":"trade:1m:tAVAX:UST"}"#,
        )
        .unwrap();
        let snapshot = r#"[5,[[1754820720000,10,11,12,9,1.5],[1754820660000,9,10,10,9,1]]]"#;
        let seeded = events(&mut s, snapshot);
        let [MarketEvent::KLine(forming)] = seeded.as_slice() else {
            panic!("the newest candle, as forming: {seeded:?}")
        };
        assert_eq!(
            (forming.start_time.as_millis(), forming.closed),
            (1754820720000, false)
        );
        let update = events(&mut s, "[5,[1754820720000,10,11.5,12,9,2]]");
        let [MarketEvent::KLine(k)] = update.as_slice() else {
            panic!("{update:?}")
        };
        assert_eq!(
            (k.symbol.as_str(), k.interval, k.closed),
            ("AVAXUSDT", Interval::M1, false)
        );
        assert_eq!(
            (k.open.get(), k.close.get(), k.high.get(), k.low.get()),
            (dec!(10), dec!(11.5), dec!(12), dec!(9))
        );
        let next = events(&mut s, "[5,[1754820780000,11.5,11.6,11.6,11.5,0.1]]");
        let [MarketEvent::KLine(closed), MarketEvent::KLine(open)] = next.as_slice() else {
            panic!("{next:?}")
        };
        assert!(closed.closed && closed.close.get() == dec!(11.5));
        assert!(!open.closed && open.start_time.as_millis() == 1754820780000);
        // A late update of an older candle is dropped.
        assert_eq!(events(&mut s, "[5,[1754820720000,10,11,12,9,2]]"), vec![]);
    }

    #[test]
    fn events_and_info() {
        let mut s = MarketState::default();
        assert_eq!(
            s.parse(r#"{"event":"info","version":2,"serverId":"x","platform":{"status":1}}"#)
                .unwrap(),
            Parsed::Ignored
        );
        assert!(matches!(
            s.parse(r#"{"event":"info","code":20051,"msg":"Stopping"}"#)
                .unwrap(),
            Parsed::Error(_)
        ));
        assert_eq!(
            s.parse(r#"{"event":"error","msg":"symbol: invalid","code":10300}"#)
                .unwrap(),
            Parsed::Error("10300: symbol: invalid".into())
        );
        assert_eq!(
            s.parse(r#"{"event":"pong","ts":1}"#).unwrap(),
            Parsed::Ignored
        );
    }

    #[test]
    fn auth_and_calc_messages() {
        let creds = Credentials::new("key", "secret");
        let msg = auth_message(&creds, 1700000000000000);
        assert_eq!(msg["authPayload"], "AUTH1700000000000000");
        assert_eq!(msg["authSig"], sign(&creds, "AUTH1700000000000000"));
        assert_eq!(msg["filter"], json!(["trading", "wallet"]));
        assert_eq!(
            calc_message(&["wallet_exchange_UST".into()]),
            json!([0, "calc", null, [["wallet_exchange_UST"]]])
        );
    }

    fn user(text: &str) -> UserMessage {
        parse_user_message(text, &ClientIds::default()).unwrap()
    }

    #[test]
    fn auth_replies_from_bbgo_samples() {
        let ok = r#"{"event":"auth","status":"OK","chanId":0,"userId":99999,"auth_id":"0c9d85ec","caps":{"orders":{"read":1,"write":1}}}"#;
        assert_eq!(user(ok).parsed, Parsed::Subscribed);
        assert!(matches!(
            user(r#"{"event":"auth","status":"FAIL","chanId":0}"#).parsed,
            Parsed::Error(_)
        ));
        assert_eq!(user("[0,\"hb\"]").parsed, Parsed::Ignored);
    }

    #[test]
    fn wallets_from_bbgo_samples() {
        // The snapshot has no available balances yet: ask for them.
        let snapshot = r#"[0,"ws",[["exchange","UST",239.02464552,0,null,null,null],["exchange","BTC",0.0009982,0,null,"Exchange 0.00156 BTC for UST @ 121790.0",{"reason":"TRADE","order_id":22334,"order_id_oppo":12234,"trade_price":"121790.0","trade_amount":"-0.00156","order_cid":33445,"order_gid":null}],["funding","UST",150.00146503,0,null,null,null]]]"#;
        let m = user(snapshot);
        assert_eq!(m.parsed, Parsed::Ignored);
        assert_eq!(
            m.calc,
            vec![
                "wallet_exchange_UST".to_owned(),
                "wallet_exchange_BTC".to_owned()
            ]
        );

        let update = r#"[0,"wu",["exchange","BTC",0.0009982,0,0.0009982,"Exchange 0.00156 BTC for UST @ 121790.0",{"reason":"TRADE","order_id":21439,"order_id_oppo":21440,"trade_price":"121790.0","trade_amount":"-0.00156","order_cid":17540000,"order_gid":null}]]"#;
        let Parsed::Events(e) = user(update).parsed else {
            panic!()
        };
        let [AccountEvent::Balances(b)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(
            (b[0].currency.as_str(), b[0].available, b[0].locked),
            ("BTC", dec!(0.0009982), dec!(0))
        );

        let funding =
            r#"[0,"wu",["funding","UST",150.00146503,0,0.0014660299999889048,null,null]]"#;
        assert_eq!(
            user(funding),
            UserMessage {
                parsed: Parsed::Ignored,
                calc: vec![]
            }
        );
    }

    #[test]
    fn orders_and_trades_from_bbgo_samples() {
        let on = r#"[0,"on",[215271,null,1755668711760,"tBTCUST",1755668711760,1755668711762,0.001,0.001,"EXCHANGE LIMIT",null,null,null,0,"ACTIVE",null,null,10000,0,0,0,null,null,null,0,0,null,null,null,"API>BFX",null,null,{"source":"api"}]]"#;
        let Parsed::Events(e) = user(on).parsed else {
            panic!()
        };
        let [AccountEvent::Order(o)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(
            (o.order_id.as_str(), o.side, o.status),
            ("215271", Side::Buy, OrderStatus::New)
        );
        assert_eq!(o.client_order_id, Some(ClientOrderId::new("1755668711760")));
        assert_eq!(o.symbol.as_str(), "BTCUSDT");
        assert_eq!(o.kind.price(), Some(Price::new(dec!(10000))));

        let bad_amount = r#"[0,"on",[215271,null,1755668711760,"tBTCUST",1755668711760,1755668711762,"notanumber",0.001,"EXCHANGE LIMIT",null,null,null,0,"ACTIVE",null,null,10000,0,0,0,null,null,null,0,0,null,null,null,"API>BFX",null,null,{"source":"api"}]]"#;
        assert!(parse_user_message(bad_amount, &ClientIds::default()).is_err());

        let te = r#"[0,"te",[17972,"tBTCUSD",1755671464700,15268096239,-0.00008867,113910,"EXCHANGE LIMIT",113910,-1,null,null,1755671464699]]"#;
        assert_eq!(user(te).parsed, Parsed::Ignored);
        let tu = r#"[0,"tu",[17972,"tBTCUSD",1755671464700,15268096239,-0.00008867,113910,"EXCHANGE LIMIT",113910,-1,-0.00606023982,"USD",1755671464699]]"#;
        let Parsed::Events(e) = user(tu).parsed else {
            panic!()
        };
        let [AccountEvent::Trade(t)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(
            (t.trade_id.as_str(), t.order_id.as_str()),
            ("17972", "15268096239")
        );
        assert_eq!(
            (t.side, t.is_maker, t.fee),
            (Side::Sell, false, dec!(0.00606023982))
        );
        assert_eq!(t.client_order_id, Some(ClientOrderId::new("1755671464699")));

        let missing = r#"[0,"tu",[17972,"tBTCUSD",1755671464700]]"#;
        assert!(parse_user_message(missing, &ClientIds::default()).is_err());

        let snapshot = format!("[0,\"os\",[{}]]", &on[8..on.len() - 1]);
        let Parsed::Events(e) = user(&snapshot).parsed else {
            panic!()
        };
        assert_eq!(e.len(), 1);
    }
}
