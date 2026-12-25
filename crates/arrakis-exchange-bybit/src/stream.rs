//! Bybit v5 WebSocket: public spot market data on
//! `wss://stream.bybit.com/v5/public/spot`, and the private stream on
//! `wss://stream.bybit.com/v5/private` (orders, executions, wallet).
//!
//! Both want an application-level `{"op":"ping"}` at least every 20 s and
//! answer every `op` with `{"success", "ret_msg", "op"}`.
//!
//! Public topics:
//! - `orderbook.1000.{symbol}` for depth: snapshot, then deltas every
//!   200 ms, kept in sync by [`LocalBook`]; on a gap the book goes stale and
//!   the topic is resubscribed for a fresh snapshot. `update_id` is the
//!   cross sequence `seq`: increasing and shared by every depth of the
//!   symbol, where `u` is per topic and starts over at 1 after a restart.
//! - `orderbook.1.{symbol}` for book tickers: a snapshot every 10 ms when
//!   the top changes; its own topic, so it is independent of depth.
//! - `tickers.{symbol}`: spot tickers are full snapshots.
//! - `kline.{interval}.{symbol}` and `publicTrade.{symbol}`. Bybit sends
//!   intervals without trades as flat candles, in the stream and REST.

use std::collections::HashMap;
use std::time::Duration;

use arrakis_exchange::depth_symbols;
use arrakis_exchange::reconnect_books;
use arrakis_exchange::{
    Credentials, EventSink, Heartbeat, StreamError, WsConnection, WsOptions, reconnect_loop,
};
use arrakis_types::{
    AccountEvent, BookLevels, BookTicker, BookUpdate, Currency, MarketEvent, MarketType, Price,
    PriceLevel, PublicTrade, Quantity, Side, Subscription, Symbol, Timestamp, TradeId,
};
use serde_json::{Value, json};

use crate::book::{self, Applied, Level, LocalBook};
use crate::convert;
use crate::model::{
    Execution, RestOrder, WalletAccount, WsBook, WsKLine, WsMessage, WsPublicTrade, WsTicker,
};
use crate::rest::RECV_WINDOW_MS;

/// Bybit accepts at most 10 topics per spot subscribe request.
const TOPICS_PER_REQUEST: usize = 10;

/// Levels per side of a depth subscription. Spot offers 1, 50, 200 and
/// 1000 (pushed every 10, 20, 100 and 200 ms): the deepest, for liquidity
/// well away from the mid.
pub(crate) const BOOK_DEPTH: u32 = 1000;

fn options() -> WsOptions {
    WsOptions::new(
        Duration::from_secs(60),
        Heartbeat::Text {
            every: Duration::from_secs(20),
            message: r#"{"op":"ping"}"#.into(),
        },
    )
}

pub(crate) fn topic(sub: &Subscription) -> Result<String, String> {
    let symbol = sub.symbol().as_str();
    Ok(match sub {
        Subscription::KLine { interval, .. } => format!(
            "kline.{}.{symbol}",
            convert::interval_param(*interval).map_err(|e| e.to_string())?
        ),
        Subscription::BookTicker { .. } => format!("orderbook.1.{symbol}"),
        Subscription::Trade { .. } => format!("publicTrade.{symbol}"),
        Subscription::Depth { .. } => format!("orderbook.{BOOK_DEPTH}.{symbol}"),
        Subscription::Ticker { .. } => format!("tickers.{symbol}"),
    })
}

/// One `subscribe` request per ten topics.
pub(crate) fn subscribe_messages(subs: &[Subscription]) -> Vec<Value> {
    let topics: Vec<String> = subs
        .iter()
        .filter_map(|sub| {
            topic(sub)
                .inspect_err(|e| tracing::error!(error = %e, ?sub, "skipping Bybit subscription"))
                .ok()
        })
        .collect();
    topics
        .chunks(TOPICS_PER_REQUEST)
        .map(|args| json!({"op": "subscribe", "args": args}))
        .collect()
}

pub(crate) async fn run_market_stream(url: &str, subs: Vec<Subscription>, sink: EventSink) {
    if subs.is_empty() {
        return;
    }
    let books = depth_symbols(&subs);
    reconnect_books("bybit-market", &sink, &books, || {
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
    let requests = subscribe_messages(subs);
    if requests.is_empty() {
        return Err(ws.error("no Bybit topic to subscribe"));
    }
    for request in &requests {
        ws.send_json(request).await?;
    }
    let mut pending = requests.len();
    let mut books = Books::default();
    loop {
        let text = ws.recv(sink).await?;
        match parse_market_message(&text, &mut books) {
            // Later acks are of resubscriptions.
            Ok(Parsed::Ack("subscribe")) if pending > 0 => {
                pending -= 1;
                if pending == 0 {
                    tracing::info!(session = %sink.session(), "bybit market stream subscribed");
                    ws.mark_connected(sink).await?;
                }
            }
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.market(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => return Err(ws.error(format!("Bybit error: {message}"))),
            Ok(Parsed::Ack(_) | Parsed::Ignored) => {}
            Err(e) => tracing::warn!(error = %e, message = %text, "bad Bybit market message"),
        }
        for topic in books.take_resubscribe() {
            ws.send_json(&json!({"op": "unsubscribe", "args": [topic]}))
                .await?;
            ws.send_json(&json!({"op": "subscribe", "args": [topic]}))
                .await?;
        }
    }
}

#[derive(Debug, PartialEq)]
pub(crate) enum Parsed<'a, T> {
    /// A successful reply to this `op`.
    Ack(&'a str),
    Events(Vec<T>),
    Error(String),
    Ignored,
}

/// Order books per topic: `orderbook.1` (book tickers) and the depth
/// topic are kept apart, so subscribing both keeps each correct.
#[derive(Default)]
pub(crate) struct Books {
    topics: HashMap<String, LocalBook>,
    /// Topics to resubscribe after a gap.
    resubscribe: Vec<String>,
}

impl Books {
    pub(crate) fn take_resubscribe(&mut self) -> Vec<String> {
        std::mem::take(&mut self.resubscribe)
    }

    fn apply(
        &mut self,
        topic: &str,
        snapshot: bool,
        data: &WsBook,
        event_time: Timestamp,
    ) -> Result<Vec<MarketEvent>, String> {
        let symbol = Symbol::new(&data.s);
        // `orderbook.1.X` is the top of book, anything deeper is depth.
        let depth = topic.split('.').nth(1) != Some("1");
        let bids = book::levels(&data.b)?;
        let asks = book::levels(&data.a)?;
        let book = self.topics.entry(topic.to_owned()).or_default();
        let applied = book.apply(snapshot, data.u, data.seq, &bids, &asks);
        let levels = |bids: Vec<Level>, asks: Vec<Level>| BookLevels {
            symbol: symbol.clone(),
            bids: bids.into_iter().map(level).collect(),
            asks: asks.into_iter().map(level).collect(),
            update_id: data.seq,
            event_time,
        };
        Ok(match applied {
            Applied::Waiting => vec![],
            Applied::Gap(why) => {
                tracing::warn!(%topic, %why, "Bybit order book out of sync; resubscribing");
                self.resubscribe.push(topic.to_owned());
                if depth {
                    vec![MarketEvent::Book(BookUpdate::Stale { symbol })]
                } else {
                    vec![]
                }
            }
            Applied::Snapshot if depth => vec![MarketEvent::Book(BookUpdate::Snapshot(levels(
                book.bids().collect(),
                book.asks().collect(),
            )))],
            Applied::Delta if depth => {
                if bids.is_empty() && asks.is_empty() {
                    vec![]
                } else {
                    vec![MarketEvent::Book(BookUpdate::Delta(levels(bids, asks)))]
                }
            }
            Applied::Snapshot | Applied::Delta => {
                match book.bids().next().zip(book.asks().next()) {
                    Some((bid, ask)) => vec![MarketEvent::BookTicker(BookTicker {
                        symbol,
                        bid: level(bid),
                        ask: level(ask),
                        updated_at: event_time,
                    })],
                    None => vec![],
                }
            }
        })
    }
}

fn level((price, size): Level) -> PriceLevel {
    PriceLevel {
        price: Price::new(price),
        quantity: Quantity::new(size),
    }
}

/// An `op` reply: acknowledged, refused, or (for pings) nothing to act on.
fn op_reply<'a, T>(msg: &WsMessage<'a>, op: &'a str) -> Parsed<'a, T> {
    match op {
        "ping" | "pong" => Parsed::Ignored,
        // Private replies to `ping` have no `success`; everything else does.
        _ if msg.success == Some(false) => Parsed::Error(format!(
            "{op} failed: {}",
            msg.ret_msg.as_deref().unwrap_or_default()
        )),
        _ => Parsed::Ack(op),
    }
}

fn symbol_of(topic: &str) -> Symbol {
    Symbol::new(topic.rsplit('.').next().unwrap_or(topic))
}

pub(crate) fn parse_market_message<'a>(
    text: &'a str,
    books: &mut Books,
) -> Result<Parsed<'a, MarketEvent>, String> {
    let msg: WsMessage<'a> = serde_json::from_str(text).map_err(|e| e.to_string())?;
    if let Some(op) = msg.op {
        return Ok(op_reply(&msg, op));
    }
    let Some(topic) = msg.topic else {
        return Ok(Parsed::Ignored);
    };
    let ts = Timestamp::from_millis(msg.ts.unwrap_or_default());
    let json_err = |e: serde_json::Error| e.to_string();
    let events = match topic.split('.').next() {
        Some("orderbook") => {
            let data: WsBook = serde_json::from_value(msg.data).map_err(json_err)?;
            // The matching engine's time when there is one.
            let event_time = msg.cts.map_or(ts, Timestamp::from_millis);
            books.apply(topic, msg.kind == Some("snapshot"), &data, event_time)?
        }
        Some("tickers") => {
            let data: WsTicker = serde_json::from_value(msg.data).map_err(json_err)?;
            vec![MarketEvent::Ticker(convert::ticker(&data, ts))]
        }
        Some("publicTrade") => {
            let trades: Vec<WsPublicTrade> = serde_json::from_value(msg.data).map_err(json_err)?;
            trades
                .into_iter()
                .map(|t| {
                    Ok(MarketEvent::Trade(PublicTrade {
                        symbol: Symbol::new(&t.s),
                        trade_id: TradeId::new(&t.i),
                        price: Price::new(t.p),
                        quantity: Quantity::new(t.v),
                        taker_side: convert::side(&t.side).map_err(|e| e.to_string())?,
                        traded_at: Timestamp::from_millis(t.time),
                    }))
                })
                .collect::<Result<_, String>>()?
        }
        Some("kline") => {
            let symbol = symbol_of(topic);
            let klines: Vec<WsKLine> = serde_json::from_value(msg.data).map_err(json_err)?;
            klines
                .iter()
                .map(|k| {
                    convert::ws_kline(&symbol, k)
                        .map(MarketEvent::KLine)
                        .map_err(|e| e.to_string())
                })
                .collect::<Result<_, _>>()?
        }
        _ => return Ok(Parsed::Ignored),
    };
    Ok(Parsed::Events(events))
}

/// `{"op":"auth"}` valid until `expires` (ms).
pub(crate) fn auth_message(credentials: &Credentials, expires: i64) -> Value {
    json!({
        "op": "auth",
        "args": [
            credentials.api_key,
            expires,
            arrakis_exchange::auth::hmac_sha256_hex(
                credentials.secret(),
                &format!("GET/realtime{expires}")
            ),
        ],
    })
}

/// Spot orders and fills only; the wallet topic has no category.
pub(crate) const PRIVATE_TOPICS: [&str; 3] = ["order.spot", "execution.spot", "wallet"];

/// Base and quote currency per symbol, to name the fee currency of fills
/// whose payload leaves it out (Bybit charges spot fees in the currency
/// received).
pub(crate) type Currencies = HashMap<String, (Currency, Currency)>;

pub(crate) async fn run_user_stream(
    url: &str,
    credentials: &Credentials,
    market_type: MarketType,
    currencies: Currencies,
    sink: EventSink,
) {
    reconnect_loop("bybit-user", &sink, || {
        user_connection(url, credentials, market_type, &currencies, &sink)
    })
    .await;
}

async fn user_connection(
    url: &str,
    credentials: &Credentials,
    market_type: MarketType,
    currencies: &Currencies,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    let expires = Timestamp::now().as_millis() + i64::from(RECV_WINDOW_MS);
    ws.send_json(&auth_message(credentials, expires)).await?;
    loop {
        let text = ws.recv(sink).await?;
        match parse_user_message(&text, market_type, currencies) {
            Ok(Parsed::Ack("auth")) => {
                ws.send_json(&json!({"op": "subscribe", "args": PRIVATE_TOPICS}))
                    .await?;
            }
            Ok(Parsed::Ack("subscribe")) => {
                tracing::info!(session = %sink.session(), "bybit user stream subscribed");
                ws.mark_connected(sink).await?;
            }
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.account(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => return Err(ws.error(format!("Bybit error: {message}"))),
            Ok(Parsed::Ack(_) | Parsed::Ignored) => {}
            Err(e) => tracing::error!(error = %e, message = %text, "bad Bybit user message"),
        }
    }
}

pub(crate) fn parse_user_message<'a>(
    text: &'a str,
    market_type: MarketType,
    currencies: &Currencies,
) -> Result<Parsed<'a, AccountEvent>, String> {
    let msg: WsMessage<'a> = serde_json::from_str(text).map_err(|e| e.to_string())?;
    if let Some(op) = msg.op {
        return Ok(op_reply(&msg, op));
    }
    let Some(topic) = msg.topic else {
        return Ok(Parsed::Ignored);
    };
    let json_err = |e: serde_json::Error| e.to_string();
    let events = match topic.split('.').next() {
        Some("order") => {
            let orders: Vec<RestOrder> = serde_json::from_value(msg.data).map_err(json_err)?;
            orders
                .iter()
                .map(|o| convert::order(o, market_type).map(AccountEvent::Order))
                .collect::<Result<_, _>>()
                .map_err(|e| e.to_string())?
        }
        Some("execution") => {
            let fills: Vec<Execution> = serde_json::from_value(msg.data).map_err(json_err)?;
            let mut events = Vec::with_capacity(fills.len());
            for fill in &fills {
                let fee_currency = |symbol: &str, side: Side| {
                    currencies.get(symbol).map(|(base, quote)| match side {
                        Side::Buy => base.clone(),
                        Side::Sell => quote.clone(),
                    })
                };
                if let Some(trade) = convert::execution(fill, market_type, fee_currency)
                    .map_err(|e| e.to_string())?
                {
                    events.push(AccountEvent::Trade(trade));
                }
            }
            events
        }
        Some("wallet") => {
            let accounts: Vec<WalletAccount> =
                serde_json::from_value(msg.data).map_err(json_err)?;
            accounts
                .iter()
                .map(|a| AccountEvent::Balances(a.coin.iter().map(convert::balance).collect()))
                .collect()
        }
        _ => return Ok(Parsed::Ignored),
    };
    Ok(Parsed::Events(events))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{Interval, OrderStatus};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    #[test]
    fn topics_are_chunked_by_ten() {
        let subs: Vec<Subscription> = (0..11)
            .map(|i| Subscription::Trade {
                symbol: Symbol::new(format!("C{i}USDT")),
            })
            .chain([
                Subscription::KLine {
                    symbol: Symbol::new("BTCUSDT"),
                    interval: Interval::M5,
                },
                Subscription::BookTicker {
                    symbol: Symbol::new("BTCUSDT"),
                },
                // No 8h klines on Bybit: skipped, not fatal.
                Subscription::KLine {
                    symbol: Symbol::new("BTCUSDT"),
                    interval: Interval::H8,
                },
            ])
            .collect();
        let msgs = subscribe_messages(&subs);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0]["args"].as_array().unwrap().len(), 10);
        assert_eq!(
            msgs[1]["args"],
            json!([
                "publicTrade.C10USDT",
                "kline.5.BTCUSDT",
                "orderbook.1.BTCUSDT"
            ])
        );
    }

    #[test]
    fn op_replies_from_bbgo_samples() {
        let mut books = Books::default();
        let sub = r#"{"success":true,"ret_msg":"subscribe","conn_id":"a403c8e5","op":"subscribe"}"#;
        assert_eq!(
            parse_market_message(sub, &mut books).unwrap(),
            Parsed::Ack("subscribe")
        );
        let pong = r#"{"success":true,"ret_msg":"pong","conn_id":"a806f6c4","op":"ping"}"#;
        assert_eq!(
            parse_market_message(pong, &mut books).unwrap(),
            Parsed::Ignored
        );
        let private_pong =
            r#"{"op":"pong","args":["1690884539181"],"conn_id":"civn4p1dcjmtvb69ome0-yrt1"}"#;
        assert_eq!(
            parse_user_message(private_pong, MarketType::Spot, &Currencies::new()).unwrap(),
            Parsed::Ignored
        );
        let refused = r#"{"success":false,"ret_msg":"error:handler not found,topic:kline.7.BTCUSDT","conn_id":"x","op":"subscribe"}"#;
        assert!(matches!(
            parse_market_message(refused, &mut books).unwrap(),
            Parsed::Error(m) if m.contains("handler not found")
        ));
        let auth =
            r#"{"success":true,"ret_msg":"","op":"auth","conn_id":"cejreaspqfh3sjdnldmg-p"}"#;
        assert_eq!(
            parse_user_message(auth, MarketType::Spot, &Currencies::new()).unwrap(),
            Parsed::Ack("auth")
        );
    }

    fn events(text: &str, books: &mut Books) -> Vec<MarketEvent> {
        match parse_market_message(text, books).unwrap() {
            Parsed::Events(e) => e,
            other => panic!("{other:?}"),
        }
    }

    fn top(text: &str, books: &mut Books) -> Option<(Decimal, Decimal)> {
        match events(text, books).as_slice() {
            [MarketEvent::BookTicker(t)] => Some((t.bid.price.get(), t.ask.price.get())),
            [] => None,
            other => panic!("{other:?}"),
        }
    }

    fn book_update(text: &str, books: &mut Books) -> BookUpdate {
        match events(text, books).as_slice() {
            [MarketEvent::Book(b)] => b.clone(),
            other => panic!("{other:?}"),
        }
    }

    fn levels(side: &[PriceLevel]) -> Vec<(Decimal, Decimal)> {
        side.iter()
            .map(|l| (l.price.get(), l.quantity.get()))
            .collect()
    }

    #[test]
    fn depth_and_ticker_topics() {
        let symbol = Symbol::new("BTCUSDT");
        let msgs = subscribe_messages(&[
            Subscription::Depth {
                symbol: symbol.clone(),
            },
            Subscription::Ticker { symbol },
        ]);
        assert_eq!(
            msgs[0]["args"],
            json!(["orderbook.1000.BTCUSDT", "tickers.BTCUSDT"])
        );
    }

    #[test]
    fn book_ticker_from_level_one_snapshots() {
        let mut books = Books::default();
        // Spot level 1 is a snapshot every time.
        let first = r#"{"topic":"orderbook.1.BTCUSDT","ts":1691130685000,"type":"snapshot",
            "data":{"s":"BTCUSDT","b":[["29230.81","4.713817"]],"a":[["29236.1","0.1"]],"u":1854103,"seq":10559247700},"cts":1691130684998}"#;
        assert_eq!(
            top(first, &mut books),
            Some((dec!(29230.81), dec!(29236.1)))
        );
        let next = r#"{"topic":"orderbook.1.BTCUSDT","ts":1691130685010,"type":"snapshot",
            "data":{"s":"BTCUSDT","b":[["29230.8","1"]],"a":[["29236","0.2"]],"u":1854104,"seq":10559247733},"cts":1691130685008}"#;
        assert_eq!(top(next, &mut books), Some((dec!(29230.8), dec!(29236))));
        assert!(books.take_resubscribe().is_empty());
    }

    const SNAPSHOT: &str = r#"{"topic":"orderbook.1000.BTCUSDT","ts":1798124392575,"type":"snapshot",
        "data":{"s":"BTCUSDT","b":[["49030.4","0.5"],["49030","1.2"]],"a":[["49030.5","0.3"],["49031","2"]],
        "u":148438,"seq":123000651642},"cts":1798124392571}"#;

    fn delta(u: u64, seq: u64, b: &str, a: &str) -> String {
        format!(
            r#"{{"topic":"orderbook.1000.BTCUSDT","ts":1798124392775,"type":"delta",
            "data":{{"s":"BTCUSDT","b":{b},"a":{a},"u":{u},"seq":{seq}}},"cts":1798124392772}}"#
        )
    }

    #[test]
    fn depth_snapshot_then_deltas() {
        let mut books = Books::default();
        let BookUpdate::Snapshot(s) = book_update(SNAPSHOT, &mut books) else {
            panic!()
        };
        assert_eq!(
            levels(&s.bids),
            vec![(dec!(49030.4), dec!(0.5)), (dec!(49030), dec!(1.2))]
        );
        assert_eq!(
            levels(&s.asks),
            vec![(dec!(49030.5), dec!(0.3)), (dec!(49031), dec!(2))]
        );
        assert_eq!(
            (s.update_id, s.event_time.as_millis()),
            (123000651642, 1798124392571)
        );

        let d = delta(
            148439,
            123000652214,
            r#"[["49030.4","0"],["49029","3"]]"#,
            r#"[["49030.5","0.1"]]"#,
        );
        let BookUpdate::Delta(d) = book_update(&d, &mut books) else {
            panic!()
        };
        assert_eq!(
            levels(&d.bids),
            vec![(dec!(49030.4), dec!(0)), (dec!(49029), dec!(3))]
        );
        assert_eq!(levels(&d.asks), vec![(dec!(49030.5), dec!(0.1))]);
        assert_eq!(d.update_id, 123000652214);
        // An empty delta still advances the update id but emits nothing.
        assert!(events(&delta(148440, 123000652300, "[]", "[]"), &mut books).is_empty());
        assert!(books.take_resubscribe().is_empty());
    }

    #[test]
    fn depth_gap_goes_stale_and_resubscribes_until_a_snapshot() {
        let mut books = Books::default();
        book_update(SNAPSHOT, &mut books);
        // u 148439 is missing.
        let gap = delta(148440, 123000652214, r#"[["49029","3"]]"#, "[]");
        assert_eq!(
            book_update(&gap, &mut books),
            BookUpdate::Stale {
                symbol: Symbol::new("BTCUSDT")
            }
        );
        assert_eq!(books.take_resubscribe(), vec!["orderbook.1000.BTCUSDT"]);
        // Deltas still in flight are dropped until the new snapshot.
        assert!(events(&delta(148441, 123000652300, "[]", "[]"), &mut books).is_empty());
        // After a service restart the snapshot's u is 1.
        let restart = SNAPSHOT.replace(r#""u":148438"#, r#""u":1"#);
        assert!(matches!(
            book_update(&restart, &mut books),
            BookUpdate::Snapshot(_)
        ));
        assert!(matches!(
            book_update(
                &delta(2, 123000660000, r#"[["49029","3"]]"#, "[]"),
                &mut books
            ),
            BookUpdate::Delta(_)
        ));
        assert!(books.take_resubscribe().is_empty());
    }

    #[test]
    fn depth_and_book_ticker_of_one_symbol_stay_apart() {
        let mut books = Books::default();
        book_update(SNAPSHOT, &mut books);
        let top_msg = r#"{"topic":"orderbook.1.BTCUSDT","ts":1798124396182,"type":"snapshot",
            "data":{"s":"BTCUSDT","b":[["49030.4","0.5"]],"a":[["49030.5","0.3"]],"u":637786,"seq":123000658409},"cts":1798124396180}"#;
        assert_eq!(
            top(top_msg, &mut books),
            Some((dec!(49030.4), dec!(49030.5)))
        );
        // The depth topic's own update ids continue unaffected.
        assert!(matches!(
            book_update(
                &delta(148439, 123000658500, r#"[["49029","3"]]"#, "[]"),
                &mut books
            ),
            BookUpdate::Delta(_)
        ));
    }

    #[test]
    fn spot_ticker_snapshot() {
        let mut books = Books::default();
        // Captured from wss://stream.bybit.com/v5/public/spot.
        let text = r#"{"topic":"tickers.BTCUSDT","ts":1798124396136,"type":"snapshot","cs":123000658318,
            "data":{"symbol":"BTCUSDT","lastPrice":"49030.5","highPrice24h":"49156.2","lowPrice24h":"46132.3",
            "prevPrice24h":"46579","volume24h":"20375.043328","turnover24h":"969481183.41932654",
            "price24hPcnt":"0.0526","usdIndexPrice":"48979.121855"}}"#;
        let events = events(text, &mut books);
        let [MarketEvent::Ticker(t)] = events.as_slice() else {
            panic!()
        };
        assert_eq!(t.symbol.as_str(), "BTCUSDT");
        assert_eq!(
            (t.open.get(), t.high.get(), t.low.get(), t.last.get()),
            (dec!(46579), dec!(49156.2), dec!(46132.3), dec!(49030.5))
        );
        assert_eq!(
            (t.volume.get(), t.quote_volume.get(), t.trade_count),
            (dec!(20375.043328), dec!(969481183.41932654), 0)
        );
        assert_eq!(
            (t.window_start.as_millis(), t.updated_at.as_millis()),
            (1798124396136 - 86_400_000, 1798124396136)
        );
    }
    #[test]
    fn public_trade_and_kline_from_bbgo_samples() {
        let mut books = Books::default();
        let trade = r#"{"topic":"publicTrade.BTCUSDT","ts":1694348711526,"type":"snapshot",
            "data":[{"i":"2290000000068683805","T":1694348711524,"p":"25816.27","v":"0.000083","S":"Sell","s":"BTCUSDT","BT":false}]}"#;
        let Parsed::Events(events) = parse_market_message(trade, &mut books).unwrap() else {
            panic!()
        };
        let [MarketEvent::Trade(t)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(t.trade_id.as_str(), "2290000000068683805");
        assert_eq!(
            (t.taker_side, t.price.get(), t.quantity.get()),
            (Side::Sell, dec!(25816.27), dec!(0.000083))
        );

        let kline = r#"{"topic":"kline.5.BTCUSDT","data":[{"start":1672324800000,"end":1672325099999,
            "interval":"5","open":"16649.5","close":"16677","high":"16677","low":"16608","volume":"2.081",
            "turnover":"34666.4005","confirm":false,"timestamp":1672324988882}],"ts":1672324988882,"type":"snapshot"}"#;
        let Parsed::Events(events) = parse_market_message(kline, &mut books).unwrap() else {
            panic!()
        };
        let [MarketEvent::KLine(k)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(
            (k.symbol.as_str(), k.interval, k.closed),
            ("BTCUSDT", Interval::M5, false)
        );
        assert_eq!(
            (k.end_time.as_millis(), k.close.get(), k.quote_volume.get()),
            (1672325099999, dec!(16677), dec!(34666.4005))
        );
    }

    #[test]
    fn private_order_execution_and_wallet() {
        let currencies: Currencies = [(
            "BTCUSDT".to_owned(),
            (Currency::new("BTC"), Currency::new("USDT")),
        )]
        .into();
        // Shapes from Bybit's v5 private stream documentation.
        let order = r#"{"id":"5923240c6880ab-c59f-420b-9adb-3639adc9dd90","topic":"order.spot","creationTime":1672364262474,
            "data":[{"symbol":"BTCUSDT","orderId":"1600113185513785088","side":"Buy","orderType":"Limit",
            "cancelType":"UNKNOWN","price":"20000","qty":"0.001","orderIv":"","timeInForce":"GTC",
            "orderStatus":"Filled","orderLinkId":"ak-7","lastPriceOnCreated":"","reduceOnly":false,
            "leavesQty":"0","leavesValue":"0","cumExecQty":"0.001","cumExecValue":"20","avgPrice":"20000",
            "blockTradeId":"","positionIdx":0,"cumExecFee":"0.000001","createdTime":"1672364262444",
            "updatedTime":"1672364262457","rejectReason":"EC_NoError","stopOrderType":"","triggerPrice":"0",
            "category":"spot","feeCurrency":"BTC"}]}"#;
        let Parsed::Events(events) =
            parse_user_message(order, MarketType::Spot, &currencies).unwrap()
        else {
            panic!()
        };
        let [AccountEvent::Order(o)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(
            (o.order_id.as_str(), o.status),
            ("1600113185513785088", OrderStatus::Filled)
        );

        let execution = r#"{"topic":"execution.spot","id":"386825804_BTCUSDT_140612148849382","creationTime":1746270400355,
            "data":[{"category":"spot","symbol":"BTCUSDT","execFee":"0.0000001","execId":"2100000000097811234",
            "execPrice":"20000","execQty":"0.0001","execType":"Trade","execValue":"2","isMaker":true,
            "feeRate":"0.001","orderId":"1600113185513785088","orderLinkId":"ak-7","side":"Sell",
            "execTime":"1672364262457","feeCurrency":"usdt"},
            {"category":"spot","symbol":"BTCUSDT","execFee":"","execId":"x","execPrice":"0","execQty":"0",
            "execType":"Funding","orderId":"1","side":"Buy","execTime":"1"}]}"#;
        let Parsed::Events(events) =
            parse_user_message(execution, MarketType::Spot, &currencies).unwrap()
        else {
            panic!()
        };
        let [AccountEvent::Trade(t)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(
            (t.side, t.is_maker, t.fee_currency.as_str()),
            (Side::Sell, true, "USDT")
        );
        assert_eq!(t.quote_quantity.get(), dec!(2));

        let wallet = r#"{"id":"5923242c464be9-25ca-483d-a743-c60101fc656f","topic":"wallet","creationTime":1672364262482,
            "data":[{"accountType":"UNIFIED","accountIMRate":"0.016","totalEquity":"3.0",
            "coin":[{"coin":"USDT","equity":"10","walletBalance":"10","locked":"2.5","borrowAmount":"",
            "accruedInterest":"0","availableToWithdraw":""}]}]}"#;
        let Parsed::Events(events) =
            parse_user_message(wallet, MarketType::Spot, &currencies).unwrap()
        else {
            panic!()
        };
        let [AccountEvent::Balances(b)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(
            (
                b[0].currency.as_str(),
                b[0].available,
                b[0].locked,
                b[0].borrowed
            ),
            ("USDT", dec!(7.5), dec!(2.5), dec!(0))
        );
    }

    #[test]
    fn auth_signs_get_realtime_and_expiry() {
        let creds = Credentials::new("key", "secret");
        let msg = auth_message(&creds, 1662350400000);
        assert_eq!(msg["args"][0], "key");
        assert_eq!(msg["args"][1], 1662350400000_i64);
        assert_eq!(
            msg["args"][2],
            arrakis_exchange::auth::hmac_sha256_hex("secret", "GET/realtime1662350400000")
        );
    }
}
