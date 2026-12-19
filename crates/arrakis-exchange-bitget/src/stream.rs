//! Bitget WebSocket v2: public market data on `/v2/ws/public`, the
//! authenticated account stream on `/v2/ws/private`.
//!
//! Both want a text `"ping"` at least every 30 s and answer `"pong"`. The
//! private stream takes a `login` first and only accepts subscriptions once
//! the login is confirmed.

use std::collections::HashMap;
use std::time::Duration;

use arrakis_exchange::{
    EventSink, Heartbeat, StreamError, WsConnection, WsOptions, reconnect_loop,
};
use arrakis_types::{
    AccountEvent, BookTicker, KLine, MarketEvent, MarketType, Price, PriceLevel, PublicTrade,
    Quantity, Subscription, Timestamp, TradeId,
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::convert;
use crate::model::{CandleRow, WsBalance, WsBook, WsMessage, WsOrder, WsTrade};
use crate::rest::Signer;

fn options() -> WsOptions {
    WsOptions::new(
        Duration::from_secs(65),
        Heartbeat::Text {
            every: Duration::from_secs(25),
            message: "ping".into(),
        },
    )
}

/// The subscription argument for `sub`; refused for intervals Bitget has
/// no candle channel for.
pub(crate) fn channel_arg(sub: &Subscription) -> Result<Value, String> {
    let channel = match sub {
        Subscription::KLine { interval, .. } => {
            convert::candle_channel(*interval).map_err(|e| e.to_string())?
        }
        // `books1` is the top of book, pushed as a fresh snapshot each time.
        Subscription::BookTicker { .. } => "books1",
        Subscription::Trade { .. } => "trade",
        Subscription::Depth { .. } => {
            return Err("Bitget order book depth is not supported yet".into());
        }
        Subscription::Ticker { .. } => {
            return Err("Bitget 24h tickers are not supported yet".into());
        }
    };
    Ok(json!({
        "instType": "SPOT",
        "channel": channel,
        "instId": convert::local_symbol(sub.symbol()),
    }))
}

pub(crate) fn subscribe_message(args: &[Value]) -> Value {
    json!({"op": "subscribe", "args": args})
}

pub(crate) async fn run_market_stream(url: &str, subs: Vec<Subscription>, sink: EventSink) {
    let args: Vec<Value> = subs
        .iter()
        .filter_map(|sub| match channel_arg(sub) {
            Ok(arg) => Some(arg),
            Err(e) => {
                tracing::error!(session = %sink.session(), ?sub, error = %e, "skipping Bitget subscription");
                None
            }
        })
        .collect();
    if args.is_empty() {
        return;
    }
    reconnect_loop("bitget-market", &sink, || {
        market_connection(url, &args, &sink)
    })
    .await;
}

async fn market_connection(url: &str, args: &[Value], sink: &EventSink) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    ws.send_json(&subscribe_message(args)).await?;
    let mut candles = Candles::default();
    loop {
        let text = ws.recv(sink).await?;
        match parse_market_message(&text, &mut candles) {
            Ok(Parsed::Subscribed) => {
                if !ws.is_connected() {
                    tracing::info!(session = %sink.session(), "bitget market stream subscribed");
                }
                ws.mark_connected(sink).await?;
            }
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.market(event).await?;
                }
            }
            // One bad subscription (an unknown symbol) does not spoil the rest.
            Ok(Parsed::Error(message)) => {
                tracing::error!(session = %sink.session(), %message, "Bitget market stream error");
            }
            Ok(Parsed::LoggedIn | Parsed::Ignored) => {}
            Err(e) => tracing::warn!(error = %e, message = %text, "bad Bitget market message"),
        }
    }
}

#[derive(Debug, PartialEq)]
pub(crate) enum Parsed<T> {
    LoggedIn,
    Subscribed,
    Events(Vec<T>),
    Error(String),
    Ignored,
}

/// The latest candle per channel and symbol. Bitget never flags a candle
/// as closed: it is closed when the next one starts.
#[derive(Default)]
pub(crate) struct Candles(HashMap<(String, String), KLine>);

fn data<T: DeserializeOwned>(msg: &WsMessage) -> Result<Vec<T>, String> {
    serde_json::from_value(msg.data.clone()).map_err(|e| e.to_string())
}

/// Operation results shared by both streams.
fn op_result<T>(msg: &WsMessage, text: &str) -> Parsed<T> {
    match msg.event.as_deref() {
        Some("login") if msg.code.as_ref().is_none_or(|c| c == 0 || c == "0") => Parsed::LoggedIn,
        Some("subscribe") => Parsed::Subscribed,
        Some("error") | Some("login") => Parsed::Error(match &msg.msg {
            Some(m) => format!(
                "{m} (code {})",
                msg.code.as_ref().map_or_else(String::new, Value::to_string)
            ),
            None => text.to_owned(),
        }),
        _ => Parsed::Ignored,
    }
}

pub(crate) fn parse_market_message(
    text: &str,
    candles: &mut Candles,
) -> Result<Parsed<MarketEvent>, String> {
    if text == "pong" {
        return Ok(Parsed::Ignored);
    }
    let msg: WsMessage = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let (Some(action), Some(arg)) = (msg.action.as_deref(), msg.arg.as_ref()) else {
        return Ok(op_result(&msg, text));
    };
    let symbol = convert::symbol(&arg.inst_id);
    let snapshot = action == "snapshot";
    let events = match arg.channel.as_str() {
        "books1" => data::<WsBook>(&msg)?
            .iter()
            .filter_map(|book| {
                let (bid, ask) = (book.bids.first()?, book.asks.first()?);
                let level = |&(p, q): &(_, _)| PriceLevel {
                    price: Price::new(p),
                    quantity: Quantity::new(q),
                };
                Some(MarketEvent::BookTicker(BookTicker {
                    symbol: symbol.clone(),
                    bid: level(bid),
                    ask: level(ask),
                    updated_at: Timestamp::from_millis(book.ts),
                }))
            })
            .collect(),
        // The snapshot repeats recent trades from before we connected.
        "trade" if snapshot => vec![],
        "trade" => data::<WsTrade>(&msg)?
            .iter()
            .map(|t| {
                Ok(MarketEvent::Trade(PublicTrade {
                    symbol: symbol.clone(),
                    trade_id: TradeId::new(&t.trade_id),
                    price: Price::new(t.price),
                    quantity: Quantity::new(t.size),
                    taker_side: convert::side(&t.side).map_err(|e| e.to_string())?,
                    traded_at: Timestamp::from_millis(t.ts),
                }))
            })
            .collect::<Result<_, String>>()?,
        channel => {
            let Some(interval) = convert::channel_interval(channel) else {
                return Ok(Parsed::Ignored);
            };
            let mut rows = data::<CandleRow>(&msg)?;
            rows.sort_by(|a, b| a.first().cmp(&b.first()));
            let key = (channel.to_owned(), arg.inst_id.clone());
            let mut events = Vec::new();
            for row in &rows {
                let kline =
                    convert::kline(&symbol, interval, row, false).map_err(|e| e.to_string())?;
                match candles.0.get(&key) {
                    Some(last) if kline.start_time < last.start_time => continue,
                    Some(last) if kline.start_time > last.start_time && !snapshot => {
                        events.push(MarketEvent::KLine(KLine {
                            closed: true,
                            ..last.clone()
                        }));
                    }
                    _ => {}
                }
                candles.0.insert(key.clone(), kline.clone());
                if !snapshot {
                    events.push(MarketEvent::KLine(kline));
                }
            }
            events
        }
    };
    Ok(Parsed::Events(events))
}

/// `login` with a signature over `timestamp + "GET" + "/user/verify"`,
/// the timestamp in seconds.
pub(crate) fn login_message(signer: &Signer, timestamp_secs: i64) -> Value {
    json!({
        "op": "login",
        "args": [{
            "apiKey": signer.credentials.api_key,
            "passphrase": signer.passphrase,
            "timestamp": timestamp_secs.to_string(),
            "sign": signer.sign(timestamp_secs, "GET", "/user/verify", ""),
        }],
    })
}

/// Balances of every coin and orders (with their fills) of every symbol.
pub(crate) fn private_subscribe_message() -> Value {
    subscribe_message(&[
        json!({"instType": "SPOT", "channel": "account", "coin": "default"}),
        json!({"instType": "SPOT", "channel": "orders", "instId": "default"}),
    ])
}

pub(crate) async fn run_user_stream(
    url: &str,
    signer: &Signer,
    market_type: MarketType,
    sink: EventSink,
) {
    reconnect_loop("bitget-user", &sink, || {
        user_connection(url, signer, market_type, &sink)
    })
    .await;
}

async fn user_connection(
    url: &str,
    signer: &Signer,
    market_type: MarketType,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    ws.send_json(&login_message(signer, Timestamp::now().as_millis() / 1000))
        .await?;
    loop {
        let text = ws.recv(sink).await?;
        match parse_user_message(&text, market_type) {
            Ok(Parsed::LoggedIn) => ws.send_json(&private_subscribe_message()).await?,
            Ok(Parsed::Subscribed) => {
                if !ws.is_connected() {
                    tracing::info!(session = %sink.session(), "bitget user stream authenticated");
                }
                ws.mark_connected(sink).await?;
            }
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.account(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => {
                return Err(ws.error(format!("Bitget error: {message}")));
            }
            Ok(Parsed::Ignored) => {}
            Err(e) => tracing::error!(error = %e, message = %text, "bad Bitget user message"),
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
    let (Some(_), Some(arg)) = (msg.action.as_deref(), msg.arg.as_ref()) else {
        return Ok(op_result(&msg, text));
    };
    let events = match arg.channel.as_str() {
        "account" => {
            let balances: Vec<WsBalance> = data(&msg)?;
            if balances.is_empty() {
                vec![]
            } else {
                vec![AccountEvent::Balances(
                    balances.iter().map(convert::ws_balance).collect(),
                )]
            }
        }
        "orders" => {
            let mut events = Vec::new();
            for o in data::<WsOrder>(&msg)? {
                let order = convert::ws_order(&o, market_type).map_err(|e| e.to_string())?;
                events.push(AccountEvent::Order(order));
                if let Some(trade) = convert::ws_fill(&o, market_type).map_err(|e| e.to_string())? {
                    events.push(AccountEvent::Trade(trade));
                }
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
    use arrakis_exchange::auth::hmac_sha256_base64;
    use arrakis_types::{Interval, OrderKind, OrderStatus, Side, Symbol, TimeInForce};
    use rust_decimal_macros::dec;

    fn events(parsed: Parsed<MarketEvent>) -> Vec<MarketEvent> {
        match parsed {
            Parsed::Events(e) => e,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn channel_args_per_subscription() {
        let symbol = Symbol::new("BTCUSDT");
        assert_eq!(
            channel_arg(&Subscription::KLine {
                symbol: symbol.clone(),
                interval: Interval::H1
            })
            .unwrap(),
            json!({"instType": "SPOT", "channel": "candle1H", "instId": "BTCUSDT"})
        );
        assert_eq!(
            channel_arg(&Subscription::BookTicker {
                symbol: symbol.clone()
            })
            .unwrap()["channel"],
            "books1"
        );
        assert_eq!(
            channel_arg(&Subscription::Trade {
                symbol: symbol.clone()
            })
            .unwrap()["channel"],
            "trade"
        );
        assert!(
            channel_arg(&Subscription::KLine {
                symbol,
                interval: Interval::H2
            })
            .is_err()
        );
    }

    #[test]
    fn op_events_from_bbgo_samples() {
        let mut c = Candles::default();
        // From bbgo's bitget/stream_test.go.
        let subscribed = r#"{"event":"subscribe","arg":{"instType":"SPOT","channel":"books5","instId":"BTCUSDT"}}"#;
        assert_eq!(
            parse_market_message(subscribed, &mut c).unwrap(),
            Parsed::Subscribed
        );
        let error = r#"{"event":"error","arg":{"instType":"SPOT","channel":"books5","instId":"BTCUSDT-"},
            "code":30001,"msg":"instType:sp,channel:books5,instId:BTCUSDT- doesn't exist","op":"subscribe"}"#;
        assert_eq!(
            parse_market_message(error, &mut c).unwrap(),
            Parsed::Error(
                "instType:sp,channel:books5,instId:BTCUSDT- doesn't exist (code 30001)".into()
            )
        );
        assert_eq!(
            parse_market_message("pong", &mut c).unwrap(),
            Parsed::Ignored
        );
    }

    #[test]
    fn top_of_book() {
        let text = r#"{"action":"snapshot","arg":{"instType":"SPOT","channel":"books1","instId":"BTCUSDT"},
            "data":[{"asks":[["28350.78","0.2082"]],"bids":[["28350.70","0.5585"]],"checksum":0,"ts":"1697593934630"}],
            "ts":1697593934630}"#;
        let e = events(parse_market_message(text, &mut Candles::default()).unwrap());
        let [MarketEvent::BookTicker(t)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(t.symbol.as_str(), "BTCUSDT");
        assert_eq!(
            (t.bid.price.get(), t.ask.price.get()),
            (dec!(28350.70), dec!(28350.78))
        );
        assert_eq!(t.bid.quantity.get(), dec!(0.5585));
        assert_eq!(t.updated_at.as_millis(), 1697593934630);
    }

    #[test]
    fn public_trades_skip_the_snapshot() {
        // From bbgo's bitget/stream_test.go.
        let text = |action: &str| {
            format!(
                r#"{{"action":"{action}","arg":{{"instType":"SPOT","channel":"trade","instId":"BTCUSDT"}},
                "data":[{{"ts":"1723476690562","price":"59440.52","size":"0.018545","side":"sell",
                "tradeId":"1206914205132210181"}}],"ts":1697697791670}}"#
            )
        };
        let mut c = Candles::default();
        assert!(events(parse_market_message(&text("snapshot"), &mut c).unwrap()).is_empty());
        let e = events(parse_market_message(&text("update"), &mut c).unwrap());
        let [MarketEvent::Trade(t)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(t.trade_id.as_str(), "1206914205132210181");
        assert_eq!(
            (t.taker_side, t.price.get(), t.quantity.get()),
            (Side::Sell, dec!(59440.52), dec!(0.018545))
        );
    }

    #[test]
    fn candles_close_when_the_next_one_starts() {
        let text = |action: &str, start: i64, close: &str| {
            format!(
                r#"{{"action":"{action}","arg":{{"instType":"SPOT","channel":"candle5m","instId":"BTCUSDT"}},
                "data":[["{start}","34361.49","34458.98","34355.53","{close}","99.6631","123456","123"]],"ts":1}}"#
            )
        };
        let mut c = Candles::default();
        let t0 = 1698744600000;
        // The snapshot only seeds the state.
        assert!(
            events(parse_market_message(&text("snapshot", t0, "1"), &mut c).unwrap()).is_empty()
        );
        let e = events(parse_market_message(&text("update", t0, "34416.41"), &mut c).unwrap());
        let [MarketEvent::KLine(k)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(
            (k.interval, k.closed, k.close.get()),
            (Interval::M5, false, dec!(34416.41))
        );
        assert_eq!(k.end_time.as_millis(), t0 + 300_000 - 1);
        assert_eq!(k.quote_volume.get(), dec!(123456));

        let e = events(parse_market_message(&text("update", t0 + 300_000, "2"), &mut c).unwrap());
        let [MarketEvent::KLine(closed), MarketEvent::KLine(open)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert!(closed.closed && !open.closed);
        assert_eq!(closed.start_time.as_millis(), t0);
        assert_eq!(closed.close.get(), dec!(34416.41));
        assert_eq!(open.start_time.as_millis(), t0 + 300_000);
        // A late update of an older candle is dropped.
        assert!(events(parse_market_message(&text("update", t0, "3"), &mut c).unwrap()).is_empty());
    }

    #[test]
    fn login_signs_the_verify_path() {
        let signer = Signer {
            credentials: Credentials::new("key", "secret"),
            passphrase: "phrase".into(),
        };
        let msg = login_message(&signer, 1538054050);
        let arg = &msg["args"][0];
        assert_eq!(arg["timestamp"], "1538054050");
        assert_eq!(arg["passphrase"], "phrase");
        assert_eq!(
            arg["sign"],
            hmac_sha256_base64("secret", "1538054050GET/user/verify")
        );
        assert_eq!(
            parse_user_message(r#"{"event":"login","code":0}"#, MarketType::Spot).unwrap(),
            Parsed::LoggedIn
        );
        assert!(matches!(
            parse_user_message(
                r#"{"event":"error","code":30005,"msg":"Invalid sign"}"#,
                MarketType::Spot
            )
            .unwrap(),
            Parsed::Error(_)
        ));
    }

    #[test]
    fn order_update_with_its_fill() {
        // bbgo's limit sell sample (bitget/convert_test.go).
        let text = r#"{"action":"snapshot","arg":{"instType":"SPOT","channel":"orders","instId":"default"},"data":[{
            "instId":"BGBUSDT","orderId":"1107936497259417600","clientOid":"02d4592e-091c-4b5a-aef3-6a7cf57b5e82",
            "price":"0.48710","newSize":"280.0000","orderType":"limit","force":"gtc","side":"sell",
            "fillPrice":"0.48710","tradeId":"1107937053540556809","baseVolume":"41.0593","fillTime":"1699878698716",
            "fillFee":"-0.01999998503","fillFeeCoin":"USDT","tradeScope":"M","accBaseVolume":"146.3209",
            "priceAvg":"0.48710","status":"partially_filled","cTime":"1699878566088","uTime":"1699878698746",
            "feeDetail":[{"feeCoin":"USDT","fee":"-0.07127291039"}],"enterPointSource":"API"}],"ts":1}"#;
        let Parsed::Events(e) = parse_user_message(text, MarketType::Spot).unwrap() else {
            panic!()
        };
        let [AccountEvent::Order(o), AccountEvent::Trade(t)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(o.order_id.as_str(), "1107936497259417600");
        assert_eq!(
            (o.side, o.status),
            (Side::Sell, OrderStatus::PartiallyFilled)
        );
        assert_eq!(
            o.kind,
            OrderKind::Limit {
                price: Price::new(dec!(0.48710)),
                time_in_force: TimeInForce::Gtc,
                post_only: false
            }
        );
        assert_eq!(
            (o.quantity.get(), o.executed_quantity.get()),
            (dec!(280), dec!(146.3209))
        );
        assert_eq!(t.trade_id.as_str(), "1107937053540556809");
        assert_eq!(t.order_id, o.order_id);
        assert_eq!(
            (t.price.get(), t.quantity.get()),
            (dec!(0.48710), dec!(41.0593))
        );
        assert!(t.is_maker);
        assert_eq!(
            (t.fee, t.fee_currency.as_str()),
            (dec!(0.01999998503), "USDT")
        );
        assert_eq!(t.traded_at.as_millis(), 1699878698716);

        // A new order: no fill.
        let new = r#"{"action":"snapshot","arg":{"instType":"SPOT","channel":"orders","instId":"default"},"data":[{
            "instId":"BTCUSDT","orderId":"1","clientOid":"c1","price":"60000","newSize":"0.001","orderType":"limit",
            "force":"post_only","side":"buy","accBaseVolume":"0","priceAvg":"0","status":"live",
            "cTime":"1","uTime":"1"}],"ts":1}"#;
        let Parsed::Events(e) = parse_user_message(new, MarketType::Spot).unwrap() else {
            panic!()
        };
        let [AccountEvent::Order(o)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(o.status, OrderStatus::New);
        assert!(matches!(
            o.kind,
            OrderKind::Limit {
                post_only: true,
                ..
            }
        ));
    }

    #[test]
    fn account_update() {
        let text = r#"{"action":"snapshot","arg":{"instType":"SPOT","channel":"account","coin":"default"},
            "data":[{"coin":"USDT","available":"21.30","frozen":"9.08","locked":"0","limitAvailable":"0",
            "uTime":"1699937566000"}],"ts":1}"#;
        let Parsed::Events(e) = parse_user_message(text, MarketType::Spot).unwrap() else {
            panic!()
        };
        let [AccountEvent::Balances(b)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(
            (b[0].currency.as_str(), b[0].available, b[0].locked),
            ("USDT", dec!(21.30), dec!(9.08))
        );
    }
}
