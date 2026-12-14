//! OKX WebSocket: `public` (best bid/ask, trades), `business` (candles)
//! and `private` (account, orders) endpoints.
//!
//! OKX closes a connection after 30 s without traffic; the client sends a
//! text `ping` and gets `pong` back.

use std::time::Duration;

use arrakis_exchange::{
    EventSink, Heartbeat, StreamError, WsConnection, WsOptions, reconnect_loop,
};
use arrakis_types::{
    AccountEvent, BookTicker, MarketEvent, MarketType, Price, PriceLevel, PublicTrade, Quantity,
    Subscription, Timestamp, TradeId,
};
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::convert;
use crate::model::{AccountBalance, OrderDetail, WsBook, WsMessage, WsTrade};
use crate::rest::{Keys, RestClient, sign};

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
    subs.iter()
        .filter_map(|(sub, inst_id)| match sub {
            Subscription::KLine { interval, .. } if business => {
                // Resolved subscriptions have supported intervals.
                let bar = convert::bar(*interval).ok()?;
                Some(json!({"channel": format!("candle{bar}"), "instId": inst_id}))
            }
            Subscription::BookTicker { .. } if !business => {
                Some(json!({"channel": "bbo-tbt", "instId": inst_id}))
            }
            Subscription::Trade { .. } if !business => {
                Some(json!({"channel": "trades", "instId": inst_id}))
            }
            _ => None,
        })
        .collect()
}

pub(crate) async fn run_market_stream(
    public_url: &str,
    business_url: &str,
    subs: Vec<Resolved>,
    sink: EventSink,
) {
    let public = subscribe_args(&subs, false);
    let business = subscribe_args(&subs, true);
    let run = |name: &'static str, url: &str, args: Vec<Value>| {
        let sink = sink.clone();
        let url = url.to_owned();
        async move {
            if args.is_empty() {
                return;
            }
            reconnect_loop(name, &sink, || market_connection(&url, &args, &sink)).await;
        }
    };
    tokio::join!(
        run("okx-market-public", public_url, public),
        run("okx-market-business", business_url, business),
    );
}

async fn market_connection(url: &str, args: &[Value], sink: &EventSink) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    ws.send_json(&json!({"op": "subscribe", "args": args}))
        .await?;
    loop {
        let text = ws.recv(sink).await?;
        match parse_market_message(&text) {
            Ok(Parsed::Subscribed) => {
                if !ws.is_connected() {
                    tracing::info!(session = %sink.session(), url, "okx market stream subscribed");
                }
                ws.mark_connected(sink).await?;
            }
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.market(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => return Err(ws.error(format!("OKX: {message}"))),
            Ok(Parsed::LoggedIn | Parsed::Ignored) => {}
            Err(e) => tracing::warn!(error = %e, message = %text, "bad OKX market message"),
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

pub(crate) fn parse_market_message(text: &str) -> Result<Parsed<MarketEvent>, String> {
    if text == "pong" {
        return Ok(Parsed::Ignored);
    }
    let msg: WsMessage = serde_json::from_str(text).map_err(|e| e.to_string())?;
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
        assert_eq!(
            subscribe_args(&resolved(), true),
            vec![json!({"channel": "candle6Hutc", "instId": "BTC-USDT"})]
        );
        assert_eq!(
            subscribe_args(&resolved(), false),
            vec![
                json!({"channel": "bbo-tbt", "instId": "BTC-USDT"}),
                json!({"channel": "trades", "instId": "BTC-USDT"}),
            ]
        );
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
