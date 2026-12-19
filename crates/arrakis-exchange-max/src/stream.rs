//! MAX WebSocket: public market data and the authenticated user stream,
//! both on `wss://max-stream.maicoin.com/ws`.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use arrakis_exchange::auth::hmac_sha256_hex;
use arrakis_exchange::{
    Credentials, EventSink, Heartbeat, StreamError, WsConnection, WsOptions, reconnect_loop,
};
use arrakis_types::{
    AccountEvent, Balance, BookTicker, MarketEvent, MarketType, Price, PriceLevel, PublicTrade,
    Quantity, Side, Subscription, Timestamp, TradeId,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::convert;
use crate::model::{
    Envelope, WsAccountEvent, WsBookEvent, WsError, WsKLineEvent, WsOrderEvent, WsTradeEvent,
    WsTradeUpdateEvent,
};

fn options() -> WsOptions {
    // MAX drops connections that stay silent; ping every 30 s.
    WsOptions::new(
        Duration::from_secs(90),
        Heartbeat::PingFrame(Duration::from_secs(30)),
    )
}

pub(crate) fn subscribe_message(subs: &[Subscription]) -> Value {
    let subscriptions: Vec<Value> = subs
        .iter()
        .filter_map(|sub| {
            let market = convert::local_symbol(sub.symbol());
            Some(match sub {
                Subscription::KLine { interval, .. } => {
                    json!({"channel": "kline", "market": market, "resolution": interval.as_str()})
                }
                Subscription::BookTicker { .. } => {
                    json!({"channel": "book", "market": market, "depth": 1})
                }
                Subscription::Trade { .. } => json!({"channel": "trade", "market": market}),
                Subscription::Depth { .. } => {
                    tracing::error!(%market, "MAX order book depth is not supported yet; skipped");
                    return None;
                }
                Subscription::Ticker { .. } => {
                    tracing::error!(%market, "MAX 24h tickers are not supported yet; skipped");
                    return None;
                }
            })
        })
        .collect();
    json!({"action": "sub", "subscriptions": subscriptions, "id": "arrakis"})
}

pub(crate) async fn run_market_stream(url: &str, subs: Vec<Subscription>, sink: EventSink) {
    if subs.is_empty() {
        return;
    }
    reconnect_loop("max-market", &sink, || market_connection(url, &subs, &sink)).await;
}

async fn market_connection(
    url: &str,
    subs: &[Subscription],
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    ws.send_json(&subscribe_message(subs)).await?;
    let mut books = Books::default();
    loop {
        let text = ws.recv(sink).await?;
        match parse_market_message(&text, &mut books) {
            Ok(Parsed::Subscribed) => {
                tracing::info!(session = %sink.session(), "max market stream subscribed");
                ws.mark_connected(sink).await?;
            }
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.market(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => return Err(ws.error(format!("MAX error: {message}"))),
            Ok(Parsed::Ignored) => {}
            Err(e) => tracing::warn!(error = %e, message = %text, "bad MAX market message"),
        }
    }
}

#[derive(Debug, PartialEq)]
pub(crate) enum Parsed<T> {
    Subscribed,
    Events(Vec<T>),
    Error(String),
    Ignored,
}

/// Top of book per market, rebuilt from `book` snapshots and updates.
#[derive(Default)]
pub(crate) struct Books(HashMap<String, Book>);

#[derive(Default)]
struct Book {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl Book {
    fn apply(&mut self, e: &WsBookEvent, snapshot: bool) {
        if snapshot {
            self.bids.clear();
            self.asks.clear();
        }
        for (side, levels) in [(&mut self.bids, &e.b), (&mut self.asks, &e.a)] {
            for &(price, volume) in levels {
                if volume.is_zero() {
                    side.remove(&price);
                } else {
                    side.insert(price, volume);
                }
            }
        }
    }

    fn top(&self) -> Option<(PriceLevel, PriceLevel)> {
        let (&bp, &bq) = self.bids.last_key_value()?;
        let (&ap, &aq) = self.asks.first_key_value()?;
        let level = |p, q| PriceLevel {
            price: Price::new(p),
            quantity: Quantity::new(q),
        };
        Some((level(bp, bq), level(ap, aq)))
    }
}

pub(crate) fn parse_market_message(
    text: &str,
    books: &mut Books,
) -> Result<Parsed<MarketEvent>, String> {
    let env: Envelope<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let event = env.e.unwrap_or_default();
    let events = match env.c {
        Some("kline") => {
            let e: WsKLineEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            vec![MarketEvent::KLine(
                convert::ws_kline(&e.k).map_err(|e| e.to_string())?,
            )]
        }
        // The snapshot repeats recent trades from before we connected.
        Some("trade") if event == "snapshot" => vec![],
        Some("trade") => {
            let e: WsTradeEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            let symbol = convert::symbol(&e.market);
            e.t.iter()
                .enumerate()
                .map(|(i, t)| {
                    MarketEvent::Trade(PublicTrade {
                        symbol: symbol.clone(),
                        // MAX public trades carry no id: time and position
                        // identify them within this stream.
                        trade_id: TradeId::new(format!("{}-{i}", t.time)),
                        price: Price::new(t.p),
                        quantity: Quantity::new(t.v),
                        taker_side: if t.tr == "up" { Side::Buy } else { Side::Sell },
                        traded_at: Timestamp::from_millis(t.time),
                    })
                })
                .collect()
        }
        Some("book") => {
            let e: WsBookEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            let book = books.0.entry(e.market.clone()).or_default();
            book.apply(&e, event == "snapshot");
            match book.top() {
                Some((bid, ask)) => vec![MarketEvent::BookTicker(BookTicker {
                    symbol: convert::symbol(&e.market),
                    bid,
                    ask,
                    updated_at: Timestamp::from_millis(e.time),
                })],
                None => vec![],
            }
        }
        _ => {
            return Ok(match event {
                "subscribed" => Parsed::Subscribed,
                "error" => Parsed::Error(error_text(text)),
                _ => Parsed::Ignored,
            });
        }
    };
    Ok(Parsed::Events(events))
}

fn error_text(text: &str) -> String {
    serde_json::from_str::<WsError>(text)
        .ok()
        .filter(|e| !e.errors.is_empty())
        .map_or_else(|| text.to_owned(), |e| e.errors.join("; "))
}

pub(crate) fn auth_message(
    credentials: &Credentials,
    nonce: i64,
    market_type: MarketType,
) -> Value {
    let filters: &[&str] = if market_type.is_margin() {
        &["mwallet_order", "mwallet_trade", "mwallet_account"]
    } else {
        &["order", "trade", "account"]
    };
    json!({
        "action": "auth",
        "apiKey": credentials.api_key,
        "nonce": nonce,
        "signature": hmac_sha256_hex(credentials.secret(), &nonce.to_string()),
        "id": "arrakis-user",
        "filters": filters,
    })
}

pub(crate) async fn run_user_stream(
    url: &str,
    credentials: &Credentials,
    market_type: MarketType,
    sink: EventSink,
) {
    reconnect_loop("max-user", &sink, || {
        user_connection(url, credentials, market_type, &sink)
    })
    .await;
}

async fn user_connection(
    url: &str,
    credentials: &Credentials,
    market_type: MarketType,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    // The WebSocket nonce only has to be fresh; MAX allows 30 s of drift.
    ws.send_json(&auth_message(
        credentials,
        Timestamp::now().as_millis(),
        market_type,
    ))
    .await?;
    loop {
        let text = ws.recv(sink).await?;
        match parse_user_message(&text, market_type) {
            Ok(Parsed::Subscribed) => {
                tracing::info!(session = %sink.session(), "max user stream authenticated");
                ws.mark_connected(sink).await?;
            }
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.account(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => return Err(ws.error(format!("MAX error: {message}"))),
            Ok(Parsed::Ignored) => {}
            Err(e) => tracing::error!(error = %e, message = %text, "bad MAX user message"),
        }
    }
}

pub(crate) fn parse_user_message(
    text: &str,
    market_type: MarketType,
) -> Result<Parsed<AccountEvent>, String> {
    let env: Envelope<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let event = env.e.unwrap_or_default();
    if env.c != Some("user") {
        return Ok(match event {
            "authenticated" => Parsed::Subscribed,
            "error" => Parsed::Error(error_text(text)),
            _ => Parsed::Ignored,
        });
    }
    let kind = event.strip_prefix("mwallet_").unwrap_or(event);
    let events = match kind {
        "order_snapshot" | "order_update" => {
            let e: WsOrderEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            e.o.iter()
                .map(|o| convert::ws_order(o, market_type).map(AccountEvent::Order))
                .collect::<Result<_, _>>()
                .map_err(|e| e.to_string())?
        }
        "trade_snapshot" | "trade_update" | "fast_trade_update" | "trade_fast_update" => {
            let e: WsTradeUpdateEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            e.t.iter()
                .map(|t| convert::ws_trade(t, market_type).map(AccountEvent::Trade))
                .collect::<Result<_, _>>()
                .map_err(|e| e.to_string())?
        }
        "account_snapshot" | "account_update" => {
            let e: WsAccountEvent = serde_json::from_str(text).map_err(|e| e.to_string())?;
            let balances = e
                .balances
                .iter()
                .map(|b| Balance {
                    available: b.av,
                    locked: b.l,
                    ..Balance::new(
                        arrakis_types::Currency::new(b.cu.to_ascii_uppercase()),
                        b.av,
                    )
                })
                .collect();
            vec![AccountEvent::Balances(balances)]
        }
        _ => return Ok(Parsed::Ignored),
    };
    Ok(Parsed::Events(events))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{Interval, OrderStatus};
    use rust_decimal_macros::dec;

    #[test]
    fn subscribe_message_per_subscription() {
        let symbol = arrakis_types::Symbol::new("BTCUSDT");
        let msg = subscribe_message(&[
            Subscription::KLine {
                symbol: symbol.clone(),
                interval: Interval::M5,
            },
            Subscription::BookTicker {
                symbol: symbol.clone(),
            },
            Subscription::Trade { symbol },
        ]);
        assert_eq!(msg["action"], "sub");
        assert_eq!(
            msg["subscriptions"][0],
            json!({"channel": "kline", "market": "btcusdt", "resolution": "5m"})
        );
        assert_eq!(
            msg["subscriptions"][1],
            json!({"channel": "book", "market": "btcusdt", "depth": 1})
        );
        assert_eq!(
            msg["subscriptions"][2],
            json!({"channel": "trade", "market": "btcusdt"})
        );
    }

    #[test]
    fn kline_from_the_documented_sample() {
        // From bbgo's maxapi/public_parser.go.
        let text = r#"{"c":"kline","M":"btcusdt","e":"update","T":1602999650179,
            "k":{"ST":1602999900000,"ET":1602999900000,"M":"btcusdt","R":"5m","O":"11417.21",
                 "H":"11417.21","L":"11417.21","C":"11417.21","v":"0","ti":0,"x":false}}"#;
        let Parsed::Events(events) = parse_market_message(text, &mut Books::default()).unwrap()
        else {
            panic!("expected events")
        };
        let MarketEvent::KLine(k) = &events[0] else {
            panic!("{events:?}")
        };
        assert_eq!(k.symbol.as_str(), "BTCUSDT");
        assert_eq!(k.interval, Interval::M5);
        assert_eq!(k.close.get(), dec!(11417.21));
        assert_eq!(k.end_time.as_millis(), 1602999900000 + 300_000 - 1);
        assert!(!k.closed);
    }

    #[test]
    fn book_snapshot_and_updates_give_the_top_of_book() {
        let mut books = Books::default();
        let top = |text: &str, books: &mut Books| match parse_market_message(text, books).unwrap() {
            Parsed::Events(e) => match e.as_slice() {
                [MarketEvent::BookTicker(t)] => Some((t.bid.price.get(), t.ask.price.get())),
                [] => None,
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        };
        let snapshot = r#"{"c":"book","M":"btcusdt","e":"snapshot","T":1,
            "a":[["101","1"],["102","2"]],"b":[["99","1"],["98","3"]]}"#;
        assert_eq!(top(snapshot, &mut books), Some((dec!(99), dec!(101))));
        // The best ask is taken, a better bid arrives.
        let update = r#"{"c":"book","M":"btcusdt","e":"update","T":2,"a":[["101","0"]],"b":[["100","0.5"]]}"#;
        assert_eq!(top(update, &mut books), Some((dec!(100), dec!(102))));
        // A one-sided book has no top.
        let empty = r#"{"c":"book","M":"ethusdt","e":"snapshot","T":3,"a":[],"b":[["1","1"]]}"#;
        assert_eq!(top(empty, &mut books), None);
    }

    #[test]
    fn public_trades_skip_the_snapshot() {
        let mut books = Books::default();
        let snapshot = r#"{"c":"trade","M":"btcusdt","e":"snapshot","T":1,"t":[{"p":"1","v":"1","T":1,"tr":"up"}]}"#;
        assert_eq!(
            parse_market_message(snapshot, &mut books).unwrap(),
            Parsed::Events(vec![])
        );
        let update = r#"{"c":"trade","M":"btcusdt","e":"update","T":5,"t":[{"p":"30000.5","v":"0.1","T":5,"tr":"down"}]}"#;
        let Parsed::Events(events) = parse_market_message(update, &mut books).unwrap() else {
            panic!()
        };
        let MarketEvent::Trade(t) = &events[0] else {
            panic!()
        };
        assert_eq!((t.taker_side, t.price.get()), (Side::Sell, dec!(30000.5)));
        assert_eq!(
            parse_market_message(
                r#"{"e":"subscribed","s":[],"i":"arrakis","T":1}"#,
                &mut books
            )
            .unwrap(),
            Parsed::Subscribed
        );
        assert_eq!(
            parse_market_message(r#"{"e":"error","E":["invalid channel"],"T":1}"#, &mut books)
                .unwrap(),
            Parsed::Error("invalid channel".into())
        );
    }

    #[test]
    fn user_trade_snapshot_from_bbgo_sample() {
        // From bbgo's maxapi/userdata_test.go.
        let text = r#"{"c":"user","e":"trade_snapshot","t":[{"i":68444,"p":"21499.0","v":"0.2658",
            "M":"ethtwd","T":1521726960357,"sd":"bid","f":"3.2","fc":"twd","fd":false,"m":true,
            "oi":7423,"ci":"client-oid-1","gi":123}],"T":1591786735192}"#;
        let Parsed::Events(events) = parse_user_message(text, MarketType::Spot).unwrap() else {
            panic!()
        };
        let AccountEvent::Trade(t) = &events[0] else {
            panic!("{events:?}")
        };
        assert_eq!(t.trade_id.as_str(), "68444");
        assert_eq!(t.order_id.as_str(), "7423");
        assert_eq!(
            t.client_order_id.as_ref().map(|c| c.as_str()),
            Some("client-oid-1")
        );
        assert_eq!((t.side, t.is_maker), (Side::Buy, true));
        assert_eq!((t.fee, t.fee_currency.as_str()), (dec!(3.2), "TWD"));
        assert_eq!(t.quote_quantity.get(), dec!(21499.0) * dec!(0.2658));
    }

    #[test]
    fn margin_order_update_and_account_update() {
        let order = r#"{"c":"user","e":"mwallet_order_update","T":1700000000100,"o":[{"i":42,"sd":"ask",
            "ot":"limit","p":"30000","sp":null,"v":"0.5","ap":"30000","S":"wait","M":"btcusdt",
            "rv":"0.3","ev":"0.2","tc":1,"ci":"ak1-1","T":1700000000000,"TU":1700000000100}]}"#;
        let market_type = MarketType::Margin { isolated: false };
        let Parsed::Events(events) = parse_user_message(order, market_type).unwrap() else {
            panic!()
        };
        let AccountEvent::Order(o) = &events[0] else {
            panic!()
        };
        assert_eq!(
            (o.order_id.as_str(), o.side, o.status),
            ("42", Side::Sell, OrderStatus::PartiallyFilled)
        );
        assert_eq!(o.market_type, market_type);
        assert_eq!(o.updated_at.as_millis(), 1700000000100);

        let account =
            r#"{"c":"user","e":"account_update","B":[{"cu":"btc","av":"1.5","l":"0.5"}],"T":1}"#;
        let Parsed::Events(events) = parse_user_message(account, MarketType::Spot).unwrap() else {
            panic!()
        };
        let AccountEvent::Balances(b) = &events[0] else {
            panic!()
        };
        assert_eq!(
            (b[0].currency.as_str(), b[0].available, b[0].locked),
            ("BTC", dec!(1.5), dec!(0.5))
        );

        assert_eq!(
            parse_user_message(
                r#"{"e":"authenticated","i":"arrakis-user","T":1}"#,
                MarketType::Spot
            )
            .unwrap(),
            Parsed::Subscribed
        );
    }

    #[test]
    fn auth_signs_the_nonce() {
        let creds = Credentials::new("key", "secret");
        let msg = auth_message(&creds, 1700000000000, MarketType::Spot);
        assert_eq!(msg["signature"], hmac_sha256_hex("secret", "1700000000000"));
        assert_eq!(msg["filters"], json!(["order", "trade", "account"]));
        let margin = auth_message(&creds, 1, MarketType::Margin { isolated: false });
        assert_eq!(margin["filters"][0], "mwallet_order");
    }
}
