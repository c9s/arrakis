//! Backpack WebSocket (`wss://ws.backpack.exchange`): public streams
//! (`bookTicker.<symbol>`, `trade.<symbol>`, `kline.<interval>.<symbol>`,
//! `depth.<symbol>`, `ticker.<symbol>`)
//! and the signed account streams, all on one endpoint.
//!
//! Frames are `{"stream": name, "data": payload}`. A successful subscribe
//! gets no reply; a rejected one an `{"error": {code, message}}` frame, so
//! a connection counts as up once its subscribe is sent, and an error frame
//! ends it.
//!
//! A kline interval without trades comes closed with null prices
//! ([`Parsed::EmptyKLine`]); it is sent as a flat candle at the previous
//! close ([`LastKLines`]) when that close is known on the connection.

use std::collections::HashMap;
use std::time::Duration;

use arrakis_exchange::diff_book::{Chain, DepthDiff, DiffBooks};
use arrakis_exchange::reconnect_books;
use arrakis_exchange::{
    EventSink, Heartbeat, StreamError, WsConnection, WsOptions, kline, reconnect_loop,
};
use arrakis_types::{
    AccountEvent, Amount, BookTicker, Interval, KLine, MarketEvent, Price, PriceLevel, PublicTrade,
    Quantity, Side, Subscription, Symbol, Ticker, Timestamp, TradeId,
};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::convert::{self, ClientIds};
use crate::depth;
use crate::model::{
    Envelope, WsBalanceUpdate, WsBookTicker, WsDepth, WsKLine, WsOrderUpdate, WsTicker, WsTrade,
};
use crate::rest::RestClient;

pub(crate) const ORDER_UPDATES: &str = "account.orderUpdate";
pub(crate) const BALANCE_UPDATES: &str = "account.balanceUpdate";

fn options() -> WsOptions {
    // The server pings every minute and tungstenite answers; our own pings
    // notice a dead connection sooner.
    WsOptions::new(
        Duration::from_secs(60),
        Heartbeat::PingFrame(Duration::from_secs(20)),
    )
}

/// The stream name of a subscription, for a symbol already in Backpack's
/// form (`SOL_USDC`).
pub(crate) fn stream_name(sub: &Subscription, local_symbol: &str) -> Result<String, String> {
    Ok(match sub {
        Subscription::BookTicker { .. } => format!("bookTicker.{local_symbol}"),
        Subscription::Trade { .. } => format!("trade.{local_symbol}"),
        Subscription::KLine { interval, .. } => {
            format!("kline.{}.{local_symbol}", interval.as_str())
        }
        Subscription::Depth { .. } => format!("depth.{local_symbol}"),
        Subscription::Ticker { .. } => format!("ticker.{local_symbol}"),
    })
}

pub(crate) fn subscribe_message(streams: &[String], signature: Option<[String; 4]>) -> Value {
    let mut message = json!({"method": "SUBSCRIBE", "params": streams});
    if let Some(signature) = signature {
        message["signature"] = json!(signature);
    }
    message
}

/// `depth_symbols`: Backpack's name for each symbol with a depth
/// subscription, for snapshots.
pub(crate) async fn run_market_stream(
    url: &str,
    rest: &RestClient,
    streams: Vec<String>,
    depth_symbols: HashMap<Symbol, String>,
    sink: EventSink,
) {
    if streams.is_empty() {
        return;
    }
    let mut books: Vec<Symbol> = depth_symbols.keys().cloned().collect();
    books.sort();
    reconnect_books("backpack-market", &sink, &books, || {
        market_connection(url, rest, &streams, &depth_symbols, &sink)
    })
    .await;
}

async fn market_connection(
    url: &str,
    rest: &RestClient,
    streams: &[String],
    depth_symbols: &HashMap<Symbol, String>,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, options()).await?;
    ws.send_json(&subscribe_message(streams, None)).await?;
    tracing::info!(session = %sink.session(), ?streams, "backpack market stream subscribed");
    ws.mark_connected(sink).await?;
    let mut books = DiffBooks::new("backpack", Chain::FirstId);
    let mut klines = LastKLines::default();
    let mut snapshots = FuturesUnordered::new();
    loop {
        let step = tokio::select! {
            text = ws.recv(sink) => {
                let text = text?;
                match parse_market_message(&text) {
                    Ok(Parsed::Events(events)) => {
                        for event in events {
                            if let MarketEvent::KLine(k) = &event {
                                klines.seen(k);
                            }
                            sink.market(event).await?;
                        }
                        continue;
                    }
                    Ok(Parsed::EmptyKLine { symbol, interval, start }) => {
                        if let Some(flat) = klines.empty(symbol, interval, start) {
                            sink.market(MarketEvent::KLine(flat)).await?;
                        }
                        continue;
                    }
                    Ok(Parsed::Depth(diff)) => books.on_diff(diff),
                    Ok(Parsed::Error(message)) => {
                        return Err(ws.error(format!("Backpack error: {message}")));
                    }
                    Ok(Parsed::Ignored) => continue,
                    Err(e) => {
                        tracing::warn!(error = %e, message = %text, "bad Backpack market message");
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
                None => tracing::warn!(%symbol, "Backpack depth diff for an unsubscribed symbol"),
            }
        }
    }
}

pub(crate) async fn run_user_stream(
    url: &str,
    rest: &RestClient,
    client_ids: &ClientIds,
    sink: EventSink,
) {
    reconnect_loop("backpack-user", &sink, || {
        user_connection(url, rest, client_ids, &sink)
    })
    .await;
}

async fn user_connection(
    url: &str,
    rest: &RestClient,
    client_ids: &ClientIds,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let signature = rest
        .stream_signature()
        .await
        .map_err(|e| arrakis_exchange::ws::connection_error(false, e))?;
    let mut ws = WsConnection::connect(url, options()).await?;
    let streams = [ORDER_UPDATES.to_owned(), BALANCE_UPDATES.to_owned()];
    ws.send_json(&subscribe_message(&streams, Some(signature)))
        .await?;
    tracing::info!(session = %sink.session(), "backpack user stream subscribed");
    ws.mark_connected(sink).await?;
    loop {
        let text = ws.recv(sink).await?;
        match parse_user_message(&text, client_ids) {
            Ok(Parsed::Events(events)) => {
                for event in events {
                    sink.account(event).await?;
                }
            }
            Ok(Parsed::Error(message)) => {
                return Err(ws.error(format!("Backpack error: {message}")));
            }
            // User streams carry no depth.
            Ok(Parsed::Ignored | Parsed::Depth(_) | Parsed::EmptyKLine { .. }) => {}
            Err(e) => tracing::error!(error = %e, message = %text, "bad Backpack user message"),
        }
    }
}

/// The newest candle of each kline stream on one connection: what a
/// [`Parsed::EmptyKLine`] is flat at. Per connection, so a flat candle never
/// stands in for an interval that may have had trades while disconnected.
#[derive(Debug, Default)]
pub(crate) struct LastKLines(HashMap<(Symbol, Interval), KLine>);

impl LastKLines {
    pub fn seen(&mut self, k: &KLine) {
        let key = (k.symbol.clone(), k.interval);
        if self
            .0
            .get(&key)
            .is_none_or(|last| last.start_time <= k.start_time)
        {
            self.0.insert(key, k.clone());
        }
    }

    /// The flat candle for an interval without trades, if an earlier
    /// candle of the stream was seen.
    pub fn empty(&mut self, symbol: Symbol, interval: Interval, start: Timestamp) -> Option<KLine> {
        let last = self
            .0
            .get(&(symbol, interval))
            .filter(|l| l.start_time < start)?;
        let flat = kline::flat(last, start);
        self.seen(&flat);
        Some(flat)
    }
}

#[derive(Debug, PartialEq)]
pub(crate) enum Parsed<T> {
    Events(Vec<T>),
    /// An order book diff, for [`DiffBooks`] (market streams only).
    Depth(DepthDiff),
    /// A closed kline interval without trades (market streams only).
    EmptyKLine {
        symbol: Symbol,
        interval: Interval,
        start: Timestamp,
    },
    Error(String),
    Ignored,
}

/// The stream name and payload of a frame, or what to do instead.
fn envelope(text: &str) -> Result<Result<(String, Value), Parsed<()>>, String> {
    let env: Envelope = serde_json::from_str(text).map_err(|e| e.to_string())?;
    if let Some(error) = env.error {
        return Ok(Err(Parsed::Error(format!(
            "{} (code {})",
            error.message, error.code
        ))));
    }
    Ok(match (env.stream, env.data) {
        (Some(stream), Some(data)) => Ok((stream, data)),
        _ => Err(Parsed::Ignored),
    })
}

fn payload<T: DeserializeOwned>(data: Value) -> Result<T, String> {
    serde_json::from_value(data).map_err(|e| e.to_string())
}

fn passthrough<T>(p: Parsed<()>) -> Parsed<T> {
    match p {
        Parsed::Error(message) => Parsed::Error(message),
        Parsed::Events(_) | Parsed::Depth(_) | Parsed::EmptyKLine { .. } | Parsed::Ignored => {
            Parsed::Ignored
        }
    }
}

pub(crate) fn parse_market_message(text: &str) -> Result<Parsed<MarketEvent>, String> {
    let (stream, data) = match envelope(text)? {
        Ok(frame) => frame,
        Err(p) => return Ok(passthrough(p)),
    };
    let kind = stream.split('.').next().unwrap_or_default();
    let event = match kind {
        "bookTicker" => {
            let t: WsBookTicker = payload(data)?;
            MarketEvent::BookTicker(BookTicker {
                symbol: convert::symbol(&t.symbol),
                bid: PriceLevel {
                    price: Price::new(t.bid_price),
                    quantity: Quantity::new(t.bid_quantity),
                },
                ask: PriceLevel {
                    price: Price::new(t.ask_price),
                    quantity: Quantity::new(t.ask_quantity),
                },
                updated_at: convert::micros(t.time),
            })
        }
        "trade" => {
            let t: WsTrade = payload(data)?;
            MarketEvent::Trade(PublicTrade {
                symbol: convert::symbol(&t.symbol),
                trade_id: TradeId::from(t.trade_id.unsigned_abs()),
                price: Price::new(t.price),
                quantity: Quantity::new(t.quantity),
                taker_side: if t.buyer_is_maker {
                    Side::Sell
                } else {
                    Side::Buy
                },
                traded_at: convert::micros(t.time),
            })
        }
        "kline" => {
            // kline.<interval>.<symbol>
            let interval: Interval = stream
                .split('.')
                .nth(1)
                .and_then(|i| i.parse().ok())
                .ok_or_else(|| format!("no interval in stream {stream:?}"))?;
            let k: WsKLine = payload(data)?;
            match convert::ws_kline(&k, interval).map_err(|e| e.to_string())? {
                Some(kline) => MarketEvent::KLine(kline),
                None if k.closed => {
                    return Ok(Parsed::EmptyKLine {
                        symbol: convert::symbol(&k.symbol),
                        interval,
                        start: convert::naive_utc(&k.start).map_err(|e| e.to_string())?,
                    });
                }
                // A forming interval without trades yet: nothing to report.
                None => return Ok(Parsed::Events(vec![])),
            }
        }
        "depth" => return Ok(Parsed::Depth(depth::diff(payload::<WsDepth>(data)?))),
        "ticker" => {
            let t: WsTicker = payload(data)?;
            let updated_at = convert::micros(t.time);
            MarketEvent::Ticker(Ticker {
                symbol: convert::symbol(&t.symbol),
                open: Price::new(t.open),
                high: Price::new(t.high),
                low: Price::new(t.low),
                last: Price::new(t.last),
                volume: Quantity::new(t.volume),
                quote_volume: Amount::new(t.quote_volume),
                trade_count: t.trades,
                window_start: updated_at - Duration::from_secs(24 * 60 * 60),
                updated_at,
            })
        }
        _ => return Ok(Parsed::Ignored),
    };
    Ok(Parsed::Events(vec![event]))
}

pub(crate) fn parse_user_message(
    text: &str,
    client_ids: &ClientIds,
) -> Result<Parsed<AccountEvent>, String> {
    let (stream, data) = match envelope(text)? {
        Ok(frame) => frame,
        Err(p) => return Ok(passthrough(p)),
    };
    let events = match stream.as_str() {
        ORDER_UPDATES => {
            let u: WsOrderUpdate = payload(data)?;
            let client_order_id = client_ids.decode(u.client_id);
            let order =
                convert::ws_order(&u, client_order_id.clone()).map_err(|e| e.to_string())?;
            let trade = convert::ws_trade(&u, client_order_id).map_err(|e| e.to_string())?;
            // The fill first, so the engine sees the trade before the
            // order update that counts it.
            trade
                .map(AccountEvent::Trade)
                .into_iter()
                .chain([AccountEvent::Order(order)])
                .collect()
        }
        BALANCE_UPDATES => {
            let b: WsBalanceUpdate = payload(data)?;
            vec![AccountEvent::Balances(vec![convert::balance_parts(
                &b.asset,
                b.available,
                b.locked,
                b.staked,
            )])]
        }
        _ => return Ok(Parsed::Ignored),
    };
    Ok(Parsed::Events(events))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{ClientOrderId, OrderKind, OrderStatus, Symbol};
    use rust_decimal_macros::dec;

    const PUBLIC: &str = include_str!("../tests/testdata/backpack_ws_public.jsonl");
    const PRIVATE: &str = include_str!("../tests/testdata/backpack_ws_private_raw.jsonl");

    #[test]
    fn depth_diffs_ticker_and_snapshot_parse() {
        let diff = r#"{"data":{"E":1788367430265241,"T":1788367430264934,"U":4330360996,"a":[["99.00","225.81"]],"b":[["98.10","0"]],"e":"depth","s":"SOL_USDC","u":4330360999},"stream":"depth.SOL_USDC"}"#;
        let Parsed::Depth(d) = parse_market_message(diff).unwrap() else {
            panic!("expected a diff");
        };
        assert_eq!(
            (d.first, d.last, d.levels.update_id),
            (4330360996, 4330360999, 4330360999)
        );
        assert_eq!(d.levels.asks[0].quantity, Quantity::new(dec!(225.81)));
        assert_eq!(d.levels.bids[0].quantity, Quantity::new(dec!(0)));
        assert_eq!(d.levels.event_time.as_millis(), 1788367430264);

        let ticker = r#"{"data":{"E":1788367430549233,"V":"1498114.9234","c":"98.98","e":"ticker","h":"101.19","l":"97.38","n":6796,"o":"100.87","s":"SOL_USDC","v":"15089.56"},"stream":"ticker.SOL_USDC"}"#;
        let Parsed::Events(e) = parse_market_message(ticker).unwrap() else {
            panic!("expected a ticker");
        };
        let MarketEvent::Ticker(t) = &e[0] else {
            panic!("expected a ticker");
        };
        assert_eq!(t.open, Price::new(dec!(100.87)));
        assert_eq!(t.last, Price::new(dec!(98.98)));
        assert_eq!(t.volume, Quantity::new(dec!(15089.56)));
        assert_eq!(t.trade_count, 6796);

        let body = r#"{"asks":[["45156.7","0.60729"]],"bids":[["45156.6","0.05222"]],"lastUpdateId":"4986230855","timestamp":1797947099985899}"#;
        let raw: crate::model::RestDepth = serde_json::from_str(body).unwrap();
        let l = depth::snapshot(Symbol::new("BTCUSDC"), raw).unwrap();
        assert_eq!(l.update_id, 4986230855);
        assert_eq!(l.asks[0].price, Price::new(dec!(45156.7)));
    }

    #[test]
    fn stream_names_and_subscribe_messages() {
        let symbol = Symbol::new("SOLUSDC");
        let subs = [
            Subscription::BookTicker {
                symbol: symbol.clone(),
            },
            Subscription::Trade {
                symbol: symbol.clone(),
            },
            Subscription::KLine {
                symbol,
                interval: Interval::M5,
            },
        ];
        let names: Vec<_> = subs
            .iter()
            .map(|s| stream_name(s, "SOL_USDC").unwrap())
            .collect();
        assert_eq!(
            names,
            ["bookTicker.SOL_USDC", "trade.SOL_USDC", "kline.5m.SOL_USDC"]
        );
        assert_eq!(
            subscribe_message(&names, None),
            json!({"method": "SUBSCRIBE", "params": names})
        );
        let signed = subscribe_message(
            &[ORDER_UPDATES.into()],
            Some(["k".into(), "s".into(), "1".into(), "5000".into()]),
        );
        assert_eq!(signed["signature"], json!(["k", "s", "1", "5000"]));
    }

    #[test]
    fn an_interval_without_trades_is_flat_at_the_previous_close() {
        let mut last = LastKLines::default();
        let at = |t: &str| convert::naive_utc(t).unwrap();
        let sol = || Symbol::new("SOLUSDC");
        // Nothing seen on this connection yet: no close to be flat at.
        assert_eq!(
            last.empty(sol(), Interval::M1, at("2026-09-02 16:43:00")),
            None
        );
        let kline = r#"{"data":{"E":1788367469510273,"e":"kline","s":"SOL_USDC","T":"2026-09-02T16:45:00","X":true,"c":"98.98","h":"99.5","l":"98.1","n":4,"o":"98.2","t":"2026-09-02T16:44:00","v":"5.14"},"stream":"kline.1m.SOL_USDC"}"#;
        let Parsed::Events(e) = parse_market_message(kline).unwrap() else {
            panic!()
        };
        let MarketEvent::KLine(k) = &e[0] else {
            panic!()
        };
        last.seen(k);
        let flat = last
            .empty(sol(), Interval::M1, at("2026-09-02 16:45:00"))
            .unwrap();
        assert_eq!(
            (
                flat.open.get(),
                flat.high.get(),
                flat.low.get(),
                flat.close.get()
            ),
            (dec!(98.98), dec!(98.98), dec!(98.98), dec!(98.98))
        );
        assert_eq!(
            (flat.volume.get(), flat.trade_count, flat.closed),
            (dec!(0), 0, true)
        );
        assert_eq!(flat.start_time, at("2026-09-02 16:45:00"));
        // The next empty interval is flat at the same close; a late one
        // (not after the newest) is dropped.
        let next = last
            .empty(sol(), Interval::M1, at("2026-09-02 16:46:00"))
            .unwrap();
        assert_eq!(next.close.get(), dec!(98.98));
        assert_eq!(
            last.empty(sol(), Interval::M1, at("2026-09-02 16:44:00")),
            None
        );
        // Other streams keep their own.
        assert_eq!(
            last.empty(sol(), Interval::M5, at("2026-09-02 16:45:00")),
            None
        );
    }

    #[test]
    fn every_recorded_public_frame_parses() {
        let (mut tickers, mut trades, mut klines, mut empty, mut ignored) = (0, 0, 0, 0, 0);
        let (mut diffs, mut day_tickers) = (0, 0);
        for line in PUBLIC.lines().filter(|l| !l.trim().is_empty()) {
            match parse_market_message(line).unwrap_or_else(|e| panic!("{e}: {line}")) {
                Parsed::Events(events) if events.is_empty() => empty += 1,
                Parsed::Events(events) => match &events[0] {
                    MarketEvent::BookTicker(t) => {
                        assert_eq!(t.symbol.as_str(), "SOLUSDC");
                        assert!(t.bid.price < t.ask.price);
                        tickers += 1;
                    }
                    MarketEvent::Trade(_) => trades += 1,
                    MarketEvent::KLine(k) => {
                        assert_eq!(k.interval, Interval::M1);
                        klines += 1;
                    }
                    MarketEvent::Book(_) => panic!("depth comes as Parsed::Depth"),
                    MarketEvent::Ticker(t) => {
                        assert_eq!(t.symbol.as_str(), "SOLUSDC");
                        assert!(t.low <= t.last && t.last <= t.high);
                        day_tickers += 1;
                    }
                },
                Parsed::Depth(d) => {
                    assert_eq!(d.levels.symbol.as_str(), "SOLUSDC");
                    assert!(d.first <= d.last && d.prev.is_none());
                    diffs += 1;
                }
                Parsed::EmptyKLine { .. } => empty += 1,
                Parsed::Ignored => ignored += 1,
                Parsed::Error(e) => panic!("{e}"),
            }
        }
        assert_eq!((tickers, trades), (40, 1));
        assert!(
            klines > 0 && empty > 0,
            "klines {klines}, empty (no-trade) klines {empty}"
        );
        assert_eq!((diffs, day_tickers), (3, 3));
        assert_eq!(ignored, 3, "mark price frames");
    }

    #[test]
    fn recorded_frames_in_detail() {
        let ticker = r#"{"data":{"A":"22.39","B":"288.77","E":1788367430247487,"T":1788367430246081,"a":"98.97","b":"98.96","e":"bookTicker","s":"SOL_USDC","u":4330360995},"stream":"bookTicker.SOL_USDC"}"#;
        let Parsed::Events(e) = parse_market_message(ticker).unwrap() else {
            panic!()
        };
        let MarketEvent::BookTicker(t) = &e[0] else {
            panic!()
        };
        assert_eq!(
            (t.bid.price.get(), t.bid.quantity.get()),
            (dec!(98.96), dec!(288.77))
        );
        assert_eq!(
            (t.ask.price.get(), t.ask.quantity.get()),
            (dec!(98.97), dec!(22.39))
        );
        assert_eq!(t.updated_at.as_millis(), 1788367430246);

        let trade = r#"{"data":{"E":1788367469346470,"T":1788367469345000,"a":"59885446999","b":"59885471228","e":"trade","m":false,"p":"98.98","q":"5.14","s":"SOL_USDC","t":381737933},"stream":"trade.SOL_USDC"}"#;
        let Parsed::Events(e) = parse_market_message(trade).unwrap() else {
            panic!()
        };
        let MarketEvent::Trade(t) = &e[0] else {
            panic!()
        };
        assert_eq!(
            (t.trade_id.as_str(), t.taker_side, t.price.get()),
            ("381737933", Side::Buy, dec!(98.98))
        );

        let kline = r#"{"data":{"E":1788367469510273,"e":"kline","s":"SOL_USDC","T":"2026-09-02T16:45:00","X":false,"c":"98.98","h":"98.98","l":"98.98","n":1,"o":"98.98","t":"2026-09-02T16:44:00","v":"5.14"},"stream":"kline.1m.SOL_USDC"}"#;
        let Parsed::Events(e) = parse_market_message(kline).unwrap() else {
            panic!()
        };
        let MarketEvent::KLine(k) = &e[0] else {
            panic!()
        };
        assert_eq!(
            k.start_time,
            convert::naive_utc("2026-09-02 16:44:00").unwrap()
        );
        assert_eq!(k.end_time.as_millis(), k.start_time.as_millis() + 59_999);
        assert_eq!(
            (k.close.get(), k.volume.get(), k.trade_count, k.closed),
            (dec!(98.98), dec!(5.14), 1, false)
        );

        // A minute without trades has null prices: nothing to report.
        let empty = r#"{"data":{"E":1788367440511558,"e":"kline","s":"SOL_USDC","T":"2026-09-02T16:44:00","X":true,"c":null,"h":null,"l":null,"n":0,"o":null,"t":"2026-09-02T16:43:00","v":null},"stream":"kline.1m.SOL_USDC"}"#;
        assert_eq!(
            parse_market_message(empty).unwrap(),
            Parsed::EmptyKLine {
                symbol: Symbol::new("SOLUSDC"),
                interval: Interval::M1,
                start: convert::naive_utc("2026-09-02 16:43:00").unwrap(),
            }
        );
        let forming = empty.replace(r#""X":true"#, r#""X":false"#);
        assert_eq!(
            parse_market_message(&forming).unwrap(),
            Parsed::Events(vec![])
        );

        let error = r#"{"id":null,"error":{"code":4003,"message":"Invalid signature"}}"#;
        assert_eq!(
            parse_market_message(error).unwrap(),
            Parsed::Error("Invalid signature (code 4003)".into())
        );
    }

    #[test]
    fn recorded_order_placed_and_canceled() {
        let ids = ClientIds::default();
        let events: Vec<AccountEvent> = PRIVATE
            .lines()
            .flat_map(|line| match parse_user_message(line, &ids).unwrap() {
                Parsed::Events(e) => e,
                other => panic!("{other:?}"),
            })
            .collect();
        let [
            AccountEvent::Order(accepted),
            AccountEvent::Balances(locked),
            AccountEvent::Order(canceled),
            AccountEvent::Balances(released),
        ] = events.as_slice()
        else {
            panic!("{events:?}")
        };
        assert_eq!(accepted.order_id.as_str(), "59887375336");
        assert_eq!(accepted.symbol.as_str(), "USDTUSDC");
        assert_eq!(
            (accepted.side, accepted.status),
            (Side::Sell, OrderStatus::New)
        );
        assert_eq!(
            accepted.kind,
            OrderKind::Limit {
                price: Price::new(dec!(1.0076)),
                time_in_force: arrakis_types::TimeInForce::Gtc,
                post_only: true
            }
        );
        assert_eq!(accepted.quantity.get(), dec!(20));
        assert_eq!(accepted.client_order_id, None);
        assert_eq!(canceled.status, OrderStatus::Canceled);
        assert_eq!(
            (
                locked[0].currency.as_str(),
                locked[0].available,
                locked[0].locked
            ),
            ("USDT", dec!(10), dec!(20))
        );
        assert_eq!(
            (released[0].available, released[0].locked),
            (dec!(30), dec!(0))
        );
    }

    #[test]
    fn fills_come_with_the_engine_client_id() {
        let ids = ClientIds::default();
        let engine_id = ClientOrderId::new("akmf3k2-7");
        let wire = ids.encode(&engine_id);
        // An orderFill in Backpack's documented shape.
        let fill = format!(
            r#"{{"stream":"account.orderUpdate","data":{{"e":"orderFill","E":1788368290063153,"s":"SOL_USDC",
            "c":{wire},"S":"Bid","o":"MARKET","f":"GTC","q":"2","z":"1.5","Z":"148.5","L":"99","l":"1.5",
            "t":567,"m":false,"n":"0.0015","N":"SOL","X":"PartiallyFilled","i":"1112","T":1788368290062979,
            "O":"USER","V":"RejectTaker","r":false,"y":false}}}}"#
        );
        let Parsed::Events(events) = parse_user_message(&fill, &ids).unwrap() else {
            panic!()
        };
        let [AccountEvent::Trade(t), AccountEvent::Order(o)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(t.client_order_id.as_ref(), Some(&engine_id));
        assert_eq!(o.client_order_id.as_ref(), Some(&engine_id));
        assert_eq!(
            (t.trade_id.as_str(), t.order_id.as_str(), t.side),
            ("567", "1112", Side::Buy)
        );
        assert_eq!(
            (t.price.get(), t.quantity.get(), t.quote_quantity.get()),
            (dec!(99), dec!(1.5), dec!(148.5))
        );
        assert_eq!(
            (t.fee, t.fee_currency.as_str(), t.is_maker),
            (dec!(0.0015), "SOL", false)
        );
        assert_eq!(
            (o.kind, o.status, o.executed_quantity.get()),
            (OrderKind::Market, OrderStatus::PartiallyFilled, dec!(1.5))
        );
    }
}
