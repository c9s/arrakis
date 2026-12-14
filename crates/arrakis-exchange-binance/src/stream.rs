//! Market data (combined stream) and user data (WebSocket API) streams.

use std::time::Duration;

use arrakis_exchange::ws::connection_error;
use arrakis_exchange::{
    Credentials, EventSink, Heartbeat, StreamError, WsConnection, WsOptions, reconnect_loop,
};
use arrakis_types::{
    AccountEvent, BookTicker, MarketEvent, MarketType, PriceLevel, PublicTrade, Side, Subscription,
    Symbol, Timestamp, TradeId,
};

use crate::convert;
use crate::model::ListenKey;
use crate::model::{
    CombinedMessage, ExecutionReport, OutboundAccountPosition, UserEventType, WsApiMessage,
    WsApiResponse, WsBookTicker, WsKLineEvent, WsTrade,
};
use crate::rest::{RestClient, encode, sign};

/// Binance pings every 20s, so a silent minute means the connection is dead.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// The margin user stream pings every 3 minutes.
const MARGIN_IDLE_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// A margin listen key lives an hour; each keepalive extends it by an hour.
const LISTEN_KEY_KEEPALIVE: Duration = Duration::from_secs(30 * 60);
const LISTEN_KEY_PATH: &str = "/sapi/v2/margin/listen-key";

pub(crate) fn stream_name(sub: &Subscription) -> String {
    let symbol = sub.symbol().as_str().to_ascii_lowercase();
    match sub {
        Subscription::KLine { interval, .. } => format!("{symbol}@kline_{interval}"),
        Subscription::BookTicker { .. } => format!("{symbol}@bookTicker"),
        Subscription::Trade { .. } => format!("{symbol}@trade"),
    }
}

pub(crate) async fn run_market_stream(ws_base: &str, subs: Vec<Subscription>, sink: EventSink) {
    if subs.is_empty() {
        return;
    }
    let names: Vec<String> = subs.iter().map(stream_name).collect();
    let url = format!("{ws_base}/stream?streams={}", names.join("/"));
    reconnect_loop("binance-market", &sink, || market_connection(&url, &sink)).await;
}

async fn market_connection(url: &str, sink: &EventSink) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, ws_options(IDLE_TIMEOUT)).await?;
    tracing::info!(session = %sink.session(), "binance market stream connected");
    ws.mark_connected(sink).await?;
    loop {
        let text = ws.recv(sink).await?;
        match parse_market_message(&text) {
            Ok(Some(event)) => sink.market(event).await?,
            Ok(None) => {}
            Err(e) => tracing::warn!(error = %e, message = %text, "bad market message"),
        }
    }
}

/// Binance pings us; tungstenite answers.
fn ws_options(idle_timeout: Duration) -> WsOptions {
    WsOptions::new(idle_timeout, Heartbeat::Passive)
}

pub(crate) fn parse_market_message(text: &str) -> Result<Option<MarketEvent>, String> {
    let msg: CombinedMessage<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let data = msg.data.get();
    let event = if msg.stream.contains("@kline_") {
        let e: WsKLineEvent = serde_json::from_str(data).map_err(|e| e.to_string())?;
        MarketEvent::KLine(convert::ws_kline(e.kline).map_err(|e| e.to_string())?)
    } else if msg.stream.ends_with("@bookTicker") {
        let t: WsBookTicker = serde_json::from_str(data).map_err(|e| e.to_string())?;
        MarketEvent::BookTicker(BookTicker {
            symbol: Symbol::new(&t.symbol),
            bid: PriceLevel {
                price: t.bid_price,
                quantity: t.bid_qty,
            },
            ask: PriceLevel {
                price: t.ask_price,
                quantity: t.ask_qty,
            },
            // The spot bookTicker stream carries no timestamp.
            updated_at: Timestamp::now(),
        })
    } else if msg.stream.ends_with("@trade") {
        let t: WsTrade = serde_json::from_str(data).map_err(|e| e.to_string())?;
        MarketEvent::Trade(PublicTrade {
            symbol: Symbol::new(&t.symbol),
            trade_id: TradeId::from(t.trade_id),
            price: t.price,
            quantity: t.quantity,
            taker_side: if t.buyer_is_maker {
                Side::Sell
            } else {
                Side::Buy
            },
            traded_at: Timestamp::from_millis(t.trade_time),
        })
    } else {
        return Ok(None);
    };
    Ok(Some(event))
}

pub(crate) async fn run_user_stream(
    ws_api_url: &str,
    credentials: &Credentials,
    market_type: MarketType,
    sink: EventSink,
) {
    reconnect_loop("binance-user", &sink, || {
        user_connection(ws_api_url, credentials, market_type, &sink)
    })
    .await;
}

fn subscribe_request(credentials: &Credentials) -> String {
    let timestamp = Timestamp::now().as_millis();
    let payload = encode(&[
        ("apiKey", credentials.api_key.clone()),
        ("timestamp", timestamp.to_string()),
    ]);
    serde_json::json!({
        "id": "arrakis-user-data",
        "method": "userDataStream.subscribe.signature",
        "params": {
            "apiKey": credentials.api_key,
            "timestamp": timestamp,
            "signature": sign(credentials.secret(), &payload),
        },
    })
    .to_string()
}

async fn user_connection(
    url: &str,
    credentials: &Credentials,
    market_type: MarketType,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, ws_options(IDLE_TIMEOUT)).await?;
    ws.send_text(subscribe_request(credentials)).await?;
    loop {
        let text = ws.recv(sink).await?;
        let parsed: WsApiMessage<'_> = match serde_json::from_str(&text) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(error = %e, message = %text, "bad user stream message");
                continue;
            }
        };
        if let Some(status) = parsed.status {
            if status != 200 {
                let detail = serde_json::from_str::<WsApiResponse>(&text)
                    .ok()
                    .and_then(|r| r.error)
                    .map(|e| format!("code {}: {}", e.code, e.msg))
                    .unwrap_or_else(|| text.clone());
                return Err(ws.error(format!("subscribe failed ({status}): {detail}")));
            }
            if !ws.is_connected() {
                tracing::info!(session = %sink.session(), "binance user data stream subscribed");
                ws.mark_connected(sink).await?;
            }
        }
        if let Some(event) = parsed.event {
            handle_user_event(event.get(), market_type, sink).await?;
        }
    }
}

async fn handle_user_event(
    json: &str,
    market_type: MarketType,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let Ok(UserEventType { event_type }) = serde_json::from_str(json) else {
        tracing::warn!(message = json, "user event without type");
        return Ok(());
    };
    match event_type {
        "executionReport" => match serde_json::from_str::<ExecutionReport>(json)
            .map_err(|e| e.to_string())
            .and_then(|r| convert::execution_report(r, market_type).map_err(|e| e.to_string()))
        {
            // Trade first: whoever matches fills to orders should see the
            // fill before the order turns final.
            Ok((order, trade)) => {
                if let Some(trade) = trade {
                    sink.account(AccountEvent::Trade(trade)).await?;
                }
                sink.account(AccountEvent::Order(order)).await?;
            }
            Err(e) => tracing::error!(error = %e, message = json, "bad execution report"),
        },
        "outboundAccountPosition" => match serde_json::from_str::<OutboundAccountPosition>(json) {
            Ok(p) => {
                let balances = p.balances.into_iter().map(convert::ws_balance).collect();
                sink.account(AccountEvent::Balances(balances)).await?;
            }
            Err(e) => tracing::error!(error = %e, message = json, "bad account position"),
        },
        "eventStreamTerminated" => {
            return Err(connection_error(true, "user data stream terminated"));
        }
        "listenKeyExpired" => return Err(connection_error(true, "listen key expired")),
        // balanceUpdate (deposits/withdrawals) is followed by an
        // outboundAccountPosition with the resulting balances.
        _ => tracing::debug!(event_type, "ignored user event"),
    }
    Ok(())
}

/// Margin user data: a listen key from `POST /sapi/v2/margin/listen-key`,
/// streamed from `<ws_base>/<listenKey>` and kept alive with `PUT`. A fresh
/// key is created on every (re)connect.
pub(crate) async fn run_margin_user_stream(
    rest: &RestClient,
    ws_base: &str,
    market_type: MarketType,
    isolated: Option<&Symbol>,
    sink: EventSink,
) {
    reconnect_loop("binance-margin-user", &sink, || {
        margin_user_connection(rest, ws_base, market_type, isolated, &sink)
    })
    .await;
}

/// What an isolated session does with an event of the account-wide stream.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum IsolatedAction {
    /// Another account's order, or a balance push of unknown account.
    Skip,
    Forward,
    /// Our pair's execution report: forward it, then reload the balances.
    ForwardAndRefresh,
}

pub(crate) fn isolated_action(json: &str, pair: &Symbol) -> IsolatedAction {
    #[derive(serde::Deserialize)]
    struct Peek<'a> {
        #[serde(rename = "e")]
        event_type: &'a str,
        #[serde(rename = "s", default)]
        symbol: Option<&'a str>,
    }
    match serde_json::from_str::<Peek<'_>>(json) {
        Ok(Peek {
            event_type: "executionReport",
            symbol,
        }) if symbol == Some(pair.as_str()) => IsolatedAction::ForwardAndRefresh,
        Ok(Peek {
            event_type: "executionReport" | "outboundAccountPosition" | "balanceUpdate",
            ..
        }) => IsolatedAction::Skip,
        // Stream control (termination, expiry) and anything unparsable is
        // handled as usual.
        _ => IsolatedAction::Forward,
    }
}

async fn margin_user_connection(
    rest: &RestClient,
    ws_base: &str,
    market_type: MarketType,
    isolated: Option<&Symbol>,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let key: ListenKey = rest
        .signed(reqwest::Method::POST, LISTEN_KEY_PATH, vec![])
        .await
        .map_err(|e| connection_error(false, format!("create margin listen key: {e}")))?;
    let url = format!("{ws_base}/{}", key.listen_key);
    let mut ws = WsConnection::connect(&url, ws_options(MARGIN_IDLE_TIMEOUT)).await?;
    tracing::info!(session = %sink.session(), "binance margin user data stream connected");
    ws.mark_connected(sink).await?;

    let mut keepalive = tokio::time::interval_at(
        tokio::time::Instant::now() + LISTEN_KEY_KEEPALIVE,
        LISTEN_KEY_KEEPALIVE,
    );
    loop {
        let text = tokio::select! {
            _ = keepalive.tick() => {
                let renewed: Result<serde::de::IgnoredAny, _> =
                    rest.signed(reqwest::Method::PUT, LISTEN_KEY_PATH, vec![]).await;
                if let Err(e) = renewed {
                    return Err(ws.error(format!("margin listen key keepalive: {e}")));
                }
                continue;
            }
            text = ws.recv(sink) => text?,
        };
        // Events arrive bare; accept the WebSocket API wrapper too.
        let event = serde_json::from_str::<WsApiMessage<'_>>(&text)
            .ok()
            .and_then(|m| m.event)
            .map_or(text.as_str(), |e| e.get());
        let Some(pair) = isolated else {
            handle_user_event(event, market_type, sink).await?;
            continue;
        };
        match isolated_action(event, pair) {
            IsolatedAction::Skip => {}
            IsolatedAction::Forward => handle_user_event(event, market_type, sink).await?,
            IsolatedAction::ForwardAndRefresh => {
                handle_user_event(event, market_type, sink).await?;
                match crate::isolated_balances(rest, pair).await {
                    Ok(balances) => sink.account(AccountEvent::Balances(balances)).await?,
                    Err(e) => tracing::warn!(error = %e, %pair, "reload isolated balances"),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{Interval, Price};
    use rust_decimal_macros::dec;

    #[test]
    fn stream_names() {
        let s = Symbol::new("BTCUSDT");
        assert_eq!(
            stream_name(&Subscription::KLine {
                symbol: s.clone(),
                interval: Interval::M5
            }),
            "btcusdt@kline_5m"
        );
        assert_eq!(
            stream_name(&Subscription::BookTicker { symbol: s }),
            "btcusdt@bookTicker"
        );
    }

    #[test]
    fn isolated_sessions_keep_their_own_pair() {
        let pair = Symbol::new("BTCUSDT");
        let report = |s: &str| format!(r#"{{"e":"executionReport","E":1,"s":"{s}","c":"x"}}"#);
        assert_eq!(
            isolated_action(&report("BTCUSDT"), &pair),
            IsolatedAction::ForwardAndRefresh
        );
        assert_eq!(
            isolated_action(&report("ETHUSDT"), &pair),
            IsolatedAction::Skip
        );
        for skipped in [
            r#"{"e":"outboundAccountPosition","E":1,"B":[]}"#,
            r#"{"e":"balanceUpdate","E":1,"a":"USDT","d":"1"}"#,
        ] {
            assert_eq!(isolated_action(skipped, &pair), IsolatedAction::Skip);
        }
        assert_eq!(
            isolated_action(r#"{"e":"listenKeyExpired","E":1}"#, &pair),
            IsolatedAction::Forward
        );
    }

    #[test]
    fn parses_market_messages() {
        let kline = r#"{"stream":"btcusdt@kline_1m","data":{"e":"kline","E":1700000001000,"s":"BTCUSDT","k":{
            "t":1700000000000,"T":1700000059999,"s":"BTCUSDT","i":"1m","f":1,"L":2,"o":"1.0","c":"2.0","h":"2.5",
            "l":"0.5","v":"10","n":2,"x":false,"q":"15","V":"5","Q":"7","B":"0"}}}"#;
        let Some(MarketEvent::KLine(k)) = parse_market_message(kline).unwrap() else {
            panic!()
        };
        assert_eq!(
            (k.interval, k.closed, k.high),
            (Interval::M1, false, Price::new(dec!(2.5)))
        );

        let book = r#"{"stream":"btcusdt@bookTicker","data":{"u":400900217,"s":"BTCUSDT","b":"25.35190000",
            "B":"31.21000000","a":"25.36520000","A":"40.66000000"}}"#;
        let Some(MarketEvent::BookTicker(b)) = parse_market_message(book).unwrap() else {
            panic!()
        };
        assert_eq!(b.spread(), Price::new(dec!(0.0133)));

        let trade = r#"{"stream":"btcusdt@trade","data":{"e":"trade","E":1,"s":"BTCUSDT","t":12345,"p":"0.001",
            "q":"100","T":2,"m":true,"M":true}}"#;
        let Some(MarketEvent::Trade(t)) = parse_market_message(trade).unwrap() else {
            panic!()
        };
        assert_eq!(t.taker_side, Side::Sell);
    }
}
