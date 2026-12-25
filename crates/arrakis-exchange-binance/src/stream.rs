//! Market data (combined stream) and user data (WebSocket API) streams.

use std::time::Duration;

use tokio::time::Instant;

use arrakis_exchange::depth_symbols;
use arrakis_exchange::reconnect_books;
use arrakis_exchange::ws::connection_error;
use arrakis_exchange::{
    Credentials, EventSink, Heartbeat, StreamError, WsConnection, WsOptions, reconnect_loop,
};
use arrakis_types::{
    AccountEvent, BookTicker, MarketEvent, MarketType, PriceLevel, PublicTrade, Side, Subscription,
    Symbol, Ticker, Timestamp, TradeId,
};

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;

use crate::convert;
use crate::depth::DepthSource;
use crate::feed::{MarketFeed, Out};
use crate::model::ListenKey;
use crate::model::{
    CombinedMessage, ExecutionReport, FuturesOrderUpdate, OutboundAccountPosition, UserEventType,
    WsAggTrade, WsApiMessage, WsApiResponse, WsBookTicker, WsKLineEvent, WsTicker, WsTrade,
};
use crate::rest::{RestClient, encode, sign};

/// Binance pings every 20s, so a silent minute means the connection is dead.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// The margin user stream pings every 3 minutes.
const MARGIN_IDLE_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// A margin listen key lives an hour; each keepalive extends it by an hour.
const LISTEN_KEY_KEEPALIVE: Duration = Duration::from_secs(30 * 60);
const LISTEN_KEY_PATH: &str = "/sapi/v2/margin/listen-key";

/// Futures streams ping every 3 minutes.
const FUTURES_IDLE_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const FUTURES_LISTEN_KEY_PATH: &str = "/fapi/v1/listenKey";

/// Futures publishes trades as `aggTrade`; spot as raw `trade`.
pub(crate) fn stream_name(sub: &Subscription, futures: bool) -> String {
    let symbol = sub.symbol().as_str().to_ascii_lowercase();
    match sub {
        Subscription::KLine { interval, .. } => format!("{symbol}@kline_{interval}"),
        Subscription::BookTicker { .. } => format!("{symbol}@bookTicker"),
        Subscription::Trade { .. } if futures => format!("{symbol}@aggTrade"),
        Subscription::Trade { .. } => format!("{symbol}@trade"),
        Subscription::Depth { .. } => format!("{symbol}@depth@100ms"),
        Subscription::Ticker { .. } => format!("{symbol}@ticker"),
    }
}

pub(crate) async fn run_market_stream(
    ws_base: &str,
    depth: DepthSource<'_>,
    subs: Vec<Subscription>,
    sink: EventSink,
) {
    if subs.is_empty() {
        return;
    }
    let names: Vec<String> = subs.iter().map(|s| stream_name(s, false)).collect();
    let url = combined_url(ws_base, &names);
    let books = depth_symbols(&subs);
    reconnect_books("binance-market", &sink, &books, || {
        market_connection(&url, IDLE_TIMEOUT, depth, &sink)
    })
    .await;
}

fn combined_url(base: &str, names: &[String]) -> String {
    format!("{base}/stream?streams={}", names.join("/"))
}

/// Futures market data lives on two hosts: `<base>/public` for book
/// tickers and depth (high frequency) and `<base>/market` for trades and
/// klines.
/// Returns the URLs to connect, one per host in use.
pub(crate) fn futures_market_urls(base: &str, subs: &[Subscription]) -> Vec<String> {
    let (public, market): (Vec<_>, Vec<_>) = subs.iter().partition(|s| {
        matches!(
            s,
            Subscription::BookTicker { .. } | Subscription::Depth { .. }
        )
    });
    [("public", public), ("market", market)]
        .into_iter()
        .filter(|(_, subs)| !subs.is_empty())
        .map(|(host, subs)| {
            let names: Vec<String> = subs.iter().map(|s| stream_name(s, true)).collect();
            combined_url(&format!("{base}/{host}"), &names)
        })
        .collect()
}

/// One connection per futures host, each reconnecting on its own. Each
/// reports its own connection state, so the engine may see two Connected
/// events; a drop on either marks the market stream disconnected.
pub(crate) async fn run_futures_market_stream(
    ws_base: &str,
    depth: DepthSource<'_>,
    subs: Vec<Subscription>,
    sink: EventSink,
) {
    let urls = futures_market_urls(ws_base, &subs);
    // Depth is streamed from the `/public` host only.
    let public = format!("{ws_base}/public/");
    let all_books = depth_symbols(&subs);
    let streams = urls.iter().map(|url| {
        let sink = sink.clone();
        let books = if url.starts_with(&public) {
            all_books.clone()
        } else {
            Vec::new()
        };
        async move {
            reconnect_books("binance-futures-market", &sink, &books, || {
                market_connection(url, FUTURES_IDLE_TIMEOUT, depth, &sink)
            })
            .await;
        }
    });
    futures_util::future::join_all(streams).await;
}

/// Binance ends a market connection after 24 hours. Before that, the stream
/// hands over to a new connection, so the order books stay in sync.
const HANDOVER_AFTER: Duration = Duration::from_secs(23 * 60 * 60);

/// How long both connections stay open during a handover. The new one's
/// messages are held meanwhile, then replayed once the old one is closed:
/// what both delivered is dropped as a repeat (see [`MarketFeed`]).
const HANDOVER_OVERLAP: Duration = Duration::from_secs(5);

/// When a handover fails to connect, the old connection carries on and a
/// handover is tried again after this.
const HANDOVER_RETRY: Duration = Duration::from_secs(60);

/// The connection taking over, while both are open.
struct Handover {
    ws: WsConnection,
    held: Vec<String>,
    switch_at: Instant,
}

async fn market_connection(
    url: &str,
    idle: Duration,
    depth: DepthSource<'_>,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let mut ws = WsConnection::connect(url, ws_options(idle)).await?;
    tracing::info!(session = %sink.session(), "binance market stream connected");
    ws.mark_connected(sink).await?;
    let mut feed = MarketFeed::new(depth.futures);
    let mut snapshots = FuturesUnordered::new();
    let mut handover_at = Instant::now() + HANDOVER_AFTER;
    let mut handover: Option<Handover> = None;
    loop {
        let switch_at = handover.as_ref().map(|h| h.switch_at);
        let out = tokio::select! {
            text = ws.recv(sink) => feed.on_text(&text?),
            Some((symbol, result)) = snapshots.next(), if !snapshots.is_empty() => {
                feed.on_snapshot(symbol, result)
            }
            () = tokio::time::sleep_until(handover_at), if handover.is_none() => {
                match WsConnection::connect(url, ws_options(idle)).await {
                    Ok(next) => {
                        handover = Some(Handover {
                            ws: next,
                            held: Vec::new(),
                            switch_at: Instant::now() + HANDOVER_OVERLAP,
                        });
                    }
                    Err(e) => {
                        tracing::warn!(session = %sink.session(), error = ?e, "binance market handover failed to connect; retrying");
                        handover_at = Instant::now() + HANDOVER_RETRY;
                    }
                }
                continue;
            }
            text = recv_handover(&mut handover, sink) => {
                match text {
                    Ok(text) => {
                        if let Some(h) = handover.as_mut() {
                            h.held.push(text);
                        }
                    }
                    Err(StreamError::SinkClosed) => return Err(StreamError::SinkClosed),
                    Err(e) => {
                        tracing::warn!(session = %sink.session(), error = ?e, "binance market handover connection dropped; retrying");
                        handover = None;
                        handover_at = Instant::now() + HANDOVER_RETRY;
                    }
                }
                continue;
            }
            () = sleep_until_some(switch_at) => {
                let Some(Handover { ws: mut next, held, .. }) = handover.take() else {
                    continue;
                };
                next.assume_connected();
                // Dropping the old connection closes it.
                ws = next;
                handover_at = Instant::now() + HANDOVER_AFTER;
                tracing::info!(session = %sink.session(), held = held.len(), "binance market stream handed over to a new connection");
                let mut out = Out::default();
                for text in &held {
                    out.extend(feed.on_text(text));
                }
                out
            }
        };
        for event in out.events {
            sink.market(event).await?;
        }
        for (symbol, delay) in out.fetch {
            snapshots.push(depth.fetch(symbol, delay));
        }
    }
}

/// The next message on the connection taking over; never, without one.
async fn recv_handover(
    handover: &mut Option<Handover>,
    sink: &EventSink,
) -> Result<String, StreamError> {
    match handover {
        Some(h) => h.ws.recv(sink).await,
        None => std::future::pending().await,
    }
}

async fn sleep_until_some(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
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
    } else if msg.stream.ends_with("@aggTrade") {
        let t: WsAggTrade = serde_json::from_str(data).map_err(|e| e.to_string())?;
        MarketEvent::Trade(PublicTrade {
            symbol: Symbol::new(&t.symbol),
            trade_id: TradeId::from(t.agg_id),
            price: t.price,
            quantity: t.quantity,
            taker_side: if t.buyer_is_maker {
                Side::Sell
            } else {
                Side::Buy
            },
            traded_at: Timestamp::from_millis(t.trade_time),
        })
    } else if msg.stream.ends_with("@ticker") {
        let t: WsTicker = serde_json::from_str(data).map_err(|e| e.to_string())?;
        MarketEvent::Ticker(Ticker {
            symbol: Symbol::new(&t.symbol),
            open: t.open,
            high: t.high,
            low: t.low,
            last: t.last,
            volume: t.volume,
            quote_volume: t.quote_volume,
            trade_count: t.trade_count,
            window_start: Timestamp::from_millis(t.open_time),
            updated_at: Timestamp::from_millis(t.event_time),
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

/// A futures user stream event, parsed.
#[derive(Debug)]
pub(crate) enum FuturesUserEvent {
    Order(Box<(arrakis_types::Order, Option<arrakis_types::Trade>)>),
    /// Balances or positions changed: reload balances over REST, since
    /// `ACCOUNT_UPDATE` carries wallet balances but not what is available.
    AccountChanged,
    Expired,
    Ignored,
}

pub(crate) fn parse_futures_user_event(json: &str) -> Result<FuturesUserEvent, String> {
    let UserEventType { event_type } = serde_json::from_str(json).map_err(|e| e.to_string())?;
    Ok(match event_type {
        "ORDER_TRADE_UPDATE" => {
            let e: FuturesOrderUpdate = serde_json::from_str(json).map_err(|e| e.to_string())?;
            FuturesUserEvent::Order(Box::new(
                convert::futures_order_update(e).map_err(|e| e.to_string())?,
            ))
        }
        // Positions (`a.P`) have no arrakis event yet; strategies track
        // their own positions from trades.
        "ACCOUNT_UPDATE" => FuturesUserEvent::AccountChanged,
        "listenKeyExpired" => FuturesUserEvent::Expired,
        _ => FuturesUserEvent::Ignored,
    })
}

/// Events the futures `/private` endpoint is asked for. Binance requires
/// the list: without `events=` it sends `listenKeyExpired` right away.
const FUTURES_PRIVATE_EVENTS: &str = "ORDER_TRADE_UPDATE/ACCOUNT_UPDATE";

pub(crate) fn futures_user_url(ws_base: &str, listen_key: &str) -> String {
    format!("{ws_base}/private/ws?listenKey={listen_key}&events={FUTURES_PRIVATE_EVENTS}")
}

/// Futures user data: a listen key from `POST /fapi/v1/listenKey` (API key
/// only, no signature), streamed from the `/private` host and kept alive
/// with `PUT`.
pub(crate) async fn run_futures_user_stream(rest: &RestClient, ws_base: &str, sink: EventSink) {
    reconnect_loop("binance-futures-user", &sink, || {
        futures_user_connection(rest, ws_base, &sink)
    })
    .await;
}

async fn futures_user_connection(
    rest: &RestClient,
    ws_base: &str,
    sink: &EventSink,
) -> Result<(), StreamError> {
    let key: ListenKey = rest
        .keyed(reqwest::Method::POST, FUTURES_LISTEN_KEY_PATH)
        .await
        .map_err(|e| connection_error(false, format!("create futures listen key: {e}")))?;
    let url = futures_user_url(ws_base, &key.listen_key);
    let mut ws = WsConnection::connect(&url, ws_options(FUTURES_IDLE_TIMEOUT)).await?;
    tracing::info!(session = %sink.session(), "binance futures user data stream connected");
    ws.mark_connected(sink).await?;

    let mut keepalive = tokio::time::interval_at(
        tokio::time::Instant::now() + LISTEN_KEY_KEEPALIVE,
        LISTEN_KEY_KEEPALIVE,
    );
    loop {
        let text = tokio::select! {
            _ = keepalive.tick() => {
                let renewed: Result<serde::de::IgnoredAny, _> =
                    rest.keyed(reqwest::Method::PUT, FUTURES_LISTEN_KEY_PATH).await;
                if let Err(e) = renewed {
                    return Err(ws.error(format!("futures listen key keepalive: {e}")));
                }
                continue;
            }
            text = ws.recv(sink) => text?,
        };
        match parse_futures_user_event(&text) {
            Ok(FuturesUserEvent::Order(update)) => {
                let (order, trade) = *update;
                if let Some(trade) = trade {
                    sink.account(AccountEvent::Trade(trade)).await?;
                }
                sink.account(AccountEvent::Order(order)).await?;
            }
            Ok(FuturesUserEvent::AccountChanged) => match crate::futures_balances(rest).await {
                Ok(balances) => sink.account(AccountEvent::Balances(balances)).await?,
                Err(e) => tracing::warn!(error = %e, "reload futures balances"),
            },
            Ok(FuturesUserEvent::Expired) => {
                return Err(ws.error("futures listen key expired"));
            }
            Ok(FuturesUserEvent::Ignored) => {}
            Err(e) => tracing::error!(error = %e, message = %text, "bad futures user event"),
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
            stream_name(
                &Subscription::KLine {
                    symbol: s.clone(),
                    interval: Interval::M5
                },
                false
            ),
            "btcusdt@kline_5m"
        );
        assert_eq!(
            stream_name(&Subscription::BookTicker { symbol: s.clone() }, true),
            "btcusdt@bookTicker"
        );
        let trade = Subscription::Trade { symbol: s };
        assert_eq!(stream_name(&trade, false), "btcusdt@trade");
        assert_eq!(stream_name(&trade, true), "btcusdt@aggTrade");
    }

    #[test]
    fn futures_streams_split_by_host() {
        let s = Symbol::new("BTCUSDT");
        let subs = [
            Subscription::BookTicker { symbol: s.clone() },
            Subscription::Trade { symbol: s.clone() },
            Subscription::KLine {
                symbol: s.clone(),
                interval: Interval::M1,
            },
        ];
        assert_eq!(
            futures_market_urls("wss://fstream.binance.com", &subs),
            [
                "wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker",
                "wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade/btcusdt@kline_1m",
            ]
        );
        assert_eq!(
            futures_market_urls("wss://x", &subs[1..]),
            ["wss://x/market/stream?streams=btcusdt@aggTrade/btcusdt@kline_1m"]
        );
        assert_eq!(
            futures_user_url("wss://fstream.binance.com", "k1"),
            "wss://fstream.binance.com/private/ws?listenKey=k1&events=ORDER_TRADE_UPDATE/ACCOUNT_UPDATE"
        );
    }

    #[test]
    fn futures_agg_trade_and_user_events() {
        let agg = r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":123456789,"s":"BTCUSDT",
            "a":5933014,"p":"47202.40","q":"0.010","f":100,"l":105,"T":123456785,"m":true}}"#;
        let Some(MarketEvent::Trade(t)) = parse_market_message(agg).unwrap() else {
            panic!()
        };
        assert_eq!(
            (t.trade_id.as_str(), t.taker_side, t.price),
            ("5933014", Side::Sell, Price::new(dec!(47202.40)))
        );

        // From bbgo's pkg/exchange/binance/parse_test.go.
        let order = r#"{"e":"ORDER_TRADE_UPDATE","T":1639933384755,"E":1639933384763,"o":{
            "s":"BTCUSDT","c":"x-NSUYEBKMe60cf610-f5c7-49a4-9c1","S":"SELL","o":"MARKET","f":"GTC",
            "q":"0.001","p":"0","ap":"47202.40000","sp":"0","x":"TRADE","X":"FILLED","i":38541728873,
            "l":"0.001","z":"0.001","L":"47202.40","n":"0.01888095","N":"USDT","T":1639933384755,
            "t":1741505949,"b":"0","a":"0","m":false,"R":false,"wt":"CONTRACT_PRICE","ot":"MARKET",
            "ps":"BOTH","cp":false,"rp":"0","pP":false,"si":0,"ss":0}}"#;
        let FuturesUserEvent::Order(update) = parse_futures_user_event(order).unwrap() else {
            panic!()
        };
        let (order, trade) = *update;
        assert_eq!(order.market_type, MarketType::UsdtFutures);
        assert_eq!(order.status, arrakis_types::OrderStatus::Filled);
        assert_eq!(order.order_id.as_str(), "38541728873");
        let trade = trade.unwrap();
        assert_eq!(trade.trade_id.as_str(), "1741505949");
        assert_eq!(trade.quote_quantity.get(), dec!(47.20240));
        assert_eq!(
            (trade.fee, trade.fee_currency.as_str()),
            (dec!(0.01888095), "USDT")
        );

        let account = r#"{"e":"ACCOUNT_UPDATE","T":1639933384755,"E":1639933384763,"a":{
            "B":[{"a":"USDT","wb":"86.94966888","cw":"86.94966888","bc":"0"}],
            "P":[{"s":"BTCUSDT","pa":"-0.001","ep":"47202.40000","cr":"7.78107001","up":"-0.00233523",
            "mt":"cross","iw":"0","ps":"BOTH","ma":"USDT"}],"m":"ORDER"}}"#;
        assert!(matches!(
            parse_futures_user_event(account).unwrap(),
            FuturesUserEvent::AccountChanged
        ));
        assert!(matches!(
            parse_futures_user_event(r#"{"e":"listenKeyExpired","E":1}"#).unwrap(),
            FuturesUserEvent::Expired
        ));
        assert!(matches!(
            parse_futures_user_event(r#"{"e":"MARGIN_CALL","E":1}"#).unwrap(),
            FuturesUserEvent::Ignored
        ));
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

    #[test]
    fn parses_tickers() {
        // Spot: with the book top (b, B, a, A) and x, which are ignored.
        let spot = r#"{"stream":"btcusdt@ticker","data":{"e":"24hrTicker","E":1700000060000,"s":"BTCUSDT",
            "p":"100.00","P":"0.250","w":"40050.1","x":"39999.0","c":"40100.00","Q":"0.01","b":"40099.99",
            "B":"1.5","a":"40100.00","A":"2","o":"40000.00","h":"40500.00","l":"39500.00","v":"1234.5",
            "q":"49444000.5","O":1699913660000,"C":1700000060000,"F":100,"L":200,"n":101}}"#;
        let Some(MarketEvent::Ticker(t)) = parse_market_message(spot).unwrap() else {
            panic!()
        };
        assert_eq!(t.symbol.as_str(), "BTCUSDT");
        assert_eq!(
            (t.open, t.last),
            (Price::new(dec!(40000.00)), Price::new(dec!(40100.00)))
        );
        assert_eq!(t.change_ratio(), Some(dec!(0.0025)));
        assert_eq!(t.trade_count, 101);
        assert_eq!(t.window_start, Timestamp::from_millis(1_699_913_660_000));
        assert_eq!(t.updated_at, Timestamp::from_millis(1_700_000_060_000));

        let futures = r#"{"stream":"ethusdt@ticker","data":{"e":"24hrTicker","E":5,"s":"ETHUSDT","p":"-1",
            "P":"-0.05","w":"2000","c":"1999","Q":"1","o":"2000","h":"2010","l":"1990","v":"10","q":"20000",
            "O":1,"C":5,"F":1,"L":9,"n":9}}"#;
        let Some(MarketEvent::Ticker(t)) = parse_market_message(futures).unwrap() else {
            panic!()
        };
        assert_eq!(t.change(), Price::new(dec!(-1)));
        assert_eq!(
            stream_name(&Subscription::Ticker { symbol: t.symbol }, true),
            "ethusdt@ticker"
        );
    }
}
