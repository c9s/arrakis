//! The Coinbase Exchange WebSocket feed (`wss://ws-feed.exchange.coinbase.com`):
//! public market data and the authenticated `user` / `balance` channels.

use std::collections::{BTreeSet, HashSet};
use std::time::Duration;

use arrakis_exchange::ws::connection_error;
use arrakis_exchange::{
    EventSink, Heartbeat, StreamError, WsConnection, WsOptions, reconnect_loop,
};
use arrakis_types::{
    BookTicker, ExchangeError, Interval, MarketEvent, Price, PriceLevel, PublicTrade, Quantity,
    Subscription, Symbol, Timestamp, TradeId,
};
use serde_json::{Value, json};

use crate::kline::KLineBuilder;
use crate::model::{Envelope, WsError, WsMatch, WsTicker};
use crate::orders::{Step, UserOrders};
use crate::{Coinbase, convert};

fn options() -> WsOptions {
    // The heartbeat channel sends a message per product every second, so a
    // silent connection is a dead one.
    WsOptions::new(
        Duration::from_secs(15),
        Heartbeat::PingFrame(Duration::from_secs(30)),
    )
}

/// What one market connection subscribes to, by product id.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct Plan {
    pub ticker: BTreeSet<String>,
    pub trades: BTreeSet<String>,
    pub klines: Vec<(String, Symbol, Interval)>,
}

impl Plan {
    fn matches(&self) -> BTreeSet<String> {
        let mut products = self.trades.clone();
        products.extend(self.klines.iter().map(|(product, ..)| product.clone()));
        products
    }

    fn all(&self) -> BTreeSet<String> {
        let mut products = self.matches();
        products.extend(self.ticker.iter().cloned());
        products
    }
}

pub(crate) fn subscribe_message(plan: &Plan) -> Value {
    let mut channels = Vec::new();
    if !plan.ticker.is_empty() {
        channels.push(json!({"name": "ticker", "product_ids": plan.ticker}));
    }
    let matches = plan.matches();
    if !matches.is_empty() {
        channels.push(json!({"name": "matches", "product_ids": matches}));
    }
    channels.push(json!({"name": "heartbeat", "product_ids": plan.all()}));
    json!({"type": "subscribe", "channels": channels})
}

#[derive(Debug, PartialEq)]
pub(crate) enum Parsed {
    Subscribed,
    Events(Vec<MarketEvent>),
    Error(String),
    Ignored,
}

/// Per-connection market state: which products' trades to forward, and
/// the kline builders fed by them.
#[derive(Debug)]
pub(crate) struct MarketState {
    trades: HashSet<String>,
    klines: Vec<(String, KLineBuilder)>,
}

impl MarketState {
    pub(crate) fn new(plan: &Plan, connected_at: Timestamp) -> Self {
        Self {
            trades: plan.trades.iter().cloned().collect(),
            klines: plan
                .klines
                .iter()
                .map(|(product, symbol, interval)| {
                    (
                        product.clone(),
                        KLineBuilder::new(symbol.clone(), *interval, connected_at),
                    )
                })
                .collect(),
        }
    }

    pub(crate) fn parse(&mut self, text: &str) -> Result<Parsed, String> {
        let env: Envelope<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let events = match env.kind {
            "subscriptions" => return Ok(Parsed::Subscribed),
            "error" => {
                let e: WsError = serde_json::from_str(text).map_err(|e| e.to_string())?;
                return Ok(Parsed::Error(
                    format!("{} {}", e.message, e.reason).trim().to_owned(),
                ));
            }
            "ticker" => {
                let t: WsTicker = serde_json::from_str(text).map_err(|e| e.to_string())?;
                let updated_at = match &t.time {
                    Some(time) => convert::time(time).map_err(|e| e.to_string())?,
                    None => Timestamp::now(),
                };
                vec![MarketEvent::BookTicker(BookTicker {
                    symbol: convert::symbol(&t.product_id),
                    bid: PriceLevel {
                        price: Price::new(t.best_bid),
                        quantity: Quantity::new(t.best_bid_size),
                    },
                    ask: PriceLevel {
                        price: Price::new(t.best_ask),
                        quantity: Quantity::new(t.best_ask_size),
                    },
                    updated_at,
                })]
            }
            // `last_match` is the trade before we subscribed: not new.
            "match" => {
                let m: WsMatch = serde_json::from_str(text).map_err(|e| e.to_string())?;
                let traded_at = convert::time(&m.time).map_err(|e| e.to_string())?;
                let mut events = Vec::new();
                for (product, builder) in &mut self.klines {
                    if *product == m.product_id
                        && let Some(k) = builder.on_trade(m.price, m.size, traded_at)
                    {
                        events.push(MarketEvent::KLine(k));
                    }
                }
                if self.trades.contains(&m.product_id) {
                    let maker = convert::side(&m.side).map_err(|e| e.to_string())?;
                    events.push(MarketEvent::Trade(PublicTrade {
                        symbol: convert::symbol(&m.product_id),
                        trade_id: TradeId::from(m.trade_id),
                        price: Price::new(m.price),
                        quantity: Quantity::new(m.size),
                        // `side` is the maker's; the taker took the other.
                        taker_side: match maker {
                            arrakis_types::Side::Buy => arrakis_types::Side::Sell,
                            arrakis_types::Side::Sell => arrakis_types::Side::Buy,
                        },
                        traded_at,
                    }));
                }
                events
            }
            _ => return Ok(Parsed::Ignored),
        };
        Ok(Parsed::Events(events))
    }

    /// Klines whose interval ended (plus the grace) without a later trade.
    pub(crate) fn tick(&mut self, now: Timestamp) -> Vec<MarketEvent> {
        self.klines
            .iter_mut()
            .filter_map(|(_, builder)| builder.on_tick(now))
            .map(MarketEvent::KLine)
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn kline_symbols(&self) -> Vec<&Symbol> {
        self.klines.iter().map(|(_, b)| b.symbol()).collect()
    }
}

/// Resolves symbols to product ids. Unknown symbols are dropped (logged);
/// other failures are connection errors, retried.
async fn plan(cb: &Coinbase, subs: &[Subscription]) -> Result<Plan, StreamError> {
    let mut plan = Plan::default();
    for sub in subs {
        let product = match cb.product_id(sub.symbol()).await {
            Ok(product) => product,
            Err(ExchangeError::Rejected { message, .. }) => {
                tracing::error!(%message, "skipping Coinbase subscription");
                continue;
            }
            Err(e) => return Err(connection_error(false, format!("Coinbase products: {e}"))),
        };
        match sub {
            Subscription::BookTicker { .. } => {
                plan.ticker.insert(product);
            }
            Subscription::Trade { .. } => {
                plan.trades.insert(product);
            }
            Subscription::KLine { symbol, interval } => {
                plan.klines.push((product, symbol.clone(), *interval));
            }
            Subscription::Depth { .. } => {
                tracing::error!(%product, "Coinbase order book depth is not supported yet; skipped");
            }
            Subscription::Ticker { .. } => {
                tracing::error!(%product, "Coinbase 24h tickers are not supported yet; skipped");
            }
        }
    }
    Ok(plan)
}

pub(crate) async fn run_market_stream(cb: &Coinbase, subs: Vec<Subscription>, sink: EventSink) {
    if subs.is_empty() {
        return;
    }
    reconnect_loop("coinbase-market", &sink, || {
        market_connection(cb, &subs, &sink)
    })
    .await;
}

async fn market_connection(
    cb: &Coinbase,
    subs: &[Subscription],
    sink: &EventSink,
) -> Result<(), StreamError> {
    let plan = plan(cb, subs).await?;
    if plan.all().is_empty() {
        tracing::error!(session = %sink.session(), "no Coinbase product to subscribe to");
        sink.closed().await;
        return Ok(());
    }
    let mut ws = WsConnection::connect(&cb.ws_url, options()).await?;
    ws.send_json(&subscribe_message(&plan)).await?;
    let mut state = MarketState::new(&plan, Timestamp::now());
    let mut clock = tokio::time::interval(Duration::from_secs(1));
    loop {
        let events = tokio::select! {
            text = ws.recv(sink) => {
                let text = text?;
                match state.parse(&text) {
                    Ok(Parsed::Subscribed) => {
                        tracing::info!(session = %sink.session(), "coinbase market stream subscribed");
                        ws.mark_connected(sink).await?;
                        continue;
                    }
                    Ok(Parsed::Events(events)) => events,
                    Ok(Parsed::Error(message)) => return Err(ws.error(format!("Coinbase error: {message}"))),
                    Ok(Parsed::Ignored) => continue,
                    Err(e) => {
                        tracing::warn!(error = %e, message = %text, "bad Coinbase market message");
                        continue;
                    }
                }
            }
            _ = clock.tick() => state.tick(Timestamp::now()),
        };
        for event in events {
            sink.market(event).await?;
        }
    }
}

/// The subscribe message of the user stream, signed like a REST
/// `GET /users/self/verify`.
pub(crate) fn user_subscribe_message(
    products: &BTreeSet<String>,
    account_ids: &[String],
    key: &str,
    passphrase: &str,
    timestamp: i64,
    signature: &str,
) -> Value {
    let mut channels = vec![json!({"name": "user", "product_ids": products})];
    if !account_ids.is_empty() {
        channels.push(json!({"name": "balance", "account_ids": account_ids}));
    }
    json!({
        "type": "subscribe",
        "channels": channels,
        "key": key,
        "passphrase": passphrase,
        "timestamp": timestamp.to_string(),
        "signature": signature,
    })
}

pub(crate) async fn run_user_stream(cb: &Coinbase, sink: EventSink) {
    if cb.rest.auth().is_none() {
        tracing::error!(session = %sink.session(), "Coinbase user stream needs API credentials and passphrase");
        return;
    }
    reconnect_loop("coinbase-user", &sink, || user_connection(cb, &sink)).await;
}

fn rest_error(e: &ExchangeError) -> StreamError {
    connection_error(false, format!("Coinbase REST: {e}"))
}

async fn user_connection(cb: &Coinbase, sink: &EventSink) -> Result<(), StreamError> {
    let auth = cb
        .rest
        .auth()
        .ok_or_else(|| connection_error(false, "no credentials"))?;
    let (products, currencies) = cb.user_products().await.map_err(|e| rest_error(&e))?;
    let account_ids = cb
        .account_ids(&currencies)
        .await
        .map_err(|e| rest_error(&e))?;
    let timestamp = cb.rest.timestamp().await;
    let signature = auth.sign(&timestamp.to_string(), "GET", "/users/self/verify", "");
    let message = user_subscribe_message(
        &products,
        &account_ids,
        &auth.credentials.api_key,
        &auth.passphrase,
        timestamp,
        &signature,
    );

    let mut ws = WsConnection::connect(&cb.ws_url, options()).await?;
    ws.send_json(&message).await?;
    let mut orders = UserOrders::default();
    loop {
        let text = ws.recv(sink).await?;
        let mut step = orders.apply(&text, &cb.submitted);
        // At most one fetch per message: an order the REST API does not
        // know either (canceled before any fill) is skipped.
        if let Ok(Step::Unknown(order_id)) = &step {
            match cb.fetch_order(order_id).await {
                Ok(order) => {
                    orders.seed(order);
                    step = orders.apply(&text, &cb.submitted);
                }
                Err(e) => {
                    tracing::warn!(%order_id, error = %e, "Coinbase order not in the cache nor the REST API; skipped");
                    continue;
                }
            }
        }
        match step {
            Ok(Step::Subscribed) => {
                // Orders placed before this connection: seed them now that
                // the feed covers whatever happens next.
                orders.clear();
                for order in cb
                    .working_orders()
                    .await
                    .map_err(|e| ws.error(format!("Coinbase REST: {e}")))?
                {
                    orders.seed(order);
                }
                tracing::info!(session = %sink.session(), products = products.len(), "coinbase user stream subscribed");
                ws.mark_connected(sink).await?;
            }
            Ok(Step::Events(events)) => {
                for event in events {
                    sink.account(event).await?;
                }
            }
            Ok(Step::Error(message)) => return Err(ws.error(format!("Coinbase error: {message}"))),
            Ok(Step::Unknown(order_id)) => {
                tracing::warn!(%order_id, "Coinbase order still unknown after a fetch; skipped");
            }
            Ok(Step::Ignored) => {}
            Err(e) => tracing::error!(error = %e, message = %text, "bad Coinbase user message"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn frames(recording: &str) -> Vec<String> {
        let values: Vec<Value> = serde_json::from_str(recording).unwrap();
        values.iter().map(ToString::to_string).collect()
    }

    fn plan() -> Plan {
        Plan {
            ticker: ["BTC-USD".to_owned()].into(),
            trades: ["ETH-USD".to_owned()].into(),
            klines: vec![("BTC-USD".into(), Symbol::new("BTCUSD"), Interval::M1)],
        }
    }

    #[test]
    fn subscribe_message_covers_every_product() {
        let msg = subscribe_message(&plan());
        assert_eq!(
            msg,
            json!({"type": "subscribe", "channels": [
                {"name": "ticker", "product_ids": ["BTC-USD"]},
                {"name": "matches", "product_ids": ["BTC-USD", "ETH-USD"]},
                {"name": "heartbeat", "product_ids": ["BTC-USD", "ETH-USD"]},
            ]})
        );
    }

    #[test]
    fn bbgo_ticker_recording() {
        let frames = frames(include_str!(
            "../tests/testdata/TestStreamBasic/TestTicker.json"
        ));
        let mut state = MarketState::new(&plan(), Timestamp::now());
        assert_eq!(state.parse(&frames[0]).unwrap(), Parsed::Subscribed);
        let Parsed::Events(events) = state.parse(&frames[1]).unwrap() else {
            panic!()
        };
        let [MarketEvent::BookTicker(t)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(t.symbol.as_str(), "BTCUSD");
        assert_eq!(
            (t.bid.price.get(), t.bid.quantity.get()),
            (dec!(115506.91), dec!(0.18221481))
        );
        assert_eq!(
            (t.ask.price.get(), t.ask.quantity.get()),
            (dec!(115506.92), dec!(0.0000377))
        );
        assert_eq!(t.updated_at.as_millis(), 1_755_501_901_694);
    }

    #[test]
    fn bbgo_match_recording() {
        let frames = frames(include_str!(
            "../tests/testdata/TestStreamBasic/TestMatch.json"
        ));
        // Connected long before the recorded trades: no partial interval.
        let mut state = MarketState::new(&plan(), Timestamp::from_millis(0));
        assert_eq!(state.parse(&frames[0]).unwrap(), Parsed::Subscribed);
        let mut trades = Vec::new();
        for frame in &frames[1..] {
            if let Parsed::Events(events) = state.parse(frame).unwrap() {
                trades.extend(events);
            }
        }
        // `last_match` frames are skipped; ETH-USD matches are forwarded as
        // trades, BTC-USD ones only feed the kline builder.
        assert!(!trades.is_empty());
        for event in &trades {
            let MarketEvent::Trade(t) = event else {
                panic!("{event:?}")
            };
            assert_eq!(t.symbol.as_str(), "ETHUSD");
        }
        assert_eq!(state.kline_symbols(), [&Symbol::new("BTCUSD")]);
    }

    #[test]
    fn match_to_trade_and_kline() {
        let mut state = MarketState::new(&plan(), Timestamp::from_millis(0));
        let m = |id: u64, time: &str, product: &str| {
            format!(
                r#"{{"type":"match","trade_id":{id},"maker_order_id":"a","taker_order_id":"b","side":"sell","size":"0.5","price":"100.5","product_id":"{product}","sequence":1,"time":"{time}"}}"#
            )
        };
        let Parsed::Events(e) = state
            .parse(&m(9, "2025-08-18T07:25:01.5Z", "ETH-USD"))
            .unwrap()
        else {
            panic!()
        };
        let [MarketEvent::Trade(t)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(
            (t.trade_id.as_str(), t.taker_side),
            ("9", arrakis_types::Side::Buy)
        );

        assert_eq!(
            state
                .parse(&m(1, "2025-08-18T07:25:01Z", "BTC-USD"))
                .unwrap(),
            Parsed::Events(vec![])
        );
        let Parsed::Events(e) = state
            .parse(&m(2, "2025-08-18T07:26:00.1Z", "BTC-USD"))
            .unwrap()
        else {
            panic!()
        };
        let [MarketEvent::KLine(k)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert!(k.closed);
        assert_eq!(
            (k.symbol.as_str(), k.close.get(), k.trade_count),
            ("BTCUSD", dec!(100.5), 1)
        );
        let ended = convert::time("2025-08-18T07:27:03Z").unwrap();
        let closed = state.tick(ended);
        let [MarketEvent::KLine(k)] = closed.as_slice() else {
            panic!()
        };
        assert_eq!(k.start_time, convert::time("2025-08-18T07:26:00Z").unwrap());

        assert_eq!(
            state.parse(r#"{"type":"error","message":"Failed to subscribe","reason":"BTC-XYZ is not a valid product"}"#).unwrap(),
            Parsed::Error("Failed to subscribe BTC-XYZ is not a valid product".into())
        );
    }

    #[test]
    fn user_subscribe_is_signed() {
        let products: BTreeSet<String> = ["ETH-USD".to_owned()].into();
        let msg = user_subscribe_message(
            &products,
            &["acc".into()],
            "key",
            "pass",
            1_700_000_000,
            "sig",
        );
        assert_eq!(
            msg["channels"][0],
            json!({"name": "user", "product_ids": ["ETH-USD"]})
        );
        assert_eq!(
            msg["channels"][1],
            json!({"name": "balance", "account_ids": ["acc"]})
        );
        assert_eq!(
            (msg["timestamp"].as_str(), msg["signature"].as_str()),
            (Some("1700000000"), Some("sig"))
        );
    }
}
