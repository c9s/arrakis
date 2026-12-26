//! The Coinbase Exchange WebSocket feed (`wss://ws-feed.exchange.coinbase.com`):
//! public market data and the authenticated `user` / `balance` channels.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::str::FromStr;
use std::time::Duration;

use arrakis_exchange::ws::connection_error;
use arrakis_exchange::{
    EventSink, Heartbeat, StreamError, WsConnection, WsOptions, depth_symbols, reconnect_books,
    reconnect_loop,
};
use arrakis_types::{
    Amount, BookTicker, BookUpdate, ExchangeError, Interval, MarketEvent, Price, PriceLevel,
    PublicTrade, Quantity, Subscription, Symbol, Ticker, Timestamp, TradeId,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::book::{Book, DEPTH};
use crate::kline::KLineBuilder;
use crate::model::{Envelope, WsError, WsL2Snapshot, WsL2Update, WsMatch, WsTicker};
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
    /// Best bid and ask, from the `ticker` channel.
    pub ticker: BTreeSet<String>,
    /// Rolling 24h tickers, from the `ticker` channel too.
    pub day: BTreeSet<String>,
    pub trades: BTreeSet<String>,
    pub klines: Vec<(String, Symbol, Interval)>,
    /// Order books, from `level2_batch`.
    pub depth: BTreeMap<String, Symbol>,
}

impl Plan {
    fn tickers(&self) -> BTreeSet<String> {
        self.ticker.union(&self.day).cloned().collect()
    }

    fn matches(&self) -> BTreeSet<String> {
        let mut products = self.trades.clone();
        products.extend(self.klines.iter().map(|(product, ..)| product.clone()));
        products
    }

    fn all(&self) -> BTreeSet<String> {
        let mut products = self.matches();
        products.extend(self.tickers());
        products.extend(self.depth.keys().cloned());
        products
    }
}

pub(crate) fn subscribe_message(plan: &Plan) -> Value {
    let mut channels = Vec::new();
    let tickers = plan.tickers();
    if !tickers.is_empty() {
        channels.push(json!({"name": "ticker", "product_ids": tickers}));
    }
    // `level2` needs a key; `level2_batch` (answered as `level2_50`) does
    // not, and batches changes every 50 ms.
    if !plan.depth.is_empty() {
        let products: Vec<&String> = plan.depth.keys().collect();
        channels.push(json!({"name": "level2_batch", "product_ids": products}));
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

/// The shortest time between two 24h tickers of one product: the `ticker`
/// channel sends one per trade.
const TICKER_EVERY_MS: i64 = 1000;

/// Per-connection market state: which products' trades and tickers to
/// forward, the kline builders fed by the trades, and the order books.
#[derive(Debug)]
pub(crate) struct MarketState {
    trades: HashSet<String>,
    book_tickers: HashSet<String>,
    /// Per product: when its last 24h ticker was sent, and a later one held
    /// back until [`TICKER_EVERY_MS`] has passed.
    day: HashMap<String, (Option<Timestamp>, Option<Ticker>)>,
    klines: Vec<(String, KLineBuilder)>,
    /// Books by product id; `None` until its snapshot comes.
    books: HashMap<String, (Symbol, Option<Book>)>,
}

impl MarketState {
    pub(crate) fn new(plan: &Plan, connected_at: Timestamp) -> Self {
        Self {
            trades: plan.trades.iter().cloned().collect(),
            book_tickers: plan.ticker.iter().cloned().collect(),
            day: plan.day.iter().map(|p| (p.clone(), (None, None))).collect(),
            books: plan
                .depth
                .iter()
                .map(|(p, s)| (p.clone(), (s.clone(), None)))
                .collect(),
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
                let mut events = Vec::new();
                if self.book_tickers.contains(&t.product_id) {
                    events.push(MarketEvent::BookTicker(BookTicker {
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
                    }));
                }
                if let Some((last, held)) = self.day.get_mut(&t.product_id)
                    && let Some(ticker) = day_ticker(&t, updated_at)
                {
                    if last
                        .is_none_or(|l| updated_at.as_millis() - l.as_millis() >= TICKER_EVERY_MS)
                    {
                        *last = Some(updated_at);
                        *held = None;
                        events.push(MarketEvent::Ticker(ticker));
                    } else {
                        *held = Some(ticker);
                    }
                }
                events
            }
            "snapshot" => {
                let m: WsL2Snapshot<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
                let Some((symbol, book)) = self.books.get_mut(m.product_id) else {
                    return Ok(Parsed::Ignored);
                };
                let at = match m.time {
                    Some(time) => convert::time(time).map_err(|e| e.to_string())?,
                    None => Timestamp::now(),
                };
                let book = book.insert(Book::new(symbol.clone(), DEPTH));
                let levels = book.snapshot(&levels(&m.bids)?, &levels(&m.asks)?, at);
                vec![MarketEvent::Book(BookUpdate::Snapshot(levels))]
            }
            "l2update" => {
                let m: WsL2Update<'_> = serde_json::from_str(text).map_err(|e| e.to_string())?;
                let Some((_, Some(book))) = self.books.get_mut(m.product_id) else {
                    return Ok(Parsed::Ignored);
                };
                let at = match m.time {
                    Some(time) => convert::time(time).map_err(|e| e.to_string())?,
                    None => Timestamp::now(),
                };
                let (mut bids, mut asks) = (Vec::new(), Vec::new());
                for &(side, price, size) in &m.changes {
                    let level = (dec(price)?, dec(size)?);
                    match side {
                        "buy" => bids.push(level),
                        "sell" => asks.push(level),
                        other => return Err(format!("unknown book side {other:?}")),
                    }
                }
                match book.update(&bids, &asks, at) {
                    Some(levels) => vec![MarketEvent::Book(BookUpdate::Delta(levels))],
                    None => vec![],
                }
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

    /// Klines whose interval ended (plus the grace) without a later trade,
    /// and 24h tickers held back long enough.
    pub(crate) fn tick(&mut self, now: Timestamp) -> Vec<MarketEvent> {
        let mut events: Vec<MarketEvent> = self
            .klines
            .iter_mut()
            .filter_map(|(_, builder)| builder.on_tick(now))
            .map(MarketEvent::KLine)
            .collect();
        for (last, held) in self.day.values_mut() {
            if held.is_some()
                && last.is_none_or(|l| now.as_millis() - l.as_millis() >= TICKER_EVERY_MS)
                && let Some(ticker) = held.take()
            {
                *last = Some(now);
                events.push(MarketEvent::Ticker(ticker));
            }
        }
        events
    }

    #[cfg(test)]
    pub(crate) fn kline_symbols(&self) -> Vec<&Symbol> {
        self.klines.iter().map(|(_, b)| b.symbol()).collect()
    }
}

fn dec(text: &str) -> Result<Decimal, String> {
    Decimal::from_str(text)
        .or_else(|_| Decimal::from_scientific(text))
        .map_err(|e| format!("bad decimal {text:?}: {e}"))
}

fn levels(levels: &[(&str, &str)]) -> Result<Vec<(Decimal, Decimal)>, String> {
    levels
        .iter()
        .map(|&(price, size)| Ok((dec(price)?, dec(size)?)))
        .collect()
}

/// A rolling 24h ticker, when the message has its figures. Coinbase sends
/// no quote volume or trade count.
fn day_ticker(t: &WsTicker, updated_at: Timestamp) -> Option<Ticker> {
    Some(Ticker {
        symbol: convert::symbol(&t.product_id),
        open: Price::new(t.open_24h?),
        high: Price::new(t.high_24h?),
        low: Price::new(t.low_24h?),
        last: Price::new(t.price?),
        volume: Quantity::new(t.volume_24h?),
        quote_volume: Amount::new(Decimal::ZERO),
        trade_count: 0,
        window_start: Timestamp::from_millis(updated_at.as_millis() - 24 * 60 * 60 * 1000),
        updated_at,
    })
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
            Subscription::Depth { symbol } => {
                plan.depth.insert(product, symbol.clone());
            }
            Subscription::Ticker { .. } => {
                plan.day.insert(product);
            }
        }
    }
    Ok(plan)
}

pub(crate) async fn run_market_stream(cb: &Coinbase, subs: Vec<Subscription>, sink: EventSink) {
    if subs.is_empty() {
        return;
    }
    let books = depth_symbols(&subs);
    reconnect_books("coinbase-market", &sink, &books, || {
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
            ..Plan::default()
        }
    }

    fn book_plan() -> Plan {
        Plan {
            day: ["BTC-USD".to_owned()].into(),
            depth: [("BTC-USD".to_owned(), Symbol::new("BTCUSD"))].into(),
            ..Plan::default()
        }
    }

    #[test]
    fn subscribe_message_asks_for_books_and_tickers() {
        assert_eq!(
            subscribe_message(&book_plan()),
            json!({"type": "subscribe", "channels": [
                {"name": "ticker", "product_ids": ["BTC-USD"]},
                {"name": "level2_batch", "product_ids": ["BTC-USD"]},
                {"name": "heartbeat", "product_ids": ["BTC-USD"]},
            ]})
        );
    }

    /// Frames as Coinbase sent them (2026-12, `level2_50`).
    #[test]
    fn level2_snapshot_then_updates() {
        let mut state = MarketState::new(&book_plan(), Timestamp::now());
        // Before its snapshot an update has nothing to apply to.
        let update = r#"{"type":"l2update","product_id":"BTC-USD","changes":[["buy","49251.11","0.00000000"],["sell","49283.00","0.5"]],"time":"2026-12-26T15:05:58.100000Z"}"#;
        assert_eq!(state.parse(update).unwrap(), Parsed::Ignored);

        let snapshot = r#"{"type":"snapshot","product_id":"BTC-USD","bids":[["49282.96","0.27"],["49251.11","1.5"]],"asks":[["49282.97","0.0004"]],"time":"2026-12-26T15:05:58.058459Z"}"#;
        let Parsed::Events(events) = state.parse(snapshot).unwrap() else {
            panic!()
        };
        let [MarketEvent::Book(BookUpdate::Snapshot(b))] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(b.symbol.as_str(), "BTCUSD");
        assert_eq!((b.bids.len(), b.asks.len()), (2, 1));
        assert_eq!(b.bids[0].price.get(), dec!(49282.96));
        assert_eq!(b.event_time.as_millis(), 1_798_297_558_058);

        let Parsed::Events(events) = state.parse(update).unwrap() else {
            panic!()
        };
        let [MarketEvent::Book(BookUpdate::Delta(d))] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(
            (d.bids[0].price.get(), d.bids[0].quantity.get()),
            (dec!(49251.11), dec!(0))
        );
        assert_eq!(
            (d.asks[0].price.get(), d.asks[0].quantity.get()),
            (dec!(49283.00), dec!(0.5))
        );
        assert!(
            state
                .parse(r#"{"type":"l2update","product_id":"BTC-USD","changes":[["hold","1","1"]]}"#)
                .is_err()
        );
    }

    #[test]
    fn day_tickers_at_most_once_a_second() {
        let mut state = MarketState::new(&book_plan(), Timestamp::now());
        let ticker = |time: &str, price: &str| {
            format!(
                r#"{{"type":"ticker","sequence":1,"product_id":"BTC-USD","price":"{price}","open_24h":"49433.13","volume_24h":"6078.07912274","low_24h":"48619.65","high_24h":"50239.86","volume_30d":"580696.2","best_bid":"49282.96","best_bid_size":"0.27","best_ask":"49282.97","best_ask_size":"0.0004","side":"sell","time":"{time}","trade_id":1,"last_size":"0.1"}}"#
            )
        };
        let Parsed::Events(events) = state
            .parse(&ticker("2026-12-26T15:05:58.000Z", "49282.96"))
            .unwrap()
        else {
            panic!()
        };
        // No book ticker asked for this product: only the 24h ticker.
        let [MarketEvent::Ticker(t)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(
            (t.open.get(), t.last.get(), t.volume.get(), t.trade_count),
            (dec!(49433.13), dec!(49282.96), dec!(6078.07912274), 0)
        );
        assert_eq!(
            t.updated_at.as_millis() - t.window_start.as_millis(),
            86_400_000
        );
        // Held back, then sent by the clock.
        assert_eq!(
            state
                .parse(&ticker("2026-12-26T15:05:58.400Z", "49290"))
                .unwrap(),
            Parsed::Events(vec![])
        );
        assert!(
            state
                .tick(convert::time("2026-12-26T15:05:58.900Z").unwrap())
                .is_empty()
        );
        let sent = state.tick(convert::time("2026-12-26T15:05:59.100Z").unwrap());
        let [MarketEvent::Ticker(t)] = sent.as_slice() else {
            panic!("{sent:?}")
        };
        assert_eq!(t.last.get(), dec!(49290));
        assert!(
            state
                .tick(convert::time("2026-12-26T15:06:01Z").unwrap())
                .is_empty()
        );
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
