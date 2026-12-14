//! The Coinbase adapter against recorded API traffic (bbgo testdata),
//! served locally: request building, signing and response parsing, without
//! the network.

use arrakis_exchange::auth::{base64_decode, base64_encode, hmac_sha256};
use arrakis_exchange::{Credentials, ExchangeApi, KLineQuery};
use arrakis_exchange_coinbase::{Coinbase, CoinbaseConfig, client_uuid};
use arrakis_testkit::{ReceivedRequest, Recording, ReplayServer, parse_bbgo};
use arrakis_types::{
    ClientOrderId, Currency, ExchangeError, Interval, MarketType, OrderKind, OrderStatus, Price,
    Quantity, Side, SubmitOrder, Symbol, TimeInForce, Timestamp,
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

/// base64 of "test-secret", as Coinbase secrets are base64.
const SECRET: &str = "dGVzdC1zZWNyZXQ=";

fn coinbase(server: &ReplayServer) -> Coinbase {
    let mut config = CoinbaseConfig::new(
        MarketType::Spot,
        Some(Credentials::new("test-key", SECRET)),
        Some("test-passphrase".into()),
    );
    config.rest_url = server.base_url().to_owned();
    Coinbase::new(config).unwrap()
}

/// Checks a signed request the way Coinbase does.
fn verify_signature(request: &ReceivedRequest) {
    assert_eq!(request.header("cb-access-key"), Some("test-key"));
    assert_eq!(
        request.header("cb-access-passphrase"),
        Some("test-passphrase")
    );
    let timestamp = request
        .header("cb-access-timestamp")
        .expect("timestamp header");
    let path = if request.query.is_empty() {
        request.path.clone()
    } else {
        format!("{}?{}", request.path, request.query)
    };
    let message = format!("{timestamp}{}{path}{}", request.method, request.body);
    let expected = base64_encode(hmac_sha256(
        &base64_decode(SECRET).unwrap(),
        message.as_bytes(),
    ));
    assert_eq!(
        request.header("cb-access-sign"),
        Some(expected.as_str()),
        "signature of {message}"
    );
    // Seconds, corrected by the server clock offset (`server_time`).
    let ts: i64 = timestamp.parse().unwrap();
    let skew = ts - (Timestamp::now().as_millis() / 1000 + 100);
    assert!(
        skew.abs() <= 2,
        "timestamp follows the server clock, skew {skew}"
    );
}

/// `GET /time`, 100 s ahead of our clock.
fn server_time() -> Recording {
    let epoch = Timestamp::now().as_millis() as f64 / 1000.0 + 100.0;
    Recording::json("GET", "/time", 200, json!({"iso": "", "epoch": epoch}))
}

fn recordings(json: &str) -> Vec<Recording> {
    parse_bbgo(json).unwrap()
}

fn products() -> Vec<Recording> {
    recordings(include_str!("testdata/TestExchange_QueryMarkets.json"))
}

#[tokio::test]
async fn markets_from_the_product_list() {
    let s = ReplayServer::start(products()).await;
    let markets = coinbase(&s).query_markets().await.unwrap();
    // 717 products, 456 online and tradable.
    assert_eq!(markets.len(), 456);
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSD")
        .unwrap();
    assert_eq!(btc.local_symbol, "BTC-USD");
    assert_eq!(
        (btc.base_currency.as_str(), btc.quote_currency.as_str()),
        ("BTC", "USD")
    );
    assert_eq!(btc.tick_size, Price::new(dec!(0.01)));
    assert_eq!(
        btc.step_size,
        Quantity::new(dec!(0.00000001)),
        "1e-08 parsed"
    );
    assert_eq!(btc.min_notional.get(), dec!(1));
    assert!(
        s.requests()[0].header("cb-access-sign").is_none(),
        "public request unsigned"
    );
}

#[tokio::test]
async fn klines_in_a_window() {
    // The second recording asked for start=1755496386, end=1755496686.
    let s = ReplayServer::start(
        products()
            .into_iter()
            .chain(
                recordings(include_str!("testdata/TestExchange_QueryKLines.json"))
                    .into_iter()
                    .skip(1),
            )
            .collect(),
    )
    .await;
    let query = KLineQuery {
        start: Some(Timestamp::from_millis(1_755_496_386_000)),
        end: Some(Timestamp::from_millis(1_755_496_686_000)),
        limit: None,
    };
    let klines = coinbase(&s)
        .query_klines(&Symbol::new("BTCUSD"), Interval::M1, query)
        .await
        .unwrap();
    let starts: Vec<i64> = klines
        .iter()
        .map(|k| k.start_time.as_millis() / 1000)
        .collect();
    assert_eq!(
        starts,
        [1_755_496_440, 1_755_496_500, 1_755_496_560, 1_755_496_620],
        "oldest first"
    );
    let last = klines.last().unwrap();
    assert_eq!(
        (
            last.low.get(),
            last.high.get(),
            last.open.get(),
            last.close.get()
        ),
        (
            dec!(115703.97),
            dec!(115743.7),
            dec!(115733.6),
            dec!(115739.93)
        )
    );
    assert!(last.closed);
    let sent = s
        .requests()
        .into_iter()
        .find(|r| r.path.ends_with("/candles"))
        .unwrap();
    assert_eq!(sent.path, "/products/BTC-USD/candles");
    assert_eq!(sent.query_param("granularity").as_deref(), Some("60"));
    assert_eq!(sent.query_param("start").as_deref(), Some("1755496386"));
    assert_eq!(sent.query_param("end").as_deref(), Some("1755496686"));
}

#[tokio::test]
async fn latest_klines_are_capped_to_the_limit() {
    // The first recording returned 350 rows, newest 1755496620.
    let s = ReplayServer::start(
        products()
            .into_iter()
            .chain(
                recordings(include_str!("testdata/TestExchange_QueryKLines.json"))
                    .into_iter()
                    .take(1),
            )
            .collect(),
    )
    .await;
    let query = KLineQuery {
        end: Some(Timestamp::from_millis(1_755_496_686_000)),
        limit: Some(5),
        ..Default::default()
    };
    let klines = coinbase(&s)
        .query_klines(&Symbol::new("BTCUSD"), Interval::M1, query)
        .await
        .unwrap();
    let starts: Vec<i64> = klines
        .iter()
        .map(|k| k.start_time.as_millis() / 1000)
        .collect();
    assert_eq!(
        starts,
        [
            1_755_496_380,
            1_755_496_440,
            1_755_496_500,
            1_755_496_560,
            1_755_496_620
        ]
    );

    let err = coinbase(&s)
        .query_klines(&Symbol::new("BTCUSD"), Interval::H4, KLineQuery::default())
        .await
        .unwrap_err();
    assert!(matches!(err, ExchangeError::Unsupported(_)), "{err:?}");
}

#[tokio::test]
async fn balances_are_signed_and_non_zero() {
    let mut r = vec![server_time()];
    r.extend(recordings(include_str!(
        "testdata/TestExchange_QueryAccountBalances.json"
    )));
    let s = ReplayServer::start(r).await;
    let balances = coinbase(&s).query_balances().await.unwrap();
    assert_eq!(balances.len(), 1, "383 accounts, one non-zero");
    assert_eq!(balances[&Currency::new("00")].available, dec!(1));
    let request = s
        .requests()
        .into_iter()
        .find(|r| r.path == "/accounts")
        .unwrap();
    verify_signature(&request);
}

#[tokio::test]
async fn submit_query_and_cancel() {
    // bbgo's TestExchange_OrdersAPI: a limit buy of 100 ETH at 0.01, listed
    // as open, then canceled.
    let mut r = vec![server_time()];
    r.extend(recordings(include_str!(
        "testdata/TestExchange_OrdersAPI.json"
    )));
    let s = ReplayServer::start(r).await;
    let cb = coinbase(&s);
    let client = ClientOrderId::new("ak1test-1");
    let order = SubmitOrder::limit(
        Symbol::new("ETHUSD"),
        Side::Buy,
        Price::new(dec!(0.01)),
        Quantity::new(dec!(100)),
    )
    .with_client_order_id(client.clone());
    let placed = cb.submit_order(&order).await.unwrap();
    assert_eq!(
        placed.order_id.as_str(),
        "d96aad29-aa9d-471b-ab6d-0c2a3383479c"
    );
    assert_eq!(
        (placed.status, placed.side, placed.quantity.get()),
        (OrderStatus::New, Side::Buy, dec!(100))
    );
    assert_eq!(
        placed.client_order_id.as_ref(),
        Some(&client),
        "our client id, not the UUID"
    );
    assert_eq!(
        placed.kind,
        OrderKind::Limit {
            price: Price::new(dec!(0.01)),
            time_in_force: TimeInForce::Gtc,
            post_only: false
        }
    );

    let open = cb.query_open_orders(&Symbol::new("ETHUSD")).await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(
        (
            open[0].order_id.as_str(),
            open[0].status,
            open[0].symbol.as_str()
        ),
        (placed.order_id.as_str(), OrderStatus::New, "ETHUSD")
    );

    cb.cancel_order(&order.symbol, &placed.order_id)
        .await
        .unwrap();

    let requests = s.requests();
    let post = requests.iter().find(|r| r.method == "POST").unwrap();
    verify_signature(post);
    let body: Value = serde_json::from_str(&post.body).unwrap();
    assert_eq!(
        body,
        json!({"product_id": "ETH-USD", "side": "buy", "size": "100", "stp": "cn", "type": "limit",
               "price": "0.01", "time_in_force": "GTC", "post_only": false,
               "client_oid": client_uuid("ak1test-1")})
    );
    let list = requests
        .iter()
        .find(|r| r.method == "GET" && r.path == "/orders")
        .unwrap();
    verify_signature(list);
    assert_eq!(list.query_param("product_id").as_deref(), Some("ETH-USD"));
    assert!(list.query.contains("status%5B%5D=open"), "{}", list.query);
    let delete = requests.iter().find(|r| r.method == "DELETE").unwrap();
    assert_eq!(delete.path, "/orders/d96aad29-aa9d-471b-ab6d-0c2a3383479c");
    verify_signature(delete);
}

#[tokio::test]
async fn cancel_all_returns_the_canceled_ids() {
    let mut r = vec![server_time()];
    r.extend(recordings(include_str!(
        "testdata/TestExchange_CancelOrdersBySymbol.json"
    )));
    let s = ReplayServer::start(r).await;
    let cb = coinbase(&s);
    let order = SubmitOrder::limit(
        Symbol::new("ETHUSD"),
        Side::Buy,
        Price::new(dec!(0.01)),
        Quantity::new(dec!(100)),
    );
    cb.submit_order(&order).await.unwrap();
    let ids = cb.cancel_all_orders(&order.symbol).await.unwrap();
    assert_eq!(
        ids.iter().map(|i| i.as_str()).collect::<Vec<_>>(),
        ["35f01b27-2c69-4351-939d-951d0b8791c6"]
    );
    let delete = s
        .requests()
        .into_iter()
        .find(|r| r.method == "DELETE")
        .unwrap();
    assert_eq!(
        (
            delete.path.as_str(),
            delete.query_param("product_id").as_deref()
        ),
        ("/orders", Some("ETH-USD"))
    );
    verify_signature(&delete);
}

fn rest_order(i: usize) -> Value {
    json!({"id": format!("o{i}"), "price": "1", "size": "1", "product_id": "BTC-USD", "side": "buy",
           "type": "limit", "time_in_force": "GTC", "post_only": false,
           "created_at": format!("2025-08-18T05:{:02}:{:02}.000000Z", 59 - i / 60 % 60, 59 - i % 60),
           "fill_fees": "0", "filled_size": "0", "executed_value": "0", "status": "open", "settled": false})
}

#[tokio::test]
async fn open_orders_follow_pages() {
    let first: Vec<Value> = (0..1000).map(rest_order).collect();
    let cursor = first.last().unwrap()["created_at"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut r = vec![server_time()];
    r.extend(products());
    r.push(Recording::json("GET", "/orders", 200, Value::Array(first)));
    r.push(Recording::json(
        "GET",
        "/orders",
        200,
        json!([rest_order(1000)]),
    ));
    let s = ReplayServer::start(r).await;
    let orders = coinbase(&s)
        .query_open_orders(&Symbol::new("BTCUSD"))
        .await
        .unwrap();
    assert_eq!(orders.len(), 1001);
    let pages: Vec<_> = s
        .requests()
        .into_iter()
        .filter(|r| r.path == "/orders")
        .collect();
    assert_eq!(pages.len(), 2);
    assert_eq!(pages[0].query_param("after"), None);
    assert_eq!(
        pages[1].query_param("after"),
        Some(cursor),
        "next page after the oldest order"
    );
}

#[tokio::test]
async fn errors_and_refusals() {
    let s = ReplayServer::start(vec![
        server_time(),
        Recording::json(
            "GET",
            "/accounts",
            401,
            json!({"message": "invalid signature"}),
        ),
    ])
    .await;
    assert!(
        matches!(coinbase(&s).query_balances().await, Err(ExchangeError::Auth(m)) if m == "invalid signature")
    );

    let mut r = vec![server_time()];
    r.extend(products());
    r.push(Recording::json(
        "POST",
        "/orders",
        400,
        json!({"message": "Insufficient funds"}),
    ));
    let s = ReplayServer::start(r).await;
    let order = SubmitOrder::market(Symbol::new("BTCUSD"), Side::Buy, Quantity::new(dec!(1)));
    assert_eq!(
        coinbase(&s).submit_order(&order).await.unwrap_err(),
        ExchangeError::Rejected {
            code: Some(400),
            message: "Insufficient funds".into()
        }
    );
    // An unknown symbol refetches the product list (a new listing?) first.
    let s = ReplayServer::start(products()).await;
    let unknown = coinbase(&s)
        .query_open_orders(&Symbol::new("NOPEUSD"))
        .await;
    assert!(
        matches!(unknown, Err(ExchangeError::Rejected { .. })),
        "{unknown:?}"
    );

    let config = |market_type, passphrase: Option<&str>| {
        CoinbaseConfig::new(
            market_type,
            Some(Credentials::new("k", SECRET)),
            passphrase.map(Into::into),
        )
    };
    assert!(matches!(
        Coinbase::new(config(MarketType::Margin { isolated: false }, Some("p"))),
        Err(ExchangeError::Unsupported(_))
    ));
    assert!(matches!(
        Coinbase::new(config(MarketType::Spot, None)),
        Err(ExchangeError::Auth(_))
    ));
    let debug = format!("{:?}", config(MarketType::Spot, Some("hunter2")));
    assert!(!debug.contains("hunter2"), "{debug}");
}
