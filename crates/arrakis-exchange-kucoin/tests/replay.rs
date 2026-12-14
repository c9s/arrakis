//! The KuCoin adapter against a local replay server: request building,
//! signing headers and response parsing, without the network.
//!
//! bbgo has no recorded KuCoin REST exchanges (its KuCoin testdata are
//! WebSocket pushes, parsed in `src/stream.rs`), so the responses here are
//! written in the shape of KuCoin's API documentation.

use arrakis_exchange::auth::hmac_sha256_base64;
use arrakis_exchange::{Credentials, ExchangeApi, KLineQuery};
use arrakis_exchange_kucoin::{Kucoin, KucoinConfig};
use arrakis_testkit::{ReceivedRequest, Recording, ReplayServer};
use arrakis_types::{
    ClientOrderId, Currency, ExchangeError, Interval, MarketType, OrderId, OrderKind, OrderStatus,
    Price, Quantity, Side, SubmitOrder, Symbol, TimeInForce, Timestamp,
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

const SECRET: &str = "test-secret";
const PASSPHRASE: &str = "test-passphrase";

fn kucoin(server: &ReplayServer) -> Kucoin {
    let mut config = KucoinConfig::new(
        MarketType::Spot,
        Some(Credentials::new("test-key", SECRET)),
        Some(PASSPHRASE.into()),
    );
    config.rest_url = server.base_url().to_owned();
    Kucoin::new(config).unwrap()
}

fn ok(data: Value) -> Value {
    json!({"code": "200000", "data": data})
}

fn symbols() -> Recording {
    Recording::json(
        "GET",
        "/api/v2/symbols",
        200,
        ok(json!([
            {
                "symbol": "BTC-USDT", "name": "BTC-USDT", "baseCurrency": "BTC",
                "quoteCurrency": "USDT", "feeCurrency": "USDT", "market": "USDS",
                "baseMinSize": "0.00001", "quoteMinSize": "0.1", "baseMaxSize": "10000000000",
                "quoteMaxSize": "99999999", "baseIncrement": "0.00000001",
                "quoteIncrement": "0.000001", "priceIncrement": "0.1", "priceLimitRate": "0.1",
                "minFunds": "0.1", "isMarginEnabled": true, "enableTrading": true
            },
            {
                "symbol": "CRO-USDT", "name": "CRO-USDT", "baseCurrency": "CRO",
                "quoteCurrency": "USDT", "feeCurrency": "USDT", "market": "USDS",
                "baseMinSize": "1", "quoteMinSize": "1", "baseMaxSize": "10000000000",
                "quoteMaxSize": "99999999", "baseIncrement": "0.0001",
                "quoteIncrement": "0.000001", "priceIncrement": "0.00001",
                "priceLimitRate": "0.1", "minFunds": null, "isMarginEnabled": false,
                "enableTrading": true
            },
            {
                "symbol": "OLD-USDT", "name": "OLD-USDT", "baseCurrency": "OLD",
                "quoteCurrency": "USDT", "feeCurrency": "USDT", "market": "USDS",
                "baseMinSize": "1", "quoteMinSize": "1", "baseMaxSize": "1",
                "quoteMaxSize": "1", "baseIncrement": "1", "quoteIncrement": "1",
                "priceIncrement": "1", "priceLimitRate": "0.1", "minFunds": "1",
                "isMarginEnabled": false, "enableTrading": false
            }
        ])),
    )
}

/// The server time request every signed session makes first.
fn server_time() -> Recording {
    Recording::json(
        "GET",
        "/api/v1/timestamp",
        200,
        ok(json!(Timestamp::now().as_millis())),
    )
}

/// Checks a signed request the way KuCoin does.
fn verify_signature(request: &ReceivedRequest) {
    assert_eq!(request.header("kc-api-key"), Some("test-key"));
    assert_eq!(request.header("kc-api-key-version"), Some("2"));
    assert_eq!(
        request.header("kc-api-passphrase"),
        Some(hmac_sha256_base64(SECRET, PASSPHRASE).as_str())
    );
    let timestamp = request.header("kc-api-timestamp").expect("timestamp");
    let drift = timestamp.parse::<i64>().unwrap() - Timestamp::now().as_millis();
    assert!(drift.abs() < 5_000, "timestamp within 5 s: {drift}");
    let path_and_query = if request.query.is_empty() {
        request.path.clone()
    } else {
        format!("{}?{}", request.path, request.query)
    };
    let prehash = format!(
        "{timestamp}{}{path_and_query}{}",
        request.method, request.body
    );
    assert_eq!(
        request.header("kc-api-sign"),
        Some(hmac_sha256_base64(SECRET, &prehash).as_str()),
        "signature over {prehash}"
    );
}

fn rest_order(id: &str, active: bool, deal_size: &str, cancel_exist: bool) -> Value {
    json!({
        "id": id, "symbol": "BTC-USDT", "opType": "DEAL", "type": "limit", "side": "buy",
        "price": "30000.1", "size": "0.001", "funds": "0", "dealFunds": "0",
        "dealSize": deal_size, "fee": "0", "feeCurrency": "USDT", "stp": "", "stop": "",
        "stopTriggered": false, "stopPrice": "0", "timeInForce": "GTC", "postOnly": true,
        "hidden": false, "iceberg": false, "visibleSize": "0", "cancelAfter": 0,
        "channel": "API", "clientOid": "c-1", "remark": null, "tags": null,
        "isActive": active, "cancelExist": cancel_exist, "createdAt": 1_700_000_000_123i64,
        "tradeType": "TRADE"
    })
}

#[tokio::test]
async fn markets() {
    let s = ReplayServer::start(vec![symbols()]).await;
    let markets = kucoin(&s).query_markets().await.unwrap();
    assert_eq!(markets.len(), 2, "disabled markets are skipped");
    let btc = &markets[0];
    assert_eq!(btc.symbol, Symbol::new("BTCUSDT"));
    assert_eq!(btc.local_symbol, "BTC-USDT");
    assert_eq!(btc.base_currency, Currency::new("BTC"));
    assert_eq!(btc.tick_size.get(), dec!(0.1));
    assert_eq!(btc.step_size.get(), dec!(0.00000001));
    assert_eq!(btc.min_quantity.get(), dec!(0.00001));
    assert_eq!(btc.min_notional.get(), dec!(0.1));
    // Without minFunds, the market-buy minimum stands in.
    assert_eq!(markets[1].min_notional.get(), dec!(1));
}

#[tokio::test]
async fn klines_are_sorted_and_trimmed() {
    // KuCoin sends newest first: [time, open, close, high, low, volume, turnover].
    let rows = json!([
        ["1700000120", "3", "4", "5", "2", "1", "3.5"],
        ["1700000060", "2", "3", "4", "1", "1", "2.5"],
        ["1700000000", "1", "2", "3", "0.5", "1", "1.5"]
    ]);
    let s = ReplayServer::start(vec![
        symbols(),
        Recording::json("GET", "/api/v1/market/candles", 200, ok(rows)),
    ])
    .await;
    let start = Timestamp::from_millis(1_700_000_000_000);
    let klines = kucoin(&s)
        .query_klines(
            &Symbol::new("BTCUSDT"),
            Interval::M1,
            KLineQuery {
                start: Some(start),
                end: None,
                limit: Some(2),
            },
        )
        .await
        .unwrap();
    assert_eq!(klines.len(), 2);
    assert_eq!(klines[0].start_time, start);
    assert_eq!(klines[0].open.get(), dec!(1));
    assert_eq!(klines[0].close.get(), dec!(2));
    assert_eq!(klines[0].high.get(), dec!(3));
    assert_eq!(klines[0].quote_volume.get(), dec!(1.5));
    assert!(klines[0].closed, "a candle from 2023 is closed");

    let requests = s.requests();
    let candles = &requests[1];
    assert_eq!(candles.query_param("symbol").as_deref(), Some("BTC-USDT"));
    assert_eq!(candles.query_param("type").as_deref(), Some("1min"));
    assert_eq!(
        candles.query_param("startAt").as_deref(),
        Some("1700000000")
    );
    assert_eq!(candles.query_param("endAt").as_deref(), Some("1700000120"));
    assert!(candles.header("kc-api-sign").is_none(), "public endpoint");
}

#[tokio::test]
async fn unknown_symbol_is_rejected() {
    let s = ReplayServer::start(vec![symbols()]).await;
    let err = kucoin(&s)
        .query_klines(
            &Symbol::new("NOPEUSDT"),
            Interval::M1,
            KLineQuery::default(),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ExchangeError::Rejected { .. }), "{err}");
}

#[tokio::test]
async fn balances_of_the_trade_account() {
    let accounts = json!([
        {"id": "1", "currency": "BTC", "type": "trade", "balance": "1.5",
         "available": "1.25", "holds": "0.25"},
        {"id": "2", "currency": "USDT", "type": "main", "balance": "100",
         "available": "100", "holds": "0"},
        {"id": "3", "currency": "ETH", "type": "trade", "balance": "0",
         "available": "0", "holds": "0"}
    ]);
    let s = ReplayServer::start(vec![
        server_time(),
        Recording::json("GET", "/api/v1/accounts", 200, ok(accounts)),
    ])
    .await;
    let balances = kucoin(&s).query_balances().await.unwrap();
    assert_eq!(balances.len(), 1, "{balances:?}");
    let btc = &balances[&Currency::new("BTC")];
    assert_eq!(btc.available, dec!(1.25));
    assert_eq!(btc.locked, dec!(0.25));

    let requests = s.requests();
    assert_eq!(requests[1].query, "type=trade");
    verify_signature(&requests[1]);
}

#[tokio::test]
async fn submit_reads_the_order_back() {
    let s = ReplayServer::start(vec![
        symbols(),
        server_time(),
        Recording::json(
            "POST",
            "/api/v1/orders",
            200,
            ok(json!({"orderId": "6560a1"})),
        ),
        Recording::json(
            "GET",
            "/api/v1/orders/6560a1",
            200,
            ok(rest_order("6560a1", true, "0", false)),
        ),
    ])
    .await;
    let order = SubmitOrder::new(
        Symbol::new("BTCUSDT"),
        Side::Buy,
        OrderKind::Limit {
            price: Price::new(dec!(30000.10)),
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        },
        Quantity::new(dec!(0.0010)),
    )
    .with_client_order_id(ClientOrderId::new("c-1"));
    let created = kucoin(&s).submit_order(&order).await.unwrap();
    assert_eq!(created.order_id, OrderId::new("6560a1"));
    assert_eq!(created.client_order_id, Some(ClientOrderId::new("c-1")));
    assert_eq!(created.status, OrderStatus::New);
    assert_eq!(created.kind, order.kind);
    assert_eq!(created.quantity.get(), dec!(0.001));
    assert_eq!(created.created_at.as_millis(), 1_700_000_000_123);

    let requests = s.requests();
    let post = &requests[2];
    verify_signature(post);
    let body: Value = serde_json::from_str(&post.body).unwrap();
    assert_eq!(
        body,
        json!({"clientOid": "c-1", "symbol": "BTC-USDT", "side": "buy", "type": "limit",
               "size": "0.001", "price": "30000.1", "timeInForce": "GTC", "postOnly": true,
               "tradeType": "TRADE"})
    );
    assert_eq!(post.header("content-type"), Some("application/json"));
    verify_signature(&requests[3]);
}

#[tokio::test]
async fn submit_survives_a_failed_read_back() {
    let s = ReplayServer::start(vec![
        symbols(),
        server_time(),
        Recording::json(
            "POST",
            "/api/v1/orders",
            200,
            ok(json!({"orderId": "6560a2"})),
        ),
        Recording::json(
            "GET",
            "/api/v1/orders/6560a2",
            404,
            json!({"code": "400100", "msg": "order not exist"}),
        ),
    ])
    .await;
    let order = SubmitOrder::market(Symbol::new("BTCUSDT"), Side::Sell, Quantity::new(dec!(1)));
    let created = kucoin(&s).submit_order(&order).await.unwrap();
    assert_eq!(created.order_id, OrderId::new("6560a2"));
    assert_eq!(created.status, OrderStatus::New);
    assert_eq!(created.kind, OrderKind::Market);
    let generated = created
        .client_order_id
        .expect("a generated client order id");
    let body: Value = serde_json::from_str(&s.requests()[2].body).unwrap();
    assert_eq!(body["clientOid"], generated.as_str());
    assert_eq!(body["type"], "market");
}

#[tokio::test]
async fn open_orders_across_pages() {
    let page = |current: u32, items: Value| {
        Recording::json(
            "GET",
            "/api/v1/orders",
            200,
            ok(
                json!({"currentPage": current, "pageSize": 500, "totalNum": 2,
                      "totalPage": 2, "items": items}),
            ),
        )
    };
    let s = ReplayServer::start(vec![
        symbols(),
        server_time(),
        page(1, json!([rest_order("a1", true, "0", false)])),
        page(2, json!([rest_order("a2", true, "0.0004", false)])),
    ])
    .await;
    let orders = kucoin(&s)
        .query_open_orders(&Symbol::new("BTCUSDT"))
        .await
        .unwrap();
    assert_eq!(orders.len(), 2);
    assert_eq!(orders[0].status, OrderStatus::New);
    assert_eq!(orders[1].status, OrderStatus::PartiallyFilled);
    assert_eq!(orders[1].executed_quantity.get(), dec!(0.0004));
    let requests = s.requests();
    assert_eq!(requests[2].query_param("status").as_deref(), Some("active"));
    assert_eq!(
        requests[2].query_param("symbol").as_deref(),
        Some("BTC-USDT")
    );
    assert_eq!(requests[3].query_param("currentPage").as_deref(), Some("2"));
    verify_signature(&requests[3]);
}

#[tokio::test]
async fn cancels() {
    let s = ReplayServer::start(vec![
        server_time(),
        Recording::json(
            "DELETE",
            "/api/v1/orders/a1",
            200,
            ok(json!({"cancelledOrderIds": ["a1"]})),
        ),
        symbols(),
        Recording::json(
            "DELETE",
            "/api/v1/orders",
            200,
            ok(json!({"cancelledOrderIds": ["a2", "a3"]})),
        ),
    ])
    .await;
    let ex = kucoin(&s);
    let btc = Symbol::new("BTCUSDT");
    ex.cancel_order(&btc, &OrderId::new("a1")).await.unwrap();
    let canceled = ex.cancel_all_orders(&btc).await.unwrap();
    assert_eq!(canceled, [OrderId::new("a2"), OrderId::new("a3")]);
    let requests = s.requests();
    verify_signature(&requests[1]);
    assert_eq!(requests[3].query, "symbol=BTC-USDT&tradeType=TRADE");
    verify_signature(&requests[3]);
}

#[tokio::test]
async fn errors() {
    let s = ReplayServer::start(vec![
        server_time(),
        // KuCoin reports many refusals with HTTP 200 and a non-success code.
        Recording::json(
            "DELETE",
            "/api/v1/orders/x",
            200,
            json!({"code": "400100", "msg": "order not exist."}),
        ),
        Recording::json(
            "DELETE",
            "/api/v1/orders/y",
            401,
            json!({"code": "400005", "msg": "Invalid KC-API-SIGN"}),
        ),
        Recording::json(
            "DELETE",
            "/api/v1/orders/z",
            429,
            json!({"code": "429000", "msg": "Too Many Requests"}),
        ),
    ])
    .await;
    let ex = kucoin(&s);
    let btc = Symbol::new("BTCUSDT");
    let err = ex.cancel_order(&btc, &OrderId::new("x")).await.unwrap_err();
    assert!(
        matches!(
            err,
            ExchangeError::Rejected {
                code: Some(400100),
                ..
            }
        ),
        "{err}"
    );
    let err = ex.cancel_order(&btc, &OrderId::new("y")).await.unwrap_err();
    assert!(matches!(err, ExchangeError::Auth(_)), "{err}");
    let err = ex.cancel_order(&btc, &OrderId::new("z")).await.unwrap_err();
    assert!(matches!(err, ExchangeError::RateLimited { .. }), "{err}");
}

#[tokio::test]
async fn private_calls_need_credentials() {
    let s = ReplayServer::start(vec![]).await;
    let mut config = KucoinConfig::new(MarketType::Spot, None, None);
    config.rest_url = s.base_url().to_owned();
    let err = Kucoin::new(config)
        .unwrap()
        .query_balances()
        .await
        .unwrap_err();
    assert!(matches!(err, ExchangeError::Auth(_)), "{err}");
    assert!(s.requests().is_empty());
}
