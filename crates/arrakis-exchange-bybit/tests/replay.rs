//! The Bybit adapter against recorded v5 responses, served locally:
//! request building, signing headers and response parsing, without the
//! network. Response bodies are captured from production public endpoints
//! or follow Bybit's v5 documentation; field values echo bbgo's tests.

use arrakis_exchange::auth::hmac_sha256_hex;
use arrakis_exchange::{Credentials, ExchangeApi, KLineQuery};
use arrakis_exchange_bybit::{Bybit, BybitConfig};
use arrakis_testkit::{ReceivedRequest, Recording, ReplayServer};
use arrakis_types::{
    ClientOrderId, Currency, ExchangeError, Interval, MarketType, OrderKind, OrderStatus, Price,
    Quantity, Side, SubmitOrder, Symbol, TimeInForce, Timestamp,
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

const SECRET: &str = "test-secret";
const SERVER_TIME: i64 = 1_797_261_236_897;

fn bybit(server: &ReplayServer) -> Bybit {
    let mut config = BybitConfig::new(MarketType::Spot, Some(Credentials::new("test-key", SECRET)));
    config.rest_url = server.base_url().to_owned();
    Bybit::new(config).unwrap()
}

fn ok(result: Value) -> Value {
    json!({"retCode": 0, "retMsg": "OK", "result": result, "retExtInfo": {}, "time": SERVER_TIME})
}

/// The server time request every signed session makes first.
fn server_time() -> Recording {
    Recording::json(
        "GET",
        "/v5/market/time",
        200,
        ok(json!({"timeSecond": "1797261236", "timeNano": "1797261236897265265"})),
    )
}

/// Checks a signed request the way Bybit does; returns the signed payload.
fn verify_signature(request: &ReceivedRequest) -> String {
    assert_eq!(request.header("x-bapi-api-key"), Some("test-key"));
    let timestamp = request.header("x-bapi-timestamp").expect("timestamp");
    let window = request.header("x-bapi-recv-window").expect("recv window");
    let payload = if request.method == "GET" {
        request.query.clone()
    } else {
        request.body.clone()
    };
    assert_eq!(
        request.header("x-bapi-sign"),
        Some(hmac_sha256_hex(SECRET, &format!("{timestamp}test-key{window}{payload}")).as_str()),
        "signature over timestamp, key, window and payload"
    );
    let skew = timestamp.parse::<i64>().unwrap() - Timestamp::now().as_millis();
    let expected = SERVER_TIME - Timestamp::now().as_millis();
    assert!(
        (skew - expected).abs() < 60_000,
        "timestamp follows the server clock"
    );
    payload
}

#[tokio::test]
async fn markets_from_instruments_info() {
    // Captured from production, plus a symbol that is not trading.
    let s = ReplayServer::start(vec![Recording::json(
        "GET",
        "/v5/market/instruments-info",
        200,
        ok(json!({"category": "spot", "list": [
            {"symbolId":9,"symbol":"BTCUSDT","baseCoin":"BTC","quoteCoin":"USDT","innovation":"0",
             "status":"Trading","marginTrading":"utaOnly","stTag":"0",
             "lotSizeFilter":{"basePrecision":"0.000001","quotePrecision":"0.0000001",
               "minOrderQty":"0.000001","maxOrderQty":"210","minOrderAmt":"5","maxOrderAmt":"8000000",
               "maxLimitOrderQty":"210","maxMarketOrderQty":"70","postOnlyMaxLimitOrderSize":"1050"},
             "priceFilter":{"tickSize":"0.1"},
             "riskParameters":{"priceLimitRatioX":"0.005","priceLimitRatioY":"0.01"}},
            {"symbol":"NEWUSDT","baseCoin":"NEW","quoteCoin":"USDT","status":"PreLaunch",
             "lotSizeFilter":{"basePrecision":"0.01","minOrderQty":"1","maxOrderQty":"100","minOrderAmt":"1"},
             "priceFilter":{"tickSize":"0.0001"}}
        ]})),
    )])
    .await;
    let markets = bybit(&s).query_markets().await.unwrap();
    assert_eq!(markets.len(), 1, "only trading symbols");
    let btc = &markets[0];
    assert_eq!(
        (btc.symbol.as_str(), btc.local_symbol.as_str()),
        ("BTCUSDT", "BTCUSDT")
    );
    assert_eq!(btc.base_currency, Currency::new("BTC"));
    assert_eq!(
        (btc.tick_size.get(), btc.step_size.get()),
        (dec!(0.1), dec!(0.000001))
    );
    assert_eq!(
        (btc.min_quantity.get(), btc.max_quantity.get()),
        (dec!(0.000001), dec!(210))
    );
    assert_eq!(btc.min_notional.get(), dec!(5));
    assert_eq!(
        s.requests()[0].query_param("category").as_deref(),
        Some("spot")
    );
}

#[tokio::test]
async fn klines_come_oldest_first_and_pages_start_at_start() {
    let s = ReplayServer::start(vec![Recording::json(
        "GET",
        "/v5/market/kline",
        200,
        ok(json!({"category": "spot", "symbol": "BTCUSDT", "list": [
            ["1797261180000","46856.8","46867.6","46821.8","46858.9","6.244034","292517.6144589"],
            ["1797261120000","46934.2","46941","46802.6","46856.8","22.189863","1039752.4601609"]
        ]})),
    )])
    .await;
    let klines = bybit(&s)
        .query_klines(
            &Symbol::new("BTCUSDT"),
            Interval::M1,
            KLineQuery {
                start: Some(Timestamp::from_millis(1_797_261_120_000)),
                end: None,
                limit: Some(2),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        klines
            .iter()
            .map(|k| k.start_time.as_millis())
            .collect::<Vec<_>>(),
        [1_797_261_120_000, 1_797_261_180_000]
    );
    assert_eq!(klines[0].close.get(), dec!(46856.8));
    assert_eq!(klines[1].quote_volume.get(), dec!(292517.6144589));
    let request = &s.requests()[0];
    assert_eq!(request.query_param("interval").as_deref(), Some("1"));
    assert_eq!(request.query_param("limit").as_deref(), Some("2"));
    assert_eq!(
        request.query_param("end").as_deref(),
        Some("1797261239999"),
        "end bounded to start + limit intervals"
    );
}

#[tokio::test]
async fn balances_are_signed_and_skip_empty_coins() {
    let s = ReplayServer::start(vec![
        server_time(),
        Recording::json(
            "GET",
            "/v5/account/wallet-balance",
            200,
            ok(json!({"list": [{"accountType": "UNIFIED", "totalEquity": "100",
                "coin": [
                    {"coin":"USDT","equity":"100","walletBalance":"100","locked":"20","borrowAmount":"",
                     "accruedInterest":"","availableToWithdraw":""},
                    {"coin":"BTC","equity":"0.5","walletBalance":"0.5","locked":"0","borrowAmount":"0.1",
                     "accruedInterest":"0.0001"},
                    {"coin":"ETH","walletBalance":"0","locked":"0"}
                ]}]})),
        ),
    ])
    .await;
    let balances = bybit(&s).query_balances().await.unwrap();
    assert_eq!(balances.len(), 2);
    let usdt = &balances[&Currency::new("USDT")];
    assert_eq!((usdt.available, usdt.locked), (dec!(80), dec!(20)));
    let btc = &balances[&Currency::new("BTC")];
    assert_eq!((btc.borrowed, btc.interest), (dec!(0.1), dec!(0.0001)));

    let requests = s.requests();
    assert_eq!(requests[0].path, "/v5/market/time");
    assert_eq!(verify_signature(&requests[1]), "accountType=UNIFIED");
}

fn order_json(id: &str, status: &str, cum: &str) -> Value {
    json!({"orderId": id, "orderLinkId": format!("ak-{id}"), "symbol": "BTCUSDT", "price": "20000",
        "qty": "0.001", "side": "Buy", "isLeverage": "0", "orderStatus": status, "avgPrice": "",
        "leavesQty": "0.001", "cumExecQty": cum, "cumExecValue": "0", "cumExecFee": "0",
        "timeInForce": "PostOnly", "orderType": "Limit", "stopOrderType": "", "triggerPrice": "0",
        "reduceOnly": false, "createdTime": "1690276361325", "updatedTime": "1690276377868"})
}

#[tokio::test]
async fn open_orders_follow_the_cursor() {
    let s = ReplayServer::start(vec![
        server_time(),
        Recording::json(
            "GET",
            "/v5/order/realtime",
            200,
            ok(json!({"category": "spot", "nextPageCursor": "page2",
                "list": [order_json("1", "New", "0")]})),
        ),
        Recording::json(
            "GET",
            "/v5/order/realtime",
            200,
            ok(json!({"category": "spot", "nextPageCursor": "",
                "list": [order_json("2", "PartiallyFilled", "0.0004")]})),
        ),
    ])
    .await;
    let orders = bybit(&s)
        .query_open_orders(&Symbol::new("BTCUSDT"))
        .await
        .unwrap();
    assert_eq!(orders.len(), 2);
    assert_eq!(orders[0].status, OrderStatus::New);
    assert_eq!(
        orders[0].kind,
        OrderKind::Limit {
            price: Price::new(dec!(20000)),
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        }
    );
    assert_eq!(
        (orders[1].status, orders[1].executed_quantity.get()),
        (OrderStatus::PartiallyFilled, dec!(0.0004))
    );
    let requests = s.requests();
    assert_eq!(requests[1].query_param("cursor"), None);
    assert_eq!(requests[2].query_param("cursor").as_deref(), Some("page2"));
    for r in &requests[1..] {
        verify_signature(r);
    }
}

#[tokio::test]
async fn submit_cancel_and_cancel_all() {
    let s = ReplayServer::start(vec![
        server_time(),
        Recording::json(
            "POST",
            "/v5/order/create",
            200,
            ok(json!({"orderId": "1321003749386327552", "orderLinkId": "ak-1"})),
        ),
        Recording::json(
            "POST",
            "/v5/order/cancel",
            200,
            ok(json!({"orderId": "1321003749386327552", "orderLinkId": "ak-1"})),
        ),
        Recording::json(
            "POST",
            "/v5/order/cancel-all",
            200,
            ok(
                json!({"list": [{"orderId": "1616024329462743808", "orderLinkId": "x"},
                {"orderId": "1616024287544869632", "orderLinkId": "y"}], "success": "1"}),
            ),
        ),
    ])
    .await;
    let ex = bybit(&s);
    let mut submit = SubmitOrder::new(
        Symbol::new("BTCUSDT"),
        Side::Buy,
        OrderKind::Limit {
            price: Price::new(dec!(20000.00)),
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        },
        Quantity::new(dec!(0.001)),
    );
    submit.client_order_id = Some(ClientOrderId::new("ak-1"));
    let order = ex.submit_order(&submit).await.unwrap();
    assert_eq!(order.order_id.as_str(), "1321003749386327552");
    assert_eq!(order.status, OrderStatus::New);
    assert_eq!(order.created_at.as_millis(), SERVER_TIME);

    ex.cancel_order(&Symbol::new("BTCUSDT"), &order.order_id)
        .await
        .unwrap();
    let canceled = ex.cancel_all_orders(&Symbol::new("BTCUSDT")).await.unwrap();
    assert_eq!(
        canceled.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
        ["1616024329462743808", "1616024287544869632"]
    );

    let requests = s.requests();
    let body: Value = serde_json::from_str(&verify_signature(&requests[1])).unwrap();
    assert_eq!(
        body,
        json!({"category": "spot", "symbol": "BTCUSDT", "side": "Buy", "qty": "0.001",
            "orderType": "Limit", "price": "20000", "timeInForce": "PostOnly", "orderLinkId": "ak-1"})
    );
    let body: Value = serde_json::from_str(&verify_signature(&requests[2])).unwrap();
    assert_eq!(
        body,
        json!({"category": "spot", "symbol": "BTCUSDT", "orderId": "1321003749386327552"})
    );
    let body: Value = serde_json::from_str(&verify_signature(&requests[3])).unwrap();
    assert_eq!(body, json!({"category": "spot", "symbol": "BTCUSDT"}));
    assert!(s.remaining().is_empty());
}

#[tokio::test]
async fn errors_map_by_ret_code_and_status() {
    let s = ReplayServer::start(vec![
        server_time(),
        Recording::json(
            "POST",
            "/v5/order/create",
            200,
            json!({"retCode": 170131, "retMsg": "Insufficient balance.", "result": {}, "time": 1}),
        ),
        Recording::json(
            "POST",
            "/v5/order/cancel",
            200,
            json!({"retCode": 10004, "retMsg": "error sign!", "result": {}, "time": 1}),
        ),
        Recording::json("GET", "/v5/account/wallet-balance", 401, Value::Null),
        Recording::json(
            "GET",
            "/v5/market/kline",
            200,
            json!({"retCode": 10001, "retMsg": "Not supported symbols", "result": {}, "time": 1}),
        ),
    ])
    .await;
    let ex = bybit(&s);
    let submit = SubmitOrder::new(
        Symbol::new("BTCUSDT"),
        Side::Buy,
        OrderKind::Market,
        Quantity::new(dec!(1)),
    );
    assert!(matches!(
        ex.submit_order(&submit).await,
        Err(ExchangeError::Rejected {
            code: Some(170131),
            ..
        })
    ));
    assert!(matches!(
        ex.cancel_order(&Symbol::new("BTCUSDT"), &"1".into()).await,
        Err(ExchangeError::Auth(_))
    ));
    assert!(matches!(
        ex.query_balances().await,
        Err(ExchangeError::Auth(_))
    ));
    assert!(matches!(
        ex.query_klines(
            &Symbol::new("NOPEUSDT"),
            Interval::M1,
            KLineQuery::default()
        )
        .await,
        Err(ExchangeError::Rejected {
            code: Some(10001),
            ..
        })
    ));
}

#[tokio::test]
async fn only_spot_and_conditional_orders_are_refused() {
    for market_type in [
        MarketType::Margin { isolated: false },
        MarketType::UsdtFutures,
    ] {
        assert!(matches!(
            Bybit::new(BybitConfig::new(market_type, None)),
            Err(ExchangeError::Unsupported(_))
        ));
    }
    // Refused before any request: the server has nothing recorded.
    let s = ReplayServer::start(vec![]).await;
    let stop = SubmitOrder::new(
        Symbol::new("BTCUSDT"),
        Side::Sell,
        OrderKind::StopMarket {
            stop_price: Price::new(dec!(1)),
        },
        Quantity::new(dec!(1)),
    );
    assert!(matches!(
        bybit(&s).submit_order(&stop).await,
        Err(ExchangeError::Unsupported(_))
    ));
    assert!(s.requests().is_empty());
}
