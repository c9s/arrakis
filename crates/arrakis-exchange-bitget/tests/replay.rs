//! The Bitget adapter against bbgo's recorded v2 response bodies, served
//! locally: request building, signing headers and response parsing,
//! without the network.

use arrakis_exchange::auth::hmac_sha256_base64;
use arrakis_exchange::{Credentials, KLineQuery, prelude::*};
use arrakis_exchange_bitget::{Bitget, BitgetConfig};
use arrakis_testkit::{ReceivedRequest, Recording, ReplayServer};
use arrakis_types::{
    Currency, ExchangeError, Interval, MarketType, OrderKind, OrderStatus, Price, Quantity, Side,
    SubmitOrder, Symbol, TimeInForce, Timestamp,
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

const SECRET: &str = "test-secret";
const PASSPHRASE: &str = "test-passphrase";

fn fixture(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn ok(method: &str, path: &str, body: &str) -> Recording {
    Recording::json(method, path, 200, fixture(body))
}

/// The server time request every signed session makes first.
fn server_time() -> Recording {
    Recording::json(
        "GET",
        "/api/v2/public/time",
        200,
        json!({"code": "00000", "msg": "success", "requestTime": 1,
               "data": {"serverTime": Timestamp::now().as_millis().to_string()}}),
    )
}

async fn bitget(recordings: Vec<Recording>) -> (Bitget, ReplayServer) {
    let server = ReplayServer::start(recordings).await;
    let mut config = BitgetConfig::new(
        MarketType::Spot,
        Some(Credentials::new("test-key", SECRET)),
        Some(PASSPHRASE.into()),
    );
    config.rest_url = server.base_url().to_owned();
    (Bitget::new(config).unwrap(), server)
}

/// Checks a signed request the way Bitget does.
fn verify_signature(r: &ReceivedRequest) {
    assert_eq!(r.header("access-key"), Some("test-key"));
    assert_eq!(r.header("access-passphrase"), Some(PASSPHRASE));
    let timestamp = r.header("access-timestamp").expect("timestamp header");
    let ms: i64 = timestamp.parse().unwrap();
    assert!(
        (Timestamp::now().as_millis() - ms).abs() < 60_000,
        "timestamp in ms"
    );
    let path = if r.query.is_empty() {
        r.path.clone()
    } else {
        format!("{}?{}", r.path, r.query)
    };
    assert_eq!(
        r.header("access-sign"),
        Some(
            hmac_sha256_base64(SECRET, &format!("{timestamp}{}{path}{}", r.method, r.body))
                .as_str()
        ),
        "signature over timestamp, method, path, query and body"
    );
}

fn signed_request(server: &ReplayServer, path: &str) -> ReceivedRequest {
    let r = server
        .requests()
        .into_iter()
        .find(|r| r.path == path)
        .unwrap_or_else(|| panic!("no request to {path}"));
    verify_signature(&r);
    r
}

#[tokio::test]
async fn markets_keep_online_symbols() {
    let (ex, _s) = bitget(vec![ok(
        "GET",
        "/api/v2/spot/public/symbols",
        include_str!("testdata/get_symbols_request.json"),
    )])
    .await;
    let markets = ex.query_markets().await.unwrap();
    // BTCUSDT is `gray` and SPONGEUSDT `offline` in the recording.
    assert_eq!(markets.len(), 1);
    let eth = &markets[0];
    assert_eq!(eth.symbol, Symbol::new("ETHUSDT"));
    assert_eq!(eth.local_symbol, "ETHUSDT");
    assert_eq!(
        (eth.base_currency.as_str(), eth.quote_currency.as_str()),
        ("ETH", "USDT")
    );
    assert_eq!(eth.tick_size.get(), dec!(0.01));
    assert_eq!(eth.step_size.get(), dec!(0.0001));
    assert_eq!(eth.min_quantity.get(), dec!(0.0001));
    assert_eq!(eth.max_quantity.get(), dec!(10000000000));
    assert_eq!(eth.min_notional.get(), dec!(5));
}

#[tokio::test]
async fn klines() {
    let (ex, s) = bitget(vec![ok(
        "GET",
        "/api/v2/spot/market/candles",
        include_str!("testdata/get_k_line_request.json"),
    )])
    .await;
    let symbol = Symbol::new("BTCUSDT");
    let klines = ex
        .query_klines(
            &symbol,
            Interval::H4,
            KLineQuery {
                limit: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(klines.len(), 2);
    let k = &klines[0];
    assert_eq!(k.start_time.as_millis(), 1709352000000);
    assert_eq!(k.end_time.as_millis(), 1709352000000 + 4 * 3_600_000 - 1);
    assert_eq!(
        (k.open.get(), k.high.get(), k.low.get(), k.close.get()),
        (dec!(62308.42), dec!(62308.43), dec!(61760), dec!(62014.17))
    );
    assert_eq!(k.volume.get(), dec!(987.377637));
    assert_eq!(k.quote_volume.get(), dec!(61283110.57046518));
    assert!(k.closed);
    let sent = &s.requests()[0];
    assert_eq!(sent.query_param("symbol").as_deref(), Some("BTCUSDT"));
    assert_eq!(sent.query_param("granularity").as_deref(), Some("4h"));
    assert_eq!(sent.query_param("limit").as_deref(), Some("2"));
    assert_eq!(sent.query_param("startTime"), None);
}

/// Some markets (tokenized stocks) get no candle for a minute without
/// trades; the adapter fills it flat at the previous close. Rows as Bitget
/// sent them for RRICOYUSDT (newest first is not guaranteed).
#[tokio::test]
async fn klines_without_trades_are_filled_flat() {
    let body = r#"{"code":"00000","msg":"success","requestTime":1,"data":[
        ["1798036200000","10.45","10.46","10.44","10.45","2","20.9","20.9"],
        ["1798036020000","10.40","10.41","10.40","10.41","1","10.41","10.41"]]}"#;
    let (ex, _s) = bitget(vec![ok("GET", "/api/v2/spot/market/candles", body)]).await;
    let klines = ex
        .query_klines(
            &Symbol::new("RRICOYUSDT"),
            Interval::M1,
            KLineQuery {
                limit: Some(10),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let starts: Vec<i64> = klines.iter().map(|k| k.start_time.as_millis()).collect();
    assert_eq!(
        starts,
        vec![1798036020000, 1798036080000, 1798036140000, 1798036200000]
    );
    let flat = &klines[1];
    assert_eq!(
        (flat.open.get(), flat.close.get(), flat.volume.get()),
        (dec!(10.41), dec!(10.41), dec!(0))
    );
    assert!(klines.iter().all(|k| k.closed));
}

#[tokio::test]
async fn balances_are_signed_and_include_frozen() {
    let (ex, s) = bitget(vec![
        server_time(),
        ok(
            "GET",
            "/api/v2/spot/account/assets",
            include_str!("testdata/get_account_assets_request.json"),
        ),
    ])
    .await;
    let balances = ex.query_balances().await.unwrap();
    let usdt = &balances[&Currency::new("USDT")];
    assert_eq!(
        (usdt.available, usdt.locked),
        (dec!(0.68360342), dec!(9.08096000))
    );
    assert_eq!(balances[&Currency::new("BTC")].available, dec!(0.00000690));
    let r = signed_request(&s, "/api/v2/spot/account/assets");
    assert_eq!(
        (r.method.as_str(), r.query.as_str()),
        ("GET", "assetType=hold_only")
    );
}

#[tokio::test]
async fn open_orders_of_each_type() {
    let (ex, s) = bitget(vec![
        server_time(),
        ok(
            "GET",
            "/api/v2/spot/trade/unfilled-orders",
            include_str!("testdata/get_unfilled_orders_request_limit_order.json"),
        ),
        ok(
            "GET",
            "/api/v2/spot/trade/unfilled-orders",
            include_str!("testdata/get_unfilled_orders_request_market_sell_order.json"),
        ),
        ok(
            "GET",
            "/api/v2/spot/trade/unfilled-orders",
            include_str!("testdata/get_unfilled_orders_request_market_buy_order.json"),
        ),
    ])
    .await;
    let symbol = Symbol::new("BTCUSDT");

    let limit = ex.query_open_orders(&symbol).await.unwrap();
    let [o] = limit.as_slice() else {
        panic!("{limit:?}")
    };
    assert_eq!(o.order_id.as_str(), "1148903850645331968");
    assert_eq!(
        o.client_order_id.as_ref().map(|c| c.as_str()),
        Some("684a79df-f931-474f-a9a5-f1deab1cd770")
    );
    assert_eq!((o.side, o.status), (Side::Buy, OrderStatus::New));
    assert_eq!(
        o.kind,
        OrderKind::Limit {
            price: Price::new(dec!(66000)),
            time_in_force: TimeInForce::Gtc,
            post_only: false
        }
    );
    assert_eq!(
        (o.quantity.get(), o.executed_quantity.get()),
        (dec!(0.00009), dec!(0))
    );
    assert_eq!(o.created_at.as_millis(), 1709645944272);

    let sell = ex.query_open_orders(&symbol).await.unwrap();
    assert_eq!(
        (sell[0].kind, sell[0].side),
        (OrderKind::Market, Side::Sell)
    );
    assert_eq!(sell[0].quantity.get(), dec!(0.00009));

    // A market buy's size is 6 USDT; nothing executed yet, so no base quantity.
    let buy = ex.query_open_orders(&symbol).await.unwrap();
    assert_eq!((buy[0].kind, buy[0].side), (OrderKind::Market, Side::Buy));
    assert_eq!(buy[0].quantity.get(), dec!(0));

    let r = signed_request(&s, "/api/v2/spot/trade/unfilled-orders");
    assert_eq!(r.query_param("symbol").as_deref(), Some("BTCUSDT"));
    assert_eq!(r.query_param("limit").as_deref(), Some("100"));
}

#[tokio::test]
async fn submit_and_cancel() {
    let (ex, s) = bitget(vec![
        server_time(),
        ok(
            "POST",
            "/api/v2/spot/trade/place-order",
            include_str!("testdata/place_order_request.json"),
        ),
        ok(
            "POST",
            "/api/v2/spot/trade/cancel-order",
            include_str!("testdata/cancel_order_request.json"),
        ),
    ])
    .await;
    let order = SubmitOrder::limit(
        Symbol::new("BTCUSDT"),
        Side::Buy,
        Price::new(dec!(66000)),
        Quantity::new(dec!(0.00009)),
    )
    .with_client_order_id("684a79df-f931-474f-a9a5-f1deab1cd770".into());
    let placed = ex.submit_order(&order).await.unwrap();
    assert_eq!(placed.order_id.as_str(), "1148903850645331968");
    assert_eq!(placed.status, OrderStatus::New);
    assert_eq!(placed.client_order_id, order.client_order_id);
    assert_eq!(placed.kind, order.kind);

    ex.cancel_order(&order.symbol, &placed.order_id)
        .await
        .unwrap();

    let post = signed_request(&s, "/api/v2/spot/trade/place-order");
    assert_eq!(post.header("content-type"), Some("application/json"));
    let body: Value = serde_json::from_str(&post.body).unwrap();
    assert_eq!(
        body,
        json!({"symbol": "BTCUSDT", "side": "buy", "orderType": "limit", "force": "gtc",
               "price": "66000", "size": "0.00009",
               "clientOid": "684a79df-f931-474f-a9a5-f1deab1cd770"})
    );
    let cancel = signed_request(&s, "/api/v2/spot/trade/cancel-order");
    let body: Value = serde_json::from_str(&cancel.body).unwrap();
    assert_eq!(
        body,
        json!({"symbol": "BTCUSDT", "orderId": "1148903850645331968"})
    );
}

#[tokio::test]
async fn cancel_all_lists_then_batch_cancels() {
    let (ex, s) = bitget(vec![
        server_time(),
        ok(
            "GET",
            "/api/v2/spot/trade/unfilled-orders",
            include_str!("testdata/get_unfilled_orders_request_limit_order.json"),
        ),
        // Shape from Bitget's batch-cancel-order documentation.
        Recording::json(
            "POST",
            "/api/v2/spot/trade/batch-cancel-order",
            200,
            json!({"code": "00000", "msg": "success", "requestTime": 1,
                   "data": {"successList": [{"orderId": "1148903850645331968", "clientOid": "x"}],
                            "failureList": []}}),
        ),
    ])
    .await;
    let canceled = ex.cancel_all_orders(&Symbol::new("BTCUSDT")).await.unwrap();
    assert_eq!(canceled.len(), 1);
    assert_eq!(canceled[0].as_str(), "1148903850645331968");
    let r = signed_request(&s, "/api/v2/spot/trade/batch-cancel-order");
    let body: Value = serde_json::from_str(&r.body).unwrap();
    assert_eq!(body["symbol"], "BTCUSDT");
    assert_eq!(
        body["orderList"],
        json!([{"symbol": "BTCUSDT", "orderId": "1148903850645331968"}])
    );
}

#[tokio::test]
async fn errors_carry_bitget_codes() {
    let (ex, _s) = bitget(vec![
        server_time(),
        Recording::json(
            "GET",
            "/api/v2/spot/account/assets",
            400,
            fixture(include_str!("testdata/request_error.json")),
        ),
        Recording::json(
            "POST",
            "/api/v2/spot/trade/place-order",
            400,
            json!({"code": "43012", "msg": "Insufficient balance", "requestTime": 1, "data": null}),
        ),
        Recording::json(
            "GET",
            "/api/v2/spot/trade/unfilled-orders",
            429,
            json!({"code": "429", "msg": "Too Many Requests", "requestTime": 1, "data": null}),
        ),
    ])
    .await;
    // 40018 "Invalid IP": the key is refused.
    assert!(
        matches!(ex.query_balances().await, Err(ExchangeError::Auth(m)) if m.contains("Invalid IP"))
    );
    let order = SubmitOrder::limit(
        Symbol::new("BTCUSDT"),
        Side::Sell,
        Price::new(dec!(70000)),
        Quantity::new(dec!(1)),
    );
    assert!(matches!(
        ex.submit_order(&order).await,
        Err(ExchangeError::Rejected {
            code: Some(43012),
            ..
        })
    ));
    assert!(matches!(
        ex.query_open_orders(&order.symbol).await,
        Err(ExchangeError::RateLimited { .. })
    ));
}

#[tokio::test]
async fn refused_configurations() {
    let margin = BitgetConfig::new(MarketType::Margin { isolated: false }, None, None);
    assert!(matches!(
        Bitget::new(margin),
        Err(ExchangeError::Unsupported(_))
    ));
    let futures = BitgetConfig::new(MarketType::UsdtFutures, None, None);
    assert!(matches!(
        Bitget::new(futures),
        Err(ExchangeError::Unsupported(_))
    ));
    let no_passphrase = BitgetConfig::new(MarketType::Spot, Some(Credentials::new("k", "s")), None);
    assert!(matches!(
        Bitget::new(no_passphrase),
        Err(ExchangeError::Auth(_))
    ));
    let debug = format!(
        "{:?}",
        BitgetConfig::new(
            MarketType::Spot,
            Some(Credentials::new("key1234", "s3cr3t")),
            Some("phrase".into())
        )
    );
    assert!(
        !debug.contains("s3cr3t") && !debug.contains("phrase\""),
        "{debug}"
    );

    // Without credentials, private calls fail before sending anything.
    let (ex, s) = {
        let server = ReplayServer::start(vec![]).await;
        let mut config = BitgetConfig::new(MarketType::Spot, None, None);
        config.rest_url = server.base_url().to_owned();
        (Bitget::new(config).unwrap(), server)
    };
    assert!(matches!(
        ex.query_balances().await,
        Err(ExchangeError::Auth(_))
    ));
    assert!(s.requests().is_empty());
}
