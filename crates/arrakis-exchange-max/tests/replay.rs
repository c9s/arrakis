//! The MAX adapter against recorded API exchanges (bbgo testdata), served
//! locally: request building, signing headers and response parsing,
//! without the network.

use arrakis_exchange::auth::{base64_decode, hmac_sha256_hex};
use arrakis_exchange::{Credentials, ExchangeApi, KLineQuery};
use arrakis_exchange_max::{Max, MaxConfig};
use arrakis_testkit::{Recording, ReplayServer};
use arrakis_types::{
    Currency, ExchangeError, Interval, MarketType, OrderKind, OrderStatus, Price, Quantity, Side,
    SubmitOrder, Symbol,
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

const SECRET: &str = "test-secret";

fn max(server: &ReplayServer, market_type: MarketType) -> Max {
    let mut config = MaxConfig::new(market_type, Some(Credentials::new("test-key", SECRET)));
    config.rest_url = server.base_url().to_owned();
    Max::new(config).unwrap()
}

/// Checks a signed request the way MAX does, and returns the signed payload.
fn verify_signature(request: &arrakis_testkit::ReceivedRequest) -> Value {
    assert_eq!(request.header("x-max-accesskey"), Some("test-key"));
    let payload = request.header("x-max-payload").expect("payload header");
    let signature = request.header("x-max-signature").expect("signature header");
    assert_eq!(
        signature,
        hmac_sha256_hex(SECRET, payload),
        "signature over the payload"
    );
    let decoded: Value = serde_json::from_slice(&base64_decode(payload).unwrap()).unwrap();
    assert_eq!(
        decoded["path"],
        request.path.as_str(),
        "payload names the path"
    );
    assert_eq!(
        decoded["nonce"].as_i64().unwrap().to_string(),
        request.query_param("nonce").unwrap(),
        "query and payload carry the same nonce"
    );
    decoded
}

/// The server time request every signed session makes first.
fn server_time() -> Recording {
    Recording::json(
        "GET",
        "/api/v3/timestamp",
        200,
        json!({"timestamp": 1_796_183_491}),
    )
}

async fn server(recording: &str, extra: Vec<Recording>) -> ReplayServer {
    let mut recordings = arrakis_testkit::parse_bbgo(recording).unwrap();
    recordings.extend(extra);
    ReplayServer::start(recordings).await
}

#[tokio::test]
async fn markets_from_the_public_api() {
    let s = server(include_str!("testdata/TestPublicAPI.json"), vec![]).await;
    let markets = max(&s, MarketType::Spot).query_markets().await.unwrap();
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDT")
        .expect("btcusdt");
    assert_eq!(btc.local_symbol, "btcusdt");
    assert_eq!(btc.base_currency, Currency::new("BTC"));
    assert_eq!(btc.quote_currency, Currency::new("USDT"));
    assert!(btc.tick_size.get() > dec!(0) && btc.step_size.get() > dec!(0));
    assert!(btc.min_notional.get() > dec!(0));

    // Margin sessions only see M-wallet markets.
    let s = server(include_str!("testdata/TestPublicAPI.json"), vec![]).await;
    let margin = max(&s, MarketType::Margin { isolated: false })
        .query_markets()
        .await
        .unwrap();
    assert!(
        !margin.is_empty() && margin.len() < markets.len(),
        "{} of {}",
        margin.len(),
        markets.len()
    );
}

#[tokio::test]
async fn klines_parse_float_rows() {
    let s = server(
        include_str!("testdata/TestExchange_QueryKLines.json"),
        vec![],
    )
    .await;
    let symbol = Symbol::new("BTCUSDT");
    let klines = max(&s, MarketType::Spot)
        .query_klines(
            &symbol,
            Interval::H1,
            KLineQuery {
                limit: Some(100),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!klines.is_empty());
    assert_eq!(klines[0].open, Price::new(dec!(81055.54)));
    assert_eq!(klines[0].low, Price::new(dec!(78527.92)));
    assert!(klines.windows(2).all(|w| w[0].start_time < w[1].start_time));
    let sent = &s.requests()[0];
    assert_eq!(sent.query_param("market").as_deref(), Some("btcusdt"));
    assert_eq!(sent.query_param("period").as_deref(), Some("60"));
}

#[tokio::test]
async fn balances_are_signed_and_non_zero() {
    let s = server(
        include_str!("testdata/TestExchange_QueryAccount.json"),
        vec![server_time()],
    )
    .await;
    let balances = max(&s, MarketType::Spot).query_balances().await.unwrap();
    assert_eq!(
        balances[&Currency::new("BTC")].available,
        dec!(1008.71936902)
    );
    assert!(balances.values().all(|b| !b.total().is_zero()));
    let request = s
        .requests()
        .into_iter()
        .find(|r| r.path == "/api/v3/wallet/spot/accounts")
        .unwrap();
    verify_signature(&request);
}

#[tokio::test]
async fn open_orders() {
    let s = server(
        include_str!("testdata/TestAccountAPI.json"),
        vec![server_time()],
    )
    .await;
    let orders = max(&s, MarketType::Spot)
        .query_open_orders(&Symbol::new("ETHBTC"))
        .await
        .unwrap();
    assert!(!orders.is_empty());
    let o = &orders[0];
    assert_eq!(o.symbol, Symbol::new("ETHBTC"));
    assert_eq!(o.side, Side::Buy);
    assert_eq!(o.status, OrderStatus::New);
    assert!(matches!(
        o.kind,
        OrderKind::Limit {
            post_only: false,
            ..
        }
    ));
    assert!(o.client_order_id.is_some());
    let request = s
        .requests()
        .into_iter()
        .find(|r| r.path.ends_with("/orders/open"))
        .unwrap();
    let signed = verify_signature(&request);
    assert_eq!(signed["market"], "ethbtc");
}

#[tokio::test]
async fn submit_and_cancel() {
    let s = server(
        include_str!("testdata/TestOrderAPI.json"),
        vec![server_time()],
    )
    .await;
    let ex = max(&s, MarketType::Spot);
    let order = SubmitOrder::limit(
        Symbol::new("BTCUSDT"),
        Side::Buy,
        Price::new(dec!(47521.32)),
        Quantity::new(dec!(0.000081)),
    )
    .with_client_order_id("bbgo-test-1796183521659809000".into());
    let placed = ex.submit_order(&order).await.unwrap();
    assert_eq!(placed.order_id.as_str(), "2539805527");
    assert_eq!(placed.status, OrderStatus::New);
    assert_eq!(placed.client_order_id, order.client_order_id);
    ex.cancel_order(&order.symbol, &placed.order_id)
        .await
        .unwrap();

    let requests = s.requests();
    let post = requests.iter().find(|r| r.method == "POST").unwrap();
    let signed = verify_signature(post);
    let body: Value = serde_json::from_str(&post.body).unwrap();
    for (key, value) in [
        ("market", "btcusdt"),
        ("side", "buy"),
        ("ord_type", "limit"),
        ("price", "47521.32"),
        ("volume", "0.000081"),
    ] {
        assert_eq!(body[key], value, "body {key}");
        assert_eq!(signed[key], value, "signed {key}");
    }
    assert_eq!(body["nonce"], signed["nonce"]);
    let delete = requests.iter().find(|r| r.method == "DELETE").unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&delete.body).unwrap()["id"],
        "2539805527"
    );
    verify_signature(delete);
}

#[tokio::test]
async fn cancel_all_returns_the_canceled_ids() {
    let s = server(
        include_str!("testdata/TestCancelWalletOrderAllAPI.json"),
        vec![server_time()],
    )
    .await;
    let ids = max(&s, MarketType::Spot)
        .cancel_all_orders(&Symbol::new("BTCUSDT"))
        .await
        .unwrap();
    assert_eq!(
        ids.iter().map(|i| i.as_str()).collect::<Vec<_>>(),
        ["2539805514"]
    );
}

#[tokio::test]
async fn errors_and_nonce_retry() {
    // A reused nonce is retried with a fresh one; the next error is final.
    let s = ReplayServer::start(vec![
        server_time(),
        Recording::json(
            "POST",
            "/api/v3/wallet/m/order",
            400,
            json!({"error": {"code": 2006, "message": "nonce used"}}),
        ),
        Recording::json(
            "POST",
            "/api/v3/wallet/m/order",
            400,
            json!({"error": {"code": 2016, "message": "amount too small"}}),
        ),
    ])
    .await;
    let order = SubmitOrder::market(
        Symbol::new("BTCUSDT"),
        Side::Buy,
        Quantity::new(dec!(0.00001)),
    );
    let err = max(&s, MarketType::Margin { isolated: false })
        .submit_order(&order)
        .await
        .unwrap_err();
    assert_eq!(
        err,
        ExchangeError::Rejected {
            code: Some(2016),
            message: "amount too small".into()
        }
    );
    let nonces: Vec<_> = s
        .requests()
        .iter()
        .filter_map(|r| r.query_param("nonce"))
        .collect();
    assert_eq!(nonces.len(), 2);
    assert_ne!(nonces[0], nonces[1], "the retry uses a fresh nonce");

    let s = ReplayServer::start(vec![
        server_time(),
        Recording::json(
            "GET",
            "/api/v3/wallet/spot/accounts",
            401,
            json!({"error": {"code": 2005, "message": "signature is incorrect"}}),
        ),
    ])
    .await;
    assert!(matches!(
        max(&s, MarketType::Spot).query_balances().await,
        Err(ExchangeError::Auth(_))
    ));
}
