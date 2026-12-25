//! The Backpack adapter against recorded API exchanges (bbgo testdata) and
//! hand-written error cases, served locally: request building, ED25519
//! signatures and response parsing, without the network.

use std::collections::BTreeMap;

use arrakis_exchange::auth::{base64_decode, base64_encode};
use arrakis_exchange::{Credentials, KLineQuery, prelude::*};
use arrakis_exchange_backpack::{Backpack, BackpackConfig};
use arrakis_testkit::{ReceivedRequest, Recording, ReplayServer};
use arrakis_types::{
    ClientOrderId, Currency, ExchangeError, Interval, MarketType, OrderKind, OrderStatus, Price,
    Quantity, Side, SubmitOrder, Symbol, TimeInForce, Timestamp,
};
use ed25519_dalek::{Signature, SigningKey, Verifier, VerifyingKey};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

const SEED: [u8; 32] = [7; 32];
/// Server time the replayed `/api/v1/time` reports (the recording's day).
const SERVER_MS: i64 = 1_788_332_789_000;

fn credentials() -> Credentials {
    let key = SigningKey::from_bytes(&SEED);
    Credentials::new(
        base64_encode(key.verifying_key().to_bytes()),
        base64_encode(SEED),
    )
}

fn backpack(server: &ReplayServer) -> Backpack {
    let mut config = BackpackConfig::new(MarketType::Spot, Some(credentials()));
    config.rest_url = server.base_url().to_owned();
    Backpack::new(config).unwrap()
}

fn server_time() -> Recording {
    Recording {
        method: "GET".into(),
        path: "/api/v1/time".into(),
        status: 200,
        content_type: "text/plain".into(),
        body: SERVER_MS.to_string(),
        headers: Vec::new(),
    }
}

async fn server(recording: &str, extra: Vec<Recording>) -> ReplayServer {
    let mut recordings = arrakis_testkit::parse_bbgo(recording).unwrap();
    recordings.extend(extra);
    ReplayServer::start(recordings).await
}

fn plain(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Checks a request the way Backpack does: rebuilds the signing string from
/// what was sent and verifies the signature with the API key.
fn verify(request: &ReceivedRequest, instruction: &str) {
    let params: BTreeMap<String, String> = if request.method == "GET" {
        request
            .query
            .split('&')
            .filter_map(|kv| kv.split_once('='))
            .map(|(k, _)| (k.to_owned(), request.query_param(k).unwrap()))
            .collect()
    } else {
        let body: Value = serde_json::from_str(&request.body).expect("JSON body");
        body.as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), plain(v)))
            .collect()
    };
    let timestamp = request.header("x-timestamp").expect("timestamp");
    let window = request.header("x-window").expect("window");
    let mut message = format!("instruction={instruction}");
    for (k, v) in &params {
        message.push_str(&format!("&{k}={v}"));
    }
    message.push_str(&format!("&timestamp={timestamp}&window={window}"));

    let key: [u8; 32] = base64_decode(request.header("x-api-key").expect("api key"))
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(
        key,
        SigningKey::from_bytes(&SEED).verifying_key().to_bytes()
    );
    let signature: [u8; 64] = base64_decode(request.header("x-signature").expect("signature"))
        .unwrap()
        .try_into()
        .unwrap();
    VerifyingKey::from_bytes(&key)
        .unwrap()
        .verify(message.as_bytes(), &Signature::from_bytes(&signature))
        .unwrap_or_else(|_| panic!("signature does not verify over {message:?}"));
    // Signed on the server's clock, not ours.
    let skew = timestamp.parse::<i64>().unwrap() - SERVER_MS;
    assert!(
        (-1_000..30_000).contains(&skew),
        "timestamp {timestamp} is {skew} ms off the server clock"
    );
    assert_eq!(window, "5000");
}

fn find<'a>(requests: &'a [ReceivedRequest], method: &str, path: &str) -> &'a ReceivedRequest {
    requests
        .iter()
        .find(|r| r.method == method && r.path == path)
        .unwrap_or_else(|| panic!("no {method} {path}"))
}

#[tokio::test]
async fn markets_from_the_recording() {
    let s = server(
        include_str!("testdata/TestExchange_marketDataApis.json"),
        vec![],
    )
    .await;
    let markets = backpack(&s).query_markets().await.unwrap();
    assert_eq!(markets.len(), 56, "open spot markets only");
    let sol = markets
        .iter()
        .find(|m| m.symbol.as_str() == "SOLUSDC")
        .expect("SOLUSDC");
    assert_eq!(sol.local_symbol, "SOL_USDC");
    assert_eq!(
        (sol.base_currency.as_str(), sol.quote_currency.as_str()),
        ("SOL", "USDC")
    );
    assert_eq!(
        (
            sol.tick_size.get(),
            sol.step_size.get(),
            sol.min_quantity.get()
        ),
        (dec!(0.01), dec!(0.01), dec!(0.01))
    );
    let usdt = markets
        .iter()
        .find(|m| m.symbol.as_str() == "USDTUSDC")
        .unwrap();
    assert_eq!(
        (
            usdt.tick_size.get(),
            usdt.min_price.get(),
            usdt.step_size.get()
        ),
        (dec!(0.0001), dec!(0.1), dec!(1))
    );
    assert!(
        markets.iter().all(|m| m.local_symbol != "HNT_USDC"),
        "closed books are left out"
    );
    assert_eq!(
        s.requests()[0].query_param("marketType").as_deref(),
        Some("SPOT")
    );
}

#[tokio::test]
async fn klines_page_forward_from_the_start() {
    let s = server(
        include_str!("testdata/TestExchange_marketDataApis.json"),
        vec![],
    )
    .await;
    let start = Timestamp::from_millis(1_788_332_170_000);
    let klines = backpack(&s)
        .query_klines(
            &Symbol::new("SOLUSDC"),
            Interval::M1,
            KLineQuery {
                start: Some(start),
                end: None,
                limit: Some(10),
            },
        )
        .await
        .unwrap();
    assert_eq!(klines.len(), 10);
    let first = &klines[0];
    assert_eq!(
        first.start_time.as_millis(),
        1_788_332_160_000,
        "2026-09-02 06:56:00 UTC"
    );
    assert_eq!(first.end_time.as_millis(), 1_788_332_219_999);
    assert_eq!(
        (first.open.get(), first.close.get(), first.trade_count),
        (dec!(99.88), dec!(99.95), 8)
    );
    assert_eq!(first.quote_volume.get(), dec!(2790.2136));
    assert!(klines.iter().all(|k| k.closed));
    assert!(klines.windows(2).all(|w| w[0].start_time < w[1].start_time));

    let requests = s.requests();
    let sent = find(&requests, "GET", "/api/v1/klines");
    assert_eq!(sent.query_param("symbol").as_deref(), Some("SOL_USDC"));
    assert_eq!(sent.query_param("interval").as_deref(), Some("1m"));
    assert_eq!(
        sent.query_param("startTime").as_deref(),
        Some("1788332170"),
        "seconds"
    );
    assert_eq!(
        sent.query_param("endTime").as_deref(),
        Some("1788332770"),
        "start + 10 minutes"
    );
}

#[tokio::test]
async fn balances_are_signed() {
    let s = server(
        include_str!("testdata/TestExchange_accountApis.json"),
        vec![server_time()],
    )
    .await;
    let balances = backpack(&s).query_balances().await.unwrap();
    let usdt = &balances[&Currency::new("USDT")];
    assert_eq!((usdt.available, usdt.locked), (dec!(30), dec!(0)));
    let requests = s.requests();
    verify(find(&requests, "GET", "/api/v1/capital"), "balanceQuery");
}

#[tokio::test]
async fn place_list_and_cancel_an_order() {
    let s = server(
        include_str!("testdata/TestExchange_orderApis.json"),
        vec![server_time()],
    )
    .await;
    let ex = backpack(&s);
    let symbol = Symbol::new("USDTUSDC");
    let engine_id = ClientOrderId::new("akmf3k2-1");
    let order = SubmitOrder::new(
        symbol.clone(),
        Side::Sell,
        OrderKind::Limit {
            price: Price::new(dec!(1.0076)),
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        },
        Quantity::new(dec!(20)),
    )
    .with_client_order_id(engine_id.clone());
    let placed = ex.submit_order(&order).await.unwrap();
    assert_eq!(placed.order_id.as_str(), "59787279606");
    assert_eq!((placed.status, placed.side), (OrderStatus::New, Side::Sell));
    assert_eq!(placed.kind, order.kind);
    assert_eq!(
        placed.client_order_id.as_ref(),
        Some(&engine_id),
        "the caller's id, not its wire form"
    );
    assert_eq!(placed.created_at.as_millis(), 1_788_332_789_109);

    let open = ex.query_open_orders(&symbol).await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].order_id, placed.order_id);
    ex.cancel_order(&symbol, &placed.order_id).await.unwrap();

    let requests = s.requests();
    let post = find(&requests, "POST", "/api/v1/order");
    verify(post, "orderExecute");
    let body: Value = serde_json::from_str(&post.body).unwrap();
    assert_eq!(body["symbol"], "USDT_USDC");
    assert_eq!(
        (body["side"].as_str(), body["orderType"].as_str()),
        (Some("Ask"), Some("Limit"))
    );
    assert_eq!(
        (body["price"].as_str(), body["quantity"].as_str()),
        (Some("1.0076"), Some("20"))
    );
    assert_eq!(body["postOnly"], true);
    assert!(
        body["clientId"].is_u64(),
        "Backpack client ids are numbers: {}",
        body["clientId"]
    );

    let list = find(&requests, "GET", "/api/v1/orders");
    verify(list, "orderQueryAll");
    assert_eq!(list.query_param("marketType").as_deref(), Some("SPOT"));
    assert_eq!(list.query_param("symbol").as_deref(), Some("USDT_USDC"));

    let cancel = find(&requests, "DELETE", "/api/v1/order");
    verify(cancel, "orderCancel");
    assert_eq!(
        serde_json::from_str::<Value>(&cancel.body).unwrap(),
        json!({"orderId": "59787279606", "symbol": "USDT_USDC"})
    );
}

#[tokio::test]
async fn cancel_all_and_errors() {
    let order = |id: &str| {
        json!({"id": id, "clientId": null, "createdAt": 1788332789109i64, "executedQuantity": "0",
               "executedQuoteQuantity": "0", "orderType": "Limit", "price": "1.0076", "quantity": "20",
               "side": "Ask", "status": "Cancelled", "symbol": "USDT_USDC", "timeInForce": "GTC"})
    };
    let recorded =
        arrakis_testkit::parse_bbgo(include_str!("testdata/TestExchange_orderApis.json")).unwrap();
    let markets = recorded
        .iter()
        .find(|r| r.path == "/api/v1/markets")
        .unwrap()
        .clone();
    let s = server(
        include_str!("testdata/TestExchange_orderApis.json"),
        vec![
            server_time(),
            // The market list again, for the unknown-symbol refresh.
            markets,
            Recording::json(
                "DELETE",
                "/api/v1/orders",
                200,
                json!([order("1"), order("2")]),
            ),
            Recording::json("DELETE", "/api/v1/order", 202, json!({"id": "x"})),
            Recording::json(
                "POST",
                "/api/v1/order",
                400,
                json!({"code": "INSUFFICIENT_FUNDS", "message": "Insufficient funds"}),
            ),
            Recording::json(
                "GET",
                "/api/v1/capital",
                401,
                json!({"code": "INVALID_SIGNATURE", "message": "Invalid signature"}),
            ),
        ],
    )
    .await;
    let ex = backpack(&s);
    let symbol = Symbol::new("USDTUSDC");
    let ids = ex.cancel_all_orders(&symbol).await.unwrap();
    assert_eq!(
        ids.iter().map(|i| i.as_str()).collect::<Vec<_>>(),
        ["1", "2"]
    );
    verify(
        find(&s.requests(), "DELETE", "/api/v1/orders"),
        "orderCancelAll",
    );

    // The recorded order is consumed first; the next submit gets the error.
    let order = SubmitOrder::market(symbol.clone(), Side::Buy, Quantity::new(dec!(5)));
    ex.submit_order(&order).await.unwrap();
    assert_eq!(
        ex.submit_order(&order).await.unwrap_err(),
        ExchangeError::Rejected {
            code: None,
            message: "INSUFFICIENT_FUNDS: Insufficient funds".into()
        }
    );
    assert!(matches!(
        ex.query_balances().await,
        Err(ExchangeError::Auth(_))
    ));
    assert!(
        matches!(
            ex.query_open_orders(&Symbol::new("NOPEUSDC")).await,
            Err(ExchangeError::Rejected { .. })
        ),
        "unknown symbols are refused after refreshing the market list"
    );
}

#[test]
fn configuration_is_checked_up_front() {
    let refused = |config: BackpackConfig| Backpack::new(config).unwrap_err();
    assert!(matches!(
        refused(BackpackConfig::new(
            MarketType::Margin { isolated: false },
            None
        )),
        ExchangeError::Unsupported(_)
    ));
    let mismatched = Credentials::new(credentials().api_key, base64_encode([8u8; 32]));
    assert!(matches!(
        refused(BackpackConfig::new(MarketType::Spot, Some(mismatched))),
        ExchangeError::Auth(_)
    ));
}
