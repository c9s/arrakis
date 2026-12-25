//! The Bitfinex adapter against recorded API exchanges (bbgo testdata)
//! and hand-written ones, served locally: request building, signing and
//! response parsing, without the network.

use arrakis_exchange::auth::hmac_sha384;
use arrakis_exchange::{Credentials, KLineQuery, prelude::*};
use arrakis_exchange_bitfinex::{Bitfinex, BitfinexConfig};
use arrakis_testkit::{ReceivedRequest, Recording, ReplayServer};
use arrakis_types::{
    ClientOrderId, Currency, ExchangeError, Interval, MarketType, OrderKind, OrderStatus, Price,
    Quantity, Side, SubmitOrder, Symbol,
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

const SECRET: &str = "test-secret";
const CLIENT: &str = include_str!("testdata/TestClient.json");
const ORDERS: &str = include_str!("testdata/TestClient_orderApis.json");
const SUBMIT: &str = include_str!("testdata/TestExchange_submitOrderAndCancel.json");

fn bitfinex(server: &ReplayServer) -> Bitfinex {
    let mut config =
        BitfinexConfig::new(MarketType::Spot, Some(Credentials::new("test-key", SECRET)));
    config.rest_url = server.base_url().to_owned();
    Bitfinex::new(config).unwrap()
}

async fn server(recordings: &[&str], extra: Vec<Recording>) -> ReplayServer {
    let mut all = Vec::new();
    for r in recordings {
        all.extend(arrakis_testkit::parse_bbgo(r).unwrap());
    }
    all.extend(extra);
    ReplayServer::start(all).await
}

/// The pair list alone, for tests that only need symbol resolution.
fn pairs() -> Vec<Recording> {
    arrakis_testkit::parse_bbgo(CLIENT)
        .unwrap()
        .into_iter()
        .filter(|r| r.path == "/v2/conf/pub:info:pair")
        .collect()
}

/// Checks a request is signed the way Bitfinex checks it.
fn verify_signature(request: &ReceivedRequest) {
    assert_eq!(request.method, "POST");
    assert_eq!(request.header("bfx-apikey"), Some("test-key"));
    let nonce = request.header("bfx-nonce").expect("nonce header");
    assert!(
        nonce.parse::<i64>().unwrap() < 1 << 53,
        "nonce fits a JS number"
    );
    let payload = format!("/api{}{nonce}{}", request.path, request.body);
    let expected: String = hmac_sha384(SECRET.as_bytes(), payload.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(request.header("bfx-signature"), Some(expected.as_str()));
}

fn request<'a>(s: &'a [ReceivedRequest], path: &str) -> &'a ReceivedRequest {
    s.iter()
        .find(|r| r.path == path)
        .unwrap_or_else(|| panic!("no request to {path}"))
}

#[tokio::test]
async fn markets_from_the_pair_config() {
    let s = server(&[CLIENT], vec![]).await;
    let markets = bitfinex(&s).query_markets().await.unwrap();
    assert!(markets.len() > 100, "{} markets", markets.len());
    let btc = markets
        .iter()
        .find(|m| m.symbol.as_str() == "BTCUSDT")
        .expect("BTCUSDT");
    assert_eq!(btc.local_symbol, "tBTCUST");
    assert_eq!(
        (btc.base_currency.as_str(), btc.quote_currency.as_str()),
        ("BTC", "USDT")
    );
    assert!(btc.min_quantity.get() > dec!(0) && btc.max_quantity > btc.min_quantity);
    assert_eq!(btc.step_size.get(), dec!(0.00000001));
    let avax = markets
        .iter()
        .find(|m| m.symbol.as_str() == "AVAXUSDT")
        .expect("AVAXUSDT");
    assert_eq!(avax.local_symbol, "tAVAX:UST");
    let ada = markets
        .iter()
        .find(|m| m.symbol.as_str() == "ADABTC")
        .unwrap();
    assert_eq!(ada.min_quantity.get(), dec!(4.0));
}

#[tokio::test]
async fn klines_newest_window_in_ascending_order() {
    let s = server(&[CLIENT], vec![]).await;
    let klines = bitfinex(&s)
        .query_klines(
            &Symbol::new("BTCUSD"),
            Interval::M1,
            KLineQuery {
                limit: Some(100),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(klines.len() > 10);
    assert!(klines.windows(2).all(|w| w[0].start_time < w[1].start_time));
    let last = klines.last().unwrap();
    // [1754820720000,118270,118270,118270,118270,0.10785853]: open, close, high, low.
    assert_eq!(last.start_time.as_millis(), 1754820720000);
    assert_eq!(
        (last.open.get(), last.close.get()),
        (dec!(118270), dec!(118270))
    );
    assert_eq!(last.volume.get(), dec!(0.10785853));
    assert!(last.closed, "recorded in 2025");
    let requests = s.requests();
    let sent = request(&requests, "/v2/candles/trade:1m:tBTCUSD/hist");
    assert_eq!(sent.query_param("limit").as_deref(), Some("100"));
    assert_eq!(sent.query_param("sort").as_deref(), Some("-1"));
    assert_eq!(sent.query_param("start"), None);
}

#[tokio::test]
async fn klines_from_a_start_page_forward() {
    let candles = json!([
        [1754820660000u64, 1, 2, 3, 0.5, 10],
        [1754820720000u64, 2, 3, 4, 1, 20]
    ]);
    let s = server(
        &[],
        [
            pairs(),
            vec![Recording::json(
                "GET",
                "/v2/candles/trade:1h:tBTCUST/hist",
                200,
                candles,
            )],
        ]
        .concat(),
    )
    .await;
    let start = arrakis_types::Timestamp::from_millis(1754820660000);
    let klines = bitfinex(&s)
        .query_klines(
            &Symbol::new("BTCUSDT"),
            Interval::H1,
            KLineQuery {
                start: Some(start),
                limit: Some(2),
                end: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(klines.len(), 2);
    assert_eq!(
        (klines[0].high.get(), klines[0].low.get()),
        (dec!(3), dec!(0.5))
    );
    let requests = s.requests();
    let sent = request(&requests, "/v2/candles/trade:1h:tBTCUST/hist");
    assert_eq!(sent.query_param("sort").as_deref(), Some("1"));
    assert_eq!(sent.query_param("start").as_deref(), Some("1754820660000"));
}

#[tokio::test]
async fn balances_of_the_exchange_wallet() {
    let s = server(&[SUBMIT], vec![]).await;
    let balances = bitfinex(&s).query_balances().await.unwrap();
    let usdt = &balances[&Currency::new("USDT")];
    assert_eq!(usdt.available, dec!(723.62186513));
    assert_eq!(usdt.locked, dec!(833.61904883) - dec!(723.62186513));
    assert_eq!(balances[&Currency::new("BTC")].available, dec!(0.00000083));
    let requests = s.requests();
    let sent = request(&requests, "/v2/auth/r/wallets");
    verify_signature(sent);
    assert_eq!(sent.body, "{}");
}

#[tokio::test]
async fn submit_a_limit_order() {
    let s = server(&[SUBMIT], vec![]).await;
    let ex = bitfinex(&s);
    let order = SubmitOrder::limit(
        Symbol::new("BTCUSDT"),
        Side::Buy,
        Price::new(dec!(117120)),
        Quantity::new(dec!(0.00008)),
    )
    .with_client_order_id(ClientOrderId::new("akm3x9z1-1"));
    let placed = ex.submit_order(&order).await.unwrap();
    assert_eq!(placed.order_id.as_str(), "215557190547");
    assert_eq!(placed.status, OrderStatus::New);
    assert_eq!(placed.symbol.as_str(), "BTCUSDT");
    assert_eq!(placed.client_order_id, order.client_order_id);
    assert!(matches!(
        placed.kind,
        OrderKind::Limit {
            post_only: false,
            ..
        }
    ));
    assert_eq!(placed.quantity.get(), dec!(0.00008));

    let requests = s.requests();
    let sent = request(&requests, "/v2/auth/w/order/submit");
    verify_signature(sent);
    let body: Value = serde_json::from_str(&sent.body).unwrap();
    assert_eq!(body["type"], "EXCHANGE LIMIT");
    assert_eq!(body["symbol"], "tBTCUST");
    assert_eq!(body["amount"], "0.00008");
    assert_eq!(body["price"], "117120");
    let cid = body["cid"].as_i64().unwrap();
    assert!(
        cid > 0 && cid < 1 << 45,
        "the engine's id becomes a Bitfinex integer"
    );

    // The open-orders read that follows is empty in the recording.
    assert!(
        ex.query_open_orders(&order.symbol)
            .await
            .unwrap()
            .is_empty()
    );
}

/// The resting order of TestClient_orderApis, as `auth/r/orders` lists it.
fn resting_order() -> Value {
    let recordings = arrakis_testkit::parse_bbgo(ORDERS).unwrap();
    let listed: Value = serde_json::from_str(&recordings[2].body).unwrap();
    listed[0].clone()
}

#[tokio::test]
async fn open_orders_cancel_and_cancel_all() {
    let order = resting_order();
    let margin_order = {
        let mut o = order.clone();
        o[0] = json!(1);
        o[8] = json!("LIMIT");
        o
    };
    let cancel_all = json!([
        1754896396957u64,
        "oc_multi-req",
        null,
        null,
        [order.clone()],
        null,
        "SUCCESS",
        "Submitted for cancellation"
    ]);
    let s = server(
        &[ORDERS],
        [
            pairs(),
            vec![
                Recording::json(
                    "POST",
                    "/v2/auth/r/orders/tBTCUST",
                    200,
                    json!([order, margin_order]),
                ),
                Recording::json(
                    "POST",
                    "/v2/auth/r/orders/tBTCUST",
                    200,
                    json!([order, margin_order]),
                ),
                Recording::json("POST", "/v2/auth/w/order/cancel/multi", 200, cancel_all),
            ],
        ]
        .concat(),
    )
    .await;
    let ex = bitfinex(&s);
    let symbol = Symbol::new("BTCUSDT");
    let open = ex.query_open_orders(&symbol).await.unwrap();
    assert_eq!(open.len(), 1, "the margin order is not this session's");
    let o = &open[0];
    assert_eq!(
        (o.order_id.as_str(), o.side, o.status),
        ("214385958126", Side::Buy, OrderStatus::New)
    );
    assert_eq!(o.kind.price(), Some(Price::new(dec!(10500))));
    assert_eq!(o.client_order_id, Some(ClientOrderId::new("1754896394076")));

    ex.cancel_order(&symbol, &o.order_id).await.unwrap();
    let ids = ex.cancel_all_orders(&symbol).await.unwrap();
    assert_eq!(
        ids.iter().map(|i| i.as_str()).collect::<Vec<_>>(),
        ["214385958126"]
    );

    let requests = s.requests();
    let cancel = request(&requests, "/v2/auth/w/order/cancel");
    verify_signature(cancel);
    assert_eq!(
        serde_json::from_str::<Value>(&cancel.body).unwrap(),
        json!({"id": 214385958126i64})
    );
    let multi = request(&requests, "/v2/auth/w/order/cancel/multi");
    verify_signature(multi);
    assert_eq!(
        serde_json::from_str::<Value>(&multi.body).unwrap(),
        json!({"id": [214385958126i64]})
    );
}

#[tokio::test]
async fn cancel_all_without_orders_sends_nothing() {
    let s = server(
        &[],
        [
            pairs(),
            vec![Recording::json(
                "POST",
                "/v2/auth/r/orders/tBTCUST",
                200,
                json!([]),
            )],
        ]
        .concat(),
    )
    .await;
    assert!(
        bitfinex(&s)
            .cancel_all_orders(&Symbol::new("BTCUSDT"))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        s.requests()
            .iter()
            .all(|r| r.path != "/v2/auth/w/order/cancel/multi")
    );
}

#[tokio::test]
async fn errors() {
    let s = server(
        &[],
        [
            pairs(),
            // A miss (NOPEUSDT) fetches the pair list again.
            pairs(),
            vec![
                Recording::json(
                    "POST",
                    "/v2/auth/w/order/submit",
                    200,
                    json!([
                        1,
                        "on-req",
                        null,
                        null,
                        [[0]],
                        null,
                        "ERROR",
                        "Invalid order: minimum size for BTC/UST is 0.00004"
                    ]),
                ),
                Recording::json(
                    "POST",
                    "/v2/auth/w/order/submit",
                    500,
                    json!(["error", 10020, "amount: invalid"]),
                ),
                Recording::json(
                    "POST",
                    "/v2/auth/r/wallets",
                    500,
                    json!(["error", 10100, "apikey: invalid"]),
                ),
                Recording::json(
                    "POST",
                    "/v2/auth/r/wallets",
                    429,
                    json!({"error": "ERR_RATE_LIMIT"}),
                )
                // The client pauses after a 429; not for long here.
                .with_header("retry-after", "0"),
            ],
        ]
        .concat(),
    )
    .await;
    let ex = bitfinex(&s);
    let order = SubmitOrder::market(
        Symbol::new("BTCUSDT"),
        Side::Buy,
        Quantity::new(dec!(0.00001)),
    );
    assert_eq!(
        ex.submit_order(&order).await.unwrap_err(),
        ExchangeError::Rejected {
            code: None,
            message: "Invalid order: minimum size for BTC/UST is 0.00004".into()
        }
    );
    assert_eq!(
        ex.submit_order(&order).await.unwrap_err(),
        ExchangeError::Rejected {
            code: Some(10020),
            message: "amount: invalid".into()
        }
    );
    assert!(matches!(
        ex.query_balances().await,
        Err(ExchangeError::Auth(_))
    ));
    assert!(matches!(
        ex.query_balances().await,
        Err(ExchangeError::RateLimited { .. })
    ));
    assert!(matches!(
        ex.query_open_orders(&Symbol::new("NOPEUSDT")).await,
        Err(ExchangeError::Rejected { .. })
    ));
    assert!(matches!(
        ex.cancel_order(&Symbol::new("BTCUSDT"), &arrakis_types::OrderId::new("x"))
            .await,
        Err(ExchangeError::Rejected { .. })
    ));
    assert!(matches!(
        Bitfinex::new(BitfinexConfig::new(
            MarketType::Margin { isolated: false },
            None
        )),
        Err(ExchangeError::Unsupported(_))
    ));
}
