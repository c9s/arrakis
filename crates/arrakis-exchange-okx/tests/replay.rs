//! The OKX adapter against recorded API exchanges, served locally: request
//! building, signing headers and response parsing, without the network.
//!
//! bbgo's okexapi testdata covers only the fills-history endpoints, which
//! `ExchangeApi` does not use; the responses here follow the OKX v5 docs
//! and bbgo's okex test fixtures (see `tests/testdata/README.md`).

use arrakis_exchange::auth::hmac_sha256_base64;
use arrakis_exchange::{Credentials, KLineQuery, prelude::*};
use arrakis_exchange_okx::{Okx, OkxConfig};
use arrakis_testkit::{ReceivedRequest, Recording, ReplayServer};
use arrakis_types::{
    ClientOrderId, Currency, ExchangeError, Interval, MarketType, OrderKind, OrderStatus, Price,
    Quantity, Side, SubmitOrder, Symbol, TimeInForce, Timestamp,
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

const SECRET: &str = "test-secret";
const PASSPHRASE: &str = "test-passphrase";
const MARGIN: MarketType = MarketType::Margin { isolated: false };

fn okx(server: &ReplayServer, market_type: MarketType) -> Okx {
    let mut config = OkxConfig::new(
        market_type,
        Some(Credentials::new("test-key", SECRET)),
        Some(PASSPHRASE.into()),
    );
    config.rest_url = server.base_url().to_owned();
    Okx::new(config).unwrap()
}

fn ok(data: Value) -> Value {
    json!({"code": "0", "msg": "", "data": data})
}

/// The server clock the first signed request reads: 2023-11-14T22:13:20Z.
fn server_time() -> Recording {
    Recording::json(
        "GET",
        "/api/v5/public/time",
        200,
        ok(json!([{"ts": "1700000000000"}])),
    )
}

fn instruments(inst_type: &str) -> Recording {
    // Fields from GET /api/v5/public/instruments (OKX v5 docs).
    let pair = |id: &str,
                base: &str,
                quote: &str,
                tick: &str,
                lot: &str,
                min: &str,
                state: &str| {
        json!({
            "instType": inst_type, "instId": id, "uly": "", "instFamily": "", "category": "1",
            "baseCcy": base, "quoteCcy": quote, "settleCcy": "", "ctVal": "", "ctMult": "",
            "ctValCcy": "", "optType": "", "stk": "", "listTime": "1606468572000", "expTime": "",
            "lever": "10", "tickSz": tick, "lotSz": lot, "minSz": min, "ctType": "", "alias": "",
            "state": state, "maxLmtSz": "9999999999", "maxMktSz": "1000000", "maxTwapSz": "",
            "maxIcebergSz": "", "maxTriggerSz": "", "maxStopSz": ""
        })
    };
    Recording::json(
        "GET",
        "/api/v5/public/instruments",
        200,
        ok(json!([
            pair(
                "BTC-USDT",
                "BTC",
                "USDT",
                "0.1",
                "0.00000001",
                "0.00001",
                "live"
            ),
            pair(
                "ETH-USDT", "ETH", "USDT", "0.01", "0.000001", "0.0001", "live"
            ),
            pair("OLD-USDT", "OLD", "USDT", "0.0001", "1", "1", "suspend"),
        ])),
    )
}

/// Checks a signed request the way OKX does.
fn verify_signature(request: &ReceivedRequest) {
    assert_eq!(request.header("ok-access-key"), Some("test-key"));
    assert_eq!(request.header("ok-access-passphrase"), Some(PASSPHRASE));
    let timestamp = request.header("ok-access-timestamp").expect("timestamp");
    assert!(
        timestamp.starts_with("2023-11-14T22:1")
            && timestamp.ends_with('Z')
            && timestamp.len() == 24,
        "server-clock ISO timestamp with milliseconds: {timestamp}"
    );
    let path = if request.query.is_empty() {
        request.path.clone()
    } else {
        format!("{}?{}", request.path, request.query)
    };
    let payload = format!("{timestamp}{}{path}{}", request.method, request.body);
    assert_eq!(
        request.header("ok-access-sign"),
        Some(hmac_sha256_base64(SECRET, &payload).as_str()),
        "signature over {payload}"
    );
}

#[tokio::test]
async fn markets_by_market_type() {
    let server = ReplayServer::start(vec![instruments("SPOT")]).await;
    let markets = okx(&server, MarketType::Spot)
        .query_markets()
        .await
        .unwrap();
    assert_eq!(
        server.requests()[0].query_param("instType").as_deref(),
        Some("SPOT")
    );
    assert_eq!(markets.len(), 2, "suspended pairs are left out");
    let btc = &markets[0];
    assert_eq!(
        (btc.symbol.as_str(), btc.local_symbol.as_str()),
        ("BTCUSDT", "BTC-USDT")
    );
    assert_eq!(
        (btc.base_currency.as_str(), btc.quote_currency.as_str()),
        ("BTC", "USDT")
    );
    assert_eq!(
        (btc.tick_size.get(), btc.step_size.get()),
        (dec!(0.1), dec!(0.00000001))
    );
    assert_eq!(btc.min_quantity.get(), dec!(0.00001));

    let server = ReplayServer::start(vec![instruments("MARGIN")]).await;
    let markets = okx(&server, MARGIN).query_markets().await.unwrap();
    assert_eq!(
        server.requests()[0].query_param("instType").as_deref(),
        Some("MARGIN")
    );
    assert!(markets.iter().all(|m| m.market_type == MARGIN));
}

fn candle(ts: i64, close: &str, confirm: &str) -> Value {
    json!([
        ts.to_string(),
        "100",
        "110",
        "90",
        close,
        "2",
        "200",
        "200",
        confirm
    ])
}

#[tokio::test]
async fn klines_page_back_into_the_archive() {
    let minute = 60_000;
    let t0 = 1_700_000_000_000 - 1_700_000_000_000 % minute;
    let server = ReplayServer::start(vec![
        instruments("SPOT"),
        // The recent window has two bars, newest first...
        Recording::json(
            "GET",
            "/api/v5/market/candles",
            200,
            ok(json!([
                candle(t0 + 4 * minute, "105", "0"),
                candle(t0 + 3 * minute, "104", "1")
            ])),
        ),
        // ...the archive the rest.
        Recording::json(
            "GET",
            "/api/v5/market/history-candles",
            200,
            ok(json!([
                candle(t0 + 2 * minute, "103", "1"),
                candle(t0 + minute, "102", "1"),
                candle(t0, "101", "1"),
            ])),
        ),
    ])
    .await;
    let klines = okx(&server, MarketType::Spot)
        .query_klines(
            &Symbol::new("BTCUSDT"),
            Interval::M1,
            KLineQuery {
                limit: Some(5),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let closes: Vec<_> = klines.iter().map(|k| k.close.get()).collect();
    assert_eq!(
        closes,
        [dec!(101), dec!(102), dec!(103), dec!(104), dec!(105)]
    );
    assert!(klines[3].closed && !klines[4].closed);

    let requests = server.requests();
    let recent = &requests[1];
    assert_eq!(recent.query_param("instId").as_deref(), Some("BTC-USDT"));
    assert_eq!(recent.query_param("bar").as_deref(), Some("1m"));
    assert_eq!(recent.query_param("limit").as_deref(), Some("5"));
    assert_eq!(recent.query_param("after"), None);
    let archive = &requests[2];
    assert_eq!(archive.query_param("limit").as_deref(), Some("3"));
    assert_eq!(
        archive.query_param("after"),
        Some((t0 + 3 * minute).to_string()),
        "continues before the oldest bar seen"
    );
}

#[tokio::test]
async fn klines_from_a_start_stop_there() {
    let hour = 3_600_000;
    let start = 1_699_999_200_000; // an hour boundary
    let server = ReplayServer::start(vec![
        instruments("SPOT"),
        Recording::json(
            "GET",
            "/api/v5/market/candles",
            200,
            ok(json!([
                candle(start + hour, "2", "1"),
                candle(start, "1", "1"),
                candle(start - hour, "0", "1"),
            ])),
        ),
    ])
    .await;
    let klines = okx(&server, MarketType::Spot)
        .query_klines(
            &Symbol::new("BTCUSDT"),
            Interval::H1,
            KLineQuery {
                start: Some(Timestamp::from_millis(start)),
                limit: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(klines.len(), 2);
    assert_eq!(klines[0].start_time.as_millis(), start);
    let request = &server.requests()[1];
    assert_eq!(request.query_param("bar").as_deref(), Some("1H"));
    assert_eq!(
        request.query_param("after"),
        Some((start + 2 * hour + 1).to_string()),
        "the window of `limit` bars from `start`"
    );
}

#[tokio::test]
async fn balances_are_signed_and_non_zero() {
    // Details as in bbgo's okex parse_test.go account push, plus a loan.
    let server = ReplayServer::start(vec![
        server_time(),
        Recording::json(
            "GET",
            "/api/v5/account/balance",
            200,
            ok(json!([{
                "totalEq": "91884", "adjEq": "91884.85", "uTime": "1614846244194",
                "details": [
                    {"ccy": "BTC", "availBal": "0.9", "cashBal": "1", "frozenBal": "0.1",
                     "liab": "0", "crossLiab": "0", "interest": "0", "eq": "1"},
                    {"ccy": "USDT", "availBal": "-50", "cashBal": "-50", "frozenBal": "0",
                     "liab": "50", "crossLiab": "", "interest": "0.002", "eq": "-50"},
                    {"ccy": "ETH", "availBal": "0", "cashBal": "0", "frozenBal": "0",
                     "liab": "", "crossLiab": "", "interest": "", "eq": "0"}
                ]
            }])),
        ),
    ])
    .await;
    let balances = okx(&server, MarketType::Spot)
        .query_balances()
        .await
        .unwrap();
    assert_eq!(balances.len(), 2, "zero balances are dropped");
    let btc = &balances[&Currency::new("BTC")];
    assert_eq!((btc.available, btc.locked), (dec!(0.9), dec!(0.1)));
    let usdt = &balances[&Currency::new("USDT")];
    assert_eq!((usdt.borrowed, usdt.interest), (dec!(50), dec!(0.002)));

    let requests = server.requests();
    assert_eq!(requests[0].path, "/api/v5/public/time");
    verify_signature(&requests[1]);
}

fn pending(ord_id: &str, ord_type: &str, px: &str, state: &str, acc: &str) -> Value {
    json!({
        "accFillSz": acc, "avgPx": "", "cTime": "1700000000000", "category": "normal", "ccy": "",
        "clOrdId": "arrakis7", "fee": "0", "feeCcy": "BTC", "fillPx": "", "fillSz": "0",
        "fillTime": "", "instId": "BTC-USDT", "instType": "SPOT", "lever": "", "ordId": ord_id,
        "ordType": ord_type, "pnl": "0", "posSide": "", "px": px, "rebate": "0",
        "rebateCcy": "USDT", "side": "sell", "slOrdPx": "", "slTriggerPx": "", "state": state,
        "sz": "0.5", "tag": "", "tdMode": "cash", "tgtCcy": "", "tpOrdPx": "", "tpTriggerPx": "",
        "tradeId": "", "reduceOnly": "false", "uTime": "1700000000100"
    })
}

#[tokio::test]
async fn open_orders() {
    let server = ReplayServer::start(vec![
        instruments("SPOT"),
        server_time(),
        Recording::json(
            "GET",
            "/api/v5/trade/orders-pending",
            200,
            ok(json!([
                pending("301", "post_only", "40000", "live", "0"),
                pending("302", "limit", "41000.5", "partially_filled", "0.2"),
            ])),
        ),
    ])
    .await;
    let orders = okx(&server, MarketType::Spot)
        .query_open_orders(&Symbol::new("BTCUSDT"))
        .await
        .unwrap();
    assert_eq!(orders.len(), 2);
    assert_eq!(
        (orders[0].order_id.as_str(), orders[0].status),
        ("301", OrderStatus::New)
    );
    assert!(matches!(
        orders[0].kind,
        OrderKind::Limit {
            post_only: true,
            ..
        }
    ));
    assert_eq!(
        orders[1].client_order_id.as_ref().map(|c| c.as_str()),
        Some("arrakis7")
    );
    assert_eq!(
        (
            orders[1].status,
            orders[1].executed_quantity.get(),
            orders[1].side
        ),
        (OrderStatus::PartiallyFilled, dec!(0.2), Side::Sell)
    );
    assert_eq!(orders[1].updated_at.as_millis(), 1700000000100);

    let request = &server.requests()[2];
    verify_signature(request);
    assert_eq!(request.query_param("instType").as_deref(), Some("SPOT"));
    assert_eq!(request.query_param("instId").as_deref(), Some("BTC-USDT"));
    assert_eq!(request.query_param("limit").as_deref(), Some("100"));
}

#[tokio::test]
async fn submit_and_cancel() {
    let server = ReplayServer::start(vec![
        instruments("MARGIN"),
        server_time(),
        Recording::json(
            "POST",
            "/api/v5/trade/order",
            200,
            ok(
                json!([{"clOrdId": "arrakis8", "ordId": "312269865356374016", "tag": "",
                       "ts": "1700000000123", "sCode": "0", "sMsg": "Order placed"}]),
            ),
        ),
        Recording::json(
            "POST",
            "/api/v5/trade/cancel-order",
            200,
            ok(
                json!([{"clOrdId": "", "ordId": "312269865356374016", "ts": "1700000000200",
                       "sCode": "0", "sMsg": ""}]),
            ),
        ),
    ])
    .await;
    let ex = okx(&server, MARGIN);
    let mut order = SubmitOrder::new(
        Symbol::new("BTCUSDT"),
        Side::Buy,
        OrderKind::Limit {
            price: Price::new(dec!(30000.0)),
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        },
        Quantity::new(dec!(0.0010)),
    );
    order.client_order_id = Some(ClientOrderId::new("arrakis8"));
    let placed = ex.submit_order(&order).await.unwrap();
    assert_eq!(placed.order_id.as_str(), "312269865356374016");
    assert_eq!(
        (placed.status, placed.market_type),
        (OrderStatus::New, MARGIN)
    );
    assert_eq!(placed.created_at.as_millis(), 1700000000123);
    ex.cancel_order(&order.symbol, &placed.order_id)
        .await
        .unwrap();

    let requests = server.requests();
    verify_signature(&requests[2]);
    let body: Value = serde_json::from_str(&requests[2].body).unwrap();
    assert_eq!(
        body,
        json!({"instId": "BTC-USDT", "tdMode": "cross", "side": "buy", "ordType": "post_only",
               "sz": "0.001", "px": "30000", "clOrdId": "arrakis8"})
    );
    assert_eq!(requests[2].header("content-type"), Some("application/json"));
    verify_signature(&requests[3]);
    let body: Value = serde_json::from_str(&requests[3].body).unwrap();
    assert_eq!(
        body,
        json!({"instId": "BTC-USDT", "ordId": "312269865356374016"})
    );
}

#[tokio::test]
async fn cancel_all_reports_what_was_canceled() {
    let server = ReplayServer::start(vec![
        instruments("SPOT"),
        server_time(),
        Recording::json(
            "GET",
            "/api/v5/trade/orders-pending",
            200,
            ok(json!([
                pending("401", "limit", "40000", "live", "0"),
                pending("402", "limit", "40001", "live", "0"),
            ])),
        ),
        // Code 2: partially successful, with a reason per order.
        Recording::json(
            "POST",
            "/api/v5/trade/cancel-batch-orders",
            200,
            json!({"code": "2", "msg": "", "data": [
                {"clOrdId": "", "ordId": "401", "ts": "1", "sCode": "0", "sMsg": ""},
                {"clOrdId": "", "ordId": "402", "ts": "1", "sCode": "51400",
                 "sMsg": "Order cancellation failed as the order has been filled, canceled or does not exist"}
            ]}),
        ),
    ])
    .await;
    let canceled = okx(&server, MarketType::Spot)
        .cancel_all_orders(&Symbol::new("BTCUSDT"))
        .await
        .unwrap();
    assert_eq!(
        canceled.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
        ["401"]
    );
    let request = &server.requests()[3];
    verify_signature(request);
    let body: Value = serde_json::from_str(&request.body).unwrap();
    assert_eq!(
        body,
        json!([{"instId": "BTC-USDT", "ordId": "401"}, {"instId": "BTC-USDT", "ordId": "402"}])
    );
}

#[tokio::test]
async fn errors() {
    let server = ReplayServer::start(vec![
        server_time(),
        // A bad signature is HTTP 401 with an OKX code.
        Recording::json(
            "GET",
            "/api/v5/account/balance",
            401,
            json!({"msg": "Invalid Sign", "code": "50113"}),
        ),
        Recording::json(
            "GET",
            "/api/v5/account/balance",
            429,
            json!({"msg": "Too Many Requests", "code": "50011"}),
        )
        // The client pauses after a 429; not for long here.
        .with_header("retry-after", "0"),
        instruments("SPOT"),
        // An order refused: code 1, the reason in the item.
        Recording::json(
            "POST",
            "/api/v5/trade/order",
            200,
            json!({"code": "1", "msg": "All operations failed", "data": [
                {"clOrdId": "", "ordId": "", "tag": "", "ts": "", "sCode": "51008",
                 "sMsg": "Order failed. Insufficient USDT balance in account."}
            ]}),
        ),
        // A symbol not in the list makes the adapter read it again.
        instruments("SPOT"),
    ])
    .await;
    let ex = okx(&server, MarketType::Spot);
    assert!(matches!(
        ex.query_balances().await,
        Err(ExchangeError::Auth(_))
    ));
    assert!(matches!(
        ex.query_balances().await,
        Err(ExchangeError::RateLimited { .. })
    ));
    let order = SubmitOrder::new(
        Symbol::new("BTCUSDT"),
        Side::Buy,
        OrderKind::Market,
        Quantity::new(dec!(1)),
    );
    let err = ex.submit_order(&order).await.unwrap_err();
    assert!(
        matches!(&err, ExchangeError::Rejected { code: Some(51008), message } if message.contains("Insufficient")),
        "{err:?}"
    );
    // An unknown symbol is refused once the instrument list is known.
    let err = ex
        .query_open_orders(&Symbol::new("NOPEUSDT"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, ExchangeError::Rejected { code: None, .. }),
        "{err:?}"
    );
}

#[test]
fn configuration_refusals() {
    let creds = || Some(Credentials::new("key", "secret"));
    let refused = |config: OkxConfig| Okx::new(config).unwrap_err();
    assert!(matches!(
        refused(OkxConfig::new(MarketType::Spot, creds(), None)),
        ExchangeError::Auth(_)
    ));
    assert!(matches!(
        refused(OkxConfig::new(
            MarketType::Margin { isolated: true },
            None,
            None
        )),
        ExchangeError::Unsupported(_)
    ));
    assert!(matches!(
        refused(OkxConfig::new(MarketType::UsdtFutures, None, None)),
        ExchangeError::Unsupported(_)
    ));
    let config = OkxConfig::new(MarketType::Spot, creds(), Some("hunter2".into()));
    let debug = format!("{config:?}");
    assert!(
        !debug.contains("hunter2") && !debug.contains("secret\""),
        "{debug}"
    );
}
