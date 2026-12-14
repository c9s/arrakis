//! USDT-M futures against documented Binance responses, served locally:
//! request building, signing and response parsing without the network.
//! (bbgo has no recorded futures HTTP traffic; bodies follow the Binance
//! futures API docs.)

use arrakis_exchange::auth::hmac_sha256_hex;
use arrakis_exchange::{Credentials, ExchangeApi, KLineQuery};
use arrakis_exchange_binance::{Binance, BinanceConfig};
use arrakis_testkit::{ReceivedRequest, Recording, ReplayServer};
use arrakis_types::{
    Currency, ExchangeError, Interval, MarginSideEffect, MarketType, OrderKind, OrderStatus, Price,
    Quantity, Side, SubmitOrder, Symbol, TimeInForce,
};
use rust_decimal_macros::dec;
use serde_json::json;

const SECRET: &str = "test-secret";

fn futures(server: &ReplayServer) -> Binance {
    Binance::new(BinanceConfig {
        rest_url: Some(server.base_url().to_owned()),
        ..BinanceConfig::new(
            MarketType::UsdtFutures,
            Some(Credentials::new("test-key", SECRET)),
        )
    })
    .unwrap()
}

/// Binance signs the query string as sent, minus the trailing signature.
fn verify_signature(r: &ReceivedRequest) {
    assert_eq!(r.header("x-mbx-apikey"), Some("test-key"));
    let (payload, signature) = r.query.rsplit_once("&signature=").expect("signed");
    assert_eq!(signature, hmac_sha256_hex(SECRET, payload));
    assert!(r.query_param("timestamp").is_some());
}

fn order_body(id: u64, status: &str, reduce_only: bool, tif: &str) -> serde_json::Value {
    json!({
        "clientOrderId": "arrakis-f1", "cumQty": "0", "cumQuote": "0", "executedQty": "0",
        "orderId": id, "avgPrice": "0.00000", "origQty": "0.010", "price": "30000.00",
        "reduceOnly": reduce_only, "side": "SELL", "positionSide": "BOTH", "status": status,
        "stopPrice": "0", "closePosition": false, "symbol": "BTCUSDT", "timeInForce": tif,
        "type": "LIMIT", "origType": "LIMIT", "updateTime": 1_566_818_724_722_i64,
        "workingType": "CONTRACT_PRICE", "priceProtect": false
    })
}

#[tokio::test]
async fn markets_and_klines_use_the_futures_api() {
    let s = ReplayServer::start(vec![
        Recording::json(
            "GET",
            "/fapi/v1/exchangeInfo",
            200,
            json!({"symbols": [
                {"symbol": "BTCUSDT", "status": "TRADING", "contractType": "PERPETUAL",
                 "baseAsset": "BTC", "quoteAsset": "USDT", "filters": [
                    {"filterType": "PRICE_FILTER", "minPrice": "556.80", "maxPrice": "4529764", "tickSize": "0.10"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "maxQty": "1000", "minQty": "0.001"},
                    {"filterType": "MIN_NOTIONAL", "notional": "100"}]},
                {"symbol": "BTCUSDT_261225", "status": "TRADING", "contractType": "CURRENT_QUARTER",
                 "baseAsset": "BTC", "quoteAsset": "USDT", "filters": []}]}),
        ),
        Recording::json(
            "GET",
            "/fapi/v1/klines",
            200,
            json!([[1_700_000_000_000_i64, "36000.1", "36100", "35900", "36050.5", "12.5",
                    1_700_000_059_999_i64, "450000.1", 321, "6.1", "220000", "0"]]),
        ),
    ])
    .await;
    let ex = futures(&s);
    let markets = ex.query_markets().await.unwrap();
    assert_eq!(markets.len(), 1);
    assert_eq!(markets[0].min_notional.get(), dec!(100));
    let klines = ex
        .query_klines(
            &Symbol::new("BTCUSDT"),
            Interval::M1,
            KLineQuery {
                limit: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(klines[0].close, Price::new(dec!(36050.5)));
    assert_eq!(
        s.requests()[1].query_param("interval").as_deref(),
        Some("1m")
    );
}

#[tokio::test]
async fn balances_map_wallet_and_available() {
    let s = ReplayServer::start(vec![Recording::json(
        "GET",
        "/fapi/v2/balance",
        200,
        json!([
            {"accountAlias": "SgsR", "asset": "USDT", "balance": "122.60", "crossWalletBalance": "122.60",
             "crossUnPnl": "0", "availableBalance": "100.10", "maxWithdrawAmount": "100.10",
             "marginAvailable": true, "updateTime": 1_617_939_110_373_i64},
            {"accountAlias": "SgsR", "asset": "BNB", "balance": "0", "crossWalletBalance": "0",
             "crossUnPnl": "0", "availableBalance": "0", "maxWithdrawAmount": "0",
             "marginAvailable": true, "updateTime": 0}]),
    )])
    .await;
    let balances = futures(&s).query_balances().await.unwrap();
    assert_eq!(balances.len(), 1, "zero assets are dropped");
    let usdt = &balances[&Currency::new("USDT")];
    assert_eq!((usdt.available, usdt.locked), (dec!(100.10), dec!(22.50)));
    verify_signature(&s.requests()[0]);
}

#[tokio::test]
async fn reduce_only_post_only_order_and_cancel_all() {
    let s = ReplayServer::start(vec![
        Recording::json(
            "POST",
            "/fapi/v1/order",
            200,
            order_body(22542179, "NEW", true, "GTX"),
        ),
        Recording::json(
            "GET",
            "/fapi/v1/openOrders",
            200,
            json!([order_body(22542179, "NEW", true, "GTX")]),
        ),
        Recording::json(
            "DELETE",
            "/fapi/v1/allOpenOrders",
            200,
            json!({"code": 200, "msg": "The operation of cancel all open order is done."}),
        ),
    ])
    .await;
    let ex = futures(&s);
    let order = SubmitOrder {
        kind: OrderKind::Limit {
            price: Price::new(dec!(30000)),
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        },
        ..SubmitOrder::market(
            Symbol::new("BTCUSDT"),
            Side::Sell,
            Quantity::new(dec!(0.01)),
        )
    }
    .with_reduce_only(true)
    .with_client_order_id("arrakis-f1".into());
    let placed = ex.submit_order(&order).await.unwrap();
    assert_eq!(placed.status, OrderStatus::New);
    assert!(placed.reduce_only);
    assert_eq!(placed.market_type, MarketType::UsdtFutures);

    let ids = ex.cancel_all_orders(&order.symbol).await.unwrap();
    assert_eq!(
        ids.iter().map(|i| i.as_str()).collect::<Vec<_>>(),
        ["22542179"]
    );

    let requests = s.requests();
    let post = &requests[0];
    verify_signature(post);
    for (k, v) in [
        ("symbol", "BTCUSDT"),
        ("side", "SELL"),
        ("type", "LIMIT"),
        ("timeInForce", "GTX"),
        ("price", "30000"),
        ("quantity", "0.01"),
        ("reduceOnly", "true"),
        ("newClientOrderId", "arrakis-f1"),
    ] {
        assert_eq!(post.query_param(k).as_deref(), Some(v), "{k}");
    }
    assert!(post.query_param("positionSide").is_none(), "one-way mode");
    assert!(post.query_param("sideEffectType").is_none());
    assert_eq!(requests[2].method, "DELETE");
    verify_signature(&requests[2]);
}

#[tokio::test]
async fn cancel_all_with_nothing_open_sends_no_delete() {
    let s = ReplayServer::start(vec![Recording::json(
        "GET",
        "/fapi/v1/openOrders",
        200,
        json!([]),
    )])
    .await;
    assert!(
        futures(&s)
            .cancel_all_orders(&Symbol::new("BTCUSDT"))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(s.requests().len(), 1);
}

#[tokio::test]
async fn refusals_and_hedge_mode() {
    let s = ReplayServer::start(vec![Recording::json(
        "POST",
        "/fapi/v1/order",
        400,
        json!({"code": -4061, "msg": "Order's position side does not match user's setting."}),
    )])
    .await;
    let ex = futures(&s);
    let market = SubmitOrder::market(
        Symbol::new("BTCUSDT"),
        Side::Buy,
        Quantity::new(dec!(0.001)),
    );
    let borrow = market
        .clone()
        .with_margin_side_effect(MarginSideEffect::Borrow);
    assert!(matches!(
        ex.submit_order(&borrow).await,
        Err(ExchangeError::Unsupported(_))
    ));
    assert!(s.requests().is_empty(), "refused before sending");
    let err = ex.submit_order(&market).await.unwrap_err();
    assert!(
        matches!(&err, ExchangeError::Unsupported(m) if m.contains("hedge mode")),
        "{err:?}"
    );
}
