//! Conversions between Coinbase wire formats and arrakis types.

use std::str::FromStr;

use arrakis_exchange::auth::sha256_hex;
use arrakis_types::{
    Amount, Balance, ClientOrderId, Currency, ExchangeError, ExchangeId, Interval, KLine,
    MarginSideEffect, Market, MarketType, Order, OrderId, OrderKind, OrderStatus, Price, Quantity,
    Side, SubmitOrder, Symbol, TimeInForce, Timestamp,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::model::{Account, CandleRow, Product, RestOrder};

type Result<T> = std::result::Result<T, ExchangeError>;

fn bad(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::Other(format!("unexpected Coinbase data: {what}"))
}

/// `BTC-USD` -> `BTCUSD`.
pub fn symbol(product_id: &str) -> Symbol {
    Symbol::new(product_id.replace('-', ""))
}

/// `BTC-USD` -> (`BTC`, `USD`). Coinbase product ids are always
/// `BASE-QUOTE`.
pub fn currencies(product_id: &str) -> Option<(Currency, Currency)> {
    let (base, quote) = product_id.split_once('-')?;
    Some((Currency::new(base), Currency::new(quote)))
}

/// Products that accept new orders; `cancel_only` and disabled ones are
/// left out.
pub fn tradable(product: &Product) -> bool {
    product.status == "online" && !product.trading_disabled && !product.cancel_only
}

pub fn market(product: &Product) -> Market {
    let tick = product.quote_increment;
    let step = product.base_increment;
    Market {
        exchange: ExchangeId::Coinbase,
        market_type: MarketType::Spot,
        symbol: symbol(&product.id),
        local_symbol: product.id.clone(),
        base_currency: Currency::new(product.base_currency.to_ascii_uppercase()),
        quote_currency: Currency::new(product.quote_currency.to_ascii_uppercase()),
        tick_size: Price::new(tick),
        step_size: Quantity::new(step),
        min_price: Price::new(tick),
        // Coinbase has no price or size bounds, only a minimum order value.
        max_price: Price::new(Decimal::ZERO),
        min_quantity: Quantity::new(step),
        max_quantity: Quantity::new(Decimal::ZERO),
        min_notional: Amount::new(product.min_market_funds),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    }
}

/// Candle granularity in seconds; Coinbase offers only these six.
pub fn granularity(interval: Interval) -> Result<u64> {
    match interval {
        Interval::M1
        | Interval::M5
        | Interval::M15
        | Interval::H1
        | Interval::H6
        | Interval::D1 => Ok(interval.seconds()),
        other => Err(ExchangeError::Unsupported(format!(
            "Coinbase has no {other} candles (1m, 5m, 15m, 1h, 6h, 1d only)"
        ))),
    }
}

fn float(v: f64) -> Result<Decimal> {
    Decimal::from_str(&v.to_string())
        .or_else(|_| Decimal::from_scientific(&v.to_string()))
        .map_err(|_| bad(format!("number {v}")))
}

pub fn candle(
    symbol: &Symbol,
    interval: Interval,
    row: CandleRow,
    now: Timestamp,
) -> Result<KLine> {
    let (time, low, high, open, close, volume) = row;
    let start = Timestamp::from_millis(time * 1000);
    let length = i64::try_from(interval.seconds() * 1000).map_err(bad)?;
    let end = Timestamp::from_millis(start.as_millis() + length - 1);
    let close = float(close)?;
    let volume = float(volume)?;
    Ok(KLine {
        exchange: ExchangeId::Coinbase,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: end,
        open: Price::new(float(open)?),
        high: Price::new(float(high)?),
        low: Price::new(float(low)?),
        close: Price::new(close),
        volume: Quantity::new(volume),
        // Coinbase reports neither; this is an estimate at the close.
        quote_volume: Amount::new(close * volume),
        trade_count: 0,
        closed: end < now,
    })
}

pub fn balance(account: &Account) -> Balance {
    Balance {
        available: account.available,
        locked: account.hold,
        ..Balance::new(
            Currency::new(account.currency.to_ascii_uppercase()),
            account.available,
        )
    }
}

pub fn side(s: &str) -> Result<Side> {
    match s {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        other => Err(bad(format!("side {other:?}"))),
    }
}

/// An RFC 3339 time such as `2025-08-18T05:56:45.564203Z`.
pub fn time(s: &str) -> Result<Timestamp> {
    s.parse::<jiff::Timestamp>()
        .map(Timestamp::from)
        .map_err(|e| bad(format!("time {s:?}: {e}")))
}

fn time_in_force(tif: Option<&str>) -> TimeInForce {
    match tif {
        Some("IOC") => TimeInForce::Ioc,
        Some("FOK") => TimeInForce::Fok,
        // GTC, and GTT (good till a time), which arrakis does not model:
        // until it expires it rests like GTC.
        _ => TimeInForce::Gtc,
    }
}

/// Coinbase's `loss` / `entry` (trigger at or below / at or above the
/// stop price) for a stop-limit order. arrakis follows Binance: a
/// stop-loss sells as the price falls and buys as it rises; a take-profit
/// does the opposite.
fn stop_type(kind: &OrderKind, side: Side) -> Option<&'static str> {
    match (kind, side) {
        (OrderKind::StopLimit { .. }, Side::Sell)
        | (OrderKind::TakeProfitLimit { .. }, Side::Buy) => Some("loss"),
        (OrderKind::StopLimit { .. }, Side::Buy)
        | (OrderKind::TakeProfitLimit { .. }, Side::Sell) => Some("entry"),
        _ => None,
    }
}

/// The inverse of [`stop_type`].
fn stop_kind(
    stop: &str,
    side: Side,
    stop_price: Decimal,
    price: Decimal,
    tif: TimeInForce,
) -> Result<OrderKind> {
    let (stop_price, price) = (Price::new(stop_price), Price::new(price));
    let stop_loss = match (stop, side) {
        ("loss", Side::Sell) | ("entry", Side::Buy) => true,
        ("loss", Side::Buy) | ("entry", Side::Sell) => false,
        (other, _) => return Err(bad(format!("stop type {other:?}"))),
    };
    Ok(if stop_loss {
        OrderKind::StopLimit {
            stop_price,
            price,
            time_in_force: tif,
        }
    } else {
        OrderKind::TakeProfitLimit {
            stop_price,
            price,
            time_in_force: tif,
        }
    })
}

pub fn status(
    state: &str,
    done_reason: Option<&str>,
    executed: Decimal,
    quantity: Decimal,
) -> Result<OrderStatus> {
    let fully_filled = !quantity.is_zero() && executed >= quantity;
    Ok(match (state, done_reason) {
        ("pending" | "received" | "open" | "active", _) => {
            if executed.is_zero() {
                OrderStatus::New
            } else {
                OrderStatus::PartiallyFilled
            }
        }
        ("rejected", _) | ("done", Some("rejected")) => OrderStatus::Rejected,
        ("done", Some("filled")) | ("filled", _) => OrderStatus::Filled,
        // A cancel that raced the last fill still filled the order.
        ("done", _) | ("canceled", _) if fully_filled => OrderStatus::Filled,
        ("done", Some("canceled")) | ("canceled", _) => OrderStatus::Canceled,
        ("done", _) => OrderStatus::Filled,
        (other, _) => return Err(bad(format!("order status {other:?}"))),
    })
}

/// What an order's client id and kind were when this process submitted
/// it, found by the client UUID Coinbase echoes.
pub type SubmittedLookup<'a> = &'a dyn Fn(&str) -> Option<(ClientOrderId, OrderKind)>;

pub fn rest_order(o: &RestOrder, submitted: SubmittedLookup<'_>) -> Result<Order> {
    let side = side(&o.side)?;
    let executed = o.filled_size;
    // A market order sized in funds has no size: what filled is its size.
    let quantity = o.size.unwrap_or(executed);
    let tif = time_in_force(o.time_in_force.as_deref());
    let echoed = o.client_oid.as_deref().filter(|c| !c.is_empty());
    let known = echoed.and_then(submitted);
    let kind = match (o.stop.as_deref(), o.stop_price, o.kind.as_str(), o.price) {
        (Some(stop), Some(stop_price), _, Some(price)) => {
            stop_kind(stop, side, stop_price, price, tif)?
        }
        (_, _, "market", _) => OrderKind::Market,
        (_, _, "limit", Some(price)) => OrderKind::Limit {
            price: Price::new(price),
            time_in_force: tif,
            post_only: o.post_only,
        },
        (_, _, other, _) => return Err(bad(format!("order type {other:?} of order {}", o.id))),
    };
    let created = time(&o.created_at)?;
    let updated = o
        .done_at
        .as_deref()
        .map(time)
        .transpose()?
        .unwrap_or(created);
    Ok(Order {
        exchange: ExchangeId::Coinbase,
        market_type: MarketType::Spot,
        order_id: OrderId::new(o.id.clone()),
        client_order_id: match known {
            Some((client, _)) => Some(client),
            None => echoed.map(ClientOrderId::new),
        },
        symbol: symbol(&o.product_id),
        side,
        kind,
        quantity: Quantity::new(quantity),
        executed_quantity: Quantity::new(executed),
        status: status(&o.status, o.done_reason.as_deref(), executed, quantity)?,
        reduce_only: false,
        created_at: created,
        updated_at: updated,
    })
}

/// The UUID sent as `client_oid` for `client_id`: Coinbase accepts only
/// UUIDs there, arrakis client ids are free-form. A UUID passes through;
/// anything else maps to a stable name-based UUID (version 8, from
/// SHA-256), so a retry of the same order sends the same `client_oid`.
pub fn client_uuid(client_id: &str) -> String {
    if is_uuid(client_id) {
        return client_id.to_ascii_lowercase();
    }
    let mut hex: Vec<char> = sha256_hex(client_id.as_bytes()).chars().take(32).collect();
    hex[12] = '8'; // version
    hex[16] = match hex[16] {
        '0' | '4' | '8' | 'c' => '8',
        '1' | '5' | '9' | 'd' => '9',
        '2' | '6' | 'a' | 'e' => 'a',
        _ => 'b',
    }; // RFC 9562 variant
    let hex: String = hex.into_iter().collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

fn is_uuid(s: &str) -> bool {
    s.len() == 36
        && s.char_indices().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => c == '-',
            _ => c.is_ascii_hexdigit(),
        })
}

/// The `POST /orders` body. Refuses what Coinbase cannot do exactly.
pub fn submit_body(
    order: &SubmitOrder,
    product_id: &str,
    client_oid: Option<&str>,
) -> Result<Value> {
    if order.margin_side_effect != MarginSideEffect::None {
        return Err(ExchangeError::Unsupported(
            "Coinbase spot has no margin side effects".into(),
        ));
    }
    if order.reduce_only {
        return Err(ExchangeError::Unsupported(
            "reduce-only is for futures".into(),
        ));
    }
    let side = match order.side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    };
    let tif = |tif: TimeInForce| match tif {
        TimeInForce::Gtc => "GTC",
        TimeInForce::Ioc => "IOC",
        TimeInForce::Fok => "FOK",
    };
    let mut body = json!({
        "product_id": product_id,
        "side": side,
        // Market orders are sized in base too (never `funds`), so a
        // quantity means the same as everywhere else in arrakis.
        "size": order.quantity.to_string(),
        // Self-trade prevention: cancel the newer order.
        "stp": "cn",
    });
    match order.kind {
        OrderKind::Market => body["type"] = "market".into(),
        OrderKind::Limit {
            price,
            time_in_force,
            post_only,
        } => {
            if post_only && time_in_force != TimeInForce::Gtc {
                return Err(ExchangeError::Unsupported(
                    "Coinbase post-only orders must be GTC".into(),
                ));
            }
            body["type"] = "limit".into();
            body["price"] = price.to_string().into();
            body["time_in_force"] = tif(time_in_force).into();
            body["post_only"] = post_only.into();
        }
        OrderKind::StopLimit {
            stop_price,
            price,
            time_in_force,
        }
        | OrderKind::TakeProfitLimit {
            stop_price,
            price,
            time_in_force,
        } => {
            let stop = stop_type(&order.kind, order.side).ok_or_else(|| bad("stop kind"))?;
            body["type"] = "stop".into();
            body["stop"] = stop.into();
            body["stop_price"] = stop_price.to_string().into();
            body["price"] = price.to_string().into();
            body["stop_limit_price"] = price.to_string().into();
            body["time_in_force"] = tif(time_in_force).into();
        }
        OrderKind::StopMarket { .. } | OrderKind::TakeProfitMarket { .. } => {
            return Err(ExchangeError::Unsupported(
                "Coinbase stop orders need a limit price".into(),
            ));
        }
    }
    if let Some(client_oid) = client_oid {
        body["client_oid"] = client_oid.into();
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn none(_: &str) -> Option<(ClientOrderId, OrderKind)> {
        None
    }

    #[test]
    fn symbols() {
        assert_eq!(symbol("BTC-USD").as_str(), "BTCUSD");
        assert_eq!(
            currencies("ETH-USDT"),
            Some((Currency::new("ETH"), Currency::new("USDT")))
        );
    }

    #[test]
    fn granularities() {
        assert_eq!(granularity(Interval::M15).unwrap(), 900);
        assert_eq!(granularity(Interval::H6).unwrap(), 21600);
        assert!(matches!(
            granularity(Interval::H4),
            Err(ExchangeError::Unsupported(_))
        ));
    }

    #[test]
    fn candle_rows_keep_their_digits() {
        let now = Timestamp::from_millis(1_755_496_700_000);
        let row = (
            1_755_496_620,
            115_703.97,
            115_743.7,
            115_733.6,
            115_739.93,
            0.617_986_02,
        );
        let k = candle(&Symbol::new("BTCUSD"), Interval::M1, row, now).unwrap();
        assert_eq!(
            (k.open.get(), k.high.get(), k.low.get(), k.close.get()),
            (
                dec!(115733.6),
                dec!(115743.7),
                dec!(115703.97),
                dec!(115739.93)
            )
        );
        assert_eq!(k.volume.get(), dec!(0.61798602));
        assert_eq!(k.end_time.as_millis(), 1_755_496_679_999);
        assert!(k.closed);
        let forming = candle(
            &Symbol::new("BTCUSD"),
            Interval::M1,
            (1_755_496_680, 1.0, 1.0, 1.0, 1.0, 1.0),
            now,
        )
        .unwrap();
        assert!(!forming.closed);
    }

    #[test]
    fn statuses() {
        assert_eq!(
            status("pending", None, dec!(0), dec!(1)).unwrap(),
            OrderStatus::New
        );
        assert_eq!(
            status("open", None, dec!(0.5), dec!(1)).unwrap(),
            OrderStatus::PartiallyFilled
        );
        assert_eq!(
            status("done", Some("filled"), dec!(1), dec!(1)).unwrap(),
            OrderStatus::Filled
        );
        assert_eq!(
            status("done", Some("canceled"), dec!(0.2), dec!(1)).unwrap(),
            OrderStatus::Canceled
        );
        assert_eq!(
            status("done", Some("canceled"), dec!(1), dec!(1)).unwrap(),
            OrderStatus::Filled
        );
        assert_eq!(
            status("rejected", None, dec!(0), dec!(1)).unwrap(),
            OrderStatus::Rejected
        );
        assert!(status("weird", None, dec!(0), dec!(1)).is_err());
    }

    #[test]
    fn client_uuids_are_stable_uuids() {
        let a = client_uuid("ak1x9-1");
        assert!(is_uuid(&a), "{a}");
        assert_eq!(&a[14..15], "8", "version 8");
        assert!(matches!(&a[19..20], "8" | "9" | "a" | "b"), "variant");
        assert_eq!(a, client_uuid("ak1x9-1"));
        assert_ne!(a, client_uuid("ak1x9-2"));
        let uuid = "35F01B27-2C69-4351-939D-951D0B8791C6";
        assert_eq!(client_uuid(uuid), uuid.to_ascii_lowercase());
    }

    #[test]
    fn submit_bodies() {
        let symbol = Symbol::new("ETHUSD");
        let limit = SubmitOrder::limit(
            symbol.clone(),
            Side::Buy,
            Price::new(dec!(0.01)),
            Quantity::new(dec!(100)),
        );
        let body = submit_body(&limit, "ETH-USD", Some("u")).unwrap();
        assert_eq!(
            body,
            json!({"product_id": "ETH-USD", "side": "buy", "size": "100", "stp": "cn", "type": "limit", "price": "0.01", "time_in_force": "GTC", "post_only": false, "client_oid": "u"})
        );

        let market = SubmitOrder::market(symbol.clone(), Side::Sell, Quantity::new(dec!(0.5)));
        assert_eq!(
            submit_body(&market, "ETH-USD", None).unwrap()["type"],
            "market"
        );

        let stop = SubmitOrder::new(
            symbol.clone(),
            Side::Sell,
            OrderKind::StopLimit {
                stop_price: Price::new(dec!(90)),
                price: Price::new(dec!(89)),
                time_in_force: TimeInForce::Gtc,
            },
            Quantity::new(dec!(1)),
        );
        let body = submit_body(&stop, "ETH-USD", None).unwrap();
        assert_eq!(
            (
                body["type"].as_str(),
                body["stop"].as_str(),
                body["stop_price"].as_str()
            ),
            (Some("stop"), Some("loss"), Some("90"))
        );
        let take = SubmitOrder::new(
            symbol.clone(),
            Side::Sell,
            OrderKind::TakeProfitLimit {
                stop_price: Price::new(dec!(110)),
                price: Price::new(dec!(109)),
                time_in_force: TimeInForce::Gtc,
            },
            Quantity::new(dec!(1)),
        );
        assert_eq!(
            submit_body(&take, "ETH-USD", None).unwrap()["stop"],
            "entry"
        );

        let stop_market = SubmitOrder::new(
            symbol.clone(),
            Side::Sell,
            OrderKind::StopMarket {
                stop_price: Price::new(dec!(90)),
            },
            Quantity::new(dec!(1)),
        );
        assert!(matches!(
            submit_body(&stop_market, "ETH-USD", None),
            Err(ExchangeError::Unsupported(_))
        ));
        let post_ioc = SubmitOrder::new(
            symbol,
            Side::Buy,
            OrderKind::Limit {
                price: Price::new(dec!(1)),
                time_in_force: TimeInForce::Ioc,
                post_only: true,
            },
            Quantity::new(dec!(1)),
        );
        assert!(matches!(
            submit_body(&post_ioc, "ETH-USD", None),
            Err(ExchangeError::Unsupported(_))
        ));
    }

    #[test]
    fn rest_orders_round_trip_stop_kinds() {
        let o: RestOrder = serde_json::from_value(json!({
            "id": "x", "product_id": "BTC-USD", "side": "sell", "type": "stop", "price": "89", "size": "1",
            "stop": "loss", "stop_price": "90", "created_at": "2025-08-18T05:56:45.564203Z",
            "filled_size": "0", "status": "active", "settled": false
        }))
        .unwrap();
        let order = rest_order(&o, &none).unwrap();
        assert_eq!(
            order.kind,
            OrderKind::StopLimit {
                stop_price: Price::new(dec!(90)),
                price: Price::new(dec!(89)),
                time_in_force: TimeInForce::Gtc
            }
        );
        assert_eq!(order.created_at.as_millis(), 1_755_496_605_564);
        assert_eq!(order.status, OrderStatus::New);
    }
}
