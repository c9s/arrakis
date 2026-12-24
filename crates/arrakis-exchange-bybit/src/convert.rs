//! Conversions between Bybit wire formats and arrakis types.

use std::time::Duration;

use arrakis_types::{
    Amount, Balance, ClientOrderId, Currency, ExchangeError, ExchangeId, Interval, KLine,
    MarginSideEffect, Market, MarketType, Order, OrderId, OrderKind, OrderStatus, Price, Quantity,
    Side, SubmitOrder, Symbol, Ticker, TimeInForce, Timestamp, Trade, TradeId,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::model::{Execution, Instrument, KLineRow, RestOrder, WalletCoin, WsKLine, WsTicker};

type Result<T> = std::result::Result<T, ExchangeError>;

fn bad(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::Other(format!("unexpected Bybit data: {what}"))
}

pub fn currency(coin: &str) -> Currency {
    Currency::new(coin.to_ascii_uppercase())
}

pub fn market(i: &Instrument, market_type: MarketType) -> Option<Market> {
    if i.status != "Trading" {
        return None;
    }
    let tick = i.price_filter.tick_size;
    let step = i.lot_size_filter.base_precision;
    let max = Decimal::from(1_000_000_000);
    Some(Market {
        exchange: ExchangeId::Bybit,
        market_type,
        symbol: Symbol::new(&i.symbol),
        local_symbol: i.symbol.clone(),
        base_currency: currency(&i.base_coin),
        quote_currency: currency(&i.quote_coin),
        tick_size: Price::new(tick),
        step_size: Quantity::new(step),
        min_price: Price::new(tick),
        max_price: Price::new(max),
        min_quantity: Quantity::new(i.lot_size_filter.min_order_qty.max(step)),
        max_quantity: Quantity::new(if i.lot_size_filter.max_order_qty.is_zero() {
            max
        } else {
            i.lot_size_filter.max_order_qty
        }),
        min_notional: Amount::new(i.lot_size_filter.min_order_amt),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

/// Bybit's kline `interval` parameter.
pub fn interval_param(interval: Interval) -> Result<&'static str> {
    Ok(match interval {
        Interval::M1 => "1",
        Interval::M3 => "3",
        Interval::M5 => "5",
        Interval::M15 => "15",
        Interval::M30 => "30",
        Interval::H1 => "60",
        Interval::H2 => "120",
        Interval::H4 => "240",
        Interval::H6 => "360",
        Interval::H12 => "720",
        Interval::D1 => "D",
        Interval::W1 => "W",
        other => {
            return Err(ExchangeError::Unsupported(format!(
                "Bybit has no {other} klines"
            )));
        }
    })
}

fn interval_from_param(param: &str) -> Result<Interval> {
    Ok(match param {
        "1" => Interval::M1,
        "3" => Interval::M3,
        "5" => Interval::M5,
        "15" => Interval::M15,
        "30" => Interval::M30,
        "60" => Interval::H1,
        "120" => Interval::H2,
        "240" => Interval::H4,
        "360" => Interval::H6,
        "720" => Interval::H12,
        "D" => Interval::D1,
        "W" => Interval::W1,
        other => return Err(bad(format!("kline interval {other:?}"))),
    })
}

fn decimal(text: &str) -> Result<Decimal> {
    text.parse().map_err(|e| bad(format!("{text:?}: {e}")))
}

fn end_of(start: Timestamp, interval: Interval) -> Timestamp {
    start + interval.duration() - Duration::from_millis(1)
}

pub fn kline(symbol: &Symbol, interval: Interval, row: &KLineRow, now: Timestamp) -> Result<KLine> {
    let [start, open, high, low, close, volume, turnover] = row.as_slice() else {
        return Err(bad(format!("kline row {row:?}")));
    };
    let start = Timestamp::from_millis(start.parse().map_err(|_| bad(format!("{start:?}")))?);
    let end = end_of(start, interval);
    Ok(KLine {
        exchange: ExchangeId::Bybit,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: end,
        open: Price::new(decimal(open)?),
        high: Price::new(decimal(high)?),
        low: Price::new(decimal(low)?),
        close: Price::new(decimal(close)?),
        volume: Quantity::new(decimal(volume)?),
        quote_volume: Amount::new(decimal(turnover)?),
        trade_count: 0,
        closed: end < now,
    })
}

pub fn ws_kline(symbol: &Symbol, k: &WsKLine) -> Result<KLine> {
    let interval = interval_from_param(&k.interval)?;
    Ok(KLine {
        exchange: ExchangeId::Bybit,
        symbol: symbol.clone(),
        interval,
        start_time: Timestamp::from_millis(k.start),
        end_time: Timestamp::from_millis(k.end),
        open: Price::new(k.open),
        high: Price::new(k.high),
        low: Price::new(k.low),
        close: Price::new(k.close),
        volume: Quantity::new(k.volume),
        quote_volume: Amount::new(k.turnover),
        trade_count: 0,
        closed: k.confirm,
    })
}

/// A spot 24h ticker: the window is the 24 hours before `ts`, the
/// message time; Bybit sends no trade count.
pub fn ticker(t: &WsTicker, ts: Timestamp) -> Ticker {
    Ticker {
        symbol: Symbol::new(&t.symbol),
        open: Price::new(t.prev_price24h),
        high: Price::new(t.high_price24h),
        low: Price::new(t.low_price24h),
        last: Price::new(t.last_price),
        volume: Quantity::new(t.volume24h),
        quote_volume: Amount::new(t.turnover24h),
        trade_count: 0,
        window_start: ts - Duration::from_secs(24 * 60 * 60),
        updated_at: ts,
    }
}

pub fn balance(c: &WalletCoin) -> Balance {
    Balance {
        currency: currency(&c.coin),
        available: (c.wallet_balance - c.locked).max(Decimal::ZERO),
        locked: c.locked,
        borrowed: c.borrow_amount,
        interest: c.accrued_interest,
    }
}

pub fn side(s: &str) -> Result<Side> {
    match s {
        "Buy" => Ok(Side::Buy),
        "Sell" => Ok(Side::Sell),
        other => Err(bad(format!("side {other:?}"))),
    }
}

fn side_str(side: Side) -> &'static str {
    match side {
        Side::Buy => "Buy",
        Side::Sell => "Sell",
    }
}

/// Bybit order status, read with the executed and total quantity: an
/// order that ended (canceled, deactivated, or `PartiallyFilledCanceled`,
/// which spot market orders end in when the book runs dry) is a fill if
/// everything executed.
pub fn status(status: &str, executed: Decimal, quantity: Decimal) -> Result<OrderStatus> {
    Ok(match status {
        "Created" | "New" | "Untriggered" | "Triggered" | "Active" if executed.is_zero() => {
            OrderStatus::New
        }
        "Created" | "New" | "Untriggered" | "Triggered" | "Active" | "PartiallyFilled" => {
            OrderStatus::PartiallyFilled
        }
        "Filled" => OrderStatus::Filled,
        "Cancelled" | "PartiallyFilledCanceled" | "Deactivated" if executed >= quantity => {
            OrderStatus::Filled
        }
        "Cancelled" | "PartiallyFilledCanceled" | "Deactivated" => OrderStatus::Canceled,
        "Rejected" => OrderStatus::Rejected,
        other => return Err(bad(format!("order status {other:?}"))),
    })
}

pub fn order_kind(o: &RestOrder) -> Result<OrderKind> {
    let time_in_force = match o.time_in_force.as_str() {
        "GTC" | "PostOnly" | "" => TimeInForce::Gtc,
        "IOC" => TimeInForce::Ioc,
        "FOK" => TimeInForce::Fok,
        other => return Err(bad(format!("time in force {other:?}"))),
    };
    let stop = (!o.trigger_price.is_zero()).then(|| Price::new(o.trigger_price));
    Ok(match (o.order_type.as_str(), stop) {
        ("Market", None) => OrderKind::Market,
        ("Market", Some(stop_price)) => OrderKind::StopMarket { stop_price },
        ("Limit", None) => OrderKind::Limit {
            price: Price::new(o.price),
            time_in_force,
            post_only: o.time_in_force == "PostOnly",
        },
        ("Limit", Some(stop_price)) => OrderKind::StopLimit {
            price: Price::new(o.price),
            stop_price,
            time_in_force,
        },
        (other, _) => return Err(bad(format!("order type {other:?}"))),
    })
}

fn client_order_id(id: &str) -> Option<ClientOrderId> {
    (!id.is_empty()).then(|| ClientOrderId::new(id))
}

pub fn order(o: &RestOrder, market_type: MarketType) -> Result<Order> {
    Ok(Order {
        exchange: ExchangeId::Bybit,
        market_type,
        order_id: OrderId::new(&o.order_id),
        client_order_id: client_order_id(&o.order_link_id),
        symbol: Symbol::new(&o.symbol),
        side: side(&o.side)?,
        kind: order_kind(o)?,
        quantity: Quantity::new(o.qty),
        executed_quantity: Quantity::new(o.cum_exec_qty),
        status: status(&o.order_status, o.cum_exec_qty, o.qty)?,
        reduce_only: o.reduce_only,
        created_at: Timestamp::from_millis(o.created_time),
        updated_at: Timestamp::from_millis(if o.updated_time > 0 {
            o.updated_time
        } else {
            o.created_time
        }),
    })
}

/// The order `POST /v5/order/create` accepted. Bybit answers with the ids
/// only; the rest comes from the request, and the user stream reports what
/// happens next.
pub fn accepted_order(
    order: &SubmitOrder,
    order_id: &str,
    order_link_id: &str,
    market_type: MarketType,
    at: Timestamp,
) -> Order {
    Order {
        exchange: ExchangeId::Bybit,
        market_type,
        order_id: OrderId::new(order_id),
        client_order_id: client_order_id(order_link_id).or_else(|| order.client_order_id.clone()),
        symbol: order.symbol.clone(),
        side: order.side,
        kind: order.kind,
        quantity: order.quantity,
        executed_quantity: Quantity::new(Decimal::ZERO),
        status: OrderStatus::New,
        reduce_only: false,
        created_at: at,
        updated_at: at,
    }
}

/// The JSON body of `POST /v5/order/create` for a spot order.
pub fn submit_body(order: &SubmitOrder) -> Result<Value> {
    let unsupported = |what: &str| Err(ExchangeError::Unsupported(format!("Bybit spot: {what}")));
    if order.margin_side_effect != MarginSideEffect::None {
        return unsupported("borrowing and repaying through orders");
    }
    if order.reduce_only {
        return unsupported("reduce-only orders");
    }
    let mut body = json!({
        "category": "spot",
        "symbol": order.symbol.as_str(),
        "side": side_str(order.side),
        "qty": order.quantity.get().normalize().to_string(),
    });
    match order.kind {
        OrderKind::Market => {
            body["orderType"] = "Market".into();
            // Spot market buys are sized in the quote currency unless told
            // otherwise; arrakis quantities are always base.
            body["marketUnit"] = "baseCoin".into();
        }
        OrderKind::Limit {
            price,
            time_in_force,
            post_only,
        } => {
            body["orderType"] = "Limit".into();
            body["price"] = price.get().normalize().to_string().into();
            body["timeInForce"] = match (post_only, time_in_force) {
                (true, _) => "PostOnly",
                (false, TimeInForce::Gtc) => "GTC",
                (false, TimeInForce::Ioc) => "IOC",
                (false, TimeInForce::Fok) => "FOK",
            }
            .into();
        }
        // Spot conditional orders live under `orderFilter=StopOrder`, which
        // open-order queries, cancels and cancel-all would each have to
        // name; not wired up yet.
        OrderKind::StopMarket { .. }
        | OrderKind::StopLimit { .. }
        | OrderKind::TakeProfitMarket { .. }
        | OrderKind::TakeProfitLimit { .. } => {
            return unsupported("conditional (stop and take-profit) orders");
        }
    }
    if let Some(id) = &order.client_order_id {
        body["orderLinkId"] = id.as_str().into();
    }
    Ok(body)
}

/// A fill from the `execution` topic, or `None` for entries that are not
/// trades. `fee_currency` names the fee currency when the payload does not.
pub fn execution(
    e: &Execution,
    market_type: MarketType,
    fee_currency: impl FnOnce(&str, Side) -> Option<Currency>,
) -> Result<Option<Trade>> {
    if !(e.exec_type.is_empty() || e.exec_type == "Trade") {
        return Ok(None);
    }
    let side = side(&e.side)?;
    let price = Price::new(e.exec_price);
    let quantity = Quantity::new(e.exec_qty);
    let fee_currency = if e.fee_currency.is_empty() {
        fee_currency(&e.symbol, side).unwrap_or_else(|| Currency::new(""))
    } else {
        currency(&e.fee_currency)
    };
    Ok(Some(Trade {
        exchange: ExchangeId::Bybit,
        market_type,
        trade_id: TradeId::new(&e.exec_id),
        order_id: OrderId::new(&e.order_id),
        client_order_id: client_order_id(&e.order_link_id),
        symbol: Symbol::new(&e.symbol),
        side,
        price,
        quantity,
        quote_quantity: if e.exec_value.is_zero() {
            price * quantity
        } else {
            Amount::new(e.exec_value)
        },
        is_maker: e.is_maker,
        fee: e.exec_fee,
        fee_currency,
        traded_at: Timestamp::from_millis(e.exec_time),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::ClientOrderId;
    use rust_decimal_macros::dec;

    fn rest_order(json: &str) -> RestOrder {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn statuses_follow_executed_quantity() {
        assert_eq!(status("New", dec!(0), dec!(1)).unwrap(), OrderStatus::New);
        assert_eq!(
            status("PartiallyFilled", dec!(0.5), dec!(1)).unwrap(),
            OrderStatus::PartiallyFilled
        );
        assert_eq!(
            status("PartiallyFilledCanceled", dec!(0.5), dec!(1)).unwrap(),
            OrderStatus::Canceled
        );
        assert_eq!(
            status("PartiallyFilledCanceled", dec!(1), dec!(1)).unwrap(),
            OrderStatus::Filled
        );
        assert_eq!(
            status("Cancelled", dec!(0), dec!(1)).unwrap(),
            OrderStatus::Canceled
        );
        assert_eq!(
            status("Rejected", dec!(0), dec!(1)).unwrap(),
            OrderStatus::Rejected
        );
        assert!(status("Bogus", dec!(0), dec!(1)).is_err());
    }

    #[test]
    fn partially_filled_order_from_bbgo_sample() {
        // bbgo's TestToGlobalOrder sample, in v5 wire form.
        let o = rest_order(
            r#"{"orderId":"1472539279335923200","orderLinkId":"1690276361150","symbol":"DOTUSDT",
            "price":"7.278","qty":"0.8","side":"Sell","isLeverage":"0","positionIdx":0,
            "orderStatus":"PartiallyFilled","cancelType":"UNKNOWN","rejectReason":"EC_NoError",
            "avgPrice":"7.278","leavesQty":"0.3","leavesValue":"","cumExecQty":"0.5",
            "cumExecValue":"3.639","cumExecFee":"0.003639","timeInForce":"GTC","orderType":"Limit",
            "stopOrderType":"","orderIv":"","triggerPrice":"0.00","takeProfit":"","stopLoss":"",
            "reduceOnly":false,"createdTime":"1690276361325","updatedTime":"1690276377868"}"#,
        );
        let order = order(&o, MarketType::Spot).unwrap();
        assert_eq!(order.order_id.as_str(), "1472539279335923200");
        assert_eq!(
            order.client_order_id,
            Some(ClientOrderId::new("1690276361150"))
        );
        assert_eq!(
            (order.side, order.status),
            (Side::Sell, OrderStatus::PartiallyFilled)
        );
        assert_eq!(
            order.kind,
            OrderKind::Limit {
                price: Price::new(dec!(7.278)),
                time_in_force: TimeInForce::Gtc,
                post_only: false,
            }
        );
        assert_eq!(
            (order.quantity.get(), order.executed_quantity.get()),
            (dec!(0.8), dec!(0.5))
        );
        assert_eq!(order.updated_at.as_millis(), 1690276377868);
    }

    #[test]
    fn post_only_and_stop_orders_read_back() {
        let o = rest_order(
            r#"{"orderId":"1","symbol":"BTCUSDT","side":"Buy","orderType":"Limit","timeInForce":"PostOnly",
            "price":"20000","qty":"0.001","orderStatus":"New","createdTime":"1"}"#,
        );
        assert!(matches!(
            order_kind(&o).unwrap(),
            OrderKind::Limit {
                post_only: true,
                ..
            }
        ));
        let o = rest_order(
            r#"{"orderId":"2","symbol":"BTCUSDT","side":"Sell","orderType":"Market","timeInForce":"IOC",
            "price":"0","qty":"0.001","triggerPrice":"19000","orderStatus":"Untriggered","createdTime":"1"}"#,
        );
        assert_eq!(
            order_kind(&o).unwrap(),
            OrderKind::StopMarket {
                stop_price: Price::new(dec!(19000))
            }
        );
        assert_eq!(
            order(&o, MarketType::Spot).unwrap().status,
            OrderStatus::New
        );
    }

    fn submit(kind: OrderKind) -> SubmitOrder {
        let mut order = SubmitOrder::new(
            Symbol::new("BTCUSDT"),
            Side::Buy,
            kind,
            Quantity::new(dec!(0.0010)),
        );
        order.client_order_id = Some(ClientOrderId::new("ak-1"));
        order
    }

    #[test]
    fn submit_bodies() {
        let body = submit_body(&submit(OrderKind::Market)).unwrap();
        assert_eq!(
            body,
            json!({"category": "spot", "symbol": "BTCUSDT", "side": "Buy", "qty": "0.001",
                "orderType": "Market", "marketUnit": "baseCoin", "orderLinkId": "ak-1"})
        );
        let body = submit_body(&submit(OrderKind::Limit {
            price: Price::new(dec!(25000.10)),
            time_in_force: TimeInForce::Fok,
            post_only: false,
        }))
        .unwrap();
        assert_eq!(
            (&body["price"], &body["timeInForce"]),
            (&json!("25000.1"), &json!("FOK"))
        );
        let body = submit_body(&submit(OrderKind::Limit {
            price: Price::new(dec!(1)),
            time_in_force: TimeInForce::Ioc,
            post_only: true,
        }))
        .unwrap();
        assert_eq!(body["timeInForce"], "PostOnly");

        let stop = submit(OrderKind::StopMarket {
            stop_price: Price::new(dec!(1)),
        });
        assert!(matches!(
            submit_body(&stop),
            Err(ExchangeError::Unsupported(_))
        ));
        let mut borrow = submit(OrderKind::Market);
        borrow.margin_side_effect = MarginSideEffect::Borrow;
        assert!(matches!(
            submit_body(&borrow),
            Err(ExchangeError::Unsupported(_))
        ));
    }

    #[test]
    fn kline_rows_and_intervals() {
        let row: KLineRow = [
            "1797261180000",
            "46856.8",
            "46867.6",
            "46821.8",
            "46858.9",
            "6.244034",
            "292517.6144589",
        ]
        .map(String::from)
        .to_vec();
        let k = kline(
            &Symbol::new("BTCUSDT"),
            Interval::M1,
            &row,
            Timestamp::from_millis(1797261236821),
        )
        .unwrap();
        assert_eq!(k.end_time.as_millis(), 1797261239999);
        assert!(!k.closed);
        assert_eq!(k.quote_volume.get(), dec!(292517.6144589));
        assert_eq!(interval_param(Interval::D1).unwrap(), "D");
        assert!(interval_param(Interval::H8).is_err());
        assert_eq!(interval_from_param("240").unwrap(), Interval::H4);
    }

    #[test]
    fn execution_from_bbgo_sample_derives_missing_fee_currency() {
        // bbgo's TestTradeEvent_toGlobalTrade sample: a classic-account
        // spot fill with an empty fee.
        let e: Execution = serde_json::from_str(
            r#"{"category":"spot","symbol":"BTCUSDT","execFee":"","execId":"2100000000032905730",
            "execPrice":"28829.7600","execQty":"0.002289","execType":"","execValue":"","isMaker":false,
            "feeRate":"","orderId":"1482125285219500288","orderLinkId":"1691419101980","orderPrice":"",
            "orderQty":"","orderType":"","stopOrderType":"","side":"Buy","execTime":"1691419102282",
            "isLeverage":"0"}"#,
        )
        .unwrap();
        let t = execution(&e, MarketType::Spot, |symbol, side| {
            assert_eq!((symbol, side), ("BTCUSDT", Side::Buy));
            Some(Currency::new("BTC"))
        })
        .unwrap()
        .unwrap();
        assert_eq!(t.trade_id.as_str(), "2100000000032905730");
        assert_eq!(t.order_id.as_str(), "1482125285219500288");
        assert_eq!(t.quote_quantity.get(), dec!(28829.7600) * dec!(0.002289));
        assert_eq!((t.fee, t.fee_currency.as_str()), (dec!(0), "BTC"));
        assert_eq!(t.traded_at.as_millis(), 1691419102282);
    }
}
