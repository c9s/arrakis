//! Conversions between MAX wire formats and arrakis types.

use std::str::FromStr;

use arrakis_types::{
    Amount, Balance, ClientOrderId, Currency, ExchangeError, ExchangeId, Interval, KLine,
    MarginSideEffect, Market, MarketType, Order, OrderId, OrderKind, OrderStatus, Price, Quantity,
    Side, SubmitOrder, Symbol, TimeInForce, Timestamp, Trade, TradeId,
};
use rust_decimal::Decimal;

use crate::model::{Account, KLineRow, MarketInfo, RestOrder, WsKLine, WsOrder, WsUserTrade};

type Result<T> = std::result::Result<T, ExchangeError>;

fn bad(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::Other(format!("unexpected MAX data: {what}"))
}

/// `BTCUSDT` -> `btcusdt`.
pub fn local_symbol(symbol: &Symbol) -> String {
    symbol.as_str().to_ascii_lowercase()
}

pub fn symbol(market: &str) -> Symbol {
    Symbol::new(market.to_ascii_uppercase())
}

fn currency(unit: &str) -> Currency {
    Currency::new(unit.to_ascii_uppercase())
}

/// `10^-places`; a negative `places` gives 10, 100, 1000...
fn unit(places: i32) -> Decimal {
    if places >= 0 {
        Decimal::new(1, places.unsigned_abs())
    } else {
        Decimal::from(10u64.pow(places.unsigned_abs()))
    }
}

pub fn market(info: &MarketInfo, market_type: MarketType) -> Option<Market> {
    if info.status != "active" || (market_type.is_margin() && !info.m_wallet_supported) {
        return None;
    }
    let tick = unit(info.quote_unit_precision);
    let step = unit(info.base_unit_precision);
    Some(Market {
        exchange: ExchangeId::Max,
        market_type,
        symbol: symbol(&info.id),
        local_symbol: info.id.clone(),
        base_currency: currency(&info.base_unit),
        quote_currency: currency(&info.quote_unit),
        tick_size: Price::new(tick),
        step_size: Quantity::new(step),
        min_price: Price::new(tick),
        max_price: Price::new(Decimal::from(1_000_000_000)),
        min_quantity: Quantity::new(info.min_base_amount.max(step)),
        max_quantity: Quantity::new(Decimal::from(1_000_000_000)),
        min_notional: Amount::new(info.min_quote_amount),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

/// MAX kline periods, in minutes.
pub fn period_minutes(interval: Interval) -> Result<u32> {
    Ok(match interval {
        Interval::M1 => 1,
        Interval::M5 => 5,
        Interval::M15 => 15,
        Interval::M30 => 30,
        Interval::H1 => 60,
        Interval::H2 => 120,
        Interval::H4 => 240,
        Interval::H6 => 360,
        Interval::H12 => 720,
        Interval::D1 => 1440,
        Interval::D3 => 4320,
        Interval::W1 => 10080,
        other => {
            return Err(ExchangeError::Unsupported(format!(
                "MAX has no {other} klines"
            )));
        }
    })
}

/// JSON floats to decimals through their shortest round-trip text, so
/// `81055.54` stays `81055.54`.
fn float(v: f64) -> Result<Decimal> {
    Decimal::from_str(&v.to_string()).map_err(|e| bad(format!("{v}: {e}")))
}

pub fn kline(symbol: &Symbol, interval: Interval, row: KLineRow, now: Timestamp) -> Result<KLine> {
    let (time, open, high, low, close, volume) = row;
    let start = Timestamp::from_millis(time * 1000);
    let end = start + interval.duration() - std::time::Duration::from_millis(1);
    let close = Price::new(float(close)?);
    let volume = Quantity::new(float(volume)?);
    Ok(KLine {
        exchange: ExchangeId::Max,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: end,
        open: Price::new(float(open)?),
        high: Price::new(float(high)?),
        low: Price::new(float(low)?),
        close,
        volume,
        // MAX's REST klines carry no quote volume; approximate with close.
        quote_volume: close * volume,
        trade_count: 0,
        closed: end < now,
    })
}

pub fn ws_kline(k: &WsKLine) -> Result<KLine> {
    let interval: Interval = k.resolution.parse().map_err(bad)?;
    let close = Price::new(k.close);
    let volume = Quantity::new(k.v);
    Ok(KLine {
        exchange: ExchangeId::Max,
        symbol: symbol(&k.market),
        interval,
        start_time: Timestamp::from_millis(k.start),
        // MAX sends ET equal to the next period's start.
        end_time: Timestamp::from_millis(k.start) + interval.duration()
            - std::time::Duration::from_millis(1),
        open: Price::new(k.open),
        high: Price::new(k.high),
        low: Price::new(k.low),
        close,
        volume,
        quote_volume: close * volume,
        trade_count: 0,
        closed: k.x,
    })
}

pub fn balance(a: &Account) -> Balance {
    Balance {
        currency: currency(&a.currency),
        available: a.balance,
        locked: a.locked,
        borrowed: a.principal.unwrap_or_default(),
        interest: a.interest.unwrap_or_default(),
    }
}

pub fn side(s: &str) -> Result<Side> {
    match s {
        "buy" | "bid" => Ok(Side::Buy),
        "sell" | "ask" => Ok(Side::Sell),
        other => Err(bad(format!("side {other:?}"))),
    }
}

fn side_str(side: Side) -> &'static str {
    match side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

/// MAX order state, read with the executed and total volume: `done` and
/// `finalizing` mean the order is over, which is a fill only if something
/// executed.
pub fn status(state: &str, executed: Decimal, volume: Decimal) -> Result<OrderStatus> {
    Ok(match state {
        "wait" | "convert" if executed.is_zero() => OrderStatus::New,
        "wait" | "convert" => OrderStatus::PartiallyFilled,
        "done" | "finalizing" if executed >= volume => OrderStatus::Filled,
        // Over without filling completely: canceled (fills are kept).
        "done" | "finalizing" | "cancel" => OrderStatus::Canceled,
        "failed" => OrderStatus::Rejected,
        other => return Err(bad(format!("order state {other:?}"))),
    })
}

pub fn order_kind(
    ord_type: &str,
    price: Option<Decimal>,
    stop_price: Option<Decimal>,
) -> Result<OrderKind> {
    let price = || {
        price
            .map(Price::new)
            .ok_or_else(|| bad(format!("{ord_type} order without price")))
    };
    let stop = || {
        stop_price
            .map(Price::new)
            .ok_or_else(|| bad(format!("{ord_type} order without stop price")))
    };
    Ok(match ord_type {
        "market" => OrderKind::Market,
        "limit" => OrderKind::Limit {
            price: price()?,
            time_in_force: TimeInForce::Gtc,
            post_only: false,
        },
        "post_only" => OrderKind::Limit {
            price: price()?,
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        },
        "ioc_limit" => OrderKind::Limit {
            price: price()?,
            time_in_force: TimeInForce::Ioc,
            post_only: false,
        },
        "stop_market" => OrderKind::StopMarket {
            stop_price: stop()?,
        },
        "stop_limit" => OrderKind::StopLimit {
            time_in_force: TimeInForce::Gtc,
            price: price()?,
            stop_price: stop()?,
        },
        other => return Err(bad(format!("order type {other:?}"))),
    })
}

/// Request parameters for `POST /wallet/:type/order`.
pub fn submit_params(order: &SubmitOrder) -> Result<Vec<(&'static str, String)>> {
    let unsupported = |what: &str| Err(ExchangeError::Unsupported(format!("MAX: {what}")));
    if order.margin_side_effect != MarginSideEffect::None {
        return unsupported("borrowing and repaying through orders (use the loan API)");
    }
    if order.reduce_only {
        return unsupported("reduce-only orders");
    }
    let mut params = vec![
        ("market", local_symbol(&order.symbol)),
        ("side", side_str(order.side).to_owned()),
        ("volume", order.quantity.get().normalize().to_string()),
    ];
    let (ord_type, price, stop) = match order.kind {
        OrderKind::Market => ("market", None, None),
        OrderKind::Limit {
            price,
            time_in_force,
            post_only,
        } => match (time_in_force, post_only) {
            (_, true) => ("post_only", Some(price), None),
            (TimeInForce::Gtc, false) => ("limit", Some(price), None),
            (TimeInForce::Ioc, false) => ("ioc_limit", Some(price), None),
            (TimeInForce::Fok, false) => return unsupported("fill-or-kill orders"),
        },
        OrderKind::StopMarket { stop_price } => ("stop_market", None, Some(stop_price)),
        OrderKind::StopLimit {
            price, stop_price, ..
        } => ("stop_limit", Some(price), Some(stop_price)),
        OrderKind::TakeProfitMarket { .. } | OrderKind::TakeProfitLimit { .. } => {
            return unsupported("take-profit orders");
        }
    };
    params.push(("ord_type", ord_type.to_owned()));
    if let Some(price) = price {
        params.push(("price", price.get().normalize().to_string()));
    }
    if let Some(stop) = stop {
        params.push(("stop_price", stop.get().normalize().to_string()));
    }
    if let Some(id) = &order.client_order_id {
        params.push(("client_oid", id.as_str().to_owned()));
    }
    Ok(params)
}

pub fn rest_order(o: &RestOrder, market_type: MarketType) -> Result<Order> {
    Ok(Order {
        exchange: ExchangeId::Max,
        market_type,
        order_id: OrderId::from(o.id),
        client_order_id: o
            .client_oid
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(ClientOrderId::new),
        symbol: symbol(&o.market),
        side: side(&o.side)?,
        kind: order_kind(&o.ord_type, o.price, o.stop_price)?,
        quantity: Quantity::new(o.volume),
        executed_quantity: Quantity::new(o.executed_volume),
        status: status(&o.state, o.executed_volume, o.volume)?,
        reduce_only: false,
        created_at: Timestamp::from_millis(o.created_at),
        updated_at: Timestamp::from_millis(o.updated_at),
    })
}

pub fn ws_order(o: &WsOrder, market_type: MarketType) -> Result<Order> {
    Ok(Order {
        exchange: ExchangeId::Max,
        market_type,
        order_id: OrderId::from(o.i),
        client_order_id: o
            .ci
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(ClientOrderId::new),
        symbol: symbol(&o.market),
        side: side(&o.sd)?,
        kind: order_kind(&o.ot, o.p, o.sp)?,
        quantity: Quantity::new(o.v),
        executed_quantity: Quantity::new(o.ev),
        status: status(&o.state, o.ev, o.v)?,
        reduce_only: false,
        created_at: Timestamp::from_millis(o.created_at),
        updated_at: Timestamp::from_millis(o.updated_at.unwrap_or(o.created_at)),
    })
}

pub fn ws_trade(t: &WsUserTrade, market_type: MarketType) -> Result<Trade> {
    let price = Price::new(t.p);
    let quantity = Quantity::new(t.v);
    Ok(Trade {
        exchange: ExchangeId::Max,
        market_type,
        trade_id: TradeId::from(t.i),
        order_id: OrderId::from(t.oi),
        client_order_id: t
            .ci
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(ClientOrderId::new),
        symbol: symbol(&t.market),
        side: side(&t.sd)?,
        price,
        quantity,
        quote_quantity: t.funds.map(Amount::new).unwrap_or(price * quantity),
        is_maker: t.m,
        fee: t.f,
        fee_currency: currency(&t.fc),
        traded_at: Timestamp::from_millis(t.time),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn units() {
        assert_eq!(unit(2), dec!(0.01));
        assert_eq!(unit(0), dec!(1));
        assert_eq!(unit(-3), dec!(1000));
    }

    #[test]
    fn statuses() {
        assert_eq!(status("wait", dec!(0), dec!(1)).unwrap(), OrderStatus::New);
        assert_eq!(
            status("wait", dec!(0.5), dec!(1)).unwrap(),
            OrderStatus::PartiallyFilled
        );
        assert_eq!(
            status("done", dec!(1), dec!(1)).unwrap(),
            OrderStatus::Filled
        );
        assert_eq!(
            status("done", dec!(0), dec!(1)).unwrap(),
            OrderStatus::Canceled
        );
        assert_eq!(
            status("cancel", dec!(0.3), dec!(1)).unwrap(),
            OrderStatus::Canceled
        );
        assert_eq!(
            status("failed", dec!(0), dec!(1)).unwrap(),
            OrderStatus::Rejected
        );
        assert!(status("weird", dec!(0), dec!(1)).is_err());
    }

    #[test]
    fn submit_params_per_kind() {
        let sym = Symbol::new("BTCUSDT");
        let p = submit_params(
            &SubmitOrder::limit(
                sym.clone(),
                Side::Buy,
                Price::new(dec!(30000.10)),
                Quantity::new(dec!(0.00100)),
            )
            .with_client_order_id("ak1".into()),
        )
        .unwrap();
        let get = |k: &str| p.iter().find(|(key, _)| *key == k).map(|(_, v)| v.as_str());
        assert_eq!(get("market"), Some("btcusdt"));
        assert_eq!(get("ord_type"), Some("limit"));
        assert_eq!(get("price"), Some("30000.1"));
        assert_eq!(get("volume"), Some("0.001"));
        assert_eq!(get("client_oid"), Some("ak1"));

        let post_only = SubmitOrder::new(
            sym.clone(),
            Side::Sell,
            OrderKind::Limit {
                price: Price::new(dec!(1)),
                time_in_force: TimeInForce::Gtc,
                post_only: true,
            },
            Quantity::new(dec!(1)),
        );
        assert!(
            submit_params(&post_only)
                .unwrap()
                .contains(&("ord_type", "post_only".into()))
        );
        let borrow = SubmitOrder::market(sym, Side::Buy, Quantity::new(dec!(1)))
            .with_margin_side_effect(MarginSideEffect::Borrow);
        assert!(matches!(
            submit_params(&borrow),
            Err(ExchangeError::Unsupported(_))
        ));
    }

    #[test]
    fn float_klines_keep_their_digits() {
        let k = kline(
            &Symbol::new("BTCUSDT"),
            Interval::H1,
            (1769904000, 81055.54, 81055.54, 78527.92, 78540.65, 0.0085),
            Timestamp::from_millis(i64::MAX),
        )
        .unwrap();
        assert_eq!(k.open.get(), dec!(81055.54));
        assert_eq!(k.close.get(), dec!(78540.65));
        assert_eq!(k.start_time.as_millis(), 1769904000000);
        assert_eq!(k.end_time.as_millis(), 1769904000000 + 3_600_000 - 1);
        assert!(k.closed);
    }
}
