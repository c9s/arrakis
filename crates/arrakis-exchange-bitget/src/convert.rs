//! Conversions between Bitget wire formats and arrakis types.

use std::time::Duration;

use arrakis_types::{
    Amount, Balance, ClientOrderId, Currency, ExchangeError, ExchangeId, Interval, KLine,
    MarginSideEffect, Market, MarketType, Order, OrderId, OrderKind, OrderStatus, Price, Quantity,
    Side, SubmitOrder, Symbol, TimeInForce, Timestamp, Trade, TradeId,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::model::{Asset, CandleRow, RestOrder, SymbolInfo, WsBalance, WsOrder};

type Result<T> = std::result::Result<T, ExchangeError>;

/// Bitget's client order ids are at most 50 characters; bbgo keeps to 36.
const MAX_CLIENT_ORDER_ID: usize = 50;

fn bad(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::Other(format!("unexpected Bitget data: {what}"))
}

fn unsupported<T>(what: &str) -> Result<T> {
    Err(ExchangeError::Unsupported(format!("Bitget spot: {what}")))
}

/// Bitget spot symbols are already `BTCUSDT`.
pub fn local_symbol(symbol: &Symbol) -> String {
    symbol.as_str().to_owned()
}

pub fn symbol(inst_id: &str) -> Symbol {
    Symbol::new(inst_id.to_ascii_uppercase())
}

fn currency(coin: &str) -> Currency {
    Currency::new(coin.to_ascii_uppercase())
}

/// `10^-places`; a negative `places` gives 10, 100, 1000...
fn unit(places: i64) -> Decimal {
    let exp = u32::try_from(places.unsigned_abs()).unwrap_or(28).min(28);
    if places >= 0 {
        Decimal::new(1, exp)
    } else {
        Decimal::from(10u64.saturating_pow(exp))
    }
}

/// Online symbols only: `gray` ones are announced but not trading yet.
pub fn market(info: &SymbolInfo, market_type: MarketType) -> Option<Market> {
    if info.status != "online" {
        return None;
    }
    let tick = unit(info.price_precision);
    let step = unit(info.quantity_precision);
    let max_quantity = if info.max_trade_amount.is_zero() {
        Decimal::from(10_000_000_000u64)
    } else {
        info.max_trade_amount
    };
    Some(Market {
        exchange: ExchangeId::Bitget,
        market_type,
        symbol: symbol(&info.symbol),
        local_symbol: info.symbol.clone(),
        base_currency: currency(&info.base_coin),
        quote_currency: currency(&info.quote_coin),
        tick_size: Price::new(tick),
        step_size: Quantity::new(step),
        min_price: Price::new(tick),
        max_price: Price::new(Decimal::from(1_000_000_000)),
        min_quantity: Quantity::new(info.min_trade_amount.max(step)),
        max_quantity: Quantity::new(max_quantity),
        // Bitget states the minimum in USDT for every quote currency; exact
        // for the USDT (and USDC-pegged) markets most strategies trade.
        min_notional: Amount::new(info.min_trade_usdt),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

/// REST `granularity`. Six hours and longer use the UTC-aligned variants,
/// like the rest of arrakis (Bitget's plain `6h`, `1day`... follow UTC+8).
pub fn granularity(interval: Interval) -> Result<&'static str> {
    Ok(match interval {
        Interval::M1 => "1min",
        Interval::M3 => "3min",
        Interval::M5 => "5min",
        Interval::M15 => "15min",
        Interval::M30 => "30min",
        Interval::H1 => "1h",
        Interval::H4 => "4h",
        Interval::H6 => "6Hutc",
        Interval::H12 => "12Hutc",
        Interval::D1 => "1Dutc",
        Interval::D3 => "3Dutc",
        Interval::W1 => "1Wutc",
        other => return unsupported(&format!("no {other} klines")),
    })
}

/// WebSocket candle channel for `interval`, matching [`granularity`].
pub fn candle_channel(interval: Interval) -> Result<&'static str> {
    Ok(match interval {
        Interval::M1 => "candle1m",
        Interval::M3 => "candle3m",
        Interval::M5 => "candle5m",
        Interval::M15 => "candle15m",
        Interval::M30 => "candle30m",
        Interval::H1 => "candle1H",
        Interval::H4 => "candle4H",
        Interval::H6 => "candle6Hutc",
        Interval::H12 => "candle12Hutc",
        Interval::D1 => "candle1Dutc",
        Interval::D3 => "candle3Dutc",
        Interval::W1 => "candle1Wutc",
        other => return unsupported(&format!("no {other} klines")),
    })
}

pub fn channel_interval(channel: &str) -> Option<Interval> {
    Some(match channel {
        "candle1m" => Interval::M1,
        "candle3m" => Interval::M3,
        "candle5m" => Interval::M5,
        "candle15m" => Interval::M15,
        "candle30m" => Interval::M30,
        "candle1H" => Interval::H1,
        "candle4H" => Interval::H4,
        "candle6Hutc" => Interval::H6,
        "candle12Hutc" => Interval::H12,
        "candle1Dutc" => Interval::D1,
        "candle3Dutc" => Interval::D3,
        "candle1Wutc" => Interval::W1,
        _ => return None,
    })
}

/// A candle row; `closed` is decided by the caller (REST: by time; stream:
/// when the next candle starts).
pub fn kline(symbol: &Symbol, interval: Interval, row: &CandleRow, closed: bool) -> Result<KLine> {
    let [time, open, high, low, close, volume, quote_volume, ..] = row.as_slice() else {
        return Err(bad(format!("candle with {} fields", row.len())));
    };
    let start = Timestamp::from_millis(i64::try_from(*time).map_err(bad)?);
    Ok(KLine {
        exchange: ExchangeId::Bitget,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: start + interval.duration() - Duration::from_millis(1),
        open: Price::new(*open),
        high: Price::new(*high),
        low: Price::new(*low),
        close: Price::new(*close),
        volume: Quantity::new(*volume),
        quote_volume: Amount::new(*quote_volume),
        trade_count: 0,
        closed,
    })
}

pub fn balance(a: &Asset) -> Balance {
    Balance {
        locked: a.frozen + a.locked,
        ..Balance::new(currency(&a.coin), a.available)
    }
}

pub fn ws_balance(b: &WsBalance) -> Balance {
    Balance {
        locked: b.frozen.unwrap_or_default() + b.locked.unwrap_or_default(),
        ..Balance::new(currency(&b.coin), b.available)
    }
}

pub fn side(s: &str) -> Result<Side> {
    match s {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        other => Err(bad(format!("side {other:?}"))),
    }
}

fn side_str(side: Side) -> &'static str {
    match side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

pub fn status(s: &str) -> Result<OrderStatus> {
    Ok(match s {
        "init" | "new" | "live" => OrderStatus::New,
        "partially_filled" | "partial_fill" => OrderStatus::PartiallyFilled,
        "filled" | "full_fill" => OrderStatus::Filled,
        "cancelled" | "canceled" => OrderStatus::Canceled,
        other => return Err(bad(format!("order status {other:?}"))),
    })
}

/// Order kind from `orderType` and `force`. REST order queries carry no
/// `force`, so their limit orders read as GTC.
pub fn order_kind(
    order_type: &str,
    force: Option<&str>,
    price: Option<Decimal>,
) -> Result<OrderKind> {
    match order_type {
        "market" => Ok(OrderKind::Market),
        "limit" => {
            let price = price
                .filter(|p| !p.is_zero())
                .map(Price::new)
                .ok_or_else(|| bad("limit order without price"))?;
            let (time_in_force, post_only) = match force.unwrap_or("gtc") {
                "gtc" | "normal" => (TimeInForce::Gtc, false),
                "post_only" => (TimeInForce::Gtc, true),
                "ioc" => (TimeInForce::Ioc, false),
                "fok" => (TimeInForce::Fok, false),
                other => return Err(bad(format!("force {other:?}"))),
            };
            Ok(OrderKind::Limit {
                price,
                time_in_force,
                post_only,
            })
        }
        other => Err(bad(format!("order type {other:?}"))),
    }
}

/// Base quantity of a market buy, whose `size` is a quote amount: what
/// executed once the order is over, else that plus what the rest of the
/// quote amount buys at the average price so far.
fn market_buy_quantity(
    status: OrderStatus,
    quote_size: Decimal,
    executed: Decimal,
    executed_quote: Decimal,
    price_avg: Decimal,
) -> Decimal {
    match status {
        OrderStatus::PartiallyFilled if !price_avg.is_zero() => {
            executed + (quote_size - executed_quote).max(Decimal::ZERO) / price_avg
        }
        _ => executed,
    }
}

/// JSON body of `POST /api/v2/spot/trade/place-order`.
///
/// Refused: stop and take-profit orders (Bitget's plan-order API), reduce
/// only, margin side effects, and market buys. Bitget sizes a market buy in
/// the quote currency; converting the base quantity through a ticker price
/// would buy a different amount than asked.
pub fn submit_body(order: &SubmitOrder) -> Result<Value> {
    if order.margin_side_effect != MarginSideEffect::None {
        return unsupported("margin side effects");
    }
    if order.reduce_only {
        return unsupported("reduce-only orders");
    }
    let (order_type, force, price) = match order.kind {
        OrderKind::Market if order.side == Side::Buy => {
            return unsupported("market buys (Bitget sizes them in the quote currency)");
        }
        OrderKind::Market => ("market", "gtc", None),
        OrderKind::Limit {
            price,
            time_in_force,
            post_only,
        } => {
            let force = match (time_in_force, post_only) {
                (TimeInForce::Gtc, true) => "post_only",
                (_, true) => return unsupported("post-only with IOC or FOK"),
                (TimeInForce::Gtc, false) => "gtc",
                (TimeInForce::Ioc, false) => "ioc",
                (TimeInForce::Fok, false) => "fok",
            };
            ("limit", force, Some(price))
        }
        OrderKind::StopMarket { .. }
        | OrderKind::StopLimit { .. }
        | OrderKind::TakeProfitMarket { .. }
        | OrderKind::TakeProfitLimit { .. } => {
            return unsupported("stop and take-profit orders (plan orders)");
        }
    };
    let mut body = json!({
        "symbol": local_symbol(&order.symbol),
        "side": side_str(order.side),
        "orderType": order_type,
        "force": force,
        "size": order.quantity.get().normalize().to_string(),
    });
    if let Some(price) = price {
        body["price"] = Value::from(price.get().normalize().to_string());
    }
    if let Some(id) = &order.client_order_id {
        if id.as_str().len() > MAX_CLIENT_ORDER_ID {
            return Err(ExchangeError::Rejected {
                code: None,
                message: format!("client order id longer than {MAX_CLIENT_ORDER_ID} characters"),
            });
        }
        body["clientOid"] = Value::from(id.as_str());
    }
    Ok(body)
}

fn order_id(id: Option<&String>) -> Result<OrderId> {
    id.map(OrderId::new).ok_or_else(|| bad("order without id"))
}

fn client_order_id(id: Option<&String>) -> Option<ClientOrderId> {
    id.map(ClientOrderId::new)
}

pub fn rest_order(o: &RestOrder, market_type: MarketType) -> Result<Order> {
    let side = side(&o.side)?;
    let status = status(&o.status)?;
    let executed = o.base_volume.unwrap_or_default();
    let price_avg = o.price_avg.unwrap_or_default();
    let limit_price = o.price.filter(|p| !p.is_zero()).or(o.price_avg);
    let quantity = if o.order_type == "market" && side == Side::Buy {
        market_buy_quantity(
            status,
            o.size,
            executed,
            o.quote_volume.unwrap_or_default(),
            price_avg,
        )
    } else {
        o.size
    };
    Ok(Order {
        exchange: ExchangeId::Bitget,
        market_type,
        order_id: order_id(o.order_id.as_ref())?,
        client_order_id: client_order_id(o.client_oid.as_ref()),
        symbol: symbol(&o.symbol),
        side,
        kind: order_kind(&o.order_type, None, limit_price)?,
        quantity: Quantity::new(quantity),
        executed_quantity: Quantity::new(executed),
        status,
        reduce_only: false,
        created_at: Timestamp::from_millis(o.c_time),
        updated_at: Timestamp::from_millis(o.u_time),
    })
}

pub fn ws_order(o: &WsOrder, market_type: MarketType) -> Result<Order> {
    let side = side(&o.side)?;
    let status = status(&o.status)?;
    let executed = o.acc_base_volume.unwrap_or_default();
    let price_avg = o.price_avg.unwrap_or_default();
    let quantity = if o.order_type == "market" && side == Side::Buy {
        market_buy_quantity(
            status,
            o.new_size,
            executed,
            executed * price_avg,
            price_avg,
        )
    } else {
        o.new_size
    };
    Ok(Order {
        exchange: ExchangeId::Bitget,
        market_type,
        order_id: order_id(o.order_id.as_ref())?,
        client_order_id: client_order_id(o.client_oid.as_ref()),
        symbol: symbol(&o.inst_id),
        side,
        kind: order_kind(&o.order_type, o.force.as_deref(), o.price)?,
        quantity: Quantity::new(quantity),
        executed_quantity: Quantity::new(executed),
        status,
        reduce_only: false,
        created_at: Timestamp::from_millis(o.c_time),
        updated_at: Timestamp::from_millis(o.u_time),
    })
}

/// The fill an `orders` update reports, if it reports one.
pub fn ws_fill(o: &WsOrder, market_type: MarketType) -> Result<Option<Trade>> {
    let Some(trade_id) = &o.trade_id else {
        return Ok(None);
    };
    let price = Price::new(o.fill_price.ok_or_else(|| bad("fill without price"))?);
    let quantity = Quantity::new(o.base_volume.ok_or_else(|| bad("fill without volume"))?);
    let traded_at = match &o.fill_time {
        Some(t) => Timestamp::from_millis(t.parse().map_err(bad)?),
        None => Timestamp::from_millis(o.u_time),
    };
    let is_maker = match o.trade_scope.as_deref() {
        Some("M" | "maker") => true,
        Some("T" | "taker") => false,
        other => return Err(bad(format!("trade scope {other:?}"))),
    };
    let fee_coin = o.fill_fee_coin.as_deref().unwrap_or_default();
    Ok(Some(Trade {
        exchange: ExchangeId::Bitget,
        market_type,
        trade_id: TradeId::new(trade_id),
        order_id: order_id(o.order_id.as_ref())?,
        client_order_id: client_order_id(o.client_oid.as_ref()),
        symbol: symbol(&o.inst_id),
        side: side(&o.side)?,
        price,
        quantity,
        quote_quantity: price * quantity,
        is_maker,
        // Bitget reports fees as negative amounts.
        fee: o.fill_fee.unwrap_or_default().abs(),
        fee_currency: currency(fee_coin),
        traded_at,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn units() {
        assert_eq!(unit(2), dec!(0.01));
        assert_eq!(unit(0), dec!(1));
        assert_eq!(unit(-2), dec!(100));
    }

    #[test]
    fn statuses() {
        assert_eq!(status("live").unwrap(), OrderStatus::New);
        assert_eq!(status("init").unwrap(), OrderStatus::New);
        assert_eq!(
            status("partially_filled").unwrap(),
            OrderStatus::PartiallyFilled
        );
        assert_eq!(status("filled").unwrap(), OrderStatus::Filled);
        assert_eq!(status("cancelled").unwrap(), OrderStatus::Canceled);
        assert!(status("weird").is_err());
    }

    #[test]
    fn intervals_round_trip_through_channels() {
        for interval in [
            Interval::M1,
            Interval::M3,
            Interval::M5,
            Interval::M15,
            Interval::M30,
            Interval::H1,
            Interval::H4,
            Interval::H6,
            Interval::H12,
            Interval::D1,
            Interval::D3,
            Interval::W1,
        ] {
            let channel = candle_channel(interval).unwrap();
            assert_eq!(channel_interval(channel), Some(interval));
            granularity(interval).unwrap();
        }
        assert!(matches!(
            granularity(Interval::H2),
            Err(ExchangeError::Unsupported(_))
        ));
        assert!(candle_channel(Interval::S1).is_err());
    }

    #[test]
    fn submit_body_per_kind() {
        let sym = Symbol::new("BTCUSDT");
        let body = submit_body(
            &SubmitOrder::limit(
                sym.clone(),
                Side::Buy,
                Price::new(dec!(66000.00)),
                Quantity::new(dec!(0.000090)),
            )
            .with_client_order_id("ak1".into()),
        )
        .unwrap();
        assert_eq!(
            body,
            json!({"symbol": "BTCUSDT", "side": "buy", "orderType": "limit", "force": "gtc",
                   "price": "66000", "size": "0.00009", "clientOid": "ak1"})
        );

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
        assert_eq!(submit_body(&post_only).unwrap()["force"], "post_only");

        let sell = submit_body(&SubmitOrder::market(
            sym.clone(),
            Side::Sell,
            Quantity::new(dec!(0.5)),
        ))
        .unwrap();
        assert_eq!(
            (sell["orderType"].as_str(), sell.get("price")),
            (Some("market"), None)
        );

        for refused in [
            SubmitOrder::market(sym.clone(), Side::Buy, Quantity::new(dec!(1))),
            SubmitOrder::market(sym.clone(), Side::Sell, Quantity::new(dec!(1)))
                .with_margin_side_effect(MarginSideEffect::Borrow),
            SubmitOrder::new(
                sym.clone(),
                Side::Sell,
                OrderKind::StopMarket {
                    stop_price: Price::new(dec!(1)),
                },
                Quantity::new(dec!(1)),
            ),
        ] {
            assert!(
                matches!(submit_body(&refused), Err(ExchangeError::Unsupported(_))),
                "{refused:?}"
            );
        }
    }

    #[test]
    fn market_buy_quantity_is_in_base() {
        // Filled: what executed.
        assert_eq!(
            market_buy_quantity(
                OrderStatus::Filled,
                dec!(6),
                dec!(0.000089),
                dec!(5.995),
                dec!(67360)
            ),
            dec!(0.000089)
        );
        // Partially filled: executed plus the rest of the quote at the average.
        assert_eq!(
            market_buy_quantity(
                OrderStatus::PartiallyFilled,
                dec!(39),
                dec!(30),
                dec!(15),
                dec!(0.5)
            ),
            dec!(78)
        );
        assert_eq!(
            market_buy_quantity(OrderStatus::New, dec!(6), dec!(0), dec!(0), dec!(0)),
            dec!(0)
        );
    }

    #[test]
    fn history_orders_from_bbgo_testdata() {
        let envelope: crate::model::Envelope = serde_json::from_str(include_str!(
            "../tests/testdata/get_history_orders_request.json"
        ))
        .unwrap();
        let orders: Vec<RestOrder> = serde_json::from_value(envelope.data).unwrap();
        // A filled market buy of 6 USDT: its quantity is what it bought.
        let buy = rest_order(&orders[0], MarketType::Spot).unwrap();
        assert_eq!(
            (buy.kind, buy.status),
            (OrderKind::Market, OrderStatus::Filled)
        );
        assert_eq!(buy.quantity.get(), dec!(0.000089));
        assert_eq!(buy.executed_quantity.get(), dec!(0.000089));
        // A canceled limit buy: `price` is set, `priceAvg` is 0.
        let limit = rest_order(&orders[1], MarketType::Spot).unwrap();
        assert_eq!(limit.status, OrderStatus::Canceled);
        assert!(matches!(limit.kind, OrderKind::Limit { price, .. } if price.get() == dec!(66000)));
        assert_eq!(limit.quantity.get(), dec!(0.00009));
    }
}
