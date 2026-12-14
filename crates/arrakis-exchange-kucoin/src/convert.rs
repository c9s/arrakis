//! Conversions between KuCoin wire formats and arrakis types.

use std::time::Duration;

use arrakis_types::{
    Amount, Balance, ClientOrderId, Currency, ExchangeError, ExchangeId, Interval, KLine,
    MarginSideEffect, Market, MarketType, Order, OrderId, OrderKind, OrderStatus, Price, Quantity,
    Side, SubmitOrder, Symbol, TimeInForce, Timestamp, Trade, TradeId,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::model::{Account, RestOrder, SymbolInfo, WsBalance, WsOrderChange};

type Result<T> = std::result::Result<T, ExchangeError>;

fn bad(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::Other(format!("unexpected KuCoin data: {what}"))
}

/// `BTC-USDT` -> `BTCUSDT`.
pub fn symbol(local: &str) -> Symbol {
    Symbol::new(local.replace('-', ""))
}

/// The quote currency of a local symbol: `BTC-USDT` -> `USDT`.
fn quote_of(local: &str) -> Currency {
    Currency::new(local.rsplit('-').next().unwrap_or(local))
}

pub fn market(info: &SymbolInfo, market_type: MarketType) -> Option<Market> {
    if !info.enable_trading {
        return None;
    }
    let large = Decimal::from(1_000_000_000u64);
    Some(Market {
        exchange: ExchangeId::Kucoin,
        market_type,
        symbol: symbol(&info.symbol),
        local_symbol: info.symbol.clone(),
        base_currency: Currency::new(&info.base_currency),
        quote_currency: Currency::new(&info.quote_currency),
        tick_size: Price::new(info.price_increment),
        step_size: Quantity::new(info.base_increment),
        min_price: Price::new(info.price_increment),
        max_price: Price::new(large),
        min_quantity: Quantity::new(info.base_min_size),
        max_quantity: Quantity::new(info.base_max_size.unwrap_or(large)),
        min_notional: Amount::new(info.min_funds.unwrap_or(info.quote_min_size)),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

/// KuCoin's kline `type`.
pub fn interval_type(interval: Interval) -> Result<&'static str> {
    Ok(match interval {
        Interval::M1 => "1min",
        Interval::M3 => "3min",
        Interval::M5 => "5min",
        Interval::M15 => "15min",
        Interval::M30 => "30min",
        Interval::H1 => "1hour",
        Interval::H2 => "2hour",
        Interval::H4 => "4hour",
        Interval::H6 => "6hour",
        Interval::H8 => "8hour",
        Interval::H12 => "12hour",
        Interval::D1 => "1day",
        Interval::W1 => "1week",
        other => {
            return Err(ExchangeError::Unsupported(format!(
                "KuCoin has no {other} klines"
            )));
        }
    })
}

pub fn interval_from_type(kind: &str) -> Option<Interval> {
    Some(match kind {
        "1min" => Interval::M1,
        "3min" => Interval::M3,
        "5min" => Interval::M5,
        "15min" => Interval::M15,
        "30min" => Interval::M30,
        "1hour" => Interval::H1,
        "2hour" => Interval::H2,
        "4hour" => Interval::H4,
        "6hour" => Interval::H6,
        "8hour" => Interval::H8,
        "12hour" => Interval::H12,
        "1day" => Interval::D1,
        "1week" => Interval::W1,
        _ => return None,
    })
}

fn dec(s: &str) -> Result<Decimal> {
    s.parse::<Decimal>()
        .or_else(|_| Decimal::from_scientific(s))
        .map_err(|e| bad(format!("{s:?}: {e}")))
}

/// A candle row, REST or WebSocket: start (seconds), open, close, high,
/// low, volume (base), turnover (quote). `closed` is decided by the caller.
pub fn kline(symbol: &Symbol, interval: Interval, row: &[String], closed: bool) -> Result<KLine> {
    let [start, open, close, high, low, volume, turnover] = row else {
        return Err(bad(format!("candle {row:?}")));
    };
    let start: i64 = start.parse().map_err(|_| bad(format!("start {start:?}")))?;
    let start = Timestamp::from_millis(start * 1000);
    Ok(KLine {
        exchange: ExchangeId::Kucoin,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: start + interval.duration() - Duration::from_millis(1),
        open: Price::new(dec(open)?),
        high: Price::new(dec(high)?),
        low: Price::new(dec(low)?),
        close: Price::new(dec(close)?),
        volume: Quantity::new(dec(volume)?),
        quote_volume: Amount::new(dec(turnover)?),
        trade_count: 0,
        closed,
    })
}

/// Balances of the spot ("trade") account; KuCoin also lists the main
/// (funding) and margin accounts.
pub fn balance(a: &Account) -> Option<Balance> {
    (a.account_type == "trade").then(|| Balance {
        currency: Currency::new(&a.currency),
        available: a.available,
        locked: a.holds,
        borrowed: Decimal::ZERO,
        interest: Decimal::ZERO,
    })
}

/// A balance push for the spot account; others are skipped.
pub fn ws_balance(b: &WsBalance) -> Option<Balance> {
    b.relation_event.starts_with("trade.").then(|| Balance {
        currency: Currency::new(&b.currency),
        available: b.available,
        locked: b.hold,
        borrowed: Decimal::ZERO,
        interest: Decimal::ZERO,
    })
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

fn time_in_force(s: Option<&str>) -> TimeInForce {
    match s {
        Some("IOC") => TimeInForce::Ioc,
        Some("FOK") => TimeInForce::Fok,
        // GTT (good till time) is GTC with an expiry, which arrakis does
        // not model.
        _ => TimeInForce::Gtc,
    }
}

/// Status of a REST order: KuCoin reports only whether it is active and
/// whether a cancel happened.
pub fn status(is_active: bool, cancel_exist: bool, dealt: Decimal) -> OrderStatus {
    match (is_active, cancel_exist) {
        (true, _) if dealt.is_zero() => OrderStatus::New,
        (true, _) => OrderStatus::PartiallyFilled,
        (false, true) => OrderStatus::Canceled,
        (false, false) => OrderStatus::Filled,
    }
}

fn order_kind(o: &RestOrder) -> Result<OrderKind> {
    let price = || {
        o.price
            .filter(|p| !p.is_zero())
            .map(Price::new)
            .ok_or_else(|| bad(format!("{} order {} without price", o.order_type, o.id)))
    };
    let stop = o
        .stop
        .as_deref()
        .filter(|s| !s.is_empty())
        .and(o.stop_price.filter(|p| !p.is_zero()))
        .map(Price::new);
    let tif = time_in_force(o.time_in_force.as_deref());
    Ok(match (o.order_type.as_str(), stop) {
        ("market", None) => OrderKind::Market,
        ("market", Some(stop_price)) => OrderKind::StopMarket { stop_price },
        ("limit", None) => OrderKind::Limit {
            price: price()?,
            time_in_force: tif,
            post_only: o.post_only,
        },
        ("limit", Some(stop_price)) => OrderKind::StopLimit {
            price: price()?,
            stop_price,
            time_in_force: tif,
        },
        (other, _) => return Err(bad(format!("order type {other:?}"))),
    })
}

fn client_order_id(id: Option<&str>) -> Option<ClientOrderId> {
    id.filter(|s| !s.is_empty()).map(ClientOrderId::new)
}

pub fn rest_order(o: &RestOrder, market_type: MarketType) -> Result<Order> {
    let dealt = o.deal_size.unwrap_or_default();
    let created = Timestamp::from_millis(o.created_at);
    Ok(Order {
        exchange: ExchangeId::Kucoin,
        market_type,
        order_id: OrderId::new(&o.id),
        client_order_id: client_order_id(o.client_oid.as_deref()),
        symbol: symbol(&o.symbol),
        side: side(&o.side)?,
        kind: order_kind(o)?,
        quantity: Quantity::new(o.size.unwrap_or_default()),
        executed_quantity: Quantity::new(dealt),
        status: status(o.is_active, o.cancel_exist, dealt),
        reduce_only: false,
        created_at: created,
        // KuCoin reports no update time.
        updated_at: created,
    })
}

/// The JSON body of `POST /api/v1/orders`.
pub fn submit_body(order: &SubmitOrder, local_symbol: &str, client_oid: &str) -> Result<Value> {
    let unsupported = |what: &str| Err(ExchangeError::Unsupported(format!("KuCoin: {what}")));
    if order.margin_side_effect != MarginSideEffect::None {
        return unsupported("margin side effects on a spot session");
    }
    if order.reduce_only {
        return unsupported("reduce-only orders");
    }
    let mut body = json!({
        "clientOid": client_oid,
        "symbol": local_symbol,
        "side": side_str(order.side),
        "size": order.quantity.get().normalize().to_string(),
        "tradeType": "TRADE",
    });
    match order.kind {
        OrderKind::Market => body["type"] = "market".into(),
        OrderKind::Limit {
            price,
            time_in_force,
            post_only,
        } => {
            let tif = match time_in_force {
                TimeInForce::Gtc => "GTC",
                TimeInForce::Ioc => "IOC",
                TimeInForce::Fok => "FOK",
            };
            if post_only && time_in_force != TimeInForce::Gtc {
                return unsupported("post-only orders that are not GTC");
            }
            body["type"] = "limit".into();
            body["price"] = price.get().normalize().to_string().into();
            body["timeInForce"] = tif.into();
            if post_only {
                body["postOnly"] = true.into();
            }
        }
        OrderKind::StopMarket { .. } | OrderKind::StopLimit { .. } => {
            return unsupported("stop orders (a separate stop-order API with its own ids)");
        }
        OrderKind::TakeProfitMarket { .. } | OrderKind::TakeProfitLimit { .. } => {
            return unsupported("take-profit orders");
        }
    }
    Ok(body)
}

/// The order as submitted, for when the follow-up lookup fails: KuCoin's
/// place-order response carries only the id.
pub fn submitted_order(
    order: &SubmitOrder,
    order_id: &str,
    client_oid: &str,
    market_type: MarketType,
    now: Timestamp,
) -> Order {
    Order {
        exchange: ExchangeId::Kucoin,
        market_type,
        order_id: OrderId::new(order_id),
        client_order_id: Some(ClientOrderId::new(client_oid)),
        symbol: order.symbol.clone(),
        side: order.side,
        kind: order.kind,
        quantity: order.quantity,
        executed_quantity: Quantity::new(Decimal::ZERO),
        status: OrderStatus::New,
        reduce_only: false,
        created_at: now,
        updated_at: now,
    }
}

fn nanos(ns: i64) -> Timestamp {
    Timestamp::from_millis(ns / 1_000_000)
}

/// An `orderChange` push as an order update. The push carries neither the
/// time in force nor post-only, so limit orders read as GTC.
pub fn ws_order(o: &WsOrderChange, market_type: MarketType) -> Result<Order> {
    let size = o.size.unwrap_or_default();
    let filled = o.filled_size.unwrap_or_default();
    let status = match o.change.as_str() {
        "filled" => OrderStatus::Filled,
        "canceled" => OrderStatus::Canceled,
        "match" if !size.is_zero() && filled >= size => OrderStatus::Filled,
        "open" | "match" | "update" if filled.is_zero() => OrderStatus::New,
        "open" | "match" | "update" => OrderStatus::PartiallyFilled,
        other => return Err(bad(format!("order change {other:?}"))),
    };
    let kind = match o.order_type.as_str() {
        "market" => OrderKind::Market,
        "limit" => OrderKind::Limit {
            price: Price::new(
                o.price
                    .ok_or_else(|| bad(format!("limit order {} without price", o.order_id)))?,
            ),
            time_in_force: TimeInForce::Gtc,
            post_only: false,
        },
        other => return Err(bad(format!("order type {other:?}"))),
    };
    let updated = nanos(o.ts);
    Ok(Order {
        exchange: ExchangeId::Kucoin,
        market_type,
        order_id: OrderId::new(&o.order_id),
        client_order_id: client_order_id(o.client_oid.as_deref()),
        symbol: symbol(&o.symbol),
        side: side(&o.side)?,
        kind,
        quantity: Quantity::new(size),
        executed_quantity: Quantity::new(filled),
        status,
        reduce_only: false,
        created_at: o.order_time.map_or(updated, nanos),
        updated_at: updated,
    })
}

/// The fill a `match` push reports. KuCoin's order channel carries no fee:
/// the trade reads as fee-free in the quote currency, and the real fee is
/// only in `GET /api/v1/fills`.
pub fn ws_trade(o: &WsOrderChange, market_type: MarketType) -> Result<Option<Trade>> {
    if o.change != "match" {
        return Ok(None);
    }
    let missing = |field: &str| bad(format!("match of order {} without {field}", o.order_id));
    let price = Price::new(o.match_price.ok_or_else(|| missing("matchPrice"))?);
    let quantity = Quantity::new(o.match_size.ok_or_else(|| missing("matchSize"))?);
    let trade_id = o.trade_id.as_deref().ok_or_else(|| missing("tradeId"))?;
    Ok(Some(Trade {
        exchange: ExchangeId::Kucoin,
        market_type,
        trade_id: TradeId::new(trade_id),
        order_id: OrderId::new(&o.order_id),
        client_order_id: client_order_id(o.client_oid.as_deref()),
        symbol: symbol(&o.symbol),
        side: side(&o.side)?,
        price,
        quantity,
        quote_quantity: price * quantity,
        is_maker: o.liquidity.as_deref() == Some("maker"),
        fee: Decimal::ZERO,
        fee_currency: quote_of(&o.symbol),
        traded_at: nanos(o.ts),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn symbols() {
        assert_eq!(symbol("BTC-USDT"), Symbol::new("BTCUSDT"));
        assert_eq!(quote_of("CRO-USDT"), Currency::new("USDT"));
    }

    #[test]
    fn intervals_round_trip() {
        for interval in [Interval::M1, Interval::H8, Interval::D1, Interval::W1] {
            let kind = interval_type(interval).unwrap();
            assert_eq!(interval_from_type(kind), Some(interval));
        }
        assert!(interval_type(Interval::S1).is_err());
        assert!(interval_type(Interval::D3).is_err());
    }

    #[test]
    fn statuses() {
        assert_eq!(status(true, false, dec!(0)), OrderStatus::New);
        assert_eq!(status(true, false, dec!(1)), OrderStatus::PartiallyFilled);
        assert_eq!(status(false, true, dec!(0.5)), OrderStatus::Canceled);
        assert_eq!(status(false, false, dec!(1)), OrderStatus::Filled);
    }

    #[test]
    fn candle_column_order_is_open_close_high_low() {
        let row: Vec<String> = ["1700000000", "10", "12", "13", "9", "2", "22.5"]
            .map(String::from)
            .to_vec();
        let k = kline(&Symbol::new("BTCUSDT"), Interval::M1, &row, true).unwrap();
        assert_eq!(k.start_time.as_millis(), 1_700_000_000_000);
        assert_eq!(k.end_time.as_millis(), 1_700_000_059_999);
        assert_eq!(
            (k.open.get(), k.close.get(), k.high.get(), k.low.get()),
            (dec!(10), dec!(12), dec!(13), dec!(9))
        );
        assert_eq!(k.quote_volume.get(), dec!(22.5));
        assert!(kline(&Symbol::new("BTCUSDT"), Interval::M1, &row[..6], true).is_err());
    }

    #[test]
    fn submit_bodies() {
        let sym = Symbol::new("BTCUSDT");
        let limit = SubmitOrder::new(
            sym.clone(),
            Side::Buy,
            OrderKind::Limit {
                price: Price::new(dec!(30000.10)),
                time_in_force: TimeInForce::Gtc,
                post_only: true,
            },
            Quantity::new(dec!(0.00100)),
        );
        let body = submit_body(&limit, "BTC-USDT", "c1").unwrap();
        assert_eq!(
            body,
            json!({
                "clientOid": "c1", "symbol": "BTC-USDT", "side": "buy", "type": "limit",
                "size": "0.001", "price": "30000.1", "timeInForce": "GTC", "postOnly": true,
                "tradeType": "TRADE",
            })
        );
        let market = SubmitOrder::market(sym.clone(), Side::Sell, Quantity::new(dec!(2)));
        let body = submit_body(&market, "BTC-USDT", "c2").unwrap();
        assert_eq!(body["type"], "market");
        assert!(body.get("price").is_none());

        let stop = SubmitOrder::new(
            sym.clone(),
            Side::Sell,
            OrderKind::StopMarket {
                stop_price: Price::new(dec!(1)),
            },
            Quantity::new(dec!(1)),
        );
        assert!(matches!(
            submit_body(&stop, "BTC-USDT", "c3"),
            Err(ExchangeError::Unsupported(_))
        ));
        let borrow = SubmitOrder::market(sym, Side::Buy, Quantity::new(dec!(1)))
            .with_margin_side_effect(MarginSideEffect::Borrow);
        assert!(matches!(
            submit_body(&borrow, "BTC-USDT", "c4"),
            Err(ExchangeError::Unsupported(_))
        ));
    }
}
