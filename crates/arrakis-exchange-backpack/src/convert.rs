//! Backpack wire types <-> arrakis types. Pure functions.

use std::collections::HashMap;
use std::sync::Mutex;

use arrakis_exchange::Result;
use arrakis_types::{
    Amount, Balance, ClientOrderId, Currency, ExchangeError, ExchangeId, Interval, KLine, Market,
    MarketType, Order, OrderId, OrderKind, OrderStatus, Price, Quantity, Side, SubmitOrder, Symbol,
    TimeInForce, Timestamp, Trade, TradeId,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::model::{CapitalEntry, KLineRow, MarketInfo, RestOrder, WsKLine, WsOrderUpdate};
use crate::rest::Params;

/// `SOL_USDC` -> `SOLUSDC`.
pub fn symbol(local: &str) -> Symbol {
    Symbol::new(local.replace('_', ""))
}

fn currency(code: &str) -> Currency {
    Currency::new(code.to_ascii_uppercase())
}

fn other(message: impl Into<String>) -> ExchangeError {
    ExchangeError::Other(message.into())
}

/// Spot markets that accept orders. `None` for other market types and
/// closed books.
pub fn market(m: &MarketInfo) -> Option<Market> {
    if m.market_type != "SPOT" || !m.visible || m.order_book_state == "Closed" {
        return None;
    }
    let price = &m.filters.price;
    let quantity = &m.filters.quantity;
    let max = Decimal::from(1_000_000_000_000u64);
    Some(Market {
        exchange: ExchangeId::Backpack,
        market_type: MarketType::Spot,
        symbol: Symbol::new(format!("{}{}", m.base_symbol, m.quote_symbol)),
        local_symbol: m.symbol.clone(),
        base_currency: currency(&m.base_symbol),
        quote_currency: currency(&m.quote_symbol),
        tick_size: Price::new(price.tick_size),
        step_size: Quantity::new(quantity.step_size),
        min_price: Price::new(price.min_price.max(price.tick_size)),
        max_price: Price::new(price.max_price.unwrap_or(max)),
        min_quantity: Quantity::new(quantity.min_quantity.max(quantity.step_size)),
        max_quantity: Quantity::new(quantity.max_quantity.unwrap_or(max)),
        // Backpack has no minimum order value, only a minimum quantity.
        min_notional: Amount::new(Decimal::ZERO),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

/// Backpack kline times: `2026-09-02 06:56:00` (REST) or
/// `2026-09-02T16:44:00` (stream), UTC without a zone.
pub fn naive_utc(text: &str) -> Result<Timestamp> {
    let civil: jiff::civil::DateTime = text
        .trim()
        .replacen(' ', "T", 1)
        .parse()
        .map_err(|e| other(format!("bad Backpack time {text:?}: {e}")))?;
    let timestamp = jiff::tz::Offset::UTC
        .to_timestamp(civil)
        .map_err(|e| other(format!("bad Backpack time {text:?}: {e}")))?;
    Ok(Timestamp::from(timestamp))
}

/// Stream engine times are microseconds.
pub fn micros(us: i64) -> Timestamp {
    Timestamp::from_millis(us.div_euclid(1000))
}

fn end_of(start: Timestamp, interval: Interval) -> Timestamp {
    start + interval.duration() - std::time::Duration::from_millis(1)
}

/// A REST kline, `None` for an interval without trades (null prices).
pub fn kline(
    symbol: &Symbol,
    interval: Interval,
    row: &KLineRow,
    now: Timestamp,
) -> Result<Option<KLine>> {
    let (Some(open), Some(high), Some(low), Some(close)) = (row.open, row.high, row.low, row.close)
    else {
        return Ok(None);
    };
    let start = naive_utc(&row.start)?;
    let end_time = end_of(start, interval);
    Ok(Some(KLine {
        exchange: ExchangeId::Backpack,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time,
        open: Price::new(open),
        high: Price::new(high),
        low: Price::new(low),
        close: Price::new(close),
        volume: Quantity::new(row.volume.unwrap_or_default()),
        quote_volume: Amount::new(row.quote_volume.unwrap_or_default()),
        trade_count: row.trades.and_then(|t| u64::try_from(t).ok()).unwrap_or(0),
        closed: end_time < now,
    }))
}

/// A stream kline, `None` while the interval has no trades.
pub fn ws_kline(k: &WsKLine, interval: Interval) -> Result<Option<KLine>> {
    let (Some(open), Some(high), Some(low), Some(close)) = (k.open, k.high, k.low, k.close) else {
        return Ok(None);
    };
    let start = naive_utc(&k.start)?;
    Ok(Some(KLine {
        exchange: ExchangeId::Backpack,
        symbol: symbol(&k.symbol),
        interval,
        start_time: start,
        end_time: end_of(start, interval),
        open: Price::new(open),
        high: Price::new(high),
        low: Price::new(low),
        close: Price::new(close),
        volume: Quantity::new(k.volume.unwrap_or_default()),
        // The stream does not carry the quote volume.
        quote_volume: Amount::new(Decimal::ZERO),
        trade_count: k.trades,
        closed: k.closed,
    }))
}

/// Staked funds cannot trade either, so they count as locked.
pub fn balance(asset: &str, entry: &CapitalEntry) -> Balance {
    balance_parts(asset, entry.available, entry.locked, entry.staked)
}

pub fn balance_parts(asset: &str, available: Decimal, locked: Decimal, staked: Decimal) -> Balance {
    Balance {
        locked: locked + staked,
        ..Balance::new(currency(asset), available)
    }
}

pub fn side(text: &str) -> Result<Side> {
    match text {
        "Bid" => Ok(Side::Buy),
        "Ask" => Ok(Side::Sell),
        other_side => Err(other(format!("unknown Backpack side {other_side:?}"))),
    }
}

fn side_param(side: Side) -> &'static str {
    match side {
        Side::Buy => "Bid",
        Side::Sell => "Ask",
    }
}

pub fn status(text: &str) -> Result<OrderStatus> {
    Ok(match text {
        "New" | "TriggerPending" => OrderStatus::New,
        "PartiallyFilled" => OrderStatus::PartiallyFilled,
        "Filled" => OrderStatus::Filled,
        "Cancelled" => OrderStatus::Canceled,
        "Expired" => OrderStatus::Expired,
        "TriggerFailed" => OrderStatus::Rejected,
        unknown => return Err(other(format!("unknown Backpack order status {unknown:?}"))),
    })
}

fn time_in_force(text: Option<&str>) -> TimeInForce {
    match text {
        Some("IOC") => TimeInForce::Ioc,
        Some("FOK") => TimeInForce::Fok,
        _ => TimeInForce::Gtc,
    }
}

/// `orderType` is `Limit`/`Market` over REST and `LIMIT`/`MARKET` on the
/// stream; a trigger price makes it a stop order.
fn kind(
    order_type: &str,
    price: Option<Decimal>,
    trigger: Option<Decimal>,
    tif: Option<&str>,
    post_only: bool,
) -> Result<OrderKind> {
    let limit = order_type.eq_ignore_ascii_case("limit");
    if !limit && !order_type.eq_ignore_ascii_case("market") {
        return Err(other(format!("unknown Backpack order type {order_type:?}")));
    }
    let price = || {
        price
            .map(Price::new)
            .ok_or_else(|| other("Backpack limit order without a price"))
    };
    Ok(match (limit, trigger) {
        (true, None) => OrderKind::Limit {
            price: price()?,
            time_in_force: time_in_force(tif),
            post_only,
        },
        (false, None) => OrderKind::Market,
        (true, Some(stop)) => OrderKind::StopLimit {
            stop_price: Price::new(stop),
            price: price()?,
            time_in_force: time_in_force(tif),
        },
        (false, Some(stop)) => OrderKind::StopMarket {
            stop_price: Price::new(stop),
        },
    })
}

/// The JSON body of `POST /api/v1/order`. Conditional orders and
/// reduce-only are refused: spot has no position to reduce, and a
/// triggered order would sit in a state arrakis has no status for.
pub fn submit_params(
    order: &SubmitOrder,
    local_symbol: &str,
    client_id: Option<u32>,
) -> Result<Params> {
    if order.reduce_only {
        return Err(ExchangeError::Unsupported(
            "reduce-only orders on Backpack spot".into(),
        ));
    }
    let mut body = json!({
        "symbol": local_symbol,
        "side": side_param(order.side),
        "quantity": number(order.quantity.get()),
    });
    match order.kind {
        OrderKind::Market => body["orderType"] = json!("Market"),
        OrderKind::Limit {
            price,
            time_in_force,
            post_only,
        } => {
            if post_only && time_in_force != TimeInForce::Gtc {
                return Err(ExchangeError::Unsupported(
                    "post-only with IOC/FOK on Backpack".into(),
                ));
            }
            body["orderType"] = json!("Limit");
            body["price"] = json!(number(price.get()));
            body["timeInForce"] = json!(match time_in_force {
                TimeInForce::Gtc => "GTC",
                TimeInForce::Ioc => "IOC",
                TimeInForce::Fok => "FOK",
            });
            if post_only {
                body["postOnly"] = json!(true);
            }
        }
        other_kind => {
            return Err(ExchangeError::Unsupported(format!(
                "{other_kind:?} orders on Backpack (conditional orders are not supported)"
            )));
        }
    }
    if let Some(id) = client_id {
        body["clientId"] = json!(id);
    }
    let Value::Object(params) = body else {
        unreachable!("built as an object")
    };
    Ok(params)
}

/// Decimal as Backpack expects it: no exponent, no trailing zeros.
pub fn number(d: Decimal) -> String {
    d.normalize().to_string()
}

pub fn rest_order(o: &RestOrder, client_order_id: Option<ClientOrderId>) -> Result<Order> {
    let executed = Quantity::new(o.executed_quantity);
    let created = Timestamp::from_millis(o.created_at);
    Ok(Order {
        exchange: ExchangeId::Backpack,
        market_type: MarketType::Spot,
        order_id: OrderId::new(o.id.as_str()),
        client_order_id,
        symbol: symbol(&o.symbol),
        side: side(&o.side)?,
        kind: kind(
            &o.order_type,
            o.price,
            o.trigger_price,
            o.time_in_force.as_deref(),
            o.post_only.unwrap_or(false),
        )?,
        // A market order sized in quote has no base quantity: report what
        // it executed.
        quantity: o.quantity.map_or(executed, Quantity::new),
        executed_quantity: executed,
        status: status(&o.status)?,
        reduce_only: o.reduce_only.unwrap_or(false),
        created_at: created,
        // REST orders carry no update time.
        updated_at: created,
    })
}

pub fn ws_order(u: &WsOrderUpdate, client_order_id: Option<ClientOrderId>) -> Result<Order> {
    let executed = Quantity::new(u.executed_quantity);
    let time = micros(u.time);
    Ok(Order {
        exchange: ExchangeId::Backpack,
        market_type: MarketType::Spot,
        order_id: OrderId::new(u.order_id.as_str()),
        client_order_id,
        symbol: symbol(&u.symbol),
        side: side(&u.side)?,
        kind: kind(
            &u.order_type,
            u.price,
            u.trigger_price,
            u.time_in_force.as_deref(),
            u.post_only.unwrap_or(false),
        )?,
        quantity: u.quantity.map_or(executed, Quantity::new),
        executed_quantity: executed,
        status: status(&u.status)?,
        reduce_only: u.reduce_only.unwrap_or(false),
        // Updates carry no creation time; the engine keeps the one it has.
        created_at: time,
        updated_at: time,
    })
}

/// The fill an `orderFill` update reports, if it is one.
pub fn ws_trade(
    u: &WsOrderUpdate,
    client_order_id: Option<ClientOrderId>,
) -> Result<Option<Trade>> {
    let (Some(trade_id), Some(price), Some(quantity)) = (u.trade_id, u.fill_price, u.fill_quantity)
    else {
        return Ok(None);
    };
    let side = side(&u.side)?;
    let symbol_name = symbol(&u.symbol);
    Ok(Some(Trade {
        exchange: ExchangeId::Backpack,
        market_type: MarketType::Spot,
        trade_id: TradeId::from(trade_id.unsigned_abs()),
        order_id: OrderId::new(u.order_id.as_str()),
        client_order_id,
        symbol: symbol_name,
        side,
        price: Price::new(price),
        quantity: Quantity::new(quantity),
        quote_quantity: Amount::new(price * quantity),
        is_maker: u.is_maker.unwrap_or(false),
        fee: u.fee.unwrap_or_default(),
        fee_currency: u
            .fee_symbol
            .as_deref()
            .map(currency)
            .unwrap_or_else(|| Currency::new("")),
        traded_at: micros(u.time),
    }))
}

/// arrakis client order ids are strings (`ak1x2y-3`); Backpack's are u32.
/// A numeric id that fits is sent as is; any other is sent as its 32-bit
/// FNV-1a hash, remembered so orders and fills on the stream come back
/// with the original id.
#[derive(Debug, Default)]
pub struct ClientIds(Mutex<HashMap<u32, ClientOrderId>>);

impl ClientIds {
    pub fn encode(&self, id: &ClientOrderId) -> u32 {
        let wire = id
            .as_str()
            .parse::<u32>()
            .unwrap_or_else(|_| fnv1a(id.as_str()));
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(wire, id.clone());
        wire
    }

    /// The arrakis id for a wire id: the one we sent, else the number
    /// itself (an order placed elsewhere).
    pub fn decode(&self, wire: Option<u32>) -> Option<ClientOrderId> {
        let wire = wire?;
        let map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        Some(
            map.get(&wire)
                .cloned()
                .unwrap_or_else(|| ClientOrderId::new(wire.to_string())),
        )
    }
}

fn fnv1a(text: &str) -> u32 {
    text.bytes().fold(0x811c_9dc5u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn times() {
        assert_eq!(
            naive_utc("2026-09-02 06:56:00").unwrap().as_millis(),
            1_788_332_160_000
        );
        assert_eq!(
            naive_utc("2026-09-02T06:56:00").unwrap().as_millis(),
            1_788_332_160_000
        );
        assert!(naive_utc("yesterday").is_err());
        assert_eq!(micros(1_788_367_430_247_487).as_millis(), 1_788_367_430_247);
    }

    #[test]
    fn statuses_and_sides() {
        assert_eq!(status("Cancelled").unwrap(), OrderStatus::Canceled);
        assert_eq!(status("TriggerPending").unwrap(), OrderStatus::New);
        assert_eq!(status("TriggerFailed").unwrap(), OrderStatus::Rejected);
        assert!(status("Weird").is_err());
        assert_eq!(
            (side("Bid").unwrap(), side("Ask").unwrap()),
            (Side::Buy, Side::Sell)
        );
    }

    #[test]
    fn submit_bodies() {
        let symbol = Symbol::new("SOLUSDC");
        let limit = SubmitOrder::new(
            symbol.clone(),
            Side::Sell,
            OrderKind::Limit {
                price: Price::new(dec!(101.50)),
                time_in_force: TimeInForce::Gtc,
                post_only: true,
            },
            Quantity::new(dec!(0.10)),
        );
        let body = Value::Object(submit_params(&limit, "SOL_USDC", Some(7)).unwrap());
        assert_eq!(
            body,
            json!({"symbol": "SOL_USDC", "side": "Ask", "orderType": "Limit", "price": "101.5",
                   "quantity": "0.1", "timeInForce": "GTC", "postOnly": true, "clientId": 7})
        );
        let market = SubmitOrder::market(symbol.clone(), Side::Buy, Quantity::new(dec!(2)));
        assert_eq!(
            Value::Object(submit_params(&market, "SOL_USDC", None).unwrap()),
            json!({"symbol": "SOL_USDC", "side": "Bid", "orderType": "Market", "quantity": "2"})
        );
        let unsupported = [
            SubmitOrder::new(
                symbol.clone(),
                Side::Buy,
                OrderKind::StopMarket {
                    stop_price: Price::new(dec!(1)),
                },
                Quantity::new(dec!(1)),
            ),
            SubmitOrder::new(
                symbol.clone(),
                Side::Buy,
                OrderKind::Limit {
                    price: Price::new(dec!(1)),
                    time_in_force: TimeInForce::Ioc,
                    post_only: true,
                },
                Quantity::new(dec!(1)),
            ),
            market.clone().with_reduce_only(true),
        ];
        for order in unsupported {
            assert!(
                matches!(
                    submit_params(&order, "SOL_USDC", None),
                    Err(ExchangeError::Unsupported(_))
                ),
                "{order:?}"
            );
        }
    }

    #[test]
    fn client_ids_round_trip() {
        let ids = ClientIds::default();
        let engine_id = ClientOrderId::new("akmf3k2-1");
        let wire = ids.encode(&engine_id);
        assert_eq!(wire, fnv1a("akmf3k2-1"));
        assert_eq!(ids.decode(Some(wire)), Some(engine_id));
        // Numeric ids pass through; unknown ones come back as their number.
        assert_eq!(ids.encode(&ClientOrderId::new("42")), 42);
        assert_eq!(ids.decode(Some(9)), Some(ClientOrderId::new("9")));
        assert_eq!(ids.decode(None), None);
        // FNV-1a reference values.
        assert_eq!(fnv1a(""), 0x811c_9dc5);
        assert_eq!(fnv1a("a"), 0xe40c_292c);
    }
}
