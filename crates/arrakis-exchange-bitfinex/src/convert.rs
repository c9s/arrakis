//! Conversions between Bitfinex wire records and arrakis types.

use std::time::Duration;

use arrakis_types::{
    Amount, Balance, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Order,
    OrderId, OrderKind, OrderStatus, Price, Quantity, Side, SubmitOrder, Symbol, TimeInForce,
    Timestamp, Trade, TradeId,
};
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};

use crate::model::{Candle, PairInfo, WireOrder, WireTrade, WireWallet, bad};
use crate::symbols::{self, ClientIds};

type Result<T> = std::result::Result<T, ExchangeError>;

/// Order flag: post-only.
pub(crate) const FLAG_POST_ONLY: i64 = 4096;

/// Bitfinex accepts amounts to 8 decimals.
const STEP: Decimal = Decimal::from_parts(1, 0, 0, false, 8);

pub(crate) fn market(info: &PairInfo) -> Option<Market> {
    let (base, quote) = symbols::split_pair(&info.pair)?;
    Some(Market {
        exchange: ExchangeId::Bitfinex,
        market_type: MarketType::Spot,
        symbol: symbols::symbol(&info.pair),
        local_symbol: format!("t{}", info.pair),
        base_currency: symbols::currency(base),
        quote_currency: symbols::currency(quote),
        // Bitfinex rounds prices to five significant digits itself, so
        // there is no fixed increment.
        tick_size: Price::ZERO,
        step_size: Quantity::new(STEP),
        min_price: Price::ZERO,
        max_price: Price::ZERO,
        min_quantity: Quantity::new(info.min_order_size),
        max_quantity: Quantity::new(info.max_order_size),
        min_notional: Amount::ZERO,
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

/// Candle time frame (`trade:<tf>:<symbol>`).
pub(crate) fn time_frame(interval: Interval) -> Result<&'static str> {
    Ok(match interval {
        Interval::M1 => "1m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1h",
        Interval::H6 => "6h",
        Interval::H12 => "12h",
        Interval::D1 => "1D",
        Interval::W1 => "1W",
        other => {
            return Err(ExchangeError::Unsupported(format!(
                "Bitfinex has no {} candles",
                other.as_str()
            )));
        }
    })
}

pub(crate) fn kline(symbol: &Symbol, interval: Interval, c: &Candle, closed: bool) -> KLine {
    let start = Timestamp::from_millis(c.time);
    let close = Price::new(c.close);
    let volume = Quantity::new(c.volume);
    KLine {
        exchange: ExchangeId::Bitfinex,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: start + interval.duration() - Duration::from_millis(1),
        open: Price::new(c.open),
        high: Price::new(c.high),
        low: Price::new(c.low),
        close,
        volume,
        // Candles carry no quote volume; approximate with the close.
        quote_volume: close * volume,
        trade_count: 0,
        closed,
    }
}

/// The candle of an interval without trades: flat at the previous close,
/// no volume, closed. Bitfinex sends nothing for such intervals; most
/// exchanges send exactly this, and a series with holes looks like missed
/// data (the market data service would ask the REST API to fill each one).
pub(crate) fn flat_kline(prev: &KLine, start: Timestamp) -> KLine {
    KLine {
        start_time: start,
        end_time: start + prev.interval.duration() - Duration::from_millis(1),
        open: prev.close,
        high: prev.close,
        low: prev.close,
        volume: Quantity::new(Decimal::ZERO),
        quote_volume: Amount::new(Decimal::ZERO),
        trade_count: 0,
        closed: true,
        ..prev.clone()
    }
}

/// The flat candles between two consecutive ones (exclusive), oldest first.
pub(crate) fn flat_between(prev: &KLine, next_start: Timestamp) -> Vec<KLine> {
    let step = prev.interval.duration();
    let mut out = Vec::new();
    let mut start = prev.start_time + step;
    let mut last = prev.clone();
    while start < next_start {
        let flat = flat_kline(&last, start);
        start = start + step;
        last = flat.clone();
        out.push(flat);
    }
    out
}

/// Klines (oldest first, distinct starts) with every empty interval between
/// them filled by a flat candle.
pub(crate) fn fill_gaps(klines: Vec<KLine>) -> Vec<KLine> {
    let mut out: Vec<KLine> = Vec::with_capacity(klines.len());
    for k in klines {
        if let Some(prev) = out.last() {
            let flats = flat_between(prev, k.start_time);
            out.extend(flats);
        }
        out.push(k);
    }
    out
}

/// The spot ("exchange") wallet of one currency; other wallets (margin,
/// funding) are not this session's.
pub(crate) fn balance(w: &WireWallet) -> Option<Balance> {
    if w.wallet_type != "exchange" {
        return None;
    }
    let available = w.available.unwrap_or(w.balance);
    Some(Balance {
        available,
        locked: (w.balance - available).max(Decimal::ZERO),
        ..Balance::new(symbols::currency(&w.currency), available)
    })
}

/// The status of an order. Bitfinex reports it as text with details:
/// `EXECUTED @ 117120.0(0.00008)`, `PARTIALLY FILLED @ ...`,
/// `CANCELED was: PARTIALLY FILLED @ ...`, `INSUFFICIENT BALANCE ...`.
pub(crate) fn status(raw: &str, executed: Decimal, quantity: Decimal) -> Result<OrderStatus> {
    let head = raw
        .split(" was:")
        .next()
        .unwrap_or(raw)
        .trim()
        .to_ascii_uppercase();
    let filled = !quantity.is_zero() && executed >= quantity;
    let partly = !executed.is_zero();
    let status = if head.starts_with("ACTIVE") {
        if partly {
            OrderStatus::PartiallyFilled
        } else {
            OrderStatus::New
        }
    } else if head.starts_with("EXECUTED") || head.starts_with("FILLED") {
        OrderStatus::Filled
    } else if head.starts_with("PARTIALLY FILLED") || head.starts_with("PARTIALLY EXECUTED") {
        OrderStatus::PartiallyFilled
    } else if head.contains("CANCELED") {
        if filled {
            OrderStatus::Filled
        } else {
            OrderStatus::Canceled
        }
    } else if head.starts_with("EXPIRED") {
        OrderStatus::Expired
    } else if head.contains("REJECTED")
        || head.starts_with("INSUFFICIENT")
        || head.starts_with("NOT ENOUGH")
        || head.starts_with("RSN_")
    {
        // A reason for an order that did trade is a cancellation.
        if partly {
            OrderStatus::Canceled
        } else {
            OrderStatus::Rejected
        }
    } else if head.starts_with("POSTPONED") || head.starts_with("PENDING") {
        OrderStatus::New
    } else {
        return Err(bad(format!("order status {raw:?}")));
    };
    // An order whose whole quantity executed is filled, whatever the text.
    Ok(if filled && status.is_active() {
        OrderStatus::Filled
    } else {
        status
    })
}

/// The order kind of an exchange-wallet order, or `None` for other
/// wallets' orders (margin `LIMIT`, `MARKET`...) and kinds arrakis does not
/// model (trailing stops).
fn order_kind(o: &WireOrder) -> Option<OrderKind> {
    let price = Price::new(o.price);
    Some(match o.order_type.as_str() {
        "EXCHANGE LIMIT" => OrderKind::Limit {
            price,
            time_in_force: TimeInForce::Gtc,
            post_only: o.flags & FLAG_POST_ONLY != 0,
        },
        "EXCHANGE IOC" => OrderKind::Limit {
            price,
            time_in_force: TimeInForce::Ioc,
            post_only: false,
        },
        "EXCHANGE FOK" => OrderKind::Limit {
            price,
            time_in_force: TimeInForce::Fok,
            post_only: false,
        },
        "EXCHANGE MARKET" => OrderKind::Market,
        "EXCHANGE STOP" => OrderKind::StopMarket { stop_price: price },
        "EXCHANGE STOP LIMIT" => OrderKind::StopLimit {
            stop_price: price,
            price: Price::new(o.price_aux_limit),
            time_in_force: TimeInForce::Gtc,
        },
        _ => return None,
    })
}

fn side(amount: Decimal) -> Side {
    if amount.is_sign_negative() {
        Side::Sell
    } else {
        Side::Buy
    }
}

/// An order of the exchange wallet; `None` for orders of other wallets.
pub(crate) fn order(o: &WireOrder, ids: &ClientIds) -> Result<Option<Order>> {
    let Some(kind) = order_kind(o) else {
        return Ok(None);
    };
    let quantity = o.amount_orig.abs();
    let executed = (quantity - o.amount.abs()).max(Decimal::ZERO);
    Ok(Some(Order {
        exchange: ExchangeId::Bitfinex,
        market_type: MarketType::Spot,
        order_id: OrderId::from(o.id.unsigned_abs()),
        client_order_id: ids.client_order_id(o.cid),
        symbol: symbols::symbol(&o.symbol),
        side: side(o.amount_orig),
        kind,
        quantity: Quantity::new(quantity),
        executed_quantity: Quantity::new(executed),
        status: status(&o.status, executed, quantity)?,
        reduce_only: false,
        created_at: Timestamp::from_millis(o.created),
        updated_at: Timestamp::from_millis(o.updated),
    }))
}

/// A fill, once its fee is known (`None` for a WebSocket `te`, whose `tu`
/// follows with the fee).
pub(crate) fn trade(t: &WireTrade, ids: &ClientIds) -> Option<Trade> {
    let fee = t.fee?;
    let price = Price::new(t.exec_price);
    let quantity = Quantity::new(t.exec_amount.abs());
    Some(Trade {
        exchange: ExchangeId::Bitfinex,
        market_type: MarketType::Spot,
        trade_id: TradeId::from(t.id.unsigned_abs()),
        order_id: OrderId::from(t.order_id.unsigned_abs()),
        client_order_id: ids.client_order_id(t.cid),
        symbol: symbols::symbol(&t.symbol),
        side: side(t.exec_amount),
        price,
        quantity,
        quote_quantity: price * quantity,
        is_maker: t.maker,
        // Bitfinex reports a charged fee as negative.
        fee: -fee,
        fee_currency: symbols::currency(t.fee_currency.as_deref().unwrap_or_default()),
        traded_at: Timestamp::from_millis(t.time),
    })
}

/// The body of `auth/w/order/submit`.
pub(crate) fn submit_body(order: &SubmitOrder, local_symbol: &str, cid: i64) -> Result<Value> {
    if order.reduce_only {
        return Err(ExchangeError::Unsupported(
            "reduce-only orders on the Bitfinex exchange wallet".into(),
        ));
    }
    let unsupported = |what: &str| ExchangeError::Unsupported(format!("Bitfinex spot: {what}"));
    let (order_type, price, aux, flags) = match order.kind {
        OrderKind::Market => ("EXCHANGE MARKET", None, None, 0),
        OrderKind::Limit {
            price,
            time_in_force,
            post_only,
        } => {
            let order_type = match time_in_force {
                TimeInForce::Gtc => "EXCHANGE LIMIT",
                TimeInForce::Ioc => "EXCHANGE IOC",
                TimeInForce::Fok => "EXCHANGE FOK",
            };
            if post_only && time_in_force != TimeInForce::Gtc {
                return Err(unsupported("post-only with IOC or FOK"));
            }
            let flags = if post_only { FLAG_POST_ONLY } else { 0 };
            (order_type, Some(price), None, flags)
        }
        OrderKind::StopMarket { stop_price } => ("EXCHANGE STOP", Some(stop_price), None, 0),
        OrderKind::StopLimit {
            stop_price,
            price,
            time_in_force: TimeInForce::Gtc,
        } => ("EXCHANGE STOP LIMIT", Some(stop_price), Some(price), 0),
        OrderKind::StopLimit { .. } => return Err(unsupported("stop-limit orders other than GTC")),
        OrderKind::TakeProfitMarket { .. } | OrderKind::TakeProfitLimit { .. } => {
            return Err(unsupported("take-profit orders"));
        }
    };
    let amount = match order.side {
        Side::Buy => order.quantity.get(),
        Side::Sell => -order.quantity.get(),
    };
    let mut body = Map::new();
    body.insert("type".into(), json!(order_type));
    body.insert("symbol".into(), json!(local_symbol));
    body.insert("amount".into(), json!(amount.normalize().to_string()));
    if let Some(price) = price {
        body.insert("price".into(), json!(price.get().normalize().to_string()));
    }
    if let Some(aux) = aux {
        body.insert(
            "price_aux_limit".into(),
            json!(aux.get().normalize().to_string()),
        );
    }
    if flags != 0 {
        body.insert("flags".into(), json!(flags));
    }
    body.insert("cid".into(), json!(cid));
    Ok(Value::Object(body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::ClientOrderId;
    use rust_decimal_macros::dec;

    fn wire_order(order_type: &str, status: &str, amount: Decimal, orig: Decimal) -> WireOrder {
        WireOrder {
            id: 1,
            cid: Some(7),
            symbol: "tBTCUST".into(),
            created: 1000,
            updated: 2000,
            amount,
            amount_orig: orig,
            order_type: order_type.into(),
            flags: 0,
            status: status.into(),
            price: dec!(100),
            price_avg: dec!(0),
            price_aux_limit: dec!(99),
        }
    }

    #[test]
    fn statuses() {
        let q = dec!(1);
        assert_eq!(status("ACTIVE", dec!(0), q).unwrap(), OrderStatus::New);
        assert_eq!(
            status("EXECUTED @ 117120.0(0.00008)", q, q).unwrap(),
            OrderStatus::Filled
        );
        assert_eq!(
            status("PARTIALLY FILLED @ 100.0(0.5)", dec!(0.5), q).unwrap(),
            OrderStatus::PartiallyFilled
        );
        assert_eq!(
            status("CANCELED", dec!(0), q).unwrap(),
            OrderStatus::Canceled
        );
        assert_eq!(
            status("CANCELED was: PARTIALLY FILLED @ 100.0(0.5)", dec!(0.5), q).unwrap(),
            OrderStatus::Canceled
        );
        assert_eq!(
            status("POSTONLY CANCELED", dec!(0), q).unwrap(),
            OrderStatus::Canceled
        );
        assert_eq!(
            status("INSUFFICIENT BALANCE (U1)", dec!(0), q).unwrap(),
            OrderStatus::Rejected
        );
        assert_eq!(
            status("INSUFFICIENT BALANCE was: PARTIALLY FILLED", dec!(0.2), q).unwrap(),
            OrderStatus::Canceled
        );
        assert_eq!(status("ACTIVE", q, q).unwrap(), OrderStatus::Filled);
        assert!(status("SOMETHING NEW", dec!(0), q).is_err());
    }

    #[test]
    fn orders_of_the_exchange_wallet_only() {
        let ids = ClientIds::default();
        let o = order(
            &wire_order("EXCHANGE LIMIT", "ACTIVE", dec!(-0.6), dec!(-1)),
            &ids,
        )
        .unwrap()
        .unwrap();
        assert_eq!(o.side, Side::Sell);
        assert_eq!(o.executed_quantity.get(), dec!(0.4));
        assert_eq!(o.status, OrderStatus::PartiallyFilled);
        assert_eq!(o.symbol.as_str(), "BTCUSDT");
        assert_eq!(o.client_order_id, Some(ClientOrderId::new("7")));

        let stop = order(
            &wire_order("EXCHANGE STOP LIMIT", "ACTIVE", dec!(1), dec!(1)),
            &ids,
        )
        .unwrap()
        .unwrap();
        assert_eq!(stop.kind.stop_price(), Some(Price::new(dec!(100))));
        assert_eq!(stop.kind.price(), Some(Price::new(dec!(99))));

        let mut post = wire_order("EXCHANGE LIMIT", "ACTIVE", dec!(1), dec!(1));
        post.flags = FLAG_POST_ONLY;
        assert!(matches!(
            order(&post, &ids).unwrap().unwrap().kind,
            OrderKind::Limit {
                post_only: true,
                ..
            }
        ));
        assert_eq!(
            order(&wire_order("LIMIT", "ACTIVE", dec!(1), dec!(1)), &ids).unwrap(),
            None
        );
        assert_eq!(
            order(
                &wire_order("EXCHANGE TRAILING STOP", "ACTIVE", dec!(1), dec!(1)),
                &ids
            )
            .unwrap(),
            None
        );
    }

    #[test]
    fn submit_bodies() {
        let symbol = Symbol::new("BTCUSDT");
        let buy = SubmitOrder::limit(
            symbol.clone(),
            Side::Buy,
            Price::new(dec!(117120)),
            Quantity::new(dec!(0.00008)),
        );
        assert_eq!(
            submit_body(&buy, "tBTCUST", 5).unwrap(),
            json!({"type": "EXCHANGE LIMIT", "symbol": "tBTCUST", "amount": "0.00008", "price": "117120", "cid": 5})
        );
        let sell = SubmitOrder::market(symbol.clone(), Side::Sell, Quantity::new(dec!(0.5)));
        assert_eq!(
            submit_body(&sell, "tBTCUST", 5).unwrap(),
            json!({"type": "EXCHANGE MARKET", "symbol": "tBTCUST", "amount": "-0.5", "cid": 5})
        );
        let maker = SubmitOrder::new(
            symbol.clone(),
            Side::Buy,
            OrderKind::Limit {
                price: Price::new(dec!(1)),
                time_in_force: TimeInForce::Gtc,
                post_only: true,
            },
            Quantity::new(dec!(1)),
        );
        assert_eq!(submit_body(&maker, "tBTCUST", 5).unwrap()["flags"], 4096);
        let stop_limit = SubmitOrder::new(
            symbol.clone(),
            Side::Sell,
            OrderKind::StopLimit {
                stop_price: Price::new(dec!(90)),
                price: Price::new(dec!(89.5)),
                time_in_force: TimeInForce::Gtc,
            },
            Quantity::new(dec!(1)),
        );
        let body = submit_body(&stop_limit, "tBTCUST", 5).unwrap();
        assert_eq!(
            (
                body["type"].as_str(),
                body["price"].as_str(),
                body["price_aux_limit"].as_str()
            ),
            (Some("EXCHANGE STOP LIMIT"), Some("90"), Some("89.5"))
        );

        let tp = SubmitOrder::new(
            symbol.clone(),
            Side::Sell,
            OrderKind::TakeProfitMarket {
                stop_price: Price::new(dec!(1)),
            },
            Quantity::new(dec!(1)),
        );
        assert!(matches!(
            submit_body(&tp, "tBTCUST", 5),
            Err(ExchangeError::Unsupported(_))
        ));
        let reduce = buy.clone().with_reduce_only(true);
        assert!(matches!(
            submit_body(&reduce, "tBTCUST", 5),
            Err(ExchangeError::Unsupported(_))
        ));
    }

    #[test]
    fn trades_need_their_fee() {
        let ids = ClientIds::default();
        let mut t = WireTrade {
            id: 17972,
            symbol: "tBTCUSD".into(),
            time: 1755671464700,
            order_id: 15268096239,
            exec_amount: dec!(-0.00008867),
            exec_price: dec!(113910),
            maker: false,
            fee: None,
            fee_currency: None,
            cid: Some(1755671464699),
        };
        assert_eq!(trade(&t, &ids), None);
        t.fee = Some(dec!(-0.00606023982));
        t.fee_currency = Some("USD".into());
        let trade = trade(&t, &ids).unwrap();
        assert_eq!(
            (trade.side, trade.fee, trade.fee_currency.as_str()),
            (Side::Sell, dec!(0.00606023982), "USD")
        );
        assert_eq!(trade.quote_quantity.get(), dec!(113910) * dec!(0.00008867));
    }

    #[test]
    fn markets_and_balances() {
        let info = PairInfo {
            pair: "AVAX:UST".into(),
            min_order_size: dec!(0.02),
            max_order_size: dec!(5000),
        };
        let m = market(&info).unwrap();
        assert_eq!(
            (m.symbol.as_str(), m.local_symbol.as_str()),
            ("AVAXUSDT", "tAVAX:UST")
        );
        assert_eq!(
            (m.base_currency.as_str(), m.quote_currency.as_str()),
            ("AVAX", "USDT")
        );
        assert_eq!(m.min_quantity.get(), dec!(0.02));
        let w = WireWallet {
            wallet_type: "exchange".into(),
            currency: "UST".into(),
            balance: dec!(833.6),
            available: Some(dec!(723.6)),
        };
        let b = balance(&w).unwrap();
        assert_eq!(
            (b.currency.as_str(), b.available, b.locked),
            ("USDT", dec!(723.6), dec!(110.0))
        );
        assert_eq!(
            balance(&WireWallet {
                wallet_type: "funding".into(),
                ..w
            }),
            None
        );
        assert!(time_frame(Interval::H4).is_err());
        assert_eq!(time_frame(Interval::D1).unwrap(), "1D");
    }

    #[test]
    fn empty_intervals_are_filled_flat_between_candles_only() {
        let sym = Symbol::new("BTCUSDT");
        let c = |t: i64, close: Decimal| Candle {
            time: t,
            open: close,
            close,
            high: close,
            low: close,
            volume: dec!(1),
        };
        let klines = vec![
            kline(&sym, Interval::M1, &c(60_000, dec!(10)), true),
            kline(&sym, Interval::M1, &c(240_000, dec!(12)), true),
            kline(&sym, Interval::M1, &c(300_000, dec!(13)), true),
        ];
        let filled = fill_gaps(klines);
        let got: Vec<(i64, Decimal, Decimal)> = filled
            .iter()
            .map(|k| (k.start_time.as_millis(), k.close.get(), k.volume.get()))
            .collect();
        assert_eq!(
            got,
            vec![
                (60_000, dec!(10), dec!(1)),
                (120_000, dec!(10), dec!(0)),
                (180_000, dec!(10), dec!(0)),
                (240_000, dec!(12), dec!(1)),
                (300_000, dec!(13), dec!(1)),
            ]
        );
        assert!(filled.iter().all(|k| k.closed));
        assert_eq!(filled[1].end_time.as_millis(), 179_999);
    }
}
