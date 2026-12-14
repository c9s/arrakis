//! The `user` and `balance` feed channels, as arrakis account events.
//!
//! Coinbase's order messages are deltas: `received` describes the order,
//! later `open` / `match` / `change` / `done` messages only name it. So the
//! stream keeps every working order: seeded from `GET /orders` on connect,
//! added on `received` / `activate`, dropped on `done`. A message about an
//! order it does not know asks the caller to fetch it ([`Step::Unknown`]).

use std::collections::HashMap;

use arrakis_types::{
    AccountEvent, Amount, Balance, ClientOrderId, Currency, ExchangeId, MarketType, Order, OrderId,
    OrderKind, OrderStatus, Price, Quantity, Side, TimeInForce, Timestamp, Trade, TradeId,
};
use rust_decimal::Decimal;

use crate::convert;
use crate::model::{
    Envelope, WsActivate, WsBalance, WsChange, WsDone, WsError, WsMatch, WsOpen, WsReceived,
};
use crate::submitted::Submitted;

#[derive(Debug, PartialEq)]
pub(crate) enum Step {
    Subscribed,
    Events(Vec<AccountEvent>),
    /// The message is about an order not yet known: fetch it, seed it, and
    /// apply the message again.
    Unknown(String),
    Error(String),
    Ignored,
}

#[derive(Debug, Default)]
pub(crate) struct UserOrders {
    orders: HashMap<String, Order>,
}

fn de<'a, T: serde::Deserialize<'a>>(text: &'a str) -> Result<T, String> {
    serde_json::from_str(text).map_err(|e| e.to_string())
}

fn opposite(side: Side) -> Side {
    match side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

fn refresh_status(order: &mut Order) {
    if order.quantity < order.executed_quantity {
        // Sized in funds: the quantity is what has filled.
        order.quantity = order.executed_quantity;
    }
    order.status = if order.executed_quantity.get().is_zero() {
        OrderStatus::New
    } else {
        OrderStatus::PartiallyFilled
    };
}

impl UserOrders {
    pub(crate) fn seed(&mut self, order: Order) {
        if order.status.is_active() {
            self.orders
                .insert(order.order_id.as_str().to_owned(), order);
        }
    }

    pub(crate) fn clear(&mut self) {
        self.orders.clear();
    }

    pub(crate) fn apply(&mut self, text: &str, submitted: &Submitted) -> Result<Step, String> {
        let env: Envelope<'_> = de(text)?;
        let events = match env.kind {
            "subscriptions" => return Ok(Step::Subscribed),
            "error" => {
                let e: WsError = de(text)?;
                return Ok(Step::Error(
                    format!("{} {}", e.message, e.reason).trim().to_owned(),
                ));
            }
            "received" => self.received(&de(text)?, submitted)?,
            "activate" => self.activate(&de(text)?, submitted)?,
            "open" => {
                let m: WsOpen = de(text)?;
                let Some(order) = self.orders.get_mut(&m.order_id) else {
                    return Ok(Step::Unknown(m.order_id));
                };
                if let Some(remaining) = m.remaining_size {
                    let executed = order.quantity.get() - remaining;
                    order.executed_quantity =
                        Quantity::new(executed.max(order.executed_quantity.get()));
                }
                refresh_status(order);
                order.updated_at = convert::time(&m.time).map_err(|e| e.to_string())?;
                vec![AccountEvent::Order(order.clone())]
            }
            "match" => {
                let m: WsMatch = de(text)?;
                let taker = m.taker_user_id.is_some() || m.taker_fee_rate.is_some();
                let order_id = if taker {
                    &m.taker_order_id
                } else {
                    &m.maker_order_id
                };
                let Some(order) = self.orders.get_mut(order_id) else {
                    return Ok(Step::Unknown(order_id.clone()));
                };
                let maker_side = convert::side(&m.side).map_err(|e| e.to_string())?;
                let traded_at = convert::time(&m.time).map_err(|e| e.to_string())?;
                let quote = m.price * m.size;
                let rate = if taker {
                    m.taker_fee_rate
                } else {
                    m.maker_fee_rate
                };
                let fee_currency = convert::currencies(&m.product_id)
                    .map_or_else(|| Currency::new(""), |(_, quote)| quote);
                let trade = Trade {
                    exchange: ExchangeId::Coinbase,
                    market_type: MarketType::Spot,
                    trade_id: TradeId::from(m.trade_id),
                    order_id: order.order_id.clone(),
                    client_order_id: order.client_order_id.clone(),
                    symbol: order.symbol.clone(),
                    side: if taker {
                        opposite(maker_side)
                    } else {
                        maker_side
                    },
                    price: Price::new(m.price),
                    quantity: Quantity::new(m.size),
                    quote_quantity: Amount::new(quote),
                    is_maker: !taker,
                    // Coinbase charges fees in the quote currency, at the
                    // rate the message reports.
                    fee: rate.map_or(Decimal::ZERO, |r| (quote * r).normalize()),
                    fee_currency,
                    traded_at,
                };
                order.executed_quantity += Quantity::new(m.size);
                refresh_status(order);
                order.updated_at = traded_at;
                vec![
                    AccountEvent::Trade(trade),
                    AccountEvent::Order(order.clone()),
                ]
            }
            "change" => {
                let m: WsChange = de(text)?;
                let Some(order) = self.orders.get_mut(&m.order_id) else {
                    return Ok(Step::Unknown(m.order_id));
                };
                if let Some(size) = m.new_size {
                    order.quantity = Quantity::new(size);
                }
                if let (Some(new_price), OrderKind::Limit { price, .. }) =
                    (m.new_price, &mut order.kind)
                {
                    *price = Price::new(new_price);
                }
                order.updated_at = convert::time(&m.time).map_err(|e| e.to_string())?;
                vec![AccountEvent::Order(order.clone())]
            }
            "done" => {
                let m: WsDone = de(text)?;
                let Some(mut order) = self.orders.remove(&m.order_id) else {
                    return Ok(Step::Unknown(m.order_id));
                };
                let quantity = order.quantity.get();
                let mut executed = order.executed_quantity.get();
                if let Some(remaining) = m.remaining_size.filter(|_| !quantity.is_zero()) {
                    executed = executed.max(quantity - remaining);
                }
                if m.reason == "filled" {
                    executed = executed.max(quantity);
                }
                order.executed_quantity = Quantity::new(executed);
                order.quantity = Quantity::new(quantity.max(executed));
                order.status =
                    convert::status("done", Some(&m.reason), executed, order.quantity.get())
                        .map_err(|e| e.to_string())?;
                order.updated_at = convert::time(&m.time).map_err(|e| e.to_string())?;
                if let Some(client) = &order.client_order_id {
                    submitted.remove(&convert::client_uuid(client.as_str()));
                }
                vec![AccountEvent::Order(order)]
            }
            "balance" => {
                let m: WsBalance = de(text)?;
                let currency = Currency::new(m.currency.to_ascii_uppercase());
                vec![AccountEvent::Balances(vec![Balance {
                    available: m.available,
                    locked: m.holds,
                    ..Balance::new(currency, m.available)
                }])]
            }
            _ => return Ok(Step::Ignored),
        };
        Ok(Step::Events(events))
    }

    fn client(
        echoed: Option<&str>,
        submitted: &Submitted,
    ) -> (Option<ClientOrderId>, Option<OrderKind>) {
        match echoed.filter(|c| !c.is_empty()) {
            None => (None, None),
            Some(uuid) => match submitted.get(uuid) {
                Some((client, kind)) => (Some(client), Some(kind)),
                None => (Some(ClientOrderId::new(uuid)), None),
            },
        }
    }

    fn received(
        &mut self,
        m: &WsReceived,
        submitted: &Submitted,
    ) -> Result<Vec<AccountEvent>, String> {
        let side = convert::side(&m.side).map_err(|e| e.to_string())?;
        let time = convert::time(&m.time).map_err(|e| e.to_string())?;
        let (client_order_id, known_kind) = Self::client(m.client_oid.as_deref(), submitted);
        let previous = self.orders.get(&m.order_id);
        let kind = match (known_kind, previous, m.order_type.as_str(), m.price) {
            (Some(kind), _, _, _) => kind,
            // A triggered stop order is received as a limit order; it stays
            // the kind it was activated as.
            (None, Some(previous), _, _) => previous.kind,
            (None, None, "market", _) => OrderKind::Market,
            (None, None, _, Some(price)) => OrderKind::Limit {
                price: Price::new(price),
                time_in_force: TimeInForce::Gtc,
                post_only: false,
            },
            (None, None, other, None) => {
                return Err(format!("received {other} order without a price"));
            }
        };
        let order = Order {
            exchange: ExchangeId::Coinbase,
            market_type: MarketType::Spot,
            order_id: OrderId::new(m.order_id.clone()),
            client_order_id: client_order_id
                .or_else(|| previous.and_then(|p| p.client_order_id.clone())),
            symbol: convert::symbol(&m.product_id),
            side,
            kind,
            quantity: Quantity::new(m.size.unwrap_or_default()),
            executed_quantity: Quantity::new(Decimal::ZERO),
            status: OrderStatus::New,
            reduce_only: false,
            created_at: previous.map_or(time, |p| p.created_at),
            updated_at: time,
        };
        self.orders.insert(m.order_id.clone(), order.clone());
        Ok(vec![AccountEvent::Order(order)])
    }

    fn activate(
        &mut self,
        m: &WsActivate,
        submitted: &Submitted,
    ) -> Result<Vec<AccountEvent>, String> {
        let side = convert::side(&m.side).map_err(|e| e.to_string())?;
        let time = m
            .timestamp
            .as_deref()
            .and_then(|t| t.parse::<f64>().ok())
            .map_or_else(Timestamp::now, |secs| {
                #[allow(clippy::cast_possible_truncation)]
                Timestamp::from_millis((secs * 1000.0) as i64)
            });
        let (client_order_id, known_kind) = Self::client(m.client_oid.as_deref(), submitted);
        let price = m
            .limit_price
            .or(m.price)
            .ok_or("activate without a limit price")?;
        let kind = match known_kind {
            Some(kind) => kind,
            None => {
                let stop_price = Price::new(m.stop_price);
                let price = Price::new(price);
                let time_in_force = TimeInForce::Gtc;
                match (m.stop_type.as_str(), side) {
                    ("loss", Side::Sell) | ("entry", Side::Buy) => OrderKind::StopLimit {
                        stop_price,
                        price,
                        time_in_force,
                    },
                    _ => OrderKind::TakeProfitLimit {
                        stop_price,
                        price,
                        time_in_force,
                    },
                }
            }
        };
        let order = Order {
            exchange: ExchangeId::Coinbase,
            market_type: MarketType::Spot,
            order_id: OrderId::new(m.order_id.clone()),
            client_order_id,
            symbol: convert::symbol(&m.product_id),
            side,
            kind,
            quantity: Quantity::new(m.size),
            executed_quantity: Quantity::new(Decimal::ZERO),
            status: OrderStatus::New,
            reduce_only: false,
            created_at: time,
            updated_at: time,
        };
        self.orders.insert(m.order_id.clone(), order.clone());
        Ok(vec![AccountEvent::Order(order)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// The messages of a bbgo recording (a JSON array), one per feed frame.
    fn frames(recording: &str) -> Vec<String> {
        let values: Vec<serde_json::Value> = serde_json::from_str(recording).unwrap();
        values.iter().map(ToString::to_string).collect()
    }

    fn events(orders: &mut UserOrders, submitted: &Submitted, text: &str) -> Vec<AccountEvent> {
        match orders.apply(text, submitted).unwrap() {
            Step::Events(e) => e,
            other => panic!("{other:?} for {text}"),
        }
    }

    #[test]
    fn bbgo_user_trades_recording_end_to_end() {
        // bbgo's TestStreamUserTrades: a market sell of 0.001 ETH filled as
        // taker. bbgo anonymized the order ids: received and done name
        // <ORDER_ID>, the match <TAKER_ORDER_ID>; give them one id.
        let text = include_str!("../tests/testdata/TestStreamUserTrades.json")
            .replace("<ORDER_ID>", "o1")
            .replace("<TAKER_ORDER_ID>", "o1");
        let frames = frames(&text);
        let (mut orders, submitted) = (UserOrders::default(), Submitted::default());
        assert_eq!(
            orders.apply(&frames[0], &submitted).unwrap(),
            Step::Subscribed
        );

        let e = events(&mut orders, &submitted, &frames[1]);
        let [AccountEvent::Order(o)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(
            (o.order_id.as_str(), o.side, o.status, o.kind),
            ("o1", Side::Sell, OrderStatus::New, OrderKind::Market)
        );
        assert_eq!(
            (o.symbol.as_str(), o.quantity.get()),
            ("ETHUSDT", dec!(0.001))
        );

        let e = events(&mut orders, &submitted, &frames[2]);
        let [AccountEvent::Trade(t), AccountEvent::Order(o)] = e.as_slice() else {
            panic!("{e:?}")
        };
        // The match side is the maker's (buy): we sold, as taker.
        assert_eq!(
            (t.side, t.is_maker, t.trade_id.as_str()),
            (Side::Sell, false, "30787025")
        );
        assert_eq!(
            (t.price.get(), t.quantity.get()),
            (dec!(4284.43), dec!(0.001))
        );
        assert_eq!(
            (t.fee, t.fee_currency.as_str()),
            (dec!(0.001713772), "USDT")
        );
        assert_eq!(o.executed_quantity.get(), dec!(0.001));

        let e = events(&mut orders, &submitted, &frames[3]);
        let [AccountEvent::Order(o)] = e.as_slice() else {
            panic!("{e:?}")
        };
        assert_eq!(
            (o.status, o.executed_quantity.get()),
            (OrderStatus::Filled, dec!(0.001))
        );
        // Done orders are forgotten.
        assert_eq!(
            orders.apply(&frames[3], &submitted).unwrap(),
            Step::Unknown("o1".into())
        );
    }

    #[test]
    fn limit_order_lifecycle_with_submitted_kind_and_maker_fill() {
        let (mut orders, submitted) = (UserOrders::default(), Submitted::default());
        let client = ClientOrderId::new("ak1-1");
        let uuid = convert::client_uuid(client.as_str());
        let kind = OrderKind::Limit {
            price: Price::new(dec!(100)),
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        };
        submitted.insert(uuid.clone(), client.clone(), kind);

        let received = format!(
            r#"{{"type":"received","product_id":"BTC-USD","sequence":1,"client-oid":"{uuid}","order_id":"o2","order_type":"limit","side":"buy","time":"2025-08-18T07:46:46.482242Z","size":"2","price":"100"}}"#
        );
        let e = events(&mut orders, &submitted, &received);
        let [AccountEvent::Order(o)] = e.as_slice() else {
            panic!()
        };
        assert_eq!(
            (o.client_order_id.as_ref(), o.kind),
            (Some(&client), kind),
            "client id and post-only restored"
        );

        let open = r#"{"type":"open","product_id":"BTC-USD","sequence":2,"time":"2025-08-18T07:46:46.5Z","order_id":"o2","price":"100","remaining_size":"2","side":"buy"}"#;
        let e = events(&mut orders, &submitted, open);
        let [AccountEvent::Order(o)] = e.as_slice() else {
            panic!()
        };
        assert_eq!(o.status, OrderStatus::New);

        let fill = r#"{"type":"match","product_id":"BTC-USD","sequence":3,"trade_id":7,"maker_order_id":"o2","taker_order_id":"t","time":"2025-08-18T07:47:00Z","size":"0.5","price":"100","side":"buy","maker_user_id":"u","maker_fee_rate":"0.004"}"#;
        let e = events(&mut orders, &submitted, fill);
        let [AccountEvent::Trade(t), AccountEvent::Order(o)] = e.as_slice() else {
            panic!()
        };
        assert_eq!((t.side, t.is_maker, t.fee), (Side::Buy, true, dec!(0.2)));
        assert_eq!(t.client_order_id.as_ref(), Some(&client));
        assert_eq!(
            (o.status, o.executed_quantity.get()),
            (OrderStatus::PartiallyFilled, dec!(0.5))
        );

        let change = r#"{"type":"change","product_id":"BTC-USD","sequence":4,"reason":"modify_order","time":"2025-08-18T07:48:00Z","order_id":"o2","side":"buy","old_size":"2","new_size":"1.5","old_price":"100","new_price":"99"}"#;
        let e = events(&mut orders, &submitted, change);
        let [AccountEvent::Order(o)] = e.as_slice() else {
            panic!()
        };
        assert_eq!(
            (o.quantity.get(), o.kind.price()),
            (dec!(1.5), Some(Price::new(dec!(99))))
        );

        let done = r#"{"type":"done","product_id":"BTC-USD","sequence":5,"time":"2025-08-18T07:49:00Z","price":"99","order_id":"o2","reason":"canceled","side":"buy","remaining_size":"1"}"#;
        let e = events(&mut orders, &submitted, done);
        let [AccountEvent::Order(o)] = e.as_slice() else {
            panic!()
        };
        assert_eq!(
            (o.status, o.executed_quantity.get()),
            (OrderStatus::Canceled, dec!(0.5))
        );
        assert_eq!(submitted.get(&uuid), None, "registry entry dropped on done");
    }

    #[test]
    fn unknown_orders_and_balances() {
        let (mut orders, submitted) = (UserOrders::default(), Submitted::default());
        let open = r#"{"type":"open","product_id":"BTC-USD","time":"2025-08-18T07:46:46.5Z","order_id":"zz","remaining_size":"1","side":"buy"}"#;
        assert_eq!(
            orders.apply(open, &submitted).unwrap(),
            Step::Unknown("zz".into())
        );

        // bbgo's TestStreamBalance frames.
        let frames = frames(include_str!("../tests/testdata/TestStreamBalance.json"));
        assert_eq!(
            orders.apply(&frames[0], &submitted).unwrap(),
            Step::Subscribed
        );
        let e = events(&mut orders, &submitted, &frames[1]);
        let [AccountEvent::Balances(b)] = e.as_slice() else {
            panic!()
        };
        assert_eq!(
            (b[0].currency.as_str(), b[0].available, b[0].locked),
            ("ZRX", dec!(0), dec!(0))
        );

        let err =
            r#"{"type":"error","message":"Failed to subscribe","reason":"Authentication Failed"}"#;
        assert_eq!(
            orders.apply(err, &submitted).unwrap(),
            Step::Error("Failed to subscribe Authentication Failed".into())
        );
        assert_eq!(
            orders.apply(r#"{"type":"heartbeat"}"#, &submitted).unwrap(),
            Step::Ignored
        );
    }

    #[test]
    fn stop_orders_activate_then_trigger_keeping_their_kind() {
        let (mut orders, submitted) = (UserOrders::default(), Submitted::default());
        let activate = r#"{"type":"activate","product_id":"BTC-USD","timestamp":"1755496605.564","user_id":"u","profile_id":"p","order_id":"s1","stop_type":"loss","side":"sell","stop_price":"90","size":"1","funds":"0","limit_price":"89","private":true}"#;
        let e = events(&mut orders, &submitted, activate);
        let [AccountEvent::Order(o)] = e.as_slice() else {
            panic!()
        };
        let kind = OrderKind::StopLimit {
            stop_price: Price::new(dec!(90)),
            price: Price::new(dec!(89)),
            time_in_force: TimeInForce::Gtc,
        };
        assert_eq!(
            (o.kind, o.created_at.as_millis()),
            (kind, 1_755_496_605_564)
        );
        let received = r#"{"type":"received","product_id":"BTC-USD","order_id":"s1","order_type":"limit","side":"sell","time":"2025-08-18T08:00:00Z","size":"1","price":"89"}"#;
        let e = events(&mut orders, &submitted, received);
        let [AccountEvent::Order(o)] = e.as_slice() else {
            panic!()
        };
        assert_eq!(
            (o.kind, o.created_at.as_millis()),
            (kind, 1_755_496_605_564)
        );
    }
}
