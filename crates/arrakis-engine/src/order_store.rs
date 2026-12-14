use std::collections::HashMap;

use arrakis_types::{
    ClientOrderId, ExchangeError, Order, OrderId, OrderStatus, SubmitOrder, Symbol, Timestamp,
};

/// Where a cancel request for a tracked order stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelState {
    None,
    /// Asked for before the exchange order id was known; sent once it is.
    Requested,
    Sent,
}

/// One order a strategy submitted, from request to final state.
#[derive(Debug, Clone)]
pub struct TrackedOrder {
    /// The request as sent: normalized to the market's rules, with the
    /// client order id filled in.
    pub request: SubmitOrder,
    /// The latest state the exchange reported. `None` until the exchange
    /// acknowledges the order.
    pub order: Option<Order>,
    /// Set when the exchange refused the order.
    pub rejection: Option<ExchangeError>,
    pub cancel: CancelState,
    pub submitted_at: Timestamp,
}

impl TrackedOrder {
    pub fn client_order_id(&self) -> &ClientOrderId {
        self.request
            .client_order_id
            .as_ref()
            .expect("tracked orders always have a client id")
    }

    pub fn order_id(&self) -> Option<OrderId> {
        self.order.as_ref().map(|o| o.order_id.clone())
    }

    pub fn symbol(&self) -> &Symbol {
        &self.request.symbol
    }

    /// Submitted but not yet acknowledged.
    pub fn is_pending(&self) -> bool {
        self.rejection.is_none() && self.order.is_none()
    }

    /// Pending, or acknowledged and still able to trade.
    pub fn is_active(&self) -> bool {
        self.rejection.is_none() && self.order.as_ref().is_none_or(|o| o.status.is_active())
    }

    pub fn status(&self) -> Option<OrderStatus> {
        if self.rejection.is_some() {
            return Some(OrderStatus::Rejected);
        }
        self.order.as_ref().map(|o| o.status)
    }
}

/// What applying an exchange order update did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Applied {
    /// Not one of this store's orders.
    NotOurs,
    /// Ours, but nothing new (duplicate or stale update).
    Unchanged,
    Changed,
}

/// A strategy's orders, keyed by client order id.
#[derive(Debug, Default)]
pub struct OrderStore {
    orders: HashMap<ClientOrderId, TrackedOrder>,
    by_order_id: HashMap<OrderId, ClientOrderId>,
}

impl OrderStore {
    pub fn get(&self, id: &ClientOrderId) -> Option<&TrackedOrder> {
        self.orders.get(id)
    }

    pub fn get_by_order_id(&self, id: OrderId) -> Option<&TrackedOrder> {
        self.by_order_id.get(&id).and_then(|c| self.orders.get(c))
    }

    pub fn contains(&self, id: &ClientOrderId) -> bool {
        self.orders.contains_key(id)
    }

    pub fn iter(&self) -> impl Iterator<Item = &TrackedOrder> {
        self.orders.values()
    }

    pub fn active(&self) -> impl Iterator<Item = &TrackedOrder> {
        self.orders.values().filter(|o| o.is_active())
    }

    pub fn active_for<'a>(&'a self, symbol: &'a Symbol) -> impl Iterator<Item = &'a TrackedOrder> {
        self.active().filter(move |o| o.symbol() == symbol)
    }

    pub(crate) fn get_mut(&mut self, id: &ClientOrderId) -> Option<&mut TrackedOrder> {
        self.orders.get_mut(id)
    }

    pub(crate) fn insert(&mut self, request: SubmitOrder, now: Timestamp) {
        let id = request
            .client_order_id
            .clone()
            .expect("client id assigned before insert");
        let tracked = TrackedOrder {
            request,
            order: None,
            rejection: None,
            cancel: CancelState::None,
            submitted_at: now,
        };
        self.orders.insert(id, tracked);
    }

    /// Resolves an exchange update to one of our client ids.
    pub(crate) fn resolve(&self, order: &Order) -> Option<ClientOrderId> {
        order
            .client_order_id
            .as_ref()
            .filter(|c| self.orders.contains_key(*c))
            .cloned()
            .or_else(|| self.by_order_id.get(&order.order_id).cloned())
    }

    /// Records an exchange update, ignoring duplicates and updates older
    /// than what we already know (REST responses can arrive after stream
    /// updates).
    pub(crate) fn apply(&mut self, order: &Order) -> Applied {
        let Some(key) = self.resolve(order) else {
            return Applied::NotOurs;
        };
        let tracked = self.orders.get_mut(&key).expect("resolved id exists");
        if let Some(prev) = &tracked.order {
            let stale = (prev.status.is_final() && order.status.is_active())
                || order.updated_at < prev.updated_at
                || order.executed_quantity < prev.executed_quantity;
            let same =
                prev.status == order.status && prev.executed_quantity == order.executed_quantity;
            if stale || same {
                return Applied::Unchanged;
            }
        }
        self.by_order_id.insert(order.order_id.clone(), key);
        tracked.order = Some(order.clone());
        Applied::Changed
    }

    pub(crate) fn reject(&mut self, id: &ClientOrderId, error: ExchangeError) -> bool {
        match self.orders.get_mut(id) {
            Some(t) if t.order.is_none() => {
                t.rejection = Some(error);
                true
            }
            _ => false,
        }
    }

    /// Drops the oldest finished orders so that at most `keep` remain.
    pub(crate) fn prune_finished(&mut self, keep: usize) {
        let mut finished: Vec<(Timestamp, ClientOrderId)> = self
            .orders
            .values()
            .filter(|o| !o.is_active())
            .map(|o| (o.submitted_at, o.client_order_id().clone()))
            .collect();
        if finished.len() <= keep {
            return;
        }
        finished.sort();
        for (_, id) in &finished[..finished.len() - keep] {
            if let Some(t) = self.orders.remove(id)
                && let Some(order_id) = t.order_id()
            {
                self.by_order_id.remove(&order_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_types::{ExchangeId, MarketType, Price, Quantity, Side};
    use rust_decimal_macros::dec;

    fn request(id: &str) -> SubmitOrder {
        SubmitOrder::limit(
            Symbol::new("BTCUSDT"),
            Side::Buy,
            Price::new(dec!(100)),
            Quantity::new(dec!(1)),
        )
        .with_client_order_id(ClientOrderId::new(id))
    }

    fn update(id: &str, order_id: u64, status: OrderStatus, executed: Decimal, at: i64) -> Order {
        let r = request(id);
        Order {
            exchange: ExchangeId::Binance,
            market_type: MarketType::Spot,
            order_id: OrderId::from(order_id),
            client_order_id: r.client_order_id,
            symbol: r.symbol,
            side: r.side,
            kind: r.kind,
            quantity: r.quantity,
            executed_quantity: Quantity::new(executed),
            status,
            reduce_only: false,
            created_at: Timestamp::from_millis(0),
            updated_at: Timestamp::from_millis(at),
        }
    }

    use arrakis_types::Decimal;

    #[test]
    fn lifecycle_dedup_and_stale_updates() {
        let mut s = OrderStore::default();
        s.insert(request("a"), Timestamp::from_millis(0));
        let id = ClientOrderId::new("a");
        assert!(s.get(&id).unwrap().is_pending());

        assert_eq!(
            s.apply(&update("a", 7, OrderStatus::New, dec!(0), 1)),
            Applied::Changed
        );
        assert_eq!(
            s.apply(&update("a", 7, OrderStatus::New, dec!(0), 1)),
            Applied::Unchanged
        );
        assert_eq!(
            s.apply(&update("a", 7, OrderStatus::Filled, dec!(1), 3)),
            Applied::Changed
        );
        // A late REST response saying "New" must not resurrect the order.
        assert_eq!(
            s.apply(&update("a", 7, OrderStatus::New, dec!(0), 2)),
            Applied::Unchanged
        );
        assert_eq!(
            s.get_by_order_id(OrderId::from(7)).unwrap().status(),
            Some(OrderStatus::Filled)
        );
        assert_eq!(
            s.apply(&update("zzz", 99, OrderStatus::New, dec!(0), 1)),
            Applied::NotOurs
        );
    }

    #[test]
    fn resolves_by_order_id_without_client_id() {
        let mut s = OrderStore::default();
        s.insert(request("a"), Timestamp::from_millis(0));
        s.apply(&update("a", 7, OrderStatus::New, dec!(0), 1));
        let mut anonymous = update("a", 7, OrderStatus::Canceled, dec!(0), 2);
        anonymous.client_order_id = None;
        assert_eq!(s.apply(&anonymous), Applied::Changed);
    }

    #[test]
    fn rejection_and_pruning() {
        let mut s = OrderStore::default();
        for (i, id) in ["a", "b", "c"].iter().enumerate() {
            s.insert(request(id), Timestamp::from_millis(i as i64));
        }
        assert!(s.reject(&ClientOrderId::new("a"), ExchangeError::Other("x".into())));
        assert!(s.reject(&ClientOrderId::new("b"), ExchangeError::Other("x".into())));
        assert_eq!(s.active().count(), 1);
        s.prune_finished(1);
        assert!(
            !s.contains(&ClientOrderId::new("a")),
            "oldest finished order pruned"
        );
        assert!(s.contains(&ClientOrderId::new("b")));
        assert!(
            s.contains(&ClientOrderId::new("c")),
            "active orders are never pruned"
        );
    }
}
