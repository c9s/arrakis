use std::collections::HashMap;

use arrakis_marketdata::Topic;
use arrakis_types::{ClientOrderId, Command, OrderId, RequestId, SessionId, Symbol, Timestamp};

use crate::StrategyId;

/// What the engine is waiting to hear back about.
#[derive(Debug, Clone)]
pub(crate) enum Pending {
    Submit {
        strategy: StrategyId,
        client_order_id: ClientOrderId,
    },
    Cancel {
        strategy: StrategyId,
        client_order_id: ClientOrderId,
    },
    OpenOrders {
        session: SessionId,
        symbol: Symbol,
    },
    Balances {
        session: SessionId,
    },
    /// Klines missing from a series; later ones wait for them.
    KLines {
        topic: Topic,
    },
}

/// Outgoing commands, request bookkeeping, and order routing.
#[derive(Debug)]
pub(crate) struct Dispatcher {
    commands: Vec<Command>,
    next_request: u64,
    pending: HashMap<RequestId, Pending>,
    /// Which strategy owns which client order id, for routing updates.
    pub(crate) client_routes: HashMap<ClientOrderId, StrategyId>,
    /// Same, by exchange order id, once known.
    pub(crate) order_routes: HashMap<OrderId, StrategyId>,
    client_id_prefix: String,
    next_client_seq: u64,
}

impl Dispatcher {
    pub(crate) fn new(start: Timestamp) -> Self {
        Self {
            commands: Vec::new(),
            next_request: 1,
            pending: HashMap::new(),
            client_routes: HashMap::new(),
            order_routes: HashMap::new(),
            // Distinct per run, so ids from a previous run never collide.
            client_id_prefix: format!("ak{}", base36(start.as_millis().unsigned_abs())),
            next_client_seq: 1,
        }
    }

    /// A fresh client order id: `ak<run>-<seq>`, well under Binance's 36
    /// character limit and only `[a-z0-9-]`.
    pub(crate) fn next_client_order_id(&mut self) -> ClientOrderId {
        let id = format!("{}-{}", self.client_id_prefix, base36(self.next_client_seq));
        self.next_client_seq += 1;
        ClientOrderId::new(id)
    }

    pub(crate) fn send(&mut self, build: impl FnOnce(RequestId) -> Command, pending: Pending) {
        let request_id = RequestId(self.next_request);
        self.next_request += 1;
        self.commands.push(build(request_id));
        self.pending.insert(request_id, pending);
    }

    pub(crate) fn take_pending(&mut self, id: RequestId) -> Option<Pending> {
        self.pending.remove(&id)
    }

    pub(crate) fn pending_count(&self) -> usize {
        self.pending.len()
    }

    pub(crate) fn take_commands(&mut self) -> Vec<Command> {
        std::mem::take(&mut self.commands)
    }
}

fn base36(mut n: u64) -> String {
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    if n == 0 {
        return "0".into();
    }
    let mut out = Vec::new();
    while n > 0 {
        out.push(DIGITS[(n % 36) as usize]);
        n /= 36;
    }
    out.reverse();
    String::from_utf8(out).expect("ascii")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_ids_are_short_and_unique() {
        let mut d = Dispatcher::new(Timestamp::from_millis(1_765_000_000_000));
        let a = d.next_client_order_id();
        let b = d.next_client_order_id();
        assert_ne!(a, b);
        assert!(a.as_str().len() <= 36, "{a}");
        assert!(
            a.as_str()
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-')
        );
        assert_eq!(base36(35), "z");
        assert_eq!(base36(36), "10");
    }
}
