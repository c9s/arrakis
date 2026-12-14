//! Orders this process submitted, by the client UUID sent as `client_oid`.
//!
//! Coinbase only takes UUIDs as client ids, and its feed messages leave out
//! time in force and post-only; this registry restores both the arrakis
//! client id and the exact order kind when the order shows up on the feed
//! or over REST.

use std::collections::HashMap;
use std::sync::Mutex;

use arrakis_types::{ClientOrderId, OrderKind};

/// Beyond this many entries (orders that never reached a `done` on a
/// running user stream) the registry starts over.
const CAPACITY: usize = 10_000;

#[derive(Debug, Default)]
pub(crate) struct Submitted(Mutex<HashMap<String, (ClientOrderId, OrderKind)>>);

impl Submitted {
    pub(crate) fn insert(&self, client_uuid: String, client_id: ClientOrderId, kind: OrderKind) {
        let mut map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if map.len() >= CAPACITY {
            map.clear();
        }
        map.insert(client_uuid, (client_id, kind));
    }

    pub(crate) fn get(&self, client_uuid: &str) -> Option<(ClientOrderId, OrderKind)> {
        let map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        map.get(client_uuid).cloned()
    }

    pub(crate) fn remove(&self, client_uuid: &str) {
        let mut map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        map.remove(client_uuid);
    }
}
