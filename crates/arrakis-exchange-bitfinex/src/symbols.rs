//! Bitfinex names: pairs (`tBTCUST`, `tAVAX:USD`), currency codes (`UST`
//! is USDT) and numeric client order ids.
//!
//! Bitfinex to arrakis is a rule: split the pair (at `:`, otherwise 3 + 3
//! characters) and translate each currency. The other way cannot be
//! derived (`BTCUSDT` could be `BTCUST` or `BTC:UST`), so it is learned
//! from the pair list.

use std::collections::HashMap;
use std::sync::Mutex;

use arrakis_types::{ClientOrderId, Currency, Symbol};

/// Bitfinex's three-letter codes for currencies better known by another
/// ticker.
const CURRENCY_ALIASES: &[(&str, &str)] = &[
    ("ALG", "ALGO"),
    ("AMP", "AMPL"),
    ("ATO", "ATOM"),
    ("DSH", "DASH"),
    ("EUT", "EURT"),
    ("IOT", "IOTA"),
    ("LIFIII", "LIF3"),
    ("MNA", "MANA"),
    ("OMN", "OMNI"),
    ("OPX", "OP"),
    ("TSD", "TUSD"),
    ("UDC", "USDC"),
    ("UST", "USDT"),
    ("WBT", "WBTC"),
    ("ZKX", "ZK"),
];

/// A Bitfinex currency code as an arrakis currency.
pub(crate) fn currency(code: &str) -> Currency {
    let code = code.to_ascii_uppercase();
    let common = CURRENCY_ALIASES
        .iter()
        .find(|(bfx, _)| *bfx == code)
        .map_or(code.as_str(), |(_, common)| common);
    Currency::new(common)
}

/// `tBTCUST` -> (`BTC`, `UST`), `AVAX:USD` -> (`AVAX`, `USD`).
pub(crate) fn split_pair(pair: &str) -> Option<(&str, &str)> {
    let pair = pair.strip_prefix('t').unwrap_or(pair);
    if let Some((base, quote)) = pair.split_once(':') {
        return Some((base, quote));
    }
    (pair.len() == 6 && pair.is_ascii()).then(|| pair.split_at(3))
}

/// The arrakis symbol of a Bitfinex pair: `tBTCUST` -> `BTCUSDT`.
pub(crate) fn symbol(pair: &str) -> Symbol {
    match split_pair(pair) {
        Some((base, quote)) => Symbol::new(format!(
            "{}{}",
            currency(base).as_str(),
            currency(quote).as_str()
        )),
        None => Symbol::new(pair.trim_start_matches('t')),
    }
}

/// arrakis symbols to Bitfinex trading symbols (`tBTCUST`), learned from
/// the pair list.
#[derive(Debug, Default)]
pub(crate) struct SymbolMap(Mutex<HashMap<Symbol, String>>);

impl SymbolMap {
    pub(crate) fn remember<'a>(&self, pairs: impl IntoIterator<Item = &'a str>) {
        let mut map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        for pair in pairs {
            let pair = pair.trim_start_matches('t');
            map.insert(symbol(pair), format!("t{pair}"));
        }
    }

    pub(crate) fn get(&self, symbol: &Symbol) -> Option<String> {
        let map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        map.get(symbol).cloned()
    }
}

/// Bitfinex client order ids are integers (unique per UTC day), arrakis's
/// are strings. A numeric id is sent as is; any other is hashed to a
/// 45-bit integer and remembered, so orders and fills that come back with
/// that integer are reported under the original id.
#[derive(Debug, Default)]
pub(crate) struct ClientIds(Mutex<HashMap<i64, ClientOrderId>>);

impl ClientIds {
    /// The `cid` to send for `id`.
    pub(crate) fn cid(&self, id: &ClientOrderId) -> i64 {
        if let Some(n) = id.as_str().parse::<i64>().ok().filter(|&n| n > 0) {
            return n;
        }
        let cid = fnv1a(id.as_str().as_bytes()) & ((1 << 45) - 1);
        let cid = cid.max(1) as i64;
        let mut map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        map.insert(cid, id.clone());
        cid
    }

    /// The client order id behind a `cid` Bitfinex reports.
    pub(crate) fn client_order_id(&self, cid: Option<i64>) -> Option<ClientOrderId> {
        let cid = cid.filter(|&c| c > 0)?;
        let map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        Some(
            map.get(&cid)
                .cloned()
                .unwrap_or_else(|| ClientOrderId::new(cid.to_string())),
        )
    }
}

fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, &b| {
        (hash ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pairs_to_symbols() {
        assert_eq!(symbol("tBTCUST").as_str(), "BTCUSDT");
        assert_eq!(symbol("BTCUSD").as_str(), "BTCUSD");
        assert_eq!(symbol("tAVAX:UST").as_str(), "AVAXUSDT");
        assert_eq!(symbol("DSHBTC").as_str(), "DASHBTC");
        assert_eq!(symbol("tTESTBTC:TESTUSD").as_str(), "TESTBTCTESTUSD");
        assert_eq!(split_pair("tBTCUST"), Some(("BTC", "UST")));
        assert_eq!(split_pair("TOOLONGPAIR"), None);
        assert_eq!(currency("ust").as_str(), "USDT");
        assert_eq!(currency("BTC").as_str(), "BTC");
    }

    #[test]
    fn symbol_map_learns_local_names() {
        let map = SymbolMap::default();
        map.remember(["BTCUST", "AVAX:UST", "tETHBTC"]);
        assert_eq!(map.get(&Symbol::new("BTCUSDT")).as_deref(), Some("tBTCUST"));
        assert_eq!(
            map.get(&Symbol::new("AVAXUSDT")).as_deref(),
            Some("tAVAX:UST")
        );
        assert_eq!(map.get(&Symbol::new("ETHBTC")).as_deref(), Some("tETHBTC"));
        assert_eq!(map.get(&Symbol::new("XYZUSDT")), None);
    }

    #[test]
    fn client_ids_round_trip() {
        let ids = ClientIds::default();
        assert_eq!(ids.cid(&ClientOrderId::new("1755894651076")), 1755894651076);
        let engine_id = ClientOrderId::new("akm3x9z1-1f");
        let cid = ids.cid(&engine_id);
        assert!(cid > 0 && cid < 1 << 45);
        assert_eq!(ids.cid(&engine_id), cid, "deterministic");
        assert_eq!(ids.client_order_id(Some(cid)), Some(engine_id));
        assert_eq!(
            ids.client_order_id(Some(42)).map(|c| c.as_str().to_owned()),
            Some("42".into())
        );
        assert_eq!(ids.client_order_id(None), None);
        assert_eq!(ids.client_order_id(Some(0)), None);
    }
}
