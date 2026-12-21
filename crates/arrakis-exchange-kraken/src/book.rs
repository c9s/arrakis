//! Kraken's order book channel, kept in sync locally.
//!
//! Kraken sends a snapshot, then updates with absolute quantities (zero
//! removes a level) and a CRC32 checksum of the top ten levels per side.
//! It never deletes levels pushed out of the subscribed depth: the client
//! truncates the book to that depth after each update, and the checksum is
//! of the truncated book. [`LocalBook`] does both and reports what changed,
//! truncated levels included (as zero quantities), so the levels arrakis
//! keeps match Kraken's exactly.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use rust_decimal::Decimal;

use crate::model::WsLevel;

/// Levels per side in a checksum.
const CHECKSUM_LEVELS: usize = 10;

#[derive(Debug, Clone)]
pub(crate) struct LocalBook {
    depth: usize,
    price_decimals: u32,
    qty_decimals: u32,
    bids: BTreeMap<Reverse<Decimal>, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

/// Levels changed by an update: `(price, quantity)`, zero for removed.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Changes {
    pub bids: Vec<(Decimal, Decimal)>,
    pub asks: Vec<(Decimal, Decimal)>,
}

impl LocalBook {
    pub(crate) fn new(depth: usize, price_decimals: u32, qty_decimals: u32) -> Self {
        Self {
            depth,
            price_decimals,
            qty_decimals,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    pub(crate) fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
    }

    /// Replaces the book.
    pub(crate) fn snapshot(&mut self, bids: &[WsLevel], asks: &[WsLevel]) {
        self.clear();
        self.update(bids, asks);
    }

    /// Applies levels in order, then truncates to the depth.
    pub(crate) fn update(&mut self, bids: &[WsLevel], asks: &[WsLevel]) -> Changes {
        let mut changes = Changes::default();
        for l in bids {
            if l.qty.is_zero() {
                self.bids.remove(&Reverse(l.price));
            } else {
                self.bids.insert(Reverse(l.price), l.qty);
            }
            set(&mut changes.bids, l.price, l.qty);
        }
        for l in asks {
            if l.qty.is_zero() {
                self.asks.remove(&l.price);
            } else {
                self.asks.insert(l.price, l.qty);
            }
            set(&mut changes.asks, l.price, l.qty);
        }
        while self.bids.len() > self.depth {
            if let Some((Reverse(price), _)) = self.bids.pop_last() {
                set(&mut changes.bids, price, Decimal::ZERO);
            }
        }
        while self.asks.len() > self.depth {
            if let Some((price, _)) = self.asks.pop_last() {
                set(&mut changes.asks, price, Decimal::ZERO);
            }
        }
        changes
    }

    /// Best first.
    pub(crate) fn bids(&self) -> impl Iterator<Item = (Decimal, Decimal)> + '_ {
        self.bids.iter().map(|(Reverse(p), q)| (*p, *q))
    }

    /// Best first.
    pub(crate) fn asks(&self) -> impl Iterator<Item = (Decimal, Decimal)> + '_ {
        self.asks.iter().map(|(p, q)| (*p, *q))
    }

    /// Kraken's checksum: for the top ten asks (ascending), then the top
    /// ten bids (descending), price and quantity at the pair's precision
    /// without the decimal point and leading zeros, concatenated; CRC32.
    pub(crate) fn checksum(&self) -> u32 {
        let mut text = String::new();
        let mut push = |price: Decimal, qty: Decimal| {
            text.push_str(&digits(price, self.price_decimals));
            text.push_str(&digits(qty, self.qty_decimals));
        };
        for (p, q) in self.asks().take(CHECKSUM_LEVELS) {
            push(p, q);
        }
        for (p, q) in self.bids().take(CHECKSUM_LEVELS) {
            push(p, q);
        }
        crc32(text.as_bytes())
    }
}

/// Keeps the last change of a price.
fn set(changes: &mut Vec<(Decimal, Decimal)>, price: Decimal, qty: Decimal) {
    match changes.iter_mut().find(|(p, _)| *p == price) {
        Some(c) => c.1 = qty,
        None => changes.push((price, qty)),
    }
}

fn digits(value: Decimal, decimals: u32) -> String {
    let fixed = format!("{:.*}", decimals as usize, value);
    fixed.replace('.', "").trim_start_matches('0').to_owned()
}

const CRC_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 {
                0xEDB8_8320 ^ (c >> 1)
            } else {
                c >> 1
            };
            k += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
};

/// CRC-32 (IEEE), as zlib computes it.
fn crc32(bytes: &[u8]) -> u32 {
    let mut c = !0u32;
    for &b in bytes {
        c = CRC_TABLE[((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn levels(json: &str) -> Vec<WsLevel> {
        serde_json::from_str(json).unwrap()
    }

    /// A real BTC/USD snapshot (depth 10) and the updates that followed.
    const BIDS: &str = r#"[{"price":45014.7,"qty":0.01183231},{"price":45014.6,"qty":0.00006000},{"price":45014.5,"qty":0.30478956},{"price":45014.4,"qty":0.30047397},{"price":45013.4,"qty":0.25609149},{"price":45013.3,"qty":0.53872074},{"price":45012.5,"qty":0.12429779},{"price":45012.4,"qty":0.50048025},{"price":45012.1,"qty":0.00174042},{"price":45011.3,"qty":0.00010000}]"#;
    const ASKS: &str = r#"[{"price":45014.8,"qty":1.81170823},{"price":45015.2,"qty":0.36735412},{"price":45015.5,"qty":0.52731825},{"price":45016.5,"qty":0.54176373},{"price":45016.8,"qty":0.00006000},{"price":45018.0,"qty":0.52520401},{"price":45019.0,"qty":0.00006000},{"price":45020.0,"qty":0.02669293},{"price":45020.6,"qty":0.00010000},{"price":45021.0,"qty":0.06727200}]"#;

    fn book() -> LocalBook {
        let mut b = LocalBook::new(10, 1, 8);
        b.snapshot(&levels(BIDS), &levels(ASKS));
        b
    }

    #[test]
    fn checksums_match_kraken() {
        let mut b = book();
        assert_eq!(b.checksum(), 1683994893);
        b.update(
            &[],
            &levels(r#"[{"price":45018.0,"qty":0.00000000},{"price":45021.3,"qty":0.00006000}]"#),
        );
        assert_eq!(b.checksum(), 1665774183);
        b.update(&[], &levels(r#"[{"price":45020.0,"qty":0.61692667}]"#));
        assert_eq!(b.checksum(), 3498438504);
    }

    #[test]
    fn levels_past_the_depth_are_removed_and_reported() {
        let mut b = book();
        // A new best ask pushes the worst (45021.0) out.
        let changes = b.update(&[], &levels(r#"[{"price":45014.75,"qty":1}]"#));
        assert_eq!(
            changes.asks,
            vec![(dec!(45014.75), dec!(1)), (dec!(45021.0), dec!(0))]
        );
        assert_eq!(b.asks().count(), 10);
        assert_eq!(b.asks().next(), Some((dec!(45014.75), dec!(1))));
        // Bids: the lowest goes.
        let changes = b.update(&levels(r#"[{"price":45014.71,"qty":2}]"#), &[]);
        assert_eq!(
            changes.bids,
            vec![(dec!(45014.71), dec!(2)), (dec!(45011.3), dec!(0))]
        );
        assert_eq!(b.bids().next(), Some((dec!(45014.71), dec!(2))));
    }

    #[test]
    fn crc32_is_zlibs() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
    }
}
