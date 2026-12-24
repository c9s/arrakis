//! Bitget's `books` channel (spot), kept in sync locally.
//!
//! Bitget sends a snapshot (500 levels a side for BTCUSDT), then updates
//! with absolute sizes (`"0"` removes a level) every 200 ms. It keeps the
//! book at its depth itself: a level pushed out arrives as a removal.
//!
//! Each push carries `seq`, and `pseq`, the `seq` of the push before (0 in
//! a snapshot). `pseq` is not in the v2 docs, but every update so far has
//! chained exactly, so an update is applied only when its `pseq` is the
//! last `seq` (without `pseq`: when its `seq` is higher). Bitget's v1 docs
//! describe a `checksum`: CRC32 (signed 32-bit) of the top 25 levels,
//! interleaved `bid1price:bid1size:ask1price:ask1size:bid2…`, with prices
//! and sizes as originally sent (`0.5000`, never `0.5`); v2 pushes carry
//! no checksum today, so it is checked when present. [`DepthBook`] reports
//! a gap or a mismatch as [`Step::Stale`]; the stream then resubscribes.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::str::FromStr;

use rust_decimal::Decimal;

use crate::model::WsDepth;

/// Levels per side in a checksum.
const CHECKSUM_LEVELS: usize = 25;

/// One level, with the strings Bitget sent for it.
#[derive(Debug, Clone, PartialEq)]
struct Level {
    price: String,
    size: String,
    qty: Decimal,
}

/// `(price, quantity)`, zero quantity for a removed level.
pub(crate) type Change = (Decimal, Decimal);

/// What one push did to the book.
#[derive(Debug, PartialEq)]
pub(crate) enum Step {
    /// A snapshot replaced the book.
    Snapshot,
    /// The changed levels, last change per price.
    Delta {
        bids: Vec<Change>,
        asks: Vec<Change>,
    },
    /// Not applied: waiting for the snapshot of a resubscription.
    Ignored,
    /// Out of sync (sequence gap or checksum mismatch); the book is
    /// cleared until the next snapshot.
    Stale(String),
}

#[derive(Debug, Clone, Default)]
pub(crate) struct DepthBook {
    synced: bool,
    seq: u64,
    bids: BTreeMap<Reverse<Decimal>, Level>,
    asks: BTreeMap<Decimal, Level>,
}

impl DepthBook {
    /// Applies a push, `snapshot` when its action was `snapshot`.
    pub(crate) fn apply(&mut self, push: &WsDepth, snapshot: bool) -> Result<Step, String> {
        let bids = parse_levels(&push.bids)?;
        let asks = parse_levels(&push.asks)?;
        let seq = push.seq.unwrap_or(0);
        let step = if snapshot {
            self.bids.clear();
            self.asks.clear();
            for level in bids {
                self.bids.insert(Reverse(level.0), level.1);
            }
            for level in asks {
                self.asks.insert(level.0, level.1);
            }
            self.synced = true;
            Step::Snapshot
        } else if !self.synced {
            return Ok(Step::Ignored);
        } else {
            let chained = match (push.pseq, push.seq) {
                (Some(pseq), _) => pseq == self.seq,
                (None, Some(seq)) => seq > self.seq,
                (None, None) => true,
            };
            if !chained {
                let reason = format!(
                    "sequence gap: last seq {}, update seq {seq} pseq {:?}",
                    self.seq, push.pseq
                );
                self.reset();
                return Ok(Step::Stale(reason));
            }
            let mut changes_bids = Vec::new();
            for (price, level) in bids {
                set(&mut changes_bids, price, level.qty);
                if level.qty.is_zero() {
                    self.bids.remove(&Reverse(price));
                } else {
                    self.bids.insert(Reverse(price), level);
                }
            }
            let mut changes_asks = Vec::new();
            for (price, level) in asks {
                set(&mut changes_asks, price, level.qty);
                if level.qty.is_zero() {
                    self.asks.remove(&price);
                } else {
                    self.asks.insert(price, level);
                }
            }
            Step::Delta {
                bids: changes_bids,
                asks: changes_asks,
            }
        };
        self.seq = seq;
        if let Some(expected) = push.checksum.filter(|c| *c != 0) {
            let ours = self.checksum();
            // Documented as signed; accept the unsigned form too.
            if i64::from(ours) != expected && i64::from(ours as u32) != expected {
                self.reset();
                return Ok(Step::Stale(format!(
                    "checksum mismatch: ours {ours}, Bitget's {expected}"
                )));
            }
        }
        Ok(step)
    }

    fn reset(&mut self) {
        self.synced = false;
        self.seq = 0;
        self.bids.clear();
        self.asks.clear();
    }

    #[cfg(test)]
    pub(crate) fn seq(&self) -> u64 {
        self.seq
    }

    /// Best first.
    pub(crate) fn bids(&self) -> impl Iterator<Item = Change> + '_ {
        self.bids.iter().map(|(Reverse(p), l)| (*p, l.qty))
    }

    /// Best first.
    pub(crate) fn asks(&self) -> impl Iterator<Item = Change> + '_ {
        self.asks.iter().map(|(p, l)| (*p, l.qty))
    }

    /// The checksum text of the top 25 levels: bid and ask alternate while
    /// both sides have levels, then the longer side goes on alone.
    fn checksum_text(&self) -> String {
        let mut parts: Vec<&str> = Vec::with_capacity(CHECKSUM_LEVELS * 4);
        let mut bids = self.bids.values().take(CHECKSUM_LEVELS);
        let mut asks = self.asks.values().take(CHECKSUM_LEVELS);
        loop {
            let (bid, ask) = (bids.next(), asks.next());
            if bid.is_none() && ask.is_none() {
                break;
            }
            for level in [bid, ask].into_iter().flatten() {
                parts.push(&level.price);
                parts.push(&level.size);
            }
        }
        parts.join(":")
    }

    /// CRC32 of [`checksum_text`](Self::checksum_text), as a signed 32-bit
    /// integer.
    pub(crate) fn checksum(&self) -> i32 {
        crc32(self.checksum_text().as_bytes()) as i32
    }
}

fn parse_levels(levels: &[(String, String)]) -> Result<Vec<(Decimal, Level)>, String> {
    levels
        .iter()
        .map(|(price, size)| {
            let p = Decimal::from_str(price).map_err(|e| format!("price {price:?}: {e}"))?;
            let qty = Decimal::from_str(size).map_err(|e| format!("size {size:?}: {e}"))?;
            Ok((
                p,
                Level {
                    price: price.clone(),
                    size: size.clone(),
                    qty,
                },
            ))
        })
        .collect()
}

/// Keeps the last change of a price.
fn set(changes: &mut Vec<Change>, price: Decimal, qty: Decimal) {
    match changes.iter_mut().find(|(p, _)| *p == price) {
        Some(c) => c.1 = qty,
        None => changes.push((price, qty)),
    }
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

    fn push(json: &str) -> WsDepth {
        serde_json::from_str(json).unwrap()
    }

    fn snapshot() -> DepthBook {
        let mut b = DepthBook::default();
        let step = b
            .apply(
                &push(
                    r#"{"bids":[["100.50","1.0"],["100.40","2.000"]],
                    "asks":[["100.60","3"],["100.70","0.5000"]],"seq":10,"pseq":0,"ts":"1"}"#,
                ),
                true,
            )
            .unwrap();
        assert_eq!(step, Step::Snapshot);
        b
    }

    #[test]
    fn crc32_is_zlibs() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
    }

    /// The two examples of Bitget's checksum docs; the expected values are
    /// Python's `zlib.crc32` of the documented strings, read as signed.
    #[test]
    fn checksum_text_follows_the_docs() {
        let mut b = DepthBook::default();
        b.apply(
            &push(
                r#"{"bids":[["43231.1","4"],["43231","6"]],
                "asks":[["43232.8","9"],["43232.9","8"]],"ts":"1"}"#,
            ),
            true,
        )
        .unwrap();
        assert_eq!(b.checksum_text(), "43231.1:4:43232.8:9:43231:6:43232.9:8");
        assert_eq!(b.checksum(), -1504501796);

        let mut b = DepthBook::default();
        b.apply(
            &push(
                r#"{"bids":[["3366.1","7"]],
                "asks":[["3366.8","9"],["3368","8"],["3372","8"]],"ts":"1"}"#,
            ),
            true,
        )
        .unwrap();
        assert_eq!(b.checksum_text(), "3366.1:7:3366.8:9:3368:8:3372:8");
        assert_eq!(b.checksum(), 831078360);
    }

    #[test]
    fn checksum_uses_the_original_strings_and_25_levels() {
        let b = snapshot();
        assert_eq!(
            b.checksum_text(),
            "100.50:1.0:100.60:3:100.40:2.000:100.70:0.5000"
        );
        let bids: Vec<String> = (0..30).map(|i| format!(r#"["{}","1"]"#, 100 - i)).collect();
        let asks: Vec<String> = (0..30).map(|i| format!(r#"["{}","1"]"#, 200 + i)).collect();
        let mut b = DepthBook::default();
        b.apply(
            &push(&format!(
                r#"{{"bids":[{}],"asks":[{}],"ts":"1"}}"#,
                bids.join(","),
                asks.join(",")
            )),
            true,
        )
        .unwrap();
        let text = b.checksum_text();
        assert_eq!(text.split(':').count(), 25 * 4);
        assert!(text.ends_with("76:1:224:1"), "{text}");
    }

    #[test]
    fn deltas_update_add_and_remove_levels() {
        let mut b = snapshot();
        let step = b
            .apply(
                &push(
                    r#"{"bids":[["100.50","0"],["100.45","4"]],
                    "asks":[["100.60","2.5"],["100.60","2.6"]],"seq":11,"pseq":10,"ts":"2"}"#,
                ),
                false,
            )
            .unwrap();
        assert_eq!(
            step,
            Step::Delta {
                bids: vec![(dec!(100.50), dec!(0)), (dec!(100.45), dec!(4))],
                asks: vec![(dec!(100.60), dec!(2.6))],
            }
        );
        assert_eq!(b.seq(), 11);
        assert_eq!(
            b.bids().collect::<Vec<_>>(),
            vec![(dec!(100.45), dec!(4)), (dec!(100.40), dec!(2))]
        );
        assert_eq!(b.asks().next(), Some((dec!(100.60), dec!(2.6))));
        assert_eq!(
            b.checksum_text(),
            "100.45:4:100.60:2.6:100.40:2.000:100.70:0.5000"
        );
    }

    #[test]
    fn a_sequence_gap_goes_stale_until_the_next_snapshot() {
        let mut b = snapshot();
        let step = b
            .apply(
                &push(r#"{"bids":[["1","1"]],"asks":[],"seq":13,"pseq":12,"ts":"2"}"#),
                false,
            )
            .unwrap();
        assert!(matches!(step, Step::Stale(_)), "{step:?}");
        assert_eq!(b.bids().count(), 0);
        // Updates before the new snapshot are dropped.
        let step = b
            .apply(
                &push(r#"{"bids":[["1","1"]],"asks":[],"seq":14,"pseq":13,"ts":"3"}"#),
                false,
            )
            .unwrap();
        assert_eq!(step, Step::Ignored);
        let _ = b
            .apply(
                &push(r#"{"bids":[["1","1"]],"asks":[["2","1"]],"seq":20,"pseq":0,"ts":"4"}"#),
                true,
            )
            .unwrap();
        let step = b
            .apply(
                &push(r#"{"bids":[],"asks":[["2","3"]],"seq":21,"pseq":20,"ts":"5"}"#),
                false,
            )
            .unwrap();
        assert!(matches!(step, Step::Delta { .. }));
    }

    #[test]
    fn without_pseq_seq_must_increase() {
        let mut b = snapshot();
        let ok = b.apply(
            &push(r#"{"bids":[],"asks":[["100.60","1"]],"seq":15,"ts":"2"}"#),
            false,
        );
        assert!(matches!(ok.unwrap(), Step::Delta { .. }));
        let old = b.apply(
            &push(r#"{"bids":[],"asks":[["100.60","1"]],"seq":15,"ts":"3"}"#),
            false,
        );
        assert!(matches!(old.unwrap(), Step::Stale(_)));
    }

    #[test]
    fn a_checksum_mismatch_goes_stale() {
        let mut b = DepthBook::default();
        let good = r#"{"bids":[["43231.1","4"],["43231","6"]],
            "asks":[["43232.8","9"],["43232.9","8"]],"seq":1,"checksum":-1504501796,"ts":"1"}"#;
        assert_eq!(b.apply(&push(good), true).unwrap(), Step::Snapshot);
        // Bitget's book after this update would differ from ours.
        let bad = r#"{"bids":[["43231","7"]],"asks":[],"seq":2,"pseq":1,"checksum":-1504501796,"ts":"2"}"#;
        assert!(matches!(
            b.apply(&push(bad), false).unwrap(),
            Step::Stale(_)
        ));
        assert_eq!(b.asks().count(), 0);
    }

    #[test]
    fn bad_numbers_are_errors() {
        let mut b = snapshot();
        assert!(
            b.apply(
                &push(r#"{"bids":[["x","1"]],"asks":[],"seq":11,"pseq":10,"ts":"2"}"#),
                false,
            )
            .is_err()
        );
    }
}
