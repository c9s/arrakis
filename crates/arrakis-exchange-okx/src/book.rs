//! OKX's `books` channel (400 levels per side), kept in sync locally.
//!
//! OKX sends a snapshot (`action: "snapshot"`, `prevSeqId` -1), then
//! updates (`action: "update"`) with absolute sizes, `"0"` removing a
//! level. Each message carries:
//!
//! - `seqId` and `prevSeqId`: an update follows the message whose `seqId`
//!   is its `prevSeqId`, otherwise one was missed. Two special cases keep
//!   that rule: a heartbeat (no levels, sent when the book is quiet) has
//!   `prevSeqId == seqId` == the last `seqId`; after maintenance OKX resets
//!   the sequence, so `seqId` can be smaller than `prevSeqId` (still the
//!   last `seqId`).
//! - `checksum`: CRC32 (as a signed 32-bit integer) of the top 25 levels
//!   after the message is applied: `bid1px:bid1sz:ask1px:ask1sz:bid2px:…`,
//!   one side's remaining levels alone once the other runs out. Prices and
//!   sizes go in as OKX wrote them (`"8476"`, not `"8476.0"`), so
//!   [`LocalBook`] keeps each level's original strings for the checksum and
//!   uses the parsed decimals for everything else.
//!
//!   OKX has since stopped computing it: every `books` message carried
//!   `"checksum": 0` when this was written (December 2026). A checksum of
//!   0 is taken as "not sent" and the book rests on the sequence ids
//!   alone; any other value is verified. (A real checksum is 0 once in
//!   2^32 books; skipping that one check is harmless.)

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::str::FromStr;

use rust_decimal::Decimal;

/// Levels per side in a checksum.
const CHECKSUM_LEVELS: usize = 25;

/// One level as OKX sent it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RawLevel {
    pub price: Decimal,
    pub size: Decimal,
    /// The original strings, for the checksum.
    pub price_text: String,
    pub size_text: String,
}

impl RawLevel {
    /// `[price, size, deprecated, order count]`.
    pub(crate) fn parse(row: &[String]) -> Result<Self, String> {
        let [price, size, ..] = row else {
            return Err(format!("book level {row:?}"));
        };
        let parse = |s: &str| {
            Decimal::from_str(s)
                .or_else(|_| Decimal::from_scientific(s))
                .map_err(|e| format!("{s:?}: {e}"))
        };
        Ok(Self {
            price: parse(price)?,
            size: parse(size)?,
            price_text: price.clone(),
            size_text: size.clone(),
        })
    }
}

/// Why an update was not applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutOfSync {
    /// `prevSeqId` is not the last `seqId`: an update was missed.
    Gap { expected: i64, prev_seq_id: i64 },
    /// The book after the update does not match OKX's checksum.
    Checksum { expected: i32, computed: i32 },
    /// An update before any snapshot.
    NoSnapshot,
}

impl std::fmt::Display for OutOfSync {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Gap {
                expected,
                prev_seq_id,
            } => write!(f, "prevSeqId {prev_seq_id}, expected {expected}"),
            Self::Checksum { expected, computed } => {
                write!(f, "checksum {computed}, OKX says {expected}")
            }
            Self::NoSnapshot => write!(f, "update before a snapshot"),
        }
    }
}

/// What an applied update was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Applied {
    /// Levels changed (or a heartbeat: none did).
    Update,
    /// OKX reset its sequence: the levels changed as usual, but the new
    /// `seqId` is smaller than the last.
    SequenceReset,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct LocalBook {
    bids: BTreeMap<Reverse<Decimal>, RawLevel>,
    asks: BTreeMap<Decimal, RawLevel>,
    /// The last `seqId` applied; `None` until a snapshot.
    seq_id: Option<i64>,
}

impl LocalBook {
    pub(crate) fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.seq_id = None;
    }

    pub(crate) fn is_synced(&self) -> bool {
        self.seq_id.is_some()
    }

    /// Replaces the book with a snapshot and checks it.
    pub(crate) fn snapshot(
        &mut self,
        bids: Vec<RawLevel>,
        asks: Vec<RawLevel>,
        seq_id: i64,
        checksum: i32,
    ) -> Result<(), OutOfSync> {
        self.clear();
        self.merge(bids, asks);
        if let Err(e) = self.verify(checksum) {
            self.clear();
            return Err(e);
        }
        self.seq_id = Some(seq_id);
        Ok(())
    }

    /// Applies an update after checking its sequence, then checks the
    /// book. On an error the book is cleared and waits for a snapshot.
    pub(crate) fn update(
        &mut self,
        bids: Vec<RawLevel>,
        asks: Vec<RawLevel>,
        prev_seq_id: i64,
        seq_id: i64,
        checksum: i32,
    ) -> Result<Applied, OutOfSync> {
        let result = self.try_update(bids, asks, prev_seq_id, seq_id, checksum);
        if result.is_err() {
            self.clear();
        }
        result
    }

    fn try_update(
        &mut self,
        bids: Vec<RawLevel>,
        asks: Vec<RawLevel>,
        prev_seq_id: i64,
        seq_id: i64,
        checksum: i32,
    ) -> Result<Applied, OutOfSync> {
        let Some(last) = self.seq_id else {
            return Err(OutOfSync::NoSnapshot);
        };
        if prev_seq_id != last {
            return Err(OutOfSync::Gap {
                expected: last,
                prev_seq_id,
            });
        }
        self.merge(bids, asks);
        self.verify(checksum)?;
        self.seq_id = Some(seq_id);
        Ok(if seq_id < prev_seq_id {
            Applied::SequenceReset
        } else {
            Applied::Update
        })
    }

    fn merge(&mut self, bids: Vec<RawLevel>, asks: Vec<RawLevel>) {
        for l in bids {
            if l.size.is_zero() {
                self.bids.remove(&Reverse(l.price));
            } else {
                self.bids.insert(Reverse(l.price), l);
            }
        }
        for l in asks {
            if l.size.is_zero() {
                self.asks.remove(&l.price);
            } else {
                self.asks.insert(l.price, l);
            }
        }
    }

    /// Checks the book against OKX's checksum; 0 is no checksum.
    fn verify(&self, expected: i32) -> Result<(), OutOfSync> {
        if expected == 0 {
            return Ok(());
        }
        let computed = self.checksum();
        if computed == expected {
            Ok(())
        } else {
            Err(OutOfSync::Checksum { expected, computed })
        }
    }

    /// Best first.
    pub(crate) fn bids(&self) -> impl Iterator<Item = &RawLevel> + '_ {
        self.bids.values()
    }

    /// Best first.
    pub(crate) fn asks(&self) -> impl Iterator<Item = &RawLevel> + '_ {
        self.asks.values()
    }

    /// OKX's checksum of the top 25 levels (see the module docs).
    pub(crate) fn checksum(&self) -> i32 {
        let mut parts: Vec<&str> = Vec::with_capacity(CHECKSUM_LEVELS * 4);
        let mut bids = self.bids().take(CHECKSUM_LEVELS);
        let mut asks = self.asks().take(CHECKSUM_LEVELS);
        loop {
            let (bid, ask) = (bids.next(), asks.next());
            if bid.is_none() && ask.is_none() {
                break;
            }
            for l in [bid, ask].into_iter().flatten() {
                parts.push(&l.price_text);
                parts.push(&l.size_text);
            }
        }
        crc32(parts.join(":").as_bytes()) as i32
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

    pub(crate) fn levels(rows: &[(&str, &str)]) -> Vec<RawLevel> {
        rows.iter()
            .map(|(p, s)| {
                RawLevel::parse(&[p.to_string(), s.to_string(), "0".into(), "1".into()]).unwrap()
            })
            .collect()
    }

    fn book(bids: &[(&str, &str)], asks: &[(&str, &str)]) -> LocalBook {
        let mut b = LocalBook::default();
        b.merge(levels(bids), levels(asks));
        b.seq_id = Some(1);
        b
    }

    #[test]
    fn checksums_of_the_documented_examples() {
        // The two examples in OKX's checksum docs. Expected values: CRC32
        // of the strings the docs build ("3366.1:7:3366.8:9:3366:6:3368:8"
        // and "3366.1:7:3366.8:9:3368:8:3372:8"), from Python's
        // `zlib.crc32` read as a signed 32-bit integer; they are the
        // values the docs give.
        let even = book(
            &[("3366.1", "7"), ("3366", "6")],
            &[("3366.8", "9"), ("3368", "8")],
        );
        assert_eq!(even.checksum(), -1881014294);
        // Fewer bids than asks: the remaining asks alone.
        let uneven = book(
            &[("3366.1", "7")],
            &[("3366.8", "9"), ("3368", "8"), ("3372", "8")],
        );
        assert_eq!(uneven.checksum(), 831078360);
    }

    #[test]
    fn checksums_use_the_original_strings_and_the_top_25() {
        // "3366.10" is the same price as "3366.1" but another string.
        let a = book(&[("3366.10", "7")], &[]);
        let b = book(&[("3366.1", "7")], &[]);
        assert_ne!(a.checksum(), b.checksum());
        // Levels past 25 do not count.
        let rows: Vec<(String, String)> = (0..30)
            .map(|i| (format!("{}", 100 - i), "1".to_owned()))
            .collect();
        let rows: Vec<(&str, &str)> = rows.iter().map(|(p, s)| (&p[..], &s[..])).collect();
        let mut deep = book(&rows, &[]);
        let before = deep.checksum();
        deep.merge(levels(&[("71", "0"), ("70", "5")]), vec![]);
        assert_eq!(deep.checksum(), before);
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn snapshot_updates_removals_and_sequence() {
        let mut b = LocalBook::default();
        let snap = book(&[("10", "1"), ("9", "2")], &[("11", "3"), ("12", "4")]);
        b.snapshot(
            levels(&[("10", "1"), ("9", "2")]),
            levels(&[("11", "3"), ("12", "4")]),
            100,
            snap.checksum(),
        )
        .unwrap();
        // Remove 9, change 11, add 13.
        let after = book(&[("10", "1")], &[("11", "5"), ("12", "4"), ("13", "1")]);
        assert_eq!(
            b.update(
                levels(&[("9", "0")]),
                levels(&[("11", "5"), ("13", "1")]),
                100,
                101,
                after.checksum()
            ),
            Ok(Applied::Update)
        );
        let bids: Vec<_> = b.bids().map(|l| (l.price, l.size)).collect();
        let asks: Vec<_> = b.asks().map(|l| l.price).collect();
        assert_eq!(bids, vec![(dec!(10), dec!(1))]);
        assert_eq!(asks, vec![dec!(11), dec!(12), dec!(13)]);
        // A heartbeat: no levels, seqId == prevSeqId.
        assert_eq!(
            b.update(vec![], vec![], 101, 101, after.checksum()),
            Ok(Applied::Update)
        );
        // A sequence reset: smaller seqId, prevSeqId still the last one.
        assert_eq!(
            b.update(vec![], vec![], 101, 5, after.checksum()),
            Ok(Applied::SequenceReset)
        );
        assert_eq!(
            b.update(vec![], vec![], 5, 6, after.checksum()),
            Ok(Applied::Update)
        );
    }

    #[test]
    fn gaps_and_checksum_mismatches_clear_the_book() {
        let snap = book(&[("10", "1")], &[("11", "3")]);
        let mut b = LocalBook::default();
        b.snapshot(
            levels(&[("10", "1")]),
            levels(&[("11", "3")]),
            100,
            snap.checksum(),
        )
        .unwrap();
        assert_eq!(
            b.update(vec![], vec![], 99, 102, snap.checksum()),
            Err(OutOfSync::Gap {
                expected: 100,
                prev_seq_id: 99
            })
        );
        assert!(!b.is_synced());
        assert_eq!(b.bids().count(), 0);
        assert_eq!(
            b.update(vec![], vec![], 102, 103, 0),
            Err(OutOfSync::NoSnapshot)
        );
        b.snapshot(
            levels(&[("10", "1")]),
            levels(&[("11", "3")]),
            100,
            snap.checksum(),
        )
        .unwrap();
        assert!(matches!(
            b.update(levels(&[("10", "2")]), vec![], 100, 101, snap.checksum()),
            Err(OutOfSync::Checksum { .. })
        ));
        assert!(!b.is_synced());
        // OKX sends 0 for no checksum: not checked.
        b.snapshot(levels(&[("10", "1")]), vec![], 1, 0).unwrap();
        assert_eq!(
            b.update(levels(&[("10", "2")]), vec![], 1, 2, 0),
            Ok(Applied::Update)
        );
        // A snapshot that does not match its own checksum.
        assert!(b.snapshot(levels(&[("10", "1")]), vec![], 1, 42).is_err());
    }
}
