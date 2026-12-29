use std::collections::VecDeque;

use arrakis_types::{Interval, KLine, Timestamp};

/// Most klines one backfill asks for; the common REST page limit.
const MAX_BACKFILL: usize = 1000;

/// The closed klines of one topic, oldest first, at most `capacity` of them,
/// with no gaps the exchange could fill.
///
/// A closed kline that does not follow the newest one opens a [`Gap`]: it is
/// held back, together with everything after it, until [`KLineSeries::fill`]
/// gets the missing klines (or gives up). Readers therefore always see
/// klines in order and without holes, even across reconnects.
#[derive(Debug, Clone)]
pub struct KLineSeries {
    interval: Interval,
    capacity: usize,
    bars: VecDeque<KLine>,
    /// Closed klines that arrived after a gap, oldest first. Non-empty
    /// exactly while a backfill is outstanding.
    held: Vec<KLine>,
}

/// Klines missing before a newly arrived one: fetch those starting in
/// `start..=end`, at most `limit`, and pass them to [`KLineSeries::fill`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Gap {
    pub start: Timestamp,
    pub end: Timestamp,
    pub limit: u16,
}

/// What [`KLineSeries::push`] did with a kline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pushed {
    /// It is now the newest kline; deliver it.
    Appended,
    /// Still forming, a repeat, older than the newest, or another interval.
    Ignored,
    /// Queued behind a gap that is being filled.
    Held,
    /// It opened a gap and is held back until [`KLineSeries::fill`].
    Gap(Gap),
}

impl KLineSeries {
    /// A series keeping the newest `capacity` closed klines (at least one).
    pub fn new(interval: Interval, capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            interval,
            capacity,
            bars: VecDeque::with_capacity(capacity),
            held: Vec::new(),
        }
    }

    pub fn interval(&self) -> Interval {
        self.interval
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Keeps at least `capacity` klines from now on. Never shrinks.
    pub fn reserve(&mut self, capacity: usize) {
        self.capacity = self.capacity.max(capacity);
    }

    pub fn len(&self) -> usize {
        self.bars.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bars.is_empty()
    }

    /// The newest closed kline.
    pub fn last(&self) -> Option<&KLine> {
        self.bars.back()
    }

    /// The kline `n` places before the newest: `ago(0)` is [`Self::last`].
    pub fn ago(&self, n: usize) -> Option<&KLine> {
        self.bars.len().checked_sub(n + 1).map(|i| &self.bars[i])
    }

    /// Oldest first.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &KLine> + ExactSizeIterator {
        self.bars.iter()
    }

    /// The newest `n` klines (or fewer), oldest first.
    pub fn recent(&self, n: usize) -> impl DoubleEndedIterator<Item = &KLine> + ExactSizeIterator {
        self.bars.range(self.bars.len().saturating_sub(n)..)
    }

    /// Whether klines are held back waiting for a backfill.
    pub fn is_backfilling(&self) -> bool {
        !self.held.is_empty()
    }

    /// Appends history without looking for gaps: exchanges skip intervals
    /// without trades, and a REST page is as complete as it gets. Returns
    /// whether `kline` was kept (closed, this interval, newer than the
    /// newest).
    pub fn seed(&mut self, kline: KLine) -> bool {
        let newer = self.last().is_none_or(|l| kline.start_time > l.start_time);
        if !kline.closed || kline.interval != self.interval || !newer || self.is_backfilling() {
            return false;
        }
        self.append(kline);
        true
    }

    /// Puts history fetched late (a warm-up that failed at start) before
    /// the klines the stream has brought since: keeps the closed klines of
    /// this interval older than the oldest one held, as many as capacity
    /// leaves room for, newest first. Returns how many were kept.
    pub fn prepend(&mut self, history: Vec<KLine>) -> usize {
        let first = self.bars.front().map(|k| k.start_time);
        let mut older: Vec<KLine> = history
            .into_iter()
            .filter(|k| {
                k.closed && k.interval == self.interval && first.is_none_or(|f| k.start_time < f)
            })
            .collect();
        older.sort_by_key(|k| k.start_time);
        older.dedup_by_key(|k| k.start_time);
        let room = self.capacity - self.bars.len();
        let kept = older.len().min(room);
        for kline in older.into_iter().rev().take(kept) {
            self.bars.push_front(kline);
        }
        kept
    }

    /// Takes a kline from the live stream.
    pub fn push(&mut self, kline: KLine) -> Pushed {
        if !kline.closed || kline.interval != self.interval {
            return Pushed::Ignored;
        }
        if let Some(held) = self.held.last() {
            if kline.start_time <= held.start_time {
                return Pushed::Ignored;
            }
            self.held.push(kline);
            return Pushed::Held;
        }
        let Some(last) = self.last() else {
            self.append(kline);
            return Pushed::Appended;
        };
        if kline.start_time <= last.start_time {
            return Pushed::Ignored;
        }
        let step = self.step();
        let expected = last.start_time.as_millis() + step;
        let start = kline.start_time.as_millis();
        if start <= expected {
            self.append(kline);
            return Pushed::Appended;
        }
        let missing = usize::try_from((start - expected) / step)
            .unwrap_or(usize::MAX)
            .max(1);
        // Every missing kline is fetched, not only what the series keeps:
        // strategies see each one through their hooks.
        let limit = missing.min(MAX_BACKFILL);
        if limit < missing {
            tracing::warn!(
                interval = %self.interval,
                missing,
                limit,
                "kline gap larger than one backfill; only the newest are fetched"
            );
        }
        let gap = Gap {
            start: Timestamp::from_millis(expected.max(start - step * limit as i64)),
            end: Timestamp::from_millis(start - 1),
            limit: u16::try_from(limit).unwrap_or(u16::MAX),
        };
        self.held.push(kline);
        Pushed::Gap(gap)
    }

    /// Ends a backfill with what was fetched (nothing, if the request
    /// failed: the gap is then accepted). Returns every kline that became
    /// newest, oldest first: the fetched ones that fit the gap, then the
    /// held ones. Empty if no backfill was outstanding.
    pub fn fill(&mut self, fetched: Vec<KLine>) -> Vec<KLine> {
        let Some(first_held) = self.held.first().map(|k| k.start_time) else {
            return Vec::new();
        };
        let after = self.last().map(|k| k.start_time);
        let mut released: Vec<KLine> = fetched
            .into_iter()
            .filter(|k| {
                k.closed
                    && k.interval == self.interval
                    && k.start_time < first_held
                    && after.is_none_or(|a| k.start_time > a)
            })
            .collect();
        released.sort_by_key(|k| k.start_time);
        released.dedup_by_key(|k| k.start_time);
        released.append(&mut self.held);
        for k in &released {
            self.append(k.clone());
        }
        released
    }

    fn step(&self) -> i64 {
        i64::try_from(self.interval.seconds() * 1000).expect("interval fits in i64")
    }

    fn append(&mut self, kline: KLine) {
        // Room first: pushing onto a full buffer would double its allocation.
        while self.bars.len() >= self.capacity {
            self.bars.pop_front();
        }
        self.bars.push_back(kline);
    }
}

#[cfg(test)]
mod tests {
    use arrakis_types::{Amount, ExchangeId, Price, Quantity, Symbol};
    use rust_decimal_macros::dec;

    use super::*;

    const T0: i64 = 1_700_000_040_000; // a minute boundary

    fn k(minute: i64, closed: bool) -> KLine {
        let start = T0 + minute * 60_000;
        let close = Price::new(dec!(100) + rust_decimal::Decimal::from(minute));
        KLine {
            exchange: ExchangeId::Binance,
            symbol: Symbol::new("BTCUSDT"),
            interval: Interval::M1,
            start_time: Timestamp::from_millis(start),
            end_time: Timestamp::from_millis(start + 59_999),
            open: close,
            high: close,
            low: close,
            close,
            volume: Quantity::new(dec!(1)),
            quote_volume: Amount::new(dec!(1)),
            trade_count: 1,
            closed,
        }
    }

    fn minutes(s: &KLineSeries) -> Vec<i64> {
        s.iter()
            .map(|k| (k.start_time.as_millis() - T0) / 60_000)
            .collect()
    }

    fn released(v: &[KLine]) -> Vec<i64> {
        v.iter()
            .map(|k| (k.start_time.as_millis() - T0) / 60_000)
            .collect()
    }

    #[test]
    fn appends_in_order_and_keeps_capacity() {
        let mut s = KLineSeries::new(Interval::M1, 3);
        for m in 0..5 {
            assert_eq!(s.push(k(m, true)), Pushed::Appended);
        }
        assert_eq!(minutes(&s), [2, 3, 4]);
        assert_eq!(s.ago(0).unwrap().start_time, k(4, true).start_time);
        assert_eq!(s.ago(2).unwrap().start_time, k(2, true).start_time);
        assert!(s.ago(3).is_none());
        assert_eq!(s.recent(2).count(), 2);
    }

    #[test]
    fn ignores_forming_repeated_and_old_klines() {
        let mut s = KLineSeries::new(Interval::M1, 10);
        assert_eq!(s.push(k(0, false)), Pushed::Ignored);
        assert_eq!(s.push(k(0, true)), Pushed::Appended);
        assert_eq!(s.push(k(0, true)), Pushed::Ignored);
        assert_eq!(s.push(k(1, true)), Pushed::Appended);
        assert_eq!(s.push(k(0, true)), Pushed::Ignored);
        let mut other = k(2, true);
        other.interval = Interval::M5;
        assert_eq!(s.push(other), Pushed::Ignored);
        assert_eq!(minutes(&s), [0, 1]);
    }

    #[test]
    fn gap_holds_klines_until_filled() {
        let mut s = KLineSeries::new(Interval::M1, 10);
        s.push(k(0, true));
        let Pushed::Gap(gap) = s.push(k(4, true)) else {
            panic!("expected a gap");
        };
        assert_eq!(gap.start, k(1, true).start_time);
        assert_eq!(gap.end.as_millis(), k(4, true).start_time.as_millis() - 1);
        assert_eq!(gap.limit, 3);
        assert!(s.is_backfilling());
        // Later klines queue up; repeats are dropped.
        assert_eq!(s.push(k(5, true)), Pushed::Held);
        assert_eq!(s.push(k(5, true)), Pushed::Ignored);
        assert_eq!(minutes(&s), [0]);

        // The REST page may overlap what we have and what is held.
        let fetched = vec![k(3, true), k(0, true), k(1, true), k(2, true), k(4, true)];
        assert_eq!(released(&s.fill(fetched)), [1, 2, 3, 4, 5]);
        assert_eq!(minutes(&s), [0, 1, 2, 3, 4, 5]);
        assert!(!s.is_backfilling());
        assert_eq!(s.push(k(6, true)), Pushed::Appended);
    }

    #[test]
    fn failed_backfill_accepts_the_gap() {
        let mut s = KLineSeries::new(Interval::M1, 10);
        s.push(k(0, true));
        assert!(matches!(s.push(k(3, true)), Pushed::Gap(_)));
        assert_eq!(released(&s.fill(Vec::new())), [3]);
        assert_eq!(minutes(&s), [0, 3]);
        assert!(s.fill(Vec::new()).is_empty(), "nothing outstanding");
    }

    #[test]
    fn backfill_ignores_capacity_but_caps_at_one_page() {
        let mut s = KLineSeries::new(Interval::M1, 2);
        s.push(k(0, true));
        let Pushed::Gap(gap) = s.push(k(100, true)) else {
            panic!("expected a gap");
        };
        assert_eq!((gap.limit, gap.start), (99, k(1, true).start_time));
        let released = s.fill((1..100).map(|m| k(m, true)).collect());
        assert_eq!(released.len(), 100, "every kline is delivered");
        assert_eq!(minutes(&s), [99, 100], "only the newest are kept");

        let Pushed::Gap(gap) = s.push(k(5000, true)) else {
            panic!("expected a gap");
        };
        assert_eq!((gap.limit, gap.start), (1000, k(4000, true).start_time));
    }

    #[test]
    fn a_full_series_does_not_grow_its_buffer() {
        let mut s = KLineSeries::new(Interval::M1, 100);
        let allocated = s.bars.capacity();
        for minute in 0..250 {
            assert!(s.seed(k(minute, true)));
        }
        assert_eq!(s.len(), 100);
        assert_eq!(s.last(), Some(&k(249, true)));
        assert_eq!(s.ago(99), Some(&k(150, true)));
        assert_eq!(s.bars.capacity(), allocated);
    }

    #[test]
    fn prepend_puts_late_history_first() {
        let mut s = KLineSeries::new(Interval::M1, 5);
        s.push(k(10, true));
        s.push(k(11, true));
        // Overlapping, unordered, a repeat and a forming candle.
        let history = vec![
            k(11, true),
            k(9, true),
            k(7, true),
            k(8, true),
            k(9, true),
            k(12, false),
        ];
        assert_eq!(s.prepend(history), 3);
        assert_eq!(minutes(&s), [7, 8, 9, 10, 11]);
        assert_eq!(s.prepend(vec![k(6, true)]), 0, "full");

        let mut s = KLineSeries::new(Interval::M1, 2);
        assert_eq!(s.prepend((0..5).map(|m| k(m, true)).collect()), 2);
        assert_eq!(minutes(&s), [3, 4], "the newest are kept");
        assert_eq!(s.push(k(5, true)), Pushed::Appended);
    }

    #[test]
    fn seed_skips_gap_checks() {
        let mut s = KLineSeries::new(Interval::M1, 10);
        assert!(s.seed(k(0, true)));
        assert!(s.seed(k(5, true)), "illiquid symbols skip empty minutes");
        assert!(!s.seed(k(5, true)));
        assert!(!s.seed(k(6, false)));
        assert_eq!(minutes(&s), [0, 5]);
        assert_eq!(s.push(k(6, true)), Pushed::Appended);
    }

    #[test]
    fn reserve_grows_only() {
        let mut s = KLineSeries::new(Interval::M1, 0);
        assert_eq!(s.capacity(), 1);
        s.reserve(5);
        s.reserve(2);
        assert_eq!(s.capacity(), 5);
    }
}
