import { describe, expect, it } from "vitest";

import { KLineSeries, klineStats } from "./klines";
import type { KLine } from "./protocol";

const k = (start: number, close: string, closed = true, volume = "1", quote = close): KLine => ({
  start_time: start,
  end_time: start + 59_999,
  open: close,
  high: close,
  low: close,
  close,
  volume,
  quote_volume: quote,
  trade_count: 1,
  closed,
});

describe("KLineSeries", () => {
  it("replaces the forming kline and appends the next without a new epoch", () => {
    const s = new KLineSeries();
    s.snapshot([k(60_000, "2"), k(0, "1")]);
    expect(s.list.map((x) => x.start_time)).toEqual([0, 60_000]);
    const epoch = s.epoch;
    s.upsert(k(120_000, "3", false));
    s.upsert(k(120_000, "3.5", false));
    s.upsert(k(180_000, "4", false));
    expect(s.list.map((x) => x.close)).toEqual(["1", "2", "3.5", "4"]);
    expect(s.epoch).toBe(epoch);
  });

  it("an older kline is put in place and changes the epoch", () => {
    const s = new KLineSeries();
    s.snapshot([k(0, "1"), k(120_000, "3")]);
    const epoch = s.epoch;
    s.upsert(k(60_000, "2"));
    expect(s.list.map((x) => x.start_time)).toEqual([0, 60_000, 120_000]);
    expect(s.epoch).toBe(epoch + 1);
  });

  it("keeps at most its capacity", () => {
    const s = new KLineSeries(2);
    s.snapshot([k(0, "1"), k(60_000, "2"), k(120_000, "3")]);
    expect(s.list).toHaveLength(2);
    s.upsert(k(180_000, "4"));
    expect(s.list.map((x) => x.close)).toEqual(["3", "4"]);
  });
});

describe("klineStats", () => {
  it("summarizes the klines held", () => {
    const stats = klineStats([k(0, "10", true, "2", "20"), k(60_000, "12", true, "1", "12")])!;
    expect(stats).toMatchObject({ open: 10, close: 12, high: 12, low: 10, volume: 3, quoteVolume: 32, count: 2 });
    expect(stats.vwap).toBeCloseTo(32 / 3);
    expect(klineStats([])).toBeUndefined();
  });
});
