import { describe, expect, it } from "vitest";

import { groupMarkets } from "@/dashboards/markets/markets";
import type { Trade } from "@/lib/marketdata/protocol";
import { TradeTape } from "@/lib/marketdata/trades";

import { CAPACITY, dollars, flowAssets, FlowStore, Lag, largeFrom, largest, nearest, place, PriceLine, roundDown, TopicFeed, type View } from "./flow";

const NOW = 1_800_000_000_000;
let ids = 0;
const trade = (time: number, usd: number, side: "buy" | "sell" = "buy", price = 100): Trade => ({
  id: String(++ids),
  price: String(price),
  quantity: String(usd / price),
  side,
  time,
});

describe("flowAssets", () => {
  it("puts a venue's dollar markets in one lane, and spot and futures in two", () => {
    const assets = flowAssets(
      groupMarkets([
        "binance:spot:trade:BTCUSDT",
        "binance:spot:trade:BTCUSDC",
        "binance:spot:ticker:BTCUSDT",
        "binance:usdt_futures:trade:BTCUSDT",
        "coinbase:spot:trade:BTCUSD",
        "kraken:spot:depth:BTCUSD",
        "binance:spot:trade:XRPUSDT",
        "max:spot:trade:XRPTWD",
        "coinbase:spot:trade:AAVEUSD",
        "okx:spot:trade:AAVEUSDT",
      ]),
    );
    expect(assets.map((a) => [a.base, a.lanes.map((l) => l.venue)])).toEqual([
      ["BTC", ["binance:spot", "binance:usdt_futures", "coinbase:spot"]],
      ["AAVE", ["coinbase:spot", "okx:spot"]],
    ]);
    expect(assets[0]!.lanes[0]!.markets.map((m) => [m.symbol, m.ticker])).toEqual([
      ["BTCUSDC", undefined],
      ["BTCUSDT", "binance:spot:ticker:BTCUSDT"],
    ]);
  });
});

describe("FlowStore", () => {
  it("joins one market's fills of one millisecond and side", () => {
    const s = new FlowStore(2);
    s.add(0, 0, trade(NOW, 100, "buy", 100));
    s.add(0, 0, trade(NOW, 50, "sell", 99));
    s.add(0, 0, trade(NOW, 200, "buy", 101));
    s.add(0, 1, trade(NOW, 10));
    s.add(1, 2, trade(NOW, 10));
    s.add(0, 0, trade(NOW + 1, 10));
    expect(s.count).toBe(5);
    expect([s.usd[0], s.fills[0], s.low[0], s.high[0], s.code[0]]).toEqual([300, 2, 100, 101, 1]);
    expect([s.usd[1], s.code[1], s.code[3]]).toEqual([50, -1, 2]);
  });

  it("says what must be uploaded again when a dot grows", () => {
    const s = new FlowStore(1);
    s.add(0, 0, trade(NOW, 100));
    s.add(0, 0, trade(NOW, 100, "sell"));
    s.touched = s.count;
    s.add(0, 0, trade(NOW, 100));
    expect([s.count, s.touched]).toEqual([2, 0]);
  });

  it("sums seconds by lane and side, and forgets those it reuses", () => {
    const s = new FlowStore(2);
    s.add(0, 0, trade(NOW, 100));
    s.add(1, 1, trade(NOW + 999, 30, "sell"));
    s.add(0, 0, trade(NOW + 1000, 7));
    const second = NOW / 1000;
    expect(s.totals(second, second + 1)).toEqual({ buy: 100, sell: 30 });
    expect(s.totals(second, second + 2, 0)).toEqual({ buy: 107, sell: 0 });
    s.add(0, 0, trade(NOW + 1_800_000, 5));
    expect(s.totals(second, second + 1)).toEqual({ buy: 0, sell: 0 });
    // Too old to have a place.
    s.add(0, 0, trade(NOW, 9));
    expect(s.totals(second + 1800, second + 1801)).toEqual({ buy: 5, sell: 0 });
  });

  it("replaces the oldest dots when full, never joining onto one that is gone", () => {
    const s = new FlowStore(1);
    for (let i = 0; i <= CAPACITY; i++) s.add(0, 0, trade(NOW + i, 1));
    expect([s.first, s.count, s.time[0]]).toEqual([1, CAPACITY + 1, NOW + CAPACITY]);
  });

  it("measures what gaps leave known, counting overlapping ones once", () => {
    const s = new FlowStore(2);
    s.addGap(0, -Infinity, 1000);
    s.addGap(0, 500, 2000);
    s.addGap(0, 9000);
    expect(s.coverage(0, 0, 10_000)).toBeCloseTo(0.7);
    expect(s.coverage(1, 0, 10_000)).toBe(1);
    expect([s.missing(0, 100), s.missing(3000, 4000)]).toEqual([1, 0]);
  });
});

describe("TopicFeed", () => {
  const setup = () => {
    const store = new FlowStore(1);
    return { store, feed: new TopicFeed(store, 0, 0), tape: new TradeTape() };
  };

  it("starts from the snapshot's trades, and knows nothing before them", () => {
    const { store, feed, tape } = setup();
    expect(feed.read(tape, false, NOW)).toBeUndefined();
    expect(store.coverage(0, NOW - 1000, NOW)).toBe(0);
    tape.snapshot([trade(NOW - 400_000, 1), trade(NOW - 2000, 1), trade(NOW - 1000, 1)]);
    tape.push(trade(NOW - 10, 1));
    // Snapshot trades say nothing about the delay.
    expect(feed.read(tape, true, NOW)).toBeUndefined();
    expect(store.count).toBe(3);
    expect(store.gaps).toEqual([{ lane: 0, from: -Infinity, to: NOW - 400_000 }]);
    tape.push(trade(NOW, 1));
    expect(feed.read(tape, true, NOW + 100)).toBe(NOW);
    expect(feed.read(tape, true, NOW + 150)).toBeUndefined();
    expect(store.count).toBe(4);
  });

  it("closes a disconnect the next snapshot reaches across, without adding trades twice", () => {
    const { store, feed, tape } = setup();
    const known = [trade(NOW - 2000, 1), trade(NOW - 1000, 1)];
    tape.snapshot(known);
    feed.read(tape, true, NOW);
    feed.read(tape, false, NOW + 500);
    expect(store.coverage(0, NOW, NOW + 1000)).toBe(0.5);
    tape.snapshot([...known, trade(NOW + 700, 1)]);
    feed.read(tape, true, NOW + 1000);
    expect(store.count).toBe(3);
    expect(store.coverage(0, NOW, NOW + 1000)).toBe(1);
  });

  it("marks what a snapshot does not reach back to", () => {
    const { store, feed, tape } = setup();
    tape.snapshot([trade(NOW, 1)]);
    feed.read(tape, true, NOW);
    // A resync, without a disconnect.
    tape.snapshot([trade(NOW + 5000, 1)]);
    feed.read(tape, true, NOW + 5000);
    expect(store.gaps.at(-1)).toEqual({ lane: 0, from: NOW, to: NOW + 5000 });
    // And a new tape after a disconnect.
    feed.read(undefined, false, NOW + 6000);
    const next = new TradeTape();
    next.snapshot([trade(NOW + 8000, 1)]);
    feed.read(next, true, NOW + 9000);
    expect(store.gaps.at(-1)).toEqual({ lane: 0, from: NOW + 6000, to: NOW + 8000 });
    expect(store.count).toBe(3);
  });
});

it("Lag follows the median lane, so one slow venue or odd clock does not move it", () => {
  const lag = new Lag();
  for (let i = 0; i < 50; i++) for (const [lane, ms] of [130, 140, 240, -4000, 135].entries()) lag.sample(lane, ms);
  expect(lag.value).toBeCloseTo(135);
});

it("PriceLine keeps times in order and finds the price at a time", () => {
  const line = new PriceLine();
  line.push(10, 1);
  line.push(20, 2);
  line.push(20, 3);
  line.push(15, 3);
  line.push(30, NaN);
  line.push(40, NaN);
  expect(line.at).toEqual([10, 20, 30]);
  expect([9, 10, 25, 99].map((t) => line.find(t))).toEqual([-1, 0, 1, 2]);
});

it("roundDown steps through round amounts", () => {
  expect([10_000, 14_999, 15_000, 24_100, 99_999, 1000].map(roundDown)).toEqual([10_000, 10_000, 15_000, 20_000, 70_000, 1000]);
});

describe("large trades", () => {
  it("are the top 1% on screen, and never small", () => {
    const s = new FlowStore(1);
    for (let i = 0; i < 1000; i++) s.add(0, 0, trade(NOW + i, i < 985 ? 10 : 60_000));
    expect(largeFrom(s, NOW, NOW + 1000)).toBe(50_000);
    expect(largest(s, NOW, NOW + 990, 50_000, 3)).toHaveLength(3);
    const small = new FlowStore(1);
    small.add(0, 0, trade(NOW, 20));
    expect(largeFrom(small, NOW, NOW + 1)).toBe(10_000);
    expect(largeFrom(new FlowStore(1), 0, 1)).toBe(10_000);
  });
});

describe("place and nearest", () => {
  const view: View = { edge: NOW + 1000, pxPerMs: 0.1, right: 100, top: 50, laneHeight: 60, radius: 12, peak: 40_000 };

  it("puts buys above the middle and sells below, always inside the lane", () => {
    expect(place(view, NOW, 1, 100).x).toBeCloseTo(0);
    for (const usd of [0.01, 10, 5000, 1e6, 1e9]) {
      const buy = place(view, NOW, 2, usd);
      const sell = place(view, NOW, -2, usd);
      expect(buy.y + buy.r).toBeLessThanOrEqual(140);
      expect(buy.y - buy.r).toBeGreaterThanOrEqual(110);
      expect(sell.y - sell.r).toBeGreaterThanOrEqual(140);
      expect(sell.y + sell.r).toBeLessThanOrEqual(170);
    }
  });

  it("finds the dot under the pointer, among those drawn", () => {
    const s = new FlowStore(2);
    s.add(0, 0, trade(NOW + 500, 50_000));
    s.add(1, 1, trade(NOW + 520, 20));
    const p = place(view, NOW + 500, 1, 50_000);
    expect(nearest(s, view, p.x + 6, p.y, 0, 8)).toBe(0);
    const q = place(view, NOW + 520, 2, 20);
    expect(nearest(s, view, q.x + 2, q.y, 0, 8)).toBe(1);
    expect(nearest(s, view, q.x + 2, q.y, 1000, 8)).toBeUndefined();
    expect(nearest(s, view, 5, 55, 0, 8)).toBeUndefined();
  });
});

it("dollars", () => {
  expect([0, 3.2, 323, 999.7, 24_120, 999_600, 1_270_000, -84_800].map(dollars)).toEqual(["$0", "$3.20", "$323", "$1.00k", "$24.1k", "$1.00M", "$1.27M", "−$84.8k"]);
});
