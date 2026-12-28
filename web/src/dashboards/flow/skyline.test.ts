import { describe, expect, it } from "vitest";

import { FlowStore, Playhead, PriceLine } from "./flow";
import { heightOf, MISSING, samplePrice, Skyline } from "./skyline";

const NOW = 1_800_000_000_000;
const add = (s: FlowStore, lane: number, time: number, usd: number, side: "buy" | "sell" = "buy") =>
  s.add(lane, lane, { id: "", price: "1", quantity: String(usd), side, time });

describe("Skyline", () => {
  const view = (least = 0) => new Skyline({ columns: 4, columnMs: 500, lanes: 2, least });
  const group = NOW / 500;

  it("adds up each lane's buys and sells by column, up to the edge", () => {
    const s = new FlowStore(2);
    add(s, 0, NOW, 10);
    add(s, 0, NOW + 499, 5);
    add(s, 1, NOW + 500, 7, "sell");
    add(s, 1, NOW + 700, 99);
    add(s, 0, NOW - 1500, 1000);
    const v = view();
    v.update(s, NOW + 600);
    expect(v.newest).toBe(group + 1);
    const bar = v.index(group, 0);
    expect([v.usd[bar], v.fills[bar], v.most[bar]]).toEqual([15, 2, 10]);
    expect(v.usd[v.index(group + 1, 3)]).toBe(7);
    expect(v.usd[v.index(group + 1, 1)]).toBe(0);
    expect(v.peak).toBe(15);
    expect(v.tallest(5, 6)).toEqual([
      { group, row: 0, usd: 15 },
      { group: group + 1, row: 3, usd: 7 },
    ]);
    expect([v.has(group - 2), v.has(group - 3), v.has(group + 2)]).toEqual([true, false, false]);
  });

  it("leaves out trades under the least, but not one that grew past it", () => {
    const s = new FlowStore(2);
    add(s, 0, NOW, 60);
    add(s, 0, NOW, 60);
    add(s, 0, NOW + 1, 60);
    const v = view(100);
    v.update(s, NOW + 2);
    expect(v.usd[v.index(group, 0)]).toBe(120);
  });

  it("marks columns whose trades are not known, keeping those seen", () => {
    const s = new FlowStore(2);
    s.addGap(0, -Infinity, NOW);
    s.addGap(1, NOW + 400);
    add(s, 1, NOW + 450, 3);
    const v = view();
    v.update(s, NOW + 499);
    const at = (g: number, row: number) => v.usd[v.index(g, row)];
    expect([at(group - 1, 0), at(group - 1, 2), at(group, 0)]).toEqual([MISSING, MISSING, 0]);
    expect([at(group - 1, 1), at(group, 1), at(group, 3)]).toEqual([0, 3, MISSING]);
    expect(v.peak).toBe(3);
  });
});

it("heightOf", () => {
  expect([heightOf(25, 100, "linear"), heightOf(25, 100, "sqrt"), heightOf(-1, 100, "sqrt"), heightOf(9, 0, "linear")]).toEqual([0.25, 0.5, 0, 1]);
});

it("samplePrice holds a price until the next, and knows none before the first", () => {
  const line = new PriceLine();
  line.push(105, 5);
  line.push(118, 8);
  line.push(119, 7);
  const { times, prices, low, high } = samplePrice(line, 95, 131, 10);
  expect(times).toEqual([100, 110, 120, 130]);
  expect(prices).toEqual([NaN, 5, 7, 7]);
  expect([low, high]).toEqual([5, 7]);
});

it("Playhead runs with the clock, eases into corrections and holds while paused", () => {
  let now = 10_000;
  const p = new Playhead(() => now);
  expect(p.advance(0, false)).toBe(10_000);
  now = 10_100;
  expect(p.advance(0.1, false)).toBeCloseTo(10_100);
  now = 10_000;
  expect(p.advance(0.1, false)).toBeGreaterThanOrEqual(10_100);
  const at = p.at;
  now = 60_000;
  expect(p.advance(0.1, true)).toBe(at);
  expect(p.advance(0.1, false)).toBe(60_000);
});
