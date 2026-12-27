import { describe, expect, it } from "vitest";

import { FeatureStore, formatValue, splitTopic, statusCounts } from "./store";

describe("splitTopic", () => {
  it("splits the name from the key, which may hold colons", () => {
    expect(splitTopic("feature:spread:binance:spot:BTCUSDT")).toEqual({ feature: "spread", key: "binance:spot:BTCUSDT" });
    expect(splitTopic("feature:basis:BTCUSDT")).toEqual({ feature: "basis", key: "BTCUSDT" });
    expect(splitTopic("index:BTC")).toBeUndefined();
    expect(splitTopic("feature:x")).toBeUndefined();
  });
});

describe("FeatureStore", () => {
  it("builds topics from the list and frames, and keeps history of what is not warming", () => {
    const s = new FeatureStore();
    s.apply({ type: "topics", topics: [{ topic: "feature:micro:okx:spot:BTCUSDT", kind: "microprice", fields: ["mid", "imbalance"] }] });
    s.apply({ type: "snapshot", seq: 3, topic: "feature:micro:okx:spot:BTCUSDT", at: 1000, status: "warming", value: null });
    s.apply({ type: "update", seq: 4, topic: "feature:micro:okx:spot:BTCUSDT", at: 2000, status: "ready", value: { mid: 100, imbalance: null } });
    // A repeat is dropped.
    s.apply({ type: "update", seq: 4, topic: "feature:micro:okx:spot:BTCUSDT", at: 3000, status: "ready", value: { mid: 1, imbalance: 1 } });
    const t = s.topics.get("feature:micro:okx:spot:BTCUSDT")!;
    expect(t.kind).toBe("microprice");
    expect(t.number("mid")).toBe(100);
    expect(t.number("imbalance")).toBeUndefined();
    expect(t.history.get("mid")).toEqual({ t: [2], v: [100] });
    expect(t.history.get("imbalance")).toBeUndefined();
    expect(t.resyncs).toBe(0);
  });

  it("learns fields from a value, counts resyncs and drops removed topics", () => {
    const s = new FeatureStore();
    s.apply({ type: "snapshot", seq: 0, topic: "feature:basis:BTCUSDT", at: 5000, status: "ready", value: 12.5 });
    s.apply({ type: "snapshot", seq: 0, topic: "feature:rv:binance:spot:BTCUSDT", at: 5000, status: "ready", value: { per_bar: 1, annualized: 2 } });
    expect(s.topics.get("feature:rv:binance:spot:BTCUSDT")!.fields).toEqual(["per_bar", "annualized"]);
    s.apply({ type: "snapshot", seq: 9, topic: "feature:basis:BTCUSDT", at: 6000, status: "stale", value: null });
    const basis = s.topics.get("feature:basis:BTCUSDT")!;
    expect(basis.resyncs).toBe(1);
    expect(basis.history.get("")).toEqual({ t: [5], v: [12.5] });
    expect(s.features().map((g) => g.name)).toEqual(["basis", "rv"]);
    s.apply({ type: "removed", seq: 10, topic: "feature:basis:BTCUSDT" });
    expect(s.features().map((g) => g.name)).toEqual(["rv"]);
    expect(statusCounts(s.features()[0]!.topics)).toEqual({ warming: 0, ready: 1, stale: 0 });
  });
});

describe("formatValue", () => {
  it("keeps about four significant digits", () => {
    expect(formatValue(undefined)).toBe("—");
    expect(formatValue(0)).toBe("0");
    expect(formatValue(87_123.456)).toBe("87,123.5");
    expect(formatValue(12.3456)).toBe("12.35");
    expect(formatValue(1.5)).toBe("1.500");
    expect(formatValue(-0.012346)).toBe("-0.01235");
    expect(formatValue(2_500_000.4)).toBe("2,500,000");
    expect(formatValue(0.00001234)).toBe("1.23e-5");
  });
});
