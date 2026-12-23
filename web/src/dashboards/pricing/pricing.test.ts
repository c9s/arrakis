import { describe, expect, it } from "vitest";

import type { IndexPrice } from "@/lib/pricing/protocol";
import { quoteTopic, topicKind } from "@/lib/pricing/protocol";

import { deviationFill, deviations, displayPrice, indexHealth, sourceColumns, sourceInfo } from "./pricing";

function index(over: Partial<IndexPrice> = {}): IndexPrice {
  return {
    type: "index",
    name: "BTCUSDT",
    quote: "USDT",
    at: 10_000,
    median: "100",
    index: "100",
    converted: { TWD: "3300" },
    sources: [
      { topic: "binance:spot:depth:BTCUSDT", price: "100.1", weight: "0.5", status: "included" },
      { topic: "kraken:spot:depth:BTCUSD", price: "99.9", weight: "0.5", status: "included" },
      { topic: "max:spot:depth:BTCUSDT", price: "102", weight: "0", status: "outlier" },
    ],
    ...over,
  };
}

describe("sources", () => {
  it("names a source, its column and color, dashed when converted", () => {
    const k = sourceInfo("kraken:spot:depth:BTCUSD", "USDT");
    expect(k).toMatchObject({ label: "Kraken USD", column: "kraken:spot:USD", converted: true, color: "#e76624" });
    const f = sourceInfo("binance:usdt_futures:depth:BTCUSDT", "USDT");
    expect(f).toMatchObject({ label: "Binance USDT-M USDT", converted: false });
    expect(sourceInfo("bitget:spot:depth:BTCUSDT").color).toBe("#8d98a8");
  });

  it("orders columns by exchange, then quote, once each", () => {
    const cols = sourceColumns(
      ["max:spot:depth:ETHUSDT", "binance:spot:depth:BTCUSDT", "binance:spot:depth:BTCUSDC", "binance:spot:depth:ETHUSDT"].map((t) =>
        sourceInfo(t),
      ),
    );
    expect(cols.map((c) => c.label)).toEqual(["Binance USDC", "Binance USDT", "MAX USDT"]);
  });

  it("maps topics", () => {
    expect(quoteTopic("binance:spot:depth:BTCUSDT")).toBe("quote:binance:spot:BTCUSDT");
    expect(topicKind("mark:BTCUSDT-PERP")).toEqual(["mark", "BTCUSDT-PERP"]);
    expect(topicKind("binance:spot:depth:X")).toBeNull();
  });
});

describe("indexHealth", () => {
  it("warns about excluded sources and measures the included spread", () => {
    const h = indexHealth(index(), 10_500);
    expect(h).toMatchObject({ tone: "warn", label: "1 outlier", included: 2, total: 3, ageMs: 500 });
    expect(h.spreadBps).toBeCloseTo(20);
  });

  it("is fine with every source in, bad without a price or when stale", () => {
    const all = index({ sources: index().sources.slice(0, 2) });
    expect(indexHealth(all, 10_000)).toMatchObject({ tone: "ok", label: "All 2 sources" });
    expect(indexHealth(all, 15_000).tone).toBe("warn");
    expect(indexHealth(all, 30_000)).toMatchObject({ tone: "bad", label: "Stale 20 s" });
    expect(indexHealth(index({ index: null }), 10_000)).toMatchObject({ tone: "bad", label: "No price" });
  });
});

describe("display", () => {
  it("shows deviations by column and the price in the chosen currency", () => {
    const d = deviations(index());
    expect(d.get("binance:spot:USDT")!.bps).toBeCloseTo(10);
    expect(d.get("max:spot:USDT")!.status).toBe("outlier");
    expect(displayPrice(index(), "TWD")).toEqual([3300, "TWD"]);
    expect(displayPrice(index({ converted: {} }), "TWD")).toEqual([100, "USDT"]);
  });

  it("fills deviations by side and strength, neutral near zero", () => {
    expect(deviationFill(0.5)).toBe("transparent");
    expect(deviationFill(-20)).toContain("51,140,237");
    expect(deviationFill(40)).toBe(deviationFill(20));
  });
});
