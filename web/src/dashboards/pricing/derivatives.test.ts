import { describe, expect, it } from "vitest";

import type { MarkPrice } from "@/lib/pricing/protocol";

import { basisBps, contractQuoteTopic, markAsset, markCandidates, premiumBps } from "./derivatives";

const mark = (over: Partial<MarkPrice> = {}): MarkPrice => ({
  type: "mark",
  name: "BTCUSDT-PERP",
  quote: "USDT",
  at: 0,
  mark: "99.5",
  index: "100",
  contract_mid: "99.5",
  last_trade: "99.4",
  basis: "-0.3",
  ...over,
});

describe("derivatives", () => {
  it("names the candidate the mark is the median of", () => {
    const { candidates, chosen } = markCandidates(mark());
    expect(candidates.map((c) => c.value)).toEqual([99.7, 99.5, 99.4]);
    expect(chosen).toBe("contract_mid");
  });

  it("has no chosen candidate when two are averaged", () => {
    expect(markCandidates(mark({ last_trade: null, mark: "99.6" })).chosen).toBeUndefined();
  });

  it("measures premium and basis in bps, and maps names", () => {
    expect(premiumBps(mark())).toBeCloseTo(-50);
    expect(basisBps(mark())).toBeCloseTo(-30);
    expect(markAsset("ETHUSDT-PERP")).toBe("ETHUSDT");
    expect(contractQuoteTopic(["quote:binance:spot:BTCUSDT", "quote:binance:usdt_futures:BTCUSDT"], "BTCUSDT")).toBe(
      "quote:binance:usdt_futures:BTCUSDT",
    );
  });
});
