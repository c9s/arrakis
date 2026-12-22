import { describe, expect, it } from "vitest";

import { amountDecimals, splitSymbol, symbolLabel } from "./symbols";

describe("symbols", () => {
  it("splits on the longest known quote", () => {
    expect(splitSymbol("BTCUSDT")).toEqual(["BTC", "USDT"]);
    expect(splitSymbol("MAXTWD")).toEqual(["MAX", "TWD"]);
    expect(splitSymbol("ETHBTC")).toEqual(["ETH", "BTC"]);
    expect(splitSymbol("FOO")).toEqual(["FOO", undefined]);
    expect(symbolLabel("USDTTWD")).toBe("USDT/TWD");
  });

  it("gives amounts decimals that suit the quote", () => {
    expect(amountDecimals("USDT")).toBe(2);
    expect(amountDecimals("TWD")).toBe(0);
    expect(amountDecimals("BTC")).toBe(6);
    expect(amountDecimals(undefined)).toBe(2);
  });
});
