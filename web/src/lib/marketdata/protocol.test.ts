import { describe, expect, it } from "vitest";

import { intervalSeconds, parseTopic } from "./protocol";

describe("parseTopic", () => {
  it("reads kline and depth topics", () => {
    expect(parseTopic("binance:spot:kline:BTCUSDT:1m")).toEqual({
      key: "binance:spot:kline:BTCUSDT:1m",
      exchange: "binance",
      testnet: false,
      product: "spot",
      channel: "kline",
      symbol: "BTCUSDT",
      interval: "1m",
      venue: "binance:spot",
    });
    expect(parseTopic("binance-testnet:usdt_futures:depth:ETHUSDT")).toMatchObject({
      exchange: "binance",
      testnet: true,
      venue: "binance-testnet:usdt_futures",
      interval: undefined,
    });
  });

  it("refuses malformed keys", () => {
    expect(parseTopic("binance:spot:kline:BTCUSDT")).toBeNull();
    expect(parseTopic("binance:spot:depth:BTCUSDT:1m")).toBeNull();
    expect(parseTopic("nope")).toBeNull();
  });
});

describe("intervalSeconds", () => {
  it("orders intervals", () => {
    expect(["1h", "1m", "15m", "1d"].sort((a, b) => intervalSeconds(a) - intervalSeconds(b))).toEqual(["1m", "15m", "1h", "1d"]);
  });
});
