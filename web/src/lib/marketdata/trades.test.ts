import { describe, expect, it } from "vitest";

import type { Trade } from "./protocol";
import { TradeTape } from "./trades";

const trade = (id: number, side: Trade["side"], quantity = "1"): Trade => ({
  id: String(id),
  price: "100",
  quantity,
  side,
  time: 1000 + id,
});

describe("TradeTape", () => {
  it("keeps the newest trades and lists them newest first", () => {
    const tape = new TradeTape(4);
    tape.snapshot([1, 2, 3, 4, 5].map((i) => trade(i, "buy")));
    expect(tape.size).toBe(4);
    tape.push(trade(6, "sell"));
    expect(tape.last?.id).toBe("6");
    expect(tape.recent(3).map((t) => t.id)).toEqual(["6", "5", "4"]);
    for (let i = 7; i < 20; i++) tape.push(trade(i, "buy"));
    expect(tape.size).toBeLessThanOrEqual(5);
    expect(tape.recent(1)[0]?.id).toBe("19");
  });

  it("sums taker flow over a window", () => {
    const tape = new TradeTape();
    tape.snapshot([trade(1, "buy", "5"), trade(2, "sell", "0.5"), trade(3, "buy", "1.5")]);
    expect(tape.flow(1002)).toEqual({ buy: 1.5, sell: 0.5, count: 2 });
    expect(tape.flow(0).buy).toBe(6.5);
  });
});
