import { describe, expect, it } from "vitest";

import { age, decimalsFor, fmt, pct, signed, span, usedDecimals } from "./format";

describe("format", () => {
  it("formats with grouping and fixed decimals", () => {
    expect(fmt(97412.3456, 2)).toBe("97,412.35");
    expect(fmt(undefined, 2)).toBe("—");
  });

  it("finds the decimals a decimal string uses", () => {
    expect(usedDecimals("97412.35000000")).toBe(2);
    expect(usedDecimals("100")).toBe(0);
    expect(usedDecimals("100.000")).toBe(0);
    expect(decimalsFor(["1.5", "1.25", "2"])).toBe(2);
  });

  it("signs with a real minus", () => {
    expect(pct(0.0084)).toBe("+0.84%");
    expect(pct(-0.0037)).toBe("−0.37%");
    expect(signed(-56.6, 1)).toBe("−56.6");
  });

  it("writes ages and spans", () => {
    expect(age(38)).toBe("38 ms");
    expect(age(4200)).toBe("4.2 s");
    expect(span(8 * 3_600_000 + 20 * 60_000)).toBe("8h 20m");
    expect(span(45 * 60_000)).toBe("45m");
  });
});
