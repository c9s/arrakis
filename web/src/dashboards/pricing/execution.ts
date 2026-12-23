// What it costs to trade a notional at each venue, from full order books.
// Pure functions, unit-tested; numbers are for display, never settlement.

import type { BookLevel } from "@/lib/marketdata/book";

export type TradeSide = "buy" | "sell";

/** `$1k`, `$250k`, `$1M`, `$2.5M`: sizes on axes and buttons. */
export function usdShort(n: number): string {
  const trim = (v: number) => String(Number(v.toFixed(1)));
  if (n >= 1e6) return `$${trim(n / 1e6)}M`;
  if (n >= 1e3) return `$${trim(n / 1e3)}k`;
  return `$${trim(n)}`;
}

/** Order sizes offered, USD. */
export const SIZES = [1_000, 10_000, 100_000, 1_000_000] as const;
/** Sizes the impact curve is drawn at, USD. */
export const CURVE_SIZES = [1e3, 2e3, 5e3, 1e4, 2e4, 5e4, 1e5, 2e5, 5e5, 1e6, 2e6] as const;

/**
 * USDT per unit of `quote`: USDT is 1; USD and USDC go by the USDC/USDT
 * index (USD counts as USDC, as the pricing service pegs it). Unknown: undefined.
 */
export function usdtPer(quote: string | undefined, usdcUsdt: number | undefined): number | undefined {
  if (quote === "USDT") return 1;
  if (quote === "USDC" || quote === "USD") return usdcUsdt;
  return undefined;
}

export interface Fill {
  /** Average price, in the book's quote. */
  average: number;
  /** The last level reached. */
  worst: number;
  /** Base quantity. */
  quantity: number;
  /** Levels touched. */
  levels: number;
  /** The book held the whole notional. */
  complete: boolean;
}

/** Takes `notional` (in the book's quote) from `levels`, best first. */
export function sweep(levels: readonly BookLevel[], notional: number): Fill | undefined {
  if (!levels.length || !(notional > 0)) return undefined;
  let left = notional;
  let quantity = 0;
  let worst = levels[0]!.p;
  let used = 0;
  for (const level of levels) {
    used++;
    worst = level.p;
    const value = level.p * level.q;
    if (value >= left) {
      quantity += left / level.p;
      left = 0;
      break;
    }
    quantity += level.q;
    left -= value;
  }
  const spent = notional - left;
  if (quantity === 0) return undefined;
  return { average: spent / quantity, worst, quantity, levels: used, complete: left === 0 };
}

export interface VenueCost {
  /** Average price after the taker fee, in USDT. */
  price: number;
  /** Cost against the index, bps (negative: better than the index). */
  totalBps: number;
  /** The parts, bps: where the venue's mid sits, half its spread, walking the book, the fee. */
  venueBps: number;
  spreadBps: number;
  impactBps: number;
  feeBps: number;
  fill: Fill;
}

export interface VenueInput {
  bids: readonly BookLevel[];
  asks: readonly BookLevel[];
  /** USDT per unit of the book's quote. */
  rate: number;
  /** Taker fee, 0.001 is 0.1%. */
  fee: number;
}

/**
 * What taking `notionalUsd` costs at one venue, against `index` (USDT).
 * `usdtPerUsd` converts the notional into the book's quote.
 */
export function venueCost(
  venue: VenueInput,
  side: TradeSide,
  notionalUsd: number,
  index: number,
  usdtPerUsd: number,
  withFee = true,
): VenueCost | undefined {
  const levels = side === "buy" ? venue.asks : venue.bids;
  const bid = venue.bids[0]?.p;
  const ask = venue.asks[0]?.p;
  if (bid === undefined || ask === undefined || !(index > 0)) return undefined;
  const fill = sweep(levels, (notionalUsd * usdtPerUsd) / venue.rate);
  if (!fill) return undefined;
  const fee = withFee ? venue.fee : 0;
  const sign = side === "buy" ? 1 : -1;
  const mid = ((bid + ask) / 2) * venue.rate;
  const best = (side === "buy" ? ask : bid) * venue.rate;
  const average = fill.average * venue.rate;
  const price = average * (1 + sign * fee);
  const bps = (a: number, b: number) => sign * (a / b - 1) * 10_000;
  return {
    price,
    totalBps: bps(price, index),
    venueBps: bps(mid, index),
    spreadBps: bps(best, mid),
    impactBps: bps(average, best),
    feeBps: bps(price, average),
    fill,
  };
}

/** Cost per curve size until the book runs out (then undefined from there on). */
export function impactCurve(
  venue: VenueInput,
  side: TradeSide,
  index: number,
  usdtPerUsd: number,
  withFee = true,
): (number | undefined)[] {
  let ended = false;
  return CURVE_SIZES.map((size) => {
    if (ended) return undefined;
    const c = venueCost(venue, side, size, index, usdtPerUsd, withFee);
    if (!c || !c.fill.complete) {
      ended = true;
      return undefined;
    }
    return c.totalBps;
  });
}

/**
 * Value (USD) resting on each side within `band` of `index`, per price
 * step, cumulative from the index outwards: `bids[k]` is everything bid at
 * or above `index * (1 - band * (k + 1) / steps)`.
 */
export function cumulativeDepth(
  venue: Pick<VenueInput, "bids" | "asks" | "rate">,
  index: number,
  band: number,
  steps: number,
  usdtPerUsd: number,
): { bids: number[]; asks: number[] } {
  const out = { bids: new Array<number>(steps).fill(0), asks: new Array<number>(steps).fill(0) };
  const width = (index * band) / steps;
  const add = (levels: readonly BookLevel[], into: number[], dir: 1 | -1) => {
    for (const level of levels) {
      const p = level.p * venue.rate;
      const k = Math.floor((dir * (p - index)) / width);
      if (k >= steps) break;
      into[Math.max(0, k)]! += (p * level.q) / usdtPerUsd;
    }
    for (let k = 1; k < steps; k++) into[k]! += into[k - 1]!;
  };
  add(venue.bids, out.bids, -1);
  add(venue.asks, out.asks, 1);
  return out;
}
