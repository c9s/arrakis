// Cross-venue spreads: buy at one venue, sell at another. Pure, unit-tested.

import { num, type BookQuote } from "@/lib/pricing/protocol";

import { usdtPer } from "./execution";

/** Top of book, or the average over the service's depth notional ($10k). */
export type SpreadDepth = "top" | "notional";

/** What one venue offers, in USDT: the price to buy at and to sell at. */
export interface Offer {
  buy: number | undefined;
  sell: number | undefined;
}

export function offer(q: BookQuote | null | undefined, depth: SpreadDepth, withFee: boolean, usdcUsdt: number | undefined): Offer {
  if (!q || !q.synced) return { buy: undefined, sell: undefined };
  const rate = usdtPer(q.quote, usdcUsdt);
  if (rate === undefined) return { buy: undefined, sell: undefined };
  const pick = (top: string | null, topFee: string | null, avg: string | undefined, avgFee: string | null) =>
    num(depth === "top" ? (withFee ? topFee : top) : withFee ? avgFee : avg);
  const buy = pick(q.ask, q.ask_after_fee, q.depth.buy?.average, q.depth.buy_after_fee);
  const sell = pick(q.bid, q.bid_after_fee, q.depth.sell?.average, q.depth.sell_after_fee);
  return { buy: buy === undefined ? undefined : buy * rate, sell: sell === undefined ? undefined : sell * rate };
}

/** Net bps of buying at `from` and selling at `to`: above 0 pays. */
export function netBps(from: Offer, to: Offer): number | undefined {
  if (from.buy === undefined || to.sell === undefined || from.buy <= 0) return undefined;
  return (to.sell / from.buy - 1) * 10_000;
}

/** Every ordered pair (buy row, sell column); the diagonal is undefined. */
export function matrix(offers: Offer[]): (number | undefined)[][] {
  return offers.map((from, i) => offers.map((to, j) => (i === j ? undefined : netBps(from, to))));
}

/** The best pair: `[buy index, sell index, bps]`. */
export function bestPair(m: (number | undefined)[][]): [number, number, number] | undefined {
  let best: [number, number, number] | undefined;
  m.forEach((row, i) =>
    row.forEach((v, j) => {
      if (v !== undefined && (!best || v > best[2])) best = [i, j, v];
    }),
  );
  return best;
}

/** A fill for a net spread: blue, stronger the more it pays; what does not pay fades by how far. */
export function spreadFill(v: number | undefined, cap = 10): string {
  if (v === undefined) return "transparent";
  if (v > 0) return `rgba(51,140,237,${(0.25 + 0.55 * Math.min(1, v / cap)).toFixed(3)})`;
  return `rgba(141,152,168,${(0.03 + 0.12 * Math.max(0, 1 - Math.min(1, -v / (cap * 10)))).toFixed(3)})`;
}
