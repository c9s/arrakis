// Conversion rates and pegs. Pure, unit-tested.

import { splitSymbol } from "@/lib/symbols";

import type { Tone } from "./pricing";

/** Distance from par, bps: 1.0012 → +12. */
export function parBps(rate: number | undefined): number | undefined {
  return rate === undefined ? undefined : (rate - 1) * 10_000;
}

/**
 * Venues quoting one base in both USD and USDT (`quote:kraken:spot:BTCUSD` and
 * `…BTCUSDT`): their ratio is the USDT a dollar buys there.
 */
export function crossPairs(topics: readonly string[]): { usd: string; usdt: string; label: string }[] {
  const quotes = new Set(topics.filter((t) => t.startsWith("quote:")));
  const out: { usd: string; usdt: string; label: string }[] = [];
  for (const t of quotes) {
    const parts = t.split(":");
    const symbol = parts[3];
    if (!symbol) continue;
    const [base, quote] = splitSymbol(symbol);
    if (quote !== "USD") continue;
    const usdt = `${parts.slice(0, 3).join(":")}:${base}USDT`;
    if (quotes.has(usdt)) out.push({ usd: t, usdt, label: `${parts[1]} ${base}` });
  }
  return out.sort((a, b) => a.label.localeCompare(b.label));
}

/** The median of USDT per USD over the crosses that have both mids. */
export function impliedUsdUsdt(mids: { usd: number | undefined; usdt: number | undefined }[]): number | undefined {
  const ratios = mids
    .filter((m) => m.usd && m.usdt)
    .map((m) => m.usdt! / m.usd!)
    .sort((a, b) => a - b);
  if (!ratios.length) return undefined;
  const mid = ratios.length >> 1;
  return ratios.length % 2 ? ratios[mid] : (ratios[mid - 1]! + ratios[mid]!) / 2;
}

/** A peg holds within 5 bps, wobbles within 20, else it is off. */
export function pegTone(deviationBps: number | undefined): Tone {
  if (deviationBps === undefined) return "bad";
  const d = Math.abs(deviationBps);
  return d <= 5 ? "ok" : d <= 20 ? "warn" : "bad";
}

/** A stablecoin against another: within 30 bps of par is normal, 100 is a wobble, beyond that a depeg. */
export function parTone(parDeviationBps: number | undefined): Tone {
  if (parDeviationBps === undefined) return "bad";
  const d = Math.abs(parDeviationBps);
  return d <= 30 ? "ok" : d <= 100 ? "warn" : "bad";
}
