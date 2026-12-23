// Perpetual contracts against their index. Pure, unit-tested.

import { bps } from "@/lib/pricing/history";
import { num, type MarkPrice } from "@/lib/pricing/protocol";

export interface Candidate {
  key: "index_basis" | "contract_mid" | "last_trade";
  label: string;
  value: number | undefined;
}

/**
 * The three prices the mark is the median of: the index plus the averaged
 * basis, the contract's mid, its last trade. `chosen` is the one the mark
 * equals (the median), when there is one.
 */
export function markCandidates(m: MarkPrice): { candidates: Candidate[]; chosen: Candidate["key"] | undefined } {
  const index = num(m.index);
  const basis = num(m.basis);
  const candidates: Candidate[] = [
    { key: "index_basis", label: "Index + avg basis", value: index !== undefined && basis !== undefined ? index + basis : undefined },
    { key: "contract_mid", label: "Contract mid", value: num(m.contract_mid) },
    { key: "last_trade", label: "Last trade", value: num(m.last_trade) },
  ];
  const mark = num(m.mark);
  let chosen: Candidate["key"] | undefined;
  if (mark !== undefined) {
    let best = Infinity;
    for (const c of candidates) {
      if (c.value === undefined) continue;
      const d = Math.abs(c.value - mark);
      if (d < best) {
        best = d;
        chosen = c.key;
      }
    }
    // Two candidates: the median is their mean, equal to neither.
    if (best > Math.abs(mark) * 1e-9 && candidates.filter((c) => c.value !== undefined).length === 2) chosen = undefined;
  }
  return { candidates, chosen };
}

/** Contract mid against the index now, bps. */
export function premiumBps(m: MarkPrice): number | undefined {
  return bps(num(m.contract_mid), num(m.index));
}

/** The averaged basis, bps of the index. */
export function basisBps(m: MarkPrice): number | undefined {
  const basis = num(m.basis);
  const index = num(m.index);
  return basis !== undefined && index ? (basis / index) * 10_000 : undefined;
}

/** The asset a mark follows: `BTCUSDT-PERP` → `BTCUSDT`. */
export function markAsset(name: string): string {
  return name.replace(/-PERP$/, "");
}

/** The pricing quote topic of a mark's contract book, among `topics`. */
export function contractQuoteTopic(topics: readonly string[], asset: string): string | undefined {
  return topics.find((t) => t.startsWith("quote:") && t.endsWith(`:usdt_futures:${asset}`));
}
