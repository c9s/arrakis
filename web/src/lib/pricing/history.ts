import { num, type PriceValue } from "./protocol";

/** One named number over time, one point per second (the last value seen in it). */
export interface Series {
  /** Seconds since the epoch, increasing. */
  t: number[];
  v: number[];
}

/**
 * What a topic's values looked like since the page started holding it:
 * named series sampled once a second, at most `maxPoints` each. The service
 * only sends the latest value, so charts draw from this.
 */
export class History {
  readonly series = new Map<string, Series>();
  /** Changes whenever a point is added or replaced. */
  version = 0;

  constructor(readonly maxPoints = 3600) {}

  record(second: number, values: Record<string, number | undefined>): void {
    for (const [key, value] of Object.entries(values)) {
      if (value === undefined || !Number.isFinite(value)) continue;
      let s = this.series.get(key);
      if (!s) {
        s = { t: [], v: [] };
        this.series.set(key, s);
      }
      const last = s.t.length - 1;
      if (last >= 0 && s.t[last] === second) s.v[last] = value;
      else if (last < 0 || s.t[last]! < second) {
        s.t.push(second);
        s.v.push(value);
        // Trim in chunks, not on every point.
        if (s.t.length > this.maxPoints + 60) {
          const drop = s.t.length - this.maxPoints;
          s.t.splice(0, drop);
          s.v.splice(0, drop);
        }
      } else continue; // older than what we have: out of order, skip
      this.version++;
    }
  }

  get(key: string): Series | undefined {
    return this.series.get(key);
  }

  /** Keys starting with `prefix`, the prefix removed. */
  keys(prefix: string): string[] {
    return [...this.series.keys()].filter((k) => k.startsWith(prefix)).map((k) => k.slice(prefix.length));
  }
}

/** Basis points of `price` from `reference`. */
export function bps(price: number | undefined, reference: number | undefined): number | undefined {
  if (price === undefined || reference === undefined || reference === 0) return undefined;
  return (price / reference - 1) * 10_000;
}

/**
 * The numbers worth keeping from a value:
 * - index: `index`, `median`, `fx:<currency>`, and per source (by depth
 *   topic) `dev:<source>` (bps from the index) and `w:<source>` (weight);
 * - mark: `mark`, `index`, `contract_mid`, `last_trade`, `basis_bps` (the averaged
 *   basis), `premium_bps` (contract mid vs index now);
 * - book: `mid`, `spread_bps`.
 */
export function sample(value: PriceValue): Record<string, number | undefined> {
  switch (value.type) {
    case "index": {
      const index = num(value.index);
      const out: Record<string, number | undefined> = { index, median: num(value.median) };
      for (const [currency, price] of Object.entries(value.converted)) out[`fx:${currency}`] = num(price);
      for (const s of value.sources) {
        out[`dev:${s.topic}`] = bps(num(s.price), index);
        out[`w:${s.topic}`] = s.status === "included" ? num(s.weight) : 0;
      }
      return out;
    }
    case "mark": {
      const index = num(value.index);
      const basis = num(value.basis);
      return {
        mark: num(value.mark),
        index,
        contract_mid: num(value.contract_mid),
        last_trade: num(value.last_trade),
        basis_bps: basis !== undefined && index ? (basis / index) * 10_000 : undefined,
        premium_bps: bps(num(value.contract_mid), index),
      };
    }
    case "book": {
      const mid = num(value.mid);
      const bid = num(value.bid);
      const ask = num(value.ask);
      return {
        mid,
        spread_bps: bid !== undefined && ask !== undefined && mid ? ((ask - bid) / mid) * 10_000 : undefined,
      };
    }
  }
}
