import { CAPACITY, type FlowStore, type PriceLine } from "./flow";

// The 3D view's data, without React or three.js: what each lane bought and
// sold in each short stretch of time, as bars.

/** Bars per lane and side. */
export const COLUMNS = 120;
/** No trade seen, and trades may be missing. */
export const MISSING = -1;

export interface SkylineOptions {
  columns: number;
  columnMs: number;
  lanes: number;
  /** Trades smaller than this are left out. */
  least: number;
}

/** One bar: `row` is its lane for buys, lanes + lane for sells; `group` its time over `columnMs`. */
export interface Bar {
  group: number;
  row: number;
  usd: number;
}

/**
 * The bars, in a ring of columns (`group % columns`). Worked out afresh from
 * the store each time: dots grow, arrive late and may pass `least` later.
 */
export class Skyline {
  /** Dollars by column then row; `MISSING` where they are not known. */
  readonly usd: Float32Array<ArrayBuffer>;
  /** Fills in each bar, and dollars of its largest trade. */
  readonly fills: Uint32Array;
  readonly most: Float32Array;
  newest = -1;
  peak = 0;

  constructor(readonly options: SkylineOptions) {
    const n = options.columns * options.lanes * 2;
    this.usd = new Float32Array(n);
    this.fills = new Uint32Array(n);
    this.most = new Float32Array(n);
  }

  index(group: number, row: number): number {
    const { columns, lanes } = this.options;
    return (group % columns) * lanes * 2 + row;
  }

  has(group: number): boolean {
    return group <= this.newest && group > this.newest - this.options.columns;
  }

  /** Everything traded up to `edge` (ms). */
  update(store: FlowStore, edge: number): void {
    const { columns, columnMs, lanes, least } = this.options;
    this.usd.fill(0);
    this.fills.fill(0);
    this.most.fill(0);
    this.newest = Math.floor(edge / columnMs);
    const oldest = this.newest - columns + 1;
    for (let i = store.first; i < store.count; i++) {
      const s = i % CAPACITY;
      const time = store.time[s]!;
      const usd = store.usd[s]!;
      if (time > edge || usd < least) continue;
      const group = Math.floor(time / columnMs);
      if (group < oldest) continue;
      const code = store.code[s]!;
      const at = this.index(group, code > 0 ? code - 1 : lanes - code - 1);
      this.usd[at]! += usd;
      this.fills[at]! += store.fills[s]!;
      if (usd > this.most[at]!) this.most[at] = usd;
    }
    this.peak = 0;
    for (const usd of this.usd) if (usd > this.peak) this.peak = usd;
    for (const gap of store.gaps) {
      const last = Math.min(this.newest, Math.floor(gap.to / columnMs));
      for (let group = Math.max(oldest, Math.floor(gap.from / columnMs)); group <= last; group++) {
        // One that only touches the column's start does not count.
        if (gap.to <= group * columnMs) continue;
        for (const row of [gap.lane, lanes + gap.lane]) {
          const at = this.index(group, row);
          if (this.usd[at] === 0) this.usd[at] = MISSING;
        }
      }
    }
  }

  /** The `n` tallest bars of at least `least` dollars, tallest first. */
  tallest(n: number, least: number): Bar[] {
    const { columns, lanes } = this.options;
    const found: Bar[] = [];
    for (let group = this.newest - columns + 1; group <= this.newest; group++) {
      if (group < 0) continue;
      for (let row = 0; row < lanes * 2; row++) {
        const usd = this.usd[this.index(group, row)]!;
        if (usd >= least && usd > 0) found.push({ group, row, usd });
      }
    }
    return found.sort((a, b) => b.usd - a.usd).slice(0, n);
  }
}

export type HeightScale = "sqrt" | "linear";

/** A bar's height as a part of the tallest's. The shader does the same. */
export function heightOf(usd: number, peak: number, scale: HeightScale): number {
  const share = Math.min(1, Math.max(0, usd / Math.max(peak, 1e-9)));
  return scale === "sqrt" ? Math.sqrt(share) : share;
}

/**
 * The price at every multiple of `step` ms from `from` to `to`, and its
 * range; NaN where it was not known. Multiples, so the line keeps its shape as it moves.
 */
export function samplePrice(line: PriceLine, from: number, to: number, step: number): { times: number[]; prices: number[]; low: number; high: number } {
  const times: number[] = [];
  const prices: number[] = [];
  let low = Infinity;
  let high = -Infinity;
  let i = line.find(from);
  for (let t = Math.ceil(from / step) * step; t <= to; t += step) {
    while (i + 1 < line.at.length && line.at[i + 1]! <= t) i++;
    const price = i < 0 ? NaN : line.price[i]!;
    times.push(t);
    prices.push(price);
    if (price < low) low = price;
    if (price > high) high = price;
  }
  return { times, prices, low, high };
}
