import type { OrderBook } from "@/lib/marketdata/book";
import type { Trade } from "@/lib/marketdata/protocol";

import { type BookRead, NOTHING, UNKNOWN } from "./liquidity";

// What the liquidity heatmap draws, without the drawing. Unlike the wave,
// which measures from the mid, this records by absolute price, so an order
// that stays put is a level line. One column a second, each averaging that
// second's samples (an order there for a quarter of it is a quarter as
// bright), for an hour. Every column starts at a price of its own, around the
// mid it had, so a price that wanders off never means redoing the old ones.

export const COLUMN_MS = 1000;
/** Recorded columns: an hour. */
export const COLUMNS = 3600;
/** Recorded prices a column. */
export const PRICES = 1024;
/** Narrowest price bin, in bps: PRICES of them reach 100 bps each side. */
const MIN_BIN_BPS = 0.2;

/** Price ranges offered, bps each side of the middle. */
export const HEAT_RANGES = [10, 25, 50, 100] as const;
export const HEAT_SPANS = [
  { seconds: 300, label: "5 min" },
  { seconds: 900, label: "15 min" },
  { seconds: 3600, label: "1 h" },
] as const;
/** Smallest circle drawn, in quote currency. */
export const MIN_TRADES = [
  { value: 0, label: "All" },
  { value: 10_000, label: "≥ 10k" },
  { value: 100_000, label: "≥ 100k" },
] as const;

/** Column states, as the shader reads them. */
export const EMPTY = 0;
export const GAP = 1;
export const SAMPLED = 2;

export interface PriceGrid {
  /** Price bin width. */
  step: number;
  /** Decimals that write a multiple of `step` exactly. */
  decimals: number;
  /** The market's price tick, and the decimals that write it. */
  tick: number;
  tickDecimals: number;
}

const gcd = (a: number, b: number): number => (b === 0 ? a : gcd(b, a % b));

/**
 * The bins for a market: a 1, 2 or 5 × 10ⁿ multiple of its price tick, the
 * smallest at least MIN_BIN_BPS wide. The tick is the largest step every
 * price near the touch is a multiple of.
 */
export function priceGrid(book: OrderBook, mid: number): PriceGrid {
  const { bids, asks } = book.top(200);
  const prices = [...bids, ...asks].map((l) => l.price);
  const used = (p: string) => (p.includes(".") ? p.replace(/0+$/, "").split(".")[1]!.length : 0);
  const places = Math.max(0, ...prices.map(used));
  const unit = 10 ** places;
  const tick = prices.map((p) => Math.round(Number(p) * unit)).reduce(gcd, 0) || 1;
  const least = (mid * MIN_BIN_BPS) / 1e4;
  let multiple = 1;
  for (let i = 0; (tick * multiple) / unit < least; i++) multiple = [1, 2, 5][(i + 1) % 3]! * 10 ** Math.floor((i + 1) / 3);
  const step = (tick * multiple) / unit;
  return { step, decimals: used(step.toFixed(places)), tick: tick / unit, tickDecimals: places };
}

/** The prices in `bins` bins from `bin` on, first and last: the same one where a bin is a tick. */
export function binPrices({ step, tick }: PriceGrid, bin: number, bins = 1): [number, number] {
  return [bin * step, (bin + bins) * step - tick];
}

/** The last hour of one market, a ring addressed by column (time / COLUMN_MS). */
export class HeatStore {
  /** Newest column; -1 before the first. */
  last = -1;
  /** First column recorded. */
  first = -1;
  /** Changes with anything recorded. */
  version = 0;
  /** Set by the first book seen. */
  grid?: PriceGrid;
  /** Newest mid, 0 before the first. */
  mid = 0;
  /** PRICES per column. */
  readonly amounts = new Float32Array(COLUMNS * PRICES);
  /** Per column: its first price bin, the first and last bins known (from there), its state. */
  readonly meta = new Float32Array(COLUMNS * 4);
  /** Best prices at each column's last sample. */
  readonly bids = new Float64Array(COLUMNS);
  readonly asks = new Float64Array(COLUMNS);
  /** Per column, its trades by price: bin, buys, sells, bin, buys, sells, … */
  private readonly traded: number[][] = Array.from({ length: COLUMNS }, () => []);
  private readonly sum = new Float64Array(PRICES);
  private samples = 0;

  /** Records a sample at `now`; `read` undefined while there is no book in sync. */
  record(now: number, read: BookRead | undefined, book: OrderBook | undefined): void {
    const column = Math.floor(now / COLUMN_MS);
    if (column < this.last) return;
    this.version++;
    if (column > this.last) {
      if (this.first < 0) this.first = column;
      const from = this.last < 0 ? column : Math.max(this.last + 1, column - COLUMNS + 1);
      for (let c = from; c <= column; c++) {
        const slot = c % COLUMNS;
        this.meta[slot * 4 + 3] = GAP;
        this.traded[slot] = [];
      }
      this.last = column;
      this.samples = 0;
    }
    if (!read || !book) return;
    this.grid ??= priceGrid(book, read.mid);
    const { step } = this.grid;
    const slot = column % COLUMNS;
    const at = slot * 4;
    if (this.samples === 0) {
      this.sum.fill(0);
      this.meta[at] = this.bin(read.mid) - PRICES / 2;
      this.meta[at + 1] = 0;
      this.meta[at + 2] = PRICES - 1;
      this.meta[at + 3] = SAMPLED;
    }
    this.samples++;
    const base = this.meta[at]!;
    let low = Infinity;
    let high = -Infinity;
    for (const { prices, amounts, count } of [read.bids, read.asks]) {
      for (let i = 0; i < count; i++) {
        const bin = Math.floor(prices[i]! / step + 1e-6) - base;
        if (bin < low) low = bin;
        if (bin > high) high = bin;
        if (bin >= 0 && bin < PRICES) this.sum[bin]! += amounts[i]!;
      }
    }
    // Known where every sample of the column reached.
    this.meta[at + 1] = Math.max(this.meta[at + 1]!, low);
    this.meta[at + 2] = Math.min(this.meta[at + 2]!, high);
    const out = slot * PRICES;
    for (let i = 0; i < PRICES; i++) this.amounts[out + i] = this.sum[i]! / this.samples;
    this.bids[slot] = read.bid;
    this.asks[slot] = read.ask;
    this.mid = read.mid;
  }

  /** Adds trades that arrived since the last call to the newest column. */
  trade(trades: readonly Trade[]): void {
    if (this.last < 0 || !this.grid || trades.length === 0) return;
    this.version++;
    const cells = this.traded[this.last % COLUMNS]!;
    for (const t of trades) {
      const price = Number(t.price);
      const bin = this.bin(price);
      let i = 0;
      while (i < cells.length && cells[i] !== bin) i += 3;
      if (i === cells.length) cells.push(bin, 0, 0);
      cells[i + (t.side === "buy" ? 1 : 2)]! += price * Number(t.quantity);
    }
  }

  /** The bin a price is in, counted from price 0. */
  bin(price: number): number {
    return Math.floor(price / this.grid!.step + 1e-6);
  }

  state(column: number): number {
    return column < 0 || column > this.last || column <= this.last - COLUMNS ? EMPTY : this.meta[(column % COLUMNS) * 4 + 3]!;
  }

  /** Average amount resting in a bin; UNKNOWN past the published book or out of sync, NOTHING before recording. */
  at(column: number, bin: number): number {
    const state = this.state(column);
    if (state !== SAMPLED) return state === GAP ? UNKNOWN : NOTHING;
    const slot = column % COLUMNS;
    const i = bin - this.meta[slot * 4]!;
    if (i < this.meta[slot * 4 + 1]! || i > this.meta[slot * 4 + 2]!) return UNKNOWN;
    return this.amounts[slot * PRICES + i]!;
  }

  /** Trades of a column by bin. */
  eachTrade(column: number, visit: (bin: number, buy: number, sell: number) => void): void {
    if (this.state(column) === EMPTY) return;
    const cells = this.traded[column % COLUMNS]!;
    for (let i = 0; i < cells.length; i += 3) visit(cells[i]!, cells[i + 1]!, cells[i + 2]!);
  }

  /**
   * The amount `share` of the resting orders in a window are at most, from an
   * even selection of its cells: the brightest color. A maximum would let one
   * huge order darken all others. 0 without any.
   */
  ceiling(from: number, to: number, low: number, high: number, share = 0.99): number {
    const start = Math.max(from, this.last - COLUMNS + 1, this.first);
    const end = Math.min(to, this.last);
    const cells = Math.max(0, end - start + 1) * Math.min(PRICES, high - low + 1);
    // Whole columns are skipped, never prices: a wall sits at one price.
    const stride = Math.max(1, Math.ceil(cells / 40_000));
    const found: number[] = [];
    for (let c = end; c >= start; c -= stride) {
      if (this.state(c) !== SAMPLED) continue;
      const slot = c % COLUMNS;
      const base = this.meta[slot * 4]!;
      const last = Math.min(this.meta[slot * 4 + 2]!, high - base);
      for (let i = Math.max(this.meta[slot * 4 + 1]!, low - base); i <= last; i++) {
        const v = this.amounts[slot * PRICES + i]!;
        if (v > 0) found.push(v);
      }
    }
    if (found.length === 0) return 0;
    const sorted = Float64Array.from(found).sort();
    return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * share))]!;
  }
}

export interface ProfileRow {
  /** First bin of the row. */
  bin: number;
  buy: number;
  sell: number;
}

export interface Profile {
  binsPerRow: number;
  rows: Map<number, ProfileRow>;
  /** The row with the most traded (the point of control), of all prices, on screen or not. */
  poc?: ProfileRow;
}

/** Traded amounts by price over columns `from` to `to`, in rows of `binsPerRow` bins. */
export function profile(store: HeatStore, from: number, to: number, binsPerRow: number): Profile {
  const rows = new Map<number, ProfileRow>();
  for (let c = Math.max(from, store.last - COLUMNS + 1, store.first); c <= Math.min(to, store.last); c++) {
    store.eachTrade(c, (bin, buy, sell) => {
      const start = Math.floor(bin / binsPerRow) * binsPerRow;
      let row = rows.get(start);
      if (!row) rows.set(start, (row = { bin: start, buy: 0, sell: 0 }));
      row.buy += buy;
      row.sell += sell;
    });
  }
  let poc: ProfileRow | undefined;
  for (const row of rows.values()) if (!poc || row.buy + row.sell > poc.buy + poc.sell) poc = row;
  return { binsPerRow, rows, poc };
}

/** The smallest power of two of `size` pixels at least `least` pixels wide. */
export function lod(size: number, least: number): number {
  let n = 1;
  while (n * size < least && n < 1 << 20) n *= 2;
  return n;
}

/** Numbers per circle in `Circles.data`: column (from `origin`), price bin, buys' (+) or sells' (−) amount. */
export const CIRCLE = 3;

/**
 * Trades as circles: those of one side close enough to overlap on screen
 * (within `columns` × `bins`) are one circle, at their average place. Groups
 * lie on a fixed grid, so sliding and panning never regroup.
 */
export class Circles {
  data = new Float32Array(1024 * CIRCLE);
  count = 0;
  origin = 0;
  /** Largest amount among them. */
  peak = 0;
  private columns = 0;
  private bins = 0;
  private groups = new Map<number, number[]>();

  update(store: HeatStore, from: number, to: number, columns: number, bins: number, least: number): void {
    if (columns !== this.columns || bins !== this.bins) {
      this.groups.clear();
      this.columns = columns;
      this.bins = bins;
    }
    const oldest = Math.floor(Math.max(from, store.first, store.last - COLUMNS + 1) / columns);
    const newest = Math.floor(Math.min(to, store.last) / columns);
    const filling = Math.floor(store.last / columns);
    for (const g of this.groups.keys()) if ((g + 1) * columns <= store.last - COLUMNS + 1) this.groups.delete(g);
    this.count = 0;
    this.peak = 0;
    this.origin = store.last;
    for (let g = oldest; g <= newest; g++) {
      let group = this.groups.get(g);
      // The last two may still have been filling when they were grouped.
      if (!group || g >= filling - 1) this.groups.set(g, (group = this.group(store, g)));
      for (let i = 0; i < group.length; i += CIRCLE) {
        const amount = Math.abs(group[i + 2]!);
        if (amount < least) continue;
        if ((this.count + 1) * CIRCLE > this.data.length) {
          const grown = new Float32Array(this.data.length * 2);
          grown.set(this.data);
          this.data = grown;
        }
        const at = this.count++ * CIRCLE;
        this.data[at] = group[i]! - this.origin;
        this.data[at + 1] = group[i + 1]!;
        this.data[at + 2] = group[i + 2]!;
        this.peak = Math.max(this.peak, amount);
      }
    }
  }

  private group(store: HeatStore, g: number): number[] {
    /** Per price group and side: amount, and column and bin weighted by it. */
    const cells = new Map<number, [number, number, number]>();
    const add = (key: number, amount: number, column: number, bin: number) => {
      if (amount <= 0) return;
      let cell = cells.get(key);
      if (!cell) cells.set(key, (cell = [0, 0, 0]));
      cell[0] += amount;
      cell[1] += amount * (column + 0.5);
      cell[2] += amount * (bin + 0.5);
    };
    for (let c = g * this.columns; c < (g + 1) * this.columns; c++) {
      store.eachTrade(c, (bin, buy, sell) => {
        const key = Math.floor(bin / this.bins) * 2;
        add(key, buy, c, bin);
        add(key + 1, sell, c, bin);
      });
    }
    // Large first, so a small one on the same spot is drawn over it.
    return [...cells]
      .sort((a, b) => b[1][0] - a[1][0])
      .flatMap(([key, [amount, column, bin]]) => [column / amount, bin / amount, key % 2 === 0 ? amount : -amount]);
  }
}

/** Round steps for an axis: the smallest 1, 2 or 5 × 10ⁿ at least `least`. */
export function niceStep(least: number): number {
  const power = 10 ** Math.floor(Math.log10(least));
  for (const m of [1, 2, 5]) if (m * power >= least * (1 - 1e-9)) return m * power;
  return 10 * power;
}

/** Seconds between time marks: the smallest usual step at least `least`. */
export function timeStep(least: number): number {
  return [1, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800].find((s) => s >= least) ?? 3600;
}
