import type { OrderBook } from "@/lib/marketdata/book";
import type { Trade } from "@/lib/marketdata/protocol";

// What the liquidity page draws, without the drawing: an order book sampled
// every TICK_MS into price bins measured from the mid, kept for the longest
// span at the finest bins, and views that regroup it. Changing the range or
// the span regroups what was recorded instead of starting over.

export const TICK_MS = 250;
/** Width of a recorded price bin, in bps from the mid. */
const BIN_BPS = 0.25;
/** Recorded bins a side: 100 bps. */
const BINS = 400;
/** Recorded ticks: 5 minutes. */
const TICKS = 1200;

/** Ranges offered: bps each side of the mid, and the rows they are drawn as. */
export const RANGES = [
  { bps: 10, rows: 40 },
  { bps: 25, rows: 50 },
  { bps: 50, rows: 50 },
  { bps: 100, rows: 50 },
] as const;

/** Spans offered: columns, and the recorded ticks in each. */
export const SPANS = [
  { seconds: 60, columns: 240, ticks: 1, label: "1 min" },
  { seconds: 120, columns: 240, ticks: 2, label: "2 min" },
  { seconds: 300, columns: 300, ticks: 4, label: "5 min" },
] as const;

export type Scale = "linear" | "sqrt" | "log";
export const SCALES: { scale: Scale; label: string }[] = [
  { scale: "linear", label: "Linear" },
  { scale: "sqrt", label: "√" },
  { scale: "log", label: "Log" },
];

/** Bar height, 0 to 1, of an amount as a share of the largest one. The shader does the same. */
export function scaled(share: number, scale: Scale): number {
  const s = Math.min(1, Math.max(0, share));
  if (scale === "linear") return s;
  if (scale === "sqrt") return Math.sqrt(s);
  return Math.log(1 + 999 * s) / Math.log(1000);
}

/** What a bar's height stands for: the orders in its own price step, or all of them from the mid out to it. */
export type BarMode = "step" | "cumulative";
export const BAR_MODES: { value: BarMode; label: string }[] = [
  { value: "step", label: "Per price" },
  { value: "cumulative", label: "Cumulative" },
];

/** The book was not in sync, or reaches less far than this row. */
export const UNKNOWN = -1;
/** Before recording began. */
export const NOTHING = -2;

/** One look at a book. Amounts are price × quantity per bin: asks from the mid up, then bids from the mid down. */
export interface Sample {
  mid: number;
  /** Best prices. */
  bid: number;
  ask: number;
  amounts: Float32Array;
  /** Bps from the mid to each side's last level; past it nothing is known. */
  askReach: number;
  bidReach: number;
}

/** One side's levels as numbers, in no order. */
export interface SideLevels {
  prices: Float64Array;
  /** Price × quantity. */
  amounts: Float64Array;
  count: number;
}

/** A book's levels read once into arrays, for every record that bins them. Reused: each read replaces the last. */
export class BookRead {
  readonly bids: SideLevels = { prices: new Float64Array(1024), amounts: new Float64Array(1024), count: 0 };
  readonly asks: SideLevels = { prices: new Float64Array(1024), amounts: new Float64Array(1024), count: 0 };
  bid = 0;
  ask = 0;
  mid = 0;

  /** False while the book is out of sync or has an empty side. */
  read(book: OrderBook): boolean {
    if (!book.synced) return false;
    this.side(book, "bids");
    this.side(book, "asks");
    let bid = 0;
    let ask = Infinity;
    for (let i = 0; i < this.bids.count; i++) bid = Math.max(bid, this.bids.prices[i]!);
    for (let i = 0; i < this.asks.count; i++) ask = Math.min(ask, this.asks.prices[i]!);
    if (bid <= 0 || ask === Infinity) return false;
    this.bid = bid;
    this.ask = ask;
    this.mid = (bid + ask) / 2;
    return true;
  }

  private side(book: OrderBook, name: "bids" | "asks"): void {
    const into = this[name];
    const size = book.size[name];
    if (into.prices.length < size) {
      into.prices = new Float64Array(size * 2);
      into.amounts = new Float64Array(size * 2);
    }
    let n = 0;
    book.scan(name, (p, q) => {
      into.prices[n] = p;
      into.amounts[n++] = p * q;
    });
    into.count = n;
  }
}

/** Samples a book; undefined while it is out of sync or has an empty side. */
export function sampleBook(book: OrderBook, into?: Float32Array): Sample | undefined {
  const read = new BookRead();
  return read.read(book) ? sampleRead(read, into) : undefined;
}

export function sampleRead(read: BookRead, into: Float32Array = new Float32Array(BINS * 2)): Sample {
  const { mid, bid, ask } = read;
  into.fill(0);
  const side = ({ prices, amounts, count }: SideLevels, sign: number, offset: number) => {
    let reach = 0;
    for (let i = 0; i < count; i++) {
      // A crossed book has levels past the mid: they count as at it.
      const bps = Math.max(0, ((sign * (prices[i]! - mid)) / mid) * 1e4);
      if (bps > reach) reach = bps;
      const bin = Math.floor(bps / BIN_BPS);
      if (bin < BINS) into[offset + bin]! += amounts[i]!;
    }
    return reach;
  };
  return { mid, bid, ask, amounts: into, askReach: side(read.asks, 1, 0), bidReach: side(read.bids, -1, BINS) };
}

const EMPTY = 0;
const GAP = 1;
const SAMPLED = 2;

/** The last TICKS samples, a ring addressed by tick (time / TICK_MS). */
export class LiquidityStore {
  /** Newest tick recorded; -1 before the first. */
  last = -1;
  /** Changes with anything recorded. */
  version = 0;
  private readonly state = new Uint8Array(TICKS);
  private readonly amounts = new Float32Array(TICKS * BINS * 2);
  private readonly mids = new Float64Array(TICKS);
  private readonly bids = new Float64Array(TICKS);
  private readonly asks = new Float64Array(TICKS);
  private readonly askReach = new Float32Array(TICKS);
  private readonly bidReach = new Float32Array(TICKS);
  private readonly buys = new Float64Array(TICKS);
  private readonly sells = new Float64Array(TICKS);

  /**
   * Records the tick `now` is in, once; ticks skipped since the last one are
   * gaps. `tradesLive`: the trade stream is up, so no trades means none.
   * True when the tick was new.
   */
  record(now: number, take: () => Sample | undefined, tradesLive = true): boolean {
    const tick = Math.floor(now / TICK_MS);
    if (tick <= this.last) return false;
    const from = this.last < 0 ? tick : Math.max(this.last + 1, tick - TICKS + 1);
    for (let t = from; t <= tick; t++) {
      const slot = t % TICKS;
      this.state[slot] = GAP;
      this.buys[slot] = this.sells[slot] = t === tick && tradesLive ? 0 : UNKNOWN;
    }
    this.last = tick;
    this.version++;
    const sample = take();
    if (sample) {
      const slot = tick % TICKS;
      this.state[slot] = SAMPLED;
      this.amounts.set(sample.amounts, slot * BINS * 2);
      this.mids[slot] = sample.mid;
      this.bids[slot] = sample.bid;
      this.asks[slot] = sample.ask;
      this.askReach[slot] = sample.askReach;
      this.bidReach[slot] = sample.bidReach;
    }
    return true;
  }

  /** Adds trades that arrived since the last call to the newest tick. */
  trade(trades: readonly Trade[]): void {
    if (this.last < 0) return;
    this.version++;
    const slot = this.last % TICKS;
    if (trades.length > 0 && this.buys[slot] === UNKNOWN) this.buys[slot] = this.sells[slot] = 0;
    for (const t of trades) {
      const amount = Number(t.price) * Number(t.quantity);
      if (t.side === "buy") this.buys[slot]! += amount;
      else this.sells[slot]! += amount;
    }
  }

  private stateOf(tick: number): number {
    return tick < 0 || tick > this.last || tick <= this.last - TICKS ? EMPTY : this.state[tick % TICKS]!;
  }

  /** Best prices at the last sample of the ticks `from` to `to` (excluded). */
  best(from: number, to: number): { bid: number; ask: number } | undefined {
    for (let t = to - 1; t >= from; t--)
      if (this.stateOf(t) === SAMPLED) return { bid: this.bids[t % TICKS]!, ask: this.asks[t % TICKS]! };
    return undefined;
  }

  /**
   * Column `group` of a view, `ticks` recorded ticks wide: the book at its
   * last sample, the trades of all of them. Writes `rows` asks then `rows`
   * bids to `out`; returns the mid (0 without a sample) and trade amounts
   * (UNKNOWN when the trade stream was down throughout).
   */
  column(group: number, ticks: number, rows: number, bps: number, out: Float32Array): { mid: number; buy: number; sell: number } {
    let sampled = -1;
    let seen = false;
    let traded = false;
    let buy = 0;
    let sell = 0;
    for (let t = group * ticks; t < (group + 1) * ticks; t++) {
      const state = this.stateOf(t);
      if (state === EMPTY) continue;
      seen = true;
      if (this.buys[t % TICKS] !== UNKNOWN) {
        traded = true;
        buy += this.buys[t % TICKS]!;
        sell += this.sells[t % TICKS]!;
      }
      if (state === SAMPLED) sampled = t;
    }
    if (!traded) buy = sell = seen ? UNKNOWN : NOTHING;
    if (sampled < 0) {
      out.fill(seen ? UNKNOWN : NOTHING);
      return { mid: 0, buy, sell };
    }
    const slot = sampled % TICKS;
    const perRow = Math.round(bps / rows / BIN_BPS);
    for (let side = 0; side < 2; side++) {
      const reach = side === 0 ? this.askReach[slot]! : this.bidReach[slot]!;
      const base = (slot * 2 + side) * BINS;
      for (let row = 0; row < rows; row++) {
        let sum: number = UNKNOWN;
        if (row * perRow * BIN_BPS <= reach) {
          sum = 0;
          for (let bin = row * perRow; bin < (row + 1) * perRow; bin++) sum += this.amounts[base + bin]!;
        }
        out[side * rows + row] = sum;
      }
    }
    return { mid: this.mids[slot]!, buy, sell };
  }
}

export interface ViewOptions {
  columns: number;
  /** Recorded ticks per column. */
  ticks: number;
  /** Rows a side. */
  rows: number;
  /** Bps from the mid to the last row's far edge. */
  bps: number;
}

/**
 * The columns on screen, a ring the renderer uploads as textures: column
 * `group` (time / columnMs) sits at `group % columns`.
 */
export class LiquidityView {
  /** `columns` × (rows asks, rows bids): the amount in each price step. */
  readonly amounts: Float32Array<ArrayBuffer>;
  /** The same shape, as drawn: `amounts`, or their running total from the mid. */
  readonly book: Float32Array<ArrayBuffer>;
  /** `columns` × (buy, sell). */
  readonly trades: Float32Array<ArrayBuffer>;
  readonly mids: Float64Array;
  readonly columnMs: number;
  newest = -1;
  /** Largest amounts on screen: what full height stands for. */
  peak = 0;
  tradePeak = 0;
  /** Best prices in the newest column, as `totals` its amounts. */
  best?: { bid: number; ask: number };
  private readonly peaks: Float64Array;
  private mode: BarMode = "step";

  constructor(readonly options: ViewOptions) {
    const { columns, rows, ticks } = options;
    this.amounts = new Float32Array(columns * rows * 2).fill(NOTHING);
    this.book = this.amounts.slice();
    this.trades = new Float32Array(columns * 2).fill(NOTHING);
    this.mids = new Float64Array(columns);
    this.peaks = new Float64Array(columns);
    this.columnMs = ticks * TICK_MS;
  }

  /** Brings the ring up to the store; the newest column is redone as it fills. */
  update(store: LiquidityStore): void {
    if (store.last < 0) return;
    const { columns, rows, ticks, bps } = this.options;
    const newest = Math.floor(store.last / ticks);
    const from = this.newest < 0 ? newest - columns + 1 : Math.max(this.newest, newest - columns + 1);
    for (let group = from; group <= newest; group++) {
      const slot = this.slot(group);
      const out = this.amounts.subarray(slot * rows * 2, (slot + 1) * rows * 2);
      const { mid, buy, sell } = store.column(group, ticks, rows, bps, out);
      this.mids[slot] = mid;
      this.trades[slot * 2] = buy;
      this.trades[slot * 2 + 1] = sell;
      this.stack(slot);
    }
    this.newest = newest;
    this.best = store.best(newest * ticks, (newest + 1) * ticks);
    this.peak = this.peaks.reduce((a, b) => Math.max(a, b), 0);
    this.tradePeak = this.trades.reduce((a, b) => Math.max(a, b), 0);
  }

  /** Redoes the columns held in another mode, without the store: a paused view stays at its moment. */
  setMode(mode: BarMode): void {
    if (mode === this.mode) return;
    this.mode = mode;
    for (let slot = 0; slot < this.options.columns; slot++) this.stack(slot);
    this.peak = this.peaks.reduce((a, b) => Math.max(a, b), 0);
  }

  /** Fills a column of `book` from `amounts`. Steps past the published book stay unknown. */
  private stack(slot: number): void {
    const { rows } = this.options;
    let peak = 0;
    for (let side = 0; side < 2; side++) {
      const base = (slot * 2 + side) * rows;
      let total = 0;
      for (let i = base; i < base + rows; i++) {
        const amount = this.amounts[i]!;
        total += Math.max(0, amount);
        const value = amount < 0 || this.mode === "step" ? amount : total;
        this.book[i] = value;
        peak = Math.max(peak, value);
      }
    }
    this.peaks[slot] = peak;
  }

  slot(group: number): number {
    const { columns } = this.options;
    return ((group % columns) + columns) % columns;
  }

  /** Whether `group` is one of the columns held. */
  has(group: number): boolean {
    return this.newest >= 0 && group <= this.newest && group > this.newest - this.options.columns;
  }

  /** Total amounts in range in the newest column; undefined without a sample. */
  totals(): { mid: number; ask: number; bid: number } | undefined {
    if (this.newest < 0) return undefined;
    const { rows } = this.options;
    const slot = this.slot(this.newest);
    const mid = this.mids[slot]!;
    if (!mid) return undefined;
    const sum = (offset: number) => {
      let total = 0;
      for (let i = 0; i < rows; i++) total += Math.max(0, this.amounts[slot * rows * 2 + offset + i]!);
      return total;
    };
    return { mid, ask: sum(0), bid: sum(rows) };
  }
}

/** The prices a row spans in a column whose mid was `mid`, low first. */
export function rowPrices(side: "ask" | "bid", row: number, mid: number, options: ViewOptions): [number, number] {
  const step = options.bps / options.rows / 1e4;
  return side === "ask"
    ? [mid * (1 + row * step), mid * (1 + (row + 1) * step)]
    : [mid * (1 - (row + 1) * step), mid * (1 - row * step)];
}
