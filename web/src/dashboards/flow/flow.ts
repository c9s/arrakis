import { symbolOrder } from "@/dashboards/compare/compare";
import { USD_QUOTES, type VenueGroup } from "@/dashboards/markets/markets";
import type { Trade } from "@/lib/marketdata/protocol";
import type { TradeTape } from "@/lib/marketdata/trades";
import { splitSymbol } from "@/lib/symbols";

// The trade flow page's data, without React or WebGL: one coin's trades on
// every venue, placed by the exchanges' own trade times.

/** Trades older than this are not kept when a snapshot brings them: the longest time shown, and a little. */
export const KEEP_MS = 330_000;
/** Dots kept, the oldest replaced first. Five minutes of BTC is about 30,000. */
export const CAPACITY = 1 << 17;
/** Seconds of per-lane totals kept. */
const SECONDS = 1800;
/** Floats per dot sent to the GPU: seconds since the origin, lane (from 1, sells negative), dollars. */
export const DOT = 3;

export const FLOW_SPANS = [
  { seconds: 30, label: "30 s" },
  { seconds: 60, label: "1 min" },
  { seconds: 300, label: "5 min" },
] as const;

export const FLOW_MINIMUMS = [
  { value: 0, label: "All" },
  { value: 1_000, label: "≥ $1k" },
  { value: 10_000, label: "≥ $10k" },
  { value: 100_000, label: "≥ $100k" },
] as const;

// --- lanes -------------------------------------------------------------------

/** One venue's trades in one coin, whichever dollar they are quoted in. */
export interface Lane {
  venue: string;
  label: string;
  markets: { symbol: string; trades: string; ticker?: string }[];
}

export interface Asset {
  base: string;
  lanes: Lane[];
}

/** Coins traded against a dollar (USDT, USDC, USD, FDUSD) on two venues or more, majors first. */
export function flowAssets(groups: readonly VenueGroup[]): Asset[] {
  const assets = new Map<string, Map<string, Lane>>();
  for (const g of groups) {
    for (const m of g.markets) {
      const [base, quote] = splitSymbol(m.symbol);
      if (m.testnet || !m.trades || !quote || !USD_QUOTES.has(quote)) continue;
      let lanes = assets.get(base);
      if (!lanes) assets.set(base, (lanes = new Map()));
      let lane = lanes.get(g.venue);
      if (!lane) lanes.set(g.venue, (lane = { venue: g.venue, label: g.label, markets: [] }));
      lane.markets.push({ symbol: m.symbol, trades: m.trades, ticker: m.ticker });
    }
  }
  return [...assets]
    .map(([base, lanes]) => ({ base, lanes: [...lanes.values()] }))
    .filter((a) => a.lanes.length > 1)
    .sort((a, b) => symbolOrder(`${a.base}USDT`, `${b.base}USDT`));
}

// --- the record --------------------------------------------------------------

/** A time a topic's trades are not known for; `to` is Infinity while it lasts. */
export interface Gap {
  lane: number;
  from: number;
  to: number;
}

export interface Totals {
  buy: number;
  sell: number;
}

/**
 * Every lane's trades. Fills of one market in one millisecond on one side
 * are one dot: an order that took several resting orders is reported as as
 * many trades, and its size is their sum.
 */
export class FlowStore {
  readonly time = new Float64Array(CAPACITY);
  readonly usd = new Float64Array(CAPACITY);
  readonly quantity = new Float64Array(CAPACITY);
  readonly low = new Float64Array(CAPACITY);
  readonly high = new Float64Array(CAPACITY);
  readonly fills = new Uint32Array(CAPACITY);
  readonly market = new Uint16Array(CAPACITY);
  /** Lane from 1, negative for sells. */
  readonly code = new Int16Array(CAPACITY);
  /** Dots ever added; dot `i` is at `i % CAPACITY`. */
  count = 0;
  /** Oldest dot changed since the last upload. */
  touched = 0;
  version = 0;
  gaps: Gap[] = [];
  private readonly open = new Map<number, number>();
  private readonly sums: Float64Array;
  private readonly owner = new Float64Array(SECONDS).fill(-1);

  constructor(readonly lanes: number) {
    this.sums = new Float64Array(lanes * 2 * SECONDS);
  }

  /** The oldest dot still kept. */
  get first(): number {
    return Math.max(0, this.count - CAPACITY);
  }

  add(lane: number, market: number, trade: Trade): void {
    const price = Number(trade.price);
    const quantity = Number(trade.quantity);
    const usd = price * quantity;
    if (!(usd > 0)) return;
    const buy = trade.side === "buy";
    this.sum(lane, buy, trade.time, usd);
    this.version++;
    const key = market * 2 + (buy ? 1 : 0);
    const last = this.open.get(key);
    if (last !== undefined && last >= this.first && this.time[last % CAPACITY] === trade.time) {
      const s = last % CAPACITY;
      this.usd[s]! += usd;
      this.quantity[s]! += quantity;
      this.fills[s]!++;
      this.low[s] = Math.min(this.low[s]!, price);
      this.high[s] = Math.max(this.high[s]!, price);
      this.touched = Math.min(this.touched, last);
      return;
    }
    const s = this.count % CAPACITY;
    this.time[s] = trade.time;
    this.usd[s] = usd;
    this.quantity[s] = quantity;
    this.fills[s] = 1;
    this.low[s] = this.high[s] = price;
    this.market[s] = market;
    this.code[s] = buy ? lane + 1 : -(lane + 1);
    this.open.set(key, this.count);
    this.touched = Math.min(this.touched, this.count);
    this.count++;
  }

  private sum(lane: number, buy: boolean, time: number, usd: number): void {
    const second = Math.floor(time / 1000);
    const slot = second % SECONDS;
    if (second < this.owner[slot]!) return;
    const at = slot * this.lanes * 2;
    if (second > this.owner[slot]!) {
      this.sums.fill(0, at, at + this.lanes * 2);
      this.owner[slot] = second;
    }
    this.sums[at + lane * 2 + (buy ? 0 : 1)]! += usd;
  }

  /** What `lane` (all of them without one) traded in seconds `from` up to, not including, `to`. */
  totals(from: number, to: number, lane?: number): Totals {
    const out = { buy: 0, sell: 0 };
    for (let second = from; second < to; second++) {
      const slot = second % SECONDS;
      if (this.owner[slot] !== second) continue;
      const at = slot * this.lanes * 2;
      for (let l = lane ?? 0; l < (lane === undefined ? this.lanes : lane + 1); l++) {
        out.buy += this.sums[at + l * 2]!;
        out.sell += this.sums[at + l * 2 + 1]!;
      }
    }
    return out;
  }

  addGap(lane: number, from: number, to = Infinity): Gap {
    const gap = { lane, from, to };
    this.gaps.push(gap);
    this.version++;
    return gap;
  }

  /** Ends a gap; one that covers nothing is forgotten. */
  endGap(gap: Gap, to: number): void {
    gap.to = to;
    this.gaps = this.gaps.filter((g) => g.to > g.from);
    this.version++;
  }

  /** Lanes with trades missing somewhere between two times (ms). */
  missing(from: number, to: number): number {
    const lanes = new Set<number>();
    for (const g of this.gaps) if (g.from < to && g.to > from) lanes.add(g.lane);
    return lanes.size;
  }

  /** How much of the time between `from` and `to` (ms) a lane's trades are known for, 0 to 1. */
  coverage(lane: number, from: number, to: number): number {
    const gaps = this.gaps
      .filter((g) => g.lane === lane && g.from < to && g.to > from)
      .sort((a, b) => a.from - b.from);
    let unknown = 0;
    let done = from;
    for (const g of gaps) {
      const end = Math.min(to, g.to);
      if (end <= done) continue;
      unknown += end - Math.max(done, g.from);
      done = end;
    }
    return 1 - unknown / (to - from);
  }
}

/**
 * Moves one trades topic into the store: the snapshot's trades too, so a
 * lane starts with some history and a short disconnect leaves no hole.
 */
export class TopicFeed {
  private tape: TradeTape | undefined;
  private snapshots = 0;
  private seen = 0;
  private lastId: string | undefined;
  private lastTime = -Infinity;
  private gap: Gap | undefined;

  constructor(
    private readonly store: FlowStore,
    private readonly lane: number,
    private readonly market: number,
  ) {
    this.gap = store.addGap(lane, -Infinity);
  }

  /** Takes what is new; returns the newest trade's time when it came as an update. `now` is in exchange time. */
  read(tape: TradeTape | undefined, live: boolean, now: number): number | undefined {
    if (!tape || !live) {
      this.gap ??= this.store.addGap(this.lane, Math.max(this.lastTime, now));
      return undefined;
    }
    const restarted = tape !== this.tape || tape.snapshots !== this.snapshots;
    const pushed = tape.pushed - this.seen;
    let fresh: Trade[];
    if (restarted || pushed > tape.size) {
      this.tape = tape;
      this.snapshots = tape.snapshots;
      const all = tape.recent(Infinity).reverse();
      const known = this.lastId === undefined ? -1 : all.findLastIndex((t) => t.id === this.lastId);
      if (known >= 0) {
        fresh = all.slice(known + 1);
        if (this.gap) this.store.endGap(this.gap, -Infinity);
      } else {
        fresh = all.filter((t) => t.time > this.lastTime);
        const from = all[0]?.time ?? now;
        if (this.gap) this.store.endGap(this.gap, from);
        else if (from > this.lastTime) this.store.addGap(this.lane, this.lastTime, from);
      }
      this.gap = undefined;
    } else {
      if (pushed === 0) return undefined;
      fresh = tape.recent(pushed).reverse();
    }
    this.seen = tape.pushed;
    for (const trade of fresh) {
      if (trade.time > now - KEEP_MS) this.store.add(this.lane, this.market, trade);
      this.lastTime = Math.max(this.lastTime, trade.time);
    }
    const last = fresh[fresh.length - 1];
    if (last) this.lastId = last.id;
    return restarted ? undefined : last?.time;
  }
}

/**
 * How far this computer's clock is ahead of the trades it receives: their
 * way here plus whatever the clock is off by, so "now" on screen is right
 * on a computer whose clock is not. The median venue's, so one venue far
 * away or with a clock of its own does not move it.
 */
export class Lag {
  private readonly lanes = new Map<number, number>();
  /** Until a trade says otherwise. */
  value = 150;

  sample(lane: number, lag: number): void {
    const before = this.lanes.get(lane);
    this.lanes.set(lane, before === undefined ? lag : before + (lag - before) * 0.05);
    const sorted = [...this.lanes.values()].sort((a, b) => a - b);
    this.value = sorted[Math.floor((sorted.length - 1) / 2)]!;
  }
}

/** The moment on screen: runs with `now`, easing into corrections of it, never jumping or going back. */
export class Playhead {
  /** Trade time, ms; 0 before the first frame. */
  at = 0;

  constructor(private readonly now: () => number) {}

  /** Moves on by a frame, unless `held` (paused). */
  advance(seconds: number, held: boolean): number {
    if (held && this.at) return this.at;
    const now = this.now();
    const next = this.at + seconds * 1000;
    const off = now - next;
    // Far off: the first frame, or back from a pause or a hidden tab.
    this.at = !this.at || Math.abs(off) > 3000 ? now : Math.max(this.at, next + off * (1 - Math.exp(-seconds * 2)));
    return this.at;
  }
}

/** A price as it was published over time; NaN where it was not known. */
export class PriceLine {
  readonly at: number[] = [];
  readonly price: number[] = [];

  push(at: number, price: number): void {
    const last = this.at.length - 1;
    if (last >= 0 && (at <= this.at[last]! || (Number.isNaN(price) && Number.isNaN(this.price[last]!)))) return;
    this.at.push(at);
    this.price.push(price);
    if (this.at.length > 20_000) {
      this.at.splice(0, 5_000);
      this.price.splice(0, 5_000);
    }
  }

  /** Index of the last point at or before `at`; -1 before the first. */
  find(at: number): number {
    let low = 0;
    let high = this.at.length;
    while (low < high) {
      const mid = (low + high) >> 1;
      if (this.at[mid]! <= at) low = mid + 1;
      else high = mid;
    }
    return low - 1;
  }
}

// --- what is large -----------------------------------------------------------

/** A trade is never called large below this. */
export const LARGE_MIN_USD = 10_000;
const LADDER = [1, 1.5, 2, 3, 5, 7];
const BINS = 64;

/** The largest round amount not above `value`. */
export function roundDown(value: number): number {
  const power = 10 ** Math.floor(Math.log10(value) + 1e-9);
  const step = LADDER.findLast((s) => s * power <= value * (1 + 1e-9)) ?? 1;
  return step * power;
}

/** The dollars that the largest 1% of the dots since `from` (ms) reach, rounded so it does not keep changing. */
export function largeFrom(store: FlowStore, from: number, to: number): number {
  // Counted in steps of an eighth of a doubling, instead of sorting them all.
  const bins = new Uint32Array(BINS * 8);
  let n = 0;
  for (let i = store.first; i < store.count; i++) {
    const s = i % CAPACITY;
    if (store.time[s]! < from || store.time[s]! > to) continue;
    n++;
    bins[Math.min(bins.length - 1, Math.max(0, Math.floor(Math.log2(store.usd[s]!) * 8)))]!++;
  }
  let above = n / 100;
  for (let b = bins.length - 1; b >= 0; b--) {
    above -= bins[b]!;
    if (above < 0) return Math.max(LARGE_MIN_USD, roundDown(2 ** (b / 8)));
  }
  return LARGE_MIN_USD;
}

/** Dots of at least `least` dollars between two times, largest first. */
export function largest(store: FlowStore, from: number, to: number, least: number, most: number): number[] {
  const found: number[] = [];
  for (let i = store.first; i < store.count; i++) {
    const s = i % CAPACITY;
    if (store.usd[s]! >= least && store.time[s]! >= from && store.time[s]! <= to) found.push(i);
  }
  return found.sort((a, b) => store.usd[b % CAPACITY]! - store.usd[a % CAPACITY]!).slice(0, most);
}

// --- where things go ---------------------------------------------------------

/** Pixels, in whatever unit all of it is given. */
export interface View {
  /** Trade time at the right edge, ms. */
  edge: number;
  pxPerMs: number;
  /** Where the right edge is. */
  right: number;
  /** Where the lanes start, and each one's height. */
  top: number;
  laneHeight: number;
  /** Radius of the largest dots, and their dollars. */
  radius: number;
  peak: number;
}

/** A dollar sits at a lane's middle line, a million at its edge, by the logarithm. The shader does the same sums. */
export const FARTHEST_USD = 1e6;

export function place(v: View, time: number, code: number, usd: number): { x: number; y: number; r: number } {
  const half = v.laneHeight / 2;
  const r = Math.max(1, v.radius * Math.sqrt(Math.min(1, usd / v.peak)));
  const away = Math.min(1, Math.max(0, Math.log10(usd) / Math.log10(FARTHEST_USD)));
  const lane = Math.abs(code) - 1;
  return {
    x: v.right - (v.edge - time) * v.pxPerMs,
    y: v.top + v.laneHeight * (lane + 0.5) - Math.sign(code) * (1 + r + (half - 2 * r - 2) * away),
    r,
  };
}

/** The dot nearest to a point, within `reach`; undefined with none. */
export function nearest(store: FlowStore, v: View, x: number, y: number, least: number, reach: number): number | undefined {
  const time = v.edge - (v.right - x) / v.pxPerMs;
  const around = (reach + v.radius) / v.pxPerMs;
  let best: number | undefined;
  let distance = reach;
  for (let i = store.first; i < store.count; i++) {
    const s = i % CAPACITY;
    const t = store.time[s]!;
    if (t < time - around || t > time + around || t > v.edge || store.usd[s]! < least) continue;
    const p = place(v, t, store.code[s]!, store.usd[s]!);
    // From its rim: a large one is under the pointer anywhere on it.
    const d = Math.hypot(p.x - x, p.y - y) - p.r;
    if (d < distance || (d < 0 && d <= distance)) {
      best = i;
      distance = d;
    }
  }
  return best;
}

/** `$323`, `$24.1k`, `$1.27M`. */
export function dollars(value: number | undefined): string {
  if (value === undefined || !Number.isFinite(value)) return "—";
  const v = Math.abs(value);
  const sign = value < 0 ? "−" : "";
  const three = (n: number) => (n >= 99.95 ? n.toFixed(0) : n >= 9.995 ? n.toFixed(1) : n.toFixed(2));
  if (v >= 999_500_000) return `${sign}$${three(v / 1e9)}B`;
  if (v >= 999_500) return `${sign}$${three(v / 1e6)}M`;
  if (v >= 999.5) return `${sign}$${three(v / 1e3)}k`;
  return `${sign}$${v >= 10 || v === 0 ? v.toFixed(0) : v.toFixed(2)}`;
}
