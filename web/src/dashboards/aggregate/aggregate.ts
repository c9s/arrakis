import { stepDecimals } from "@/dashboards/markets/markets";

/** The most venues one aggregated book shows: one per categorical color. */
export const MAX_VENUES = 8;

/**
 * Venue colors for the dark surface, in their validated order (the dataviz
 * reference palette's dark steps): adjacent slots stay apart under color
 * blindness, which is why bar segments are stacked in slot order.
 */
export const VENUE_COLORS = [
  "#338ced",
  "#e76624",
  "#00a888",
  "#d28e05",
  "#e24d8b",
  "#0aac23",
  "#9887ef",
  "#eb6263",
] as const;

/** One venue's book side, best first, plus its taker fee. */
export interface VenueBook {
  venue: string;
  bids: readonly { p: number; q: number }[];
  asks: readonly { p: number; q: number }[];
  /** Taker fee as a fraction; undefined (unknown) counts as 0. */
  fee?: number;
}

/** One venue's share of a row. */
export interface RowPart {
  venue: string;
  /** Base size. */
  q: number;
  /** Size × price, in quote (after the fee when adjusted). */
  notional: number;
}

export interface AggregateRow {
  /** The row's edge: bids round down to the step, asks up (the worst price in it). */
  p: number;
  q: number;
  notional: number;
  /** One part per venue with size in the row, in the input order. */
  parts: RowPart[];
}

export interface AggregateBook {
  bids: AggregateRow[];
  asks: AggregateRow[];
  /** Best bid and ask over every venue (after fees when adjusted). */
  bestBid?: { p: number; venue: string };
  bestAsk?: { p: number; venue: string };
  /** A venue's bid is above another's ask: taking both is a profit (after fees when adjusted). */
  crossed: boolean;
}

/**
 * What taking a level really costs: a bid sold into pays the fee out of the
 * price received, an ask bought pays it on top.
 */
export function feeAdjusted(price: number, side: "bid" | "ask", fee: number | undefined): number {
  const f = fee ?? 0;
  return side === "bid" ? price * (1 - f) : price * (1 + f);
}

function edge(p: number, side: "bid" | "ask", step: number): number {
  const units = p / step;
  const n = side === "bid" ? Math.floor(units + 1e-9) : Math.ceil(units - 1e-9);
  return Number((n * step).toFixed(stepDecimals(step)));
}

function side(
  books: readonly VenueBook[],
  which: "bid" | "ask",
  step: number,
  rows: number,
  fees: boolean,
): AggregateRow[] {
  const price = (b: VenueBook, p: number) => (fees ? feeAdjusted(p, which, b.fee) : p);
  const better = (a: number, b: number) => (which === "bid" ? a > b : a < b);
  // The best row over every venue bounds how deep each one is read.
  let best: number | undefined;
  for (const b of books) {
    const top = (which === "bid" ? b.bids : b.asks)[0];
    if (!top) continue;
    const e = edge(price(b, top.p), which, step);
    if (best === undefined || better(e, best)) best = e;
  }
  if (best === undefined) return [];
  const limit = which === "bid" ? best - step * rows : best + step * rows;
  const byEdge = new Map<number, AggregateRow>();
  for (const b of books) {
    for (const level of which === "bid" ? b.bids : b.asks) {
      const p = price(b, level.p);
      const e = edge(p, which, step);
      if (!better(e, limit)) break;
      let row = byEdge.get(e);
      if (!row) {
        row = { p: e, q: 0, notional: 0, parts: [] };
        byEdge.set(e, row);
      }
      const notional = p * level.q;
      row.q += level.q;
      row.notional += notional;
      const part = row.parts.find((x) => x.venue === b.venue);
      if (part) {
        part.q += level.q;
        part.notional += notional;
      } else {
        row.parts.push({ venue: b.venue, q: level.q, notional });
      }
    }
  }
  const order = books.map((b) => b.venue);
  const out = [...byEdge.values()].sort((a, b) => (which === "bid" ? b.p - a.p : a.p - b.p)).slice(0, rows);
  for (const row of out) row.parts.sort((a, b) => order.indexOf(a.venue) - order.indexOf(b.venue));
  return out;
}

/**
 * Merges venues' books into one ladder: levels grouped by `step`, each row
 * split by venue. With `fees`, every price is first moved by its venue's
 * taker fee (bids down, asks up), so the ladder ranks what a taker gets.
 */
export function aggregate(books: readonly VenueBook[], step: number, rows: number, fees: boolean): AggregateBook {
  let bestBid: AggregateBook["bestBid"];
  let bestAsk: AggregateBook["bestAsk"];
  for (const b of books) {
    const bid = b.bids[0];
    const ask = b.asks[0];
    if (bid) {
      const p = fees ? feeAdjusted(bid.p, "bid", b.fee) : bid.p;
      if (!bestBid || p > bestBid.p) bestBid = { p, venue: b.venue };
    }
    if (ask) {
      const p = fees ? feeAdjusted(ask.p, "ask", b.fee) : ask.p;
      if (!bestAsk || p < bestAsk.p) bestAsk = { p, venue: b.venue };
    }
  }
  return {
    bids: side(books, "bid", step, rows, fees),
    asks: side(books, "ask", step, rows, fees),
    bestBid,
    bestAsk,
    crossed: !!bestBid && !!bestAsk && bestBid.venue !== bestAsk.venue && bestBid.p > bestAsk.p,
  };
}

/**
 * Price steps to group by: from the coarsest venue tick (`priceDecimals`
 * of that venue) up to about 0.5% of the price.
 */
export function aggregateSteps(priceDecimals: number, price: number | undefined): number[] {
  if (!price || price <= 0) return [];
  const top = Math.floor(Math.log10(price * 0.005));
  const steps: number[] = [];
  for (let k = -priceDecimals; k <= top; k++) steps.push(Number(`1e${k}`));
  return steps;
}

/** The default step: the largest one within 1 bp of the price. */
export function defaultStep(steps: readonly number[], price: number | undefined): number | undefined {
  if (!price || steps.length === 0) return undefined;
  const within = steps.filter((s) => s <= price * 1e-4);
  return within[within.length - 1] ?? steps[0];
}

/**
 * Gives a newly picked venue the first free color slot; a venue keeps its
 * slot while picked, so its color never follows the selection order.
 */
export function assignSlots(picked: readonly string[], previous: Readonly<Record<string, number>>): Record<string, number> {
  const slots: Record<string, number> = {};
  const used = new Set<number>();
  for (const v of picked) {
    const s = previous[v];
    if (s !== undefined && !used.has(s)) {
      slots[v] = s;
      used.add(s);
    }
  }
  for (const v of picked) {
    if (slots[v] !== undefined) continue;
    let s = 0;
    while (used.has(s)) s++;
    slots[v] = s;
    used.add(s);
  }
  return slots;
}
