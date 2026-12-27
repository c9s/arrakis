import type { Level, Levels } from "./protocol";

/** One side's level: the wire strings, plus the numbers used to sort and draw. */
export interface BookLevel {
  price: string;
  quantity: string;
  p: number;
  q: number;
  /** Quantity from the best price down to this level, inclusive. */
  cumulative: number;
}

export interface BookSides {
  bids: BookLevel[];
  asks: BookLevel[];
}

/**
 * An order book kept from `book_snapshot` / `book_delta` updates. The
 * service only sends deltas that follow on (the adapter checks sequence
 * ids), so this applies them as they come; the client resubscribes on a
 * `seq` gap. Numbers are for display: prices sort and draw as floats, but
 * what is shown comes from the wire strings.
 */
export class OrderBook {
  private bids = new Map<string, string>();
  private asks = new Map<string, string>();
  private sorted: BookSides | null = null;

  synced = false;
  updateId = 0;
  eventTime = 0;

  snapshot(levels: Levels): void {
    this.bids.clear();
    this.asks.clear();
    this.apply(levels);
    this.synced = true;
  }

  delta(levels: Levels): void {
    this.apply(levels);
  }

  /** The source lost sync; levels stay for context but are not current. */
  stale(): void {
    this.synced = false;
  }

  private apply(levels: Levels): void {
    setLevels(this.bids, levels.bids);
    setLevels(this.asks, levels.asks);
    this.updateId = levels.update_id;
    this.eventTime = levels.event_time;
    this.sorted = null;
  }

  get size(): { bids: number; asks: number } {
    return { bids: this.bids.size, asks: this.asks.size };
  }

  /** Every level of one side as numbers, in no order: for sums that need no sorting. */
  scan(side: "bids" | "asks", visit: (price: number, quantity: number) => void): void {
    for (const [price, quantity] of this[side]) visit(Number(price), Number(quantity));
  }

  /** Both sides, best first, with cumulative quantities. Cached until the next change. */
  sides(): BookSides {
    this.sorted ??= {
      bids: sortSide(this.bids, (a, b) => b - a),
      asks: sortSide(this.asks, (a, b) => a - b),
    };
    return this.sorted;
  }

  top(depth: number): BookSides {
    const { bids, asks } = this.sides();
    return { bids: bids.slice(0, depth), asks: asks.slice(0, depth) };
  }

  bestBid(): BookLevel | undefined {
    return this.sides().bids[0];
  }

  bestAsk(): BookLevel | undefined {
    return this.sides().asks[0];
  }

  /** Mid price, while the book is in sync and both sides have a level. */
  mid(): number | undefined {
    const bid = this.bestBid();
    const ask = this.bestAsk();
    if (!this.synced || !bid || !ask) return undefined;
    return (bid.p + ask.p) / 2;
  }
}

function setLevels(side: Map<string, string>, levels: Level[]): void {
  for (const [price, quantity] of levels) {
    if (Number(quantity) === 0) side.delete(price);
    else side.set(price, quantity);
  }
}

function sortSide(side: Map<string, string>, order: (a: number, b: number) => number): BookLevel[] {
  const levels = [...side].map(([price, quantity]) => ({
    price,
    quantity,
    p: Number(price),
    q: Number(quantity),
    cumulative: 0,
  }));
  levels.sort((a, b) => order(a.p, b.p));
  let cumulative = 0;
  for (const level of levels) {
    cumulative += level.q;
    level.cumulative = cumulative;
  }
  return levels;
}
