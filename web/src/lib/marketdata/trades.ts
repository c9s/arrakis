import type { Trade } from "./protocol";

export interface Flow {
  buy: number;
  sell: number;
  count: number;
}

/** The newest trades of one topic, oldest first, up to `capacity`. */
export class TradeTape {
  private items: Trade[] = [];
  /** Trades pushed so far (not those a snapshot brought): what is new since a reader last looked. */
  pushed = 0;
  /** Snapshots taken: each replaces the tape, on (re)connecting or after falling behind. */
  snapshots = 0;

  constructor(readonly capacity = 500) {}

  get size(): number {
    return this.items.length;
  }

  get last(): Trade | undefined {
    return this.items[this.items.length - 1];
  }

  snapshot(trades: readonly Trade[]): void {
    this.items = trades.slice(-this.capacity);
    this.snapshots++;
  }

  push(trade: Trade): void {
    this.items.push(trade);
    this.pushed++;
    // Trim in batches, so a busy tape does not shift on every trade.
    if (this.items.length > this.capacity * 1.25) this.items = this.items.slice(-this.capacity);
  }

  /** Up to `n` trades, newest first. */
  recent(n: number): Trade[] {
    const out: Trade[] = [];
    for (let i = this.items.length - 1; i >= 0 && out.length < n; i--) out.push(this.items[i]!);
    return out;
  }

  /** Base quantity taken by buyers and by sellers in trades at or after `since` (ms). */
  flow(since: number): Flow {
    const flow: Flow = { buy: 0, sell: 0, count: 0 };
    for (let i = this.items.length - 1; i >= 0; i--) {
      const t = this.items[i]!;
      if (t.time < since) break;
      flow[t.side] += Number(t.quantity);
      flow.count++;
    }
    return flow;
  }
}
