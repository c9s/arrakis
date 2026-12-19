import type { KLine } from "./protocol";

/**
 * The klines of one topic, oldest first: a snapshot, then updates that
 * replace the forming kline or append the next one. `epoch` changes when
 * the history is replaced or rewritten (not on an append or an in-place
 * update), so a chart knows when to redraw everything.
 */
export class KLineSeries {
  private items: KLine[] = [];
  epoch = 0;

  constructor(readonly capacity = 5000) {}

  get list(): readonly KLine[] {
    return this.items;
  }

  get last(): KLine | undefined {
    return this.items[this.items.length - 1];
  }

  get first(): KLine | undefined {
    return this.items[0];
  }

  snapshot(klines: KLine[]): void {
    this.items = [...klines].sort((a, b) => a.start_time - b.start_time).slice(-this.capacity);
    this.epoch++;
  }

  upsert(kline: KLine): void {
    const last = this.last;
    if (!last || kline.start_time > last.start_time) {
      this.items.push(kline);
      if (this.items.length > this.capacity) {
        this.items.shift();
        this.epoch++;
      }
      return;
    }
    if (kline.start_time === last.start_time) {
      this.items[this.items.length - 1] = kline;
      return;
    }
    // An older kline: replace or insert it in place.
    const at = this.items.findIndex((k) => k.start_time >= kline.start_time);
    if (at >= 0 && this.items[at]!.start_time === kline.start_time) this.items[at] = kline;
    else this.items.splice(at, 0, kline);
    this.epoch++;
  }
}

export interface KLineStats {
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  quoteVolume: number;
  /** quote volume / volume, when there was volume. */
  vwap?: number;
  from: number;
  to: number;
  count: number;
}

/** Summary of the klines held (not a 24h window: as far back as the series goes). */
export function klineStats(klines: readonly KLine[]): KLineStats | undefined {
  const first = klines[0];
  const last = klines[klines.length - 1];
  if (!first || !last) return undefined;
  let high = -Infinity;
  let low = Infinity;
  let volume = 0;
  let quoteVolume = 0;
  for (const k of klines) {
    high = Math.max(high, Number(k.high));
    low = Math.min(low, Number(k.low));
    volume += Number(k.volume);
    quoteVolume += Number(k.quote_volume);
  }
  return {
    open: Number(first.open),
    high,
    low,
    close: Number(last.close),
    volume,
    quoteVolume,
    vwap: volume > 0 ? quoteVolume / volume : undefined,
    from: first.start_time,
    to: last.end_time,
    count: klines.length,
  };
}
