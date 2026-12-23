// Data health: is each source feeding the indexes? Pure, unit-tested.

import type { Series } from "@/lib/pricing/history";
import { num, type BookQuote, type IndexPrice, type SourceStatus } from "@/lib/pricing/protocol";
import type { MarketDataStats } from "@/lib/stats";

import { sourceInfo, STATUS_LABELS, type SourceInfo, type Tone } from "./pricing";

/** A book unchanged this long is worth a look (not an error: stablecoin books sit still for minutes). */
export const QUIET_MS = 30_000;

export interface SourceRow {
  index: string;
  source: string;
  info: SourceInfo;
  status: SourceStatus;
  deviationBps: number | undefined;
  weight: number | undefined;
  synced: boolean | undefined;
  /** Since the book last changed (the exchange's time), ms. */
  bookAgeMs: number | undefined;
  updatesPerSecond: number | undefined;
  gaps: number | undefined;
  drops: number | undefined;
  lastStale: number | null | undefined;
  tone: Tone;
  note: string;
}

/** One row per source of every index; the ones to look at first. */
export function sourceRows(
  indexes: IndexPrice[],
  quotes: Map<string, BookQuote>,
  md: Map<string, MarketDataStats["topics"][number]>,
  mdRates: Map<string, number>,
  now: number,
): SourceRow[] {
  const rows: SourceRow[] = [];
  for (const value of indexes) {
    const index = num(value.index);
    for (const s of value.sources) {
      const q = quotes.get(s.topic);
      const stats = md.get(s.topic);
      const price = num(s.price);
      const bookAgeMs = q?.book_time ? Math.max(0, now - q.book_time) : undefined;
      const [tone, note] = grade(s.status, q?.synced, bookAgeMs, stats);
      rows.push({
        index: value.name,
        source: s.topic,
        info: sourceInfo(s.topic, value.quote),
        status: s.status,
        deviationBps: price !== undefined && index ? (price / index - 1) * 10_000 : undefined,
        weight: num(s.weight),
        synced: q?.synced,
        bookAgeMs,
        updatesPerSecond: mdRates.get(s.topic),
        gaps: stats?.gaps,
        drops: stats?.drops,
        lastStale: stats?.last_stale,
        tone,
        note,
      });
    }
  }
  const order: Record<Tone, number> = { bad: 0, warn: 1, ok: 2 };
  return rows.sort((a, b) => order[a.tone] - order[b.tone] || a.index.localeCompare(b.index) || a.info.label.localeCompare(b.info.label));
}

function grade(
  status: SourceStatus,
  synced: boolean | undefined,
  bookAgeMs: number | undefined,
  stats: MarketDataStats["topics"][number] | undefined,
): [Tone, string] {
  if (status === "no_book" || synced === false) return ["bad", synced === false ? "Book out of sync" : STATUS_LABELS.no_book];
  if (status === "no_rate") return ["bad", STATUS_LABELS.no_rate];
  if (status === "outlier") return ["warn", "Outlier: too far from the median"];
  if (bookAgeMs !== undefined && bookAgeMs > QUIET_MS) return ["warn", `Quiet ${Math.round(bookAgeMs / 1000)} s`];
  if (stats && (stats.gaps > 0 || stats.drops > 0)) return ["ok", `Resynced ${stats.gaps + stats.drops}×`];
  return ["ok", "Counting"];
}

export type Cell = "in" | "out" | "none";

/**
 * A source's weight series as `buckets` cells over `[from, to)` seconds:
 * `out` if it was left out at any point in the cell, `in` if counted
 * throughout, `none` without a point.
 */
export function strip(series: Series | undefined, from: number, to: number, buckets: number): Cell[] {
  const cells: Cell[] = new Array(buckets).fill("none");
  if (!series || to <= from) return cells;
  const width = (to - from) / buckets;
  for (let k = 0; k < series.t.length; k++) {
    const t = series.t[k]!;
    if (t < from || t >= to) continue;
    const b = Math.min(buckets - 1, Math.floor((t - from) / width));
    if (series.v[k]! > 0) {
      if (cells[b] === "none") cells[b] = "in";
    } else cells[b] = "out";
  }
  return cells;
}

/** Share of the points in a weight series where the source counted. */
export function countedShare(series: Series | undefined): number | undefined {
  if (!series?.v.length) return undefined;
  return series.v.filter((v) => v > 0).length / series.v.length;
}

/** `95 s` → `1 m 35 s`; under a minute in seconds, else minutes/hours. */
export function duration(ms: number): string {
  const s = Math.round(ms / 1000);
  if (s < 60) return `${s} s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m} m ${s % 60} s`;
  const h = Math.floor(m / 60);
  if (h < 48) return `${h} h ${m % 60} m`;
  return `${Math.floor(h / 24)} d ${h % 24} h`;
}
