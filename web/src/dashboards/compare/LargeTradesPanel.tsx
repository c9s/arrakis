"use client";

import { useRef } from "react";

import { decimalsFor, decimalsForMagnitude, fmt, utcTime } from "@/lib/format";
import type { Trade } from "@/lib/marketdata/protocol";
import { useTopics } from "@/lib/marketdata/react";
import { amountDecimals, splitSymbol } from "@/lib/symbols";

import { classifyTrades, USD_QUOTES, type Market } from "@/dashboards/markets/markets";
import mstyles from "@/dashboards/markets/markets.module.css";

import styles from "./compare.module.css";
import { rate, type Rates } from "./rates";

/** Trades each venue's sample is classified over (as in the Trades panel). */
const SAMPLE = 120;
/** Large trades kept, newest first. */
const KEEP = 100;

interface Caught {
  key: string;
  topic: string;
  venue: string;
  quote: string | undefined;
  trade: Trade;
  count: number;
  notional: number;
  iceberg: boolean;
}

export interface LargeTradesProps {
  coin: string;
  columns: { label: string; market: Market }[];
  rates: Rates;
  common: string | undefined;
  target: string | undefined;
}

/**
 * The large trades and possible icebergs the Trades panels mark, from every
 * venue, kept here so a burst of small trades cannot push them off a tape.
 * Starts over when the coin changes (the caller keys it by coin); trades of a
 * market no longer shown are hidden, and back with it. Venues can differ in
 * quote: amounts are in `common`, prices in `target` or else as traded.
 */
export function LargeTradesPanel({ coin, columns, rates, common, target }: LargeTradesProps) {
  const states = useTopics(columns.map((c) => c.market.trades ?? ""));
  const caught = useRef(new Map<string, Caught>());

  columns.forEach((c, i) => {
    const tape = states[i]?.trades;
    const quote = splitSymbol(c.market.symbol)[1];
    const dollars = rate(rates, quote, "USDT");
    // Without a rate nothing says what is large in this quote.
    if (!tape || (dollars === undefined && !USD_QUOTES.has(quote ?? ""))) return;
    for (const run of classifyTrades(tape.recent(SAMPLE), quote, dollars).runs) {
      if (!run.large && !run.iceberg) continue;
      const key = `${c.market.trades}|${run.trade.id}`;
      const seen = caught.current.get(key);
      // A run can grow while it is still the newest; keep its latest count.
      if (seen && seen.count >= run.count) continue;
      caught.current.set(key, { key, topic: c.market.trades!, venue: c.label, quote, trade: run.trade, count: run.count, notional: run.notional, iceberg: run.iceberg });
    }
  });
  if (caught.current.size > KEEP * 1.5) {
    const newest = [...caught.current.values()].sort((a, b) => b.trade.time - a.trade.time).slice(0, KEEP);
    caught.current = new Map(newest.map((c) => [c.key, c]));
  }
  const shown = new Set(columns.map((c) => c.market.trades));
  const rows = [...caught.current.values()]
    .filter((r) => shown.has(r.topic))
    .sort((a, b) => b.trade.time - a.trade.time)
    .slice(0, KEEP)
    .map((r) => ({ ...r, notional: r.notional * (rate(rates, r.quote, common) ?? NaN) }));
  const mixed = new Set(columns.map((c) => splitSymbol(c.market.symbol)[1])).size > 1;
  const quote = common;
  const ownDecimals = new Map([...new Set(rows.map((r) => r.quote))].map((q) => [q, decimalsFor(rows.filter((r) => r.quote === q).map((r) => r.trade.price))]));
  const price = (r: Caught) => {
    const by = rate(rates, r.quote, target ?? r.quote);
    const value = Number(r.trade.price) * (by ?? NaN);
    return fmt(value, by === 1 ? ownDecimals.get(r.quote)! : decimalsForMagnitude(value));
  };
  const qtyDecimals = Math.min(decimalsFor(rows.map((r) => r.trade.quantity)), 6);
  const buy = rows.filter((r) => r.trade.side === "buy").reduce((a, r) => a + r.notional, 0);
  const sell = rows.filter((r) => r.trade.side === "sell").reduce((a, r) => a + r.notional, 0);

  return (
    <section aria-label="Large trades" className={`${mstyles.panel} ${styles.large}`}>
      <div className={mstyles.head}>
        <h2 className={mstyles.title}>
          Large trades
          <small>
            {coin} · every venue · what the Trades panels mark bold or ICE, kept here (last {KEEP})
          </small>
        </h2>
        {rows.length > 0 && (
          <span className="mono" style={{ fontSize: 11 }}>
            <span className="up">Buy {fmt(buy, 0)}</span>
            <span className="muted"> · </span>
            <span className="down">Sell {fmt(sell, 0)}</span>
            <span className="muted"> {quote}</span>
          </span>
        )}
      </div>
      <div className={styles.largeCols}>
        <span>Time (UTC)</span>
        <span>Venue</span>
        <span>Price</span>
        <span>Size</span>
        <span>Amount ({quote})</span>
      </div>
      <div className={styles.largeTape} role="list" aria-label={`Large ${coin} trades`}>
        {rows.length === 0 && <p className={mstyles.placeholder}>No large trades since the page opened.</p>}
        {rows.map((r) => (
          <div key={r.key} role="listitem" className={styles.largeRow}>
            <span className="muted">{utcTime(r.trade.time)}</span>
            <span>
              {r.venue}
              {mixed && <span className="muted"> {r.quote}</span>}
            </span>
            <span className={r.trade.side === "buy" ? "up" : "down"}>{price(r)}</span>
            <span>
              {r.iceberg && (
                <span className={mstyles.iceberg} title={`Possible iceberg: ${r.count} identical fills in one millisecond`}>
                  ICE
                </span>
              )}
              {r.count > 1 && <span className={mstyles.repeat}>×{r.count}</span>}
              {fmt(Number(r.trade.quantity), qtyDecimals)}
            </span>
            <span>{fmt(r.notional, amountDecimals(quote))}</span>
          </div>
        ))}
      </div>
    </section>
  );
}
