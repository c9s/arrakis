"use client";

import { decimalsFor, fmt, utcTime } from "@/lib/format";
import { useNow, useTopic } from "@/lib/marketdata/react";
import { useSizeUnit } from "@/lib/marketdata/settings";
import { amountDecimals, splitSymbol } from "@/lib/symbols";

import type { Market } from "./markets";
import styles from "./markets.module.css";
import { SizeUnitToggle } from "./SizeUnitToggle";

/** More rows than fit: the panel clips to the height its row gives it. */
const ROWS = 60;
/** Trades the large-trade threshold is taken from (more than are shown, for a steadier cut). */
const SAMPLE = 120;
const FLOW_WINDOW_MS = 60_000;

/** Time and sales for the selected market, newest first, with taker flow over the last minute. */
export function TradesPanel({ market }: { market: Market }) {
  const state = useTopic(market.trades);
  const now = useNow(1000);
  const tape = state?.trades;
  const sample = tape ? tape.recent(SAMPLE) : [];
  const rows = sample.slice(0, ROWS);
  const priceDecimals = decimalsFor(rows.map((t) => t.price));
  const amount = useSizeUnit() === "amount";
  const qtyDecimals = amount
    ? amountDecimals(splitSymbol(market.symbol)[1])
    : Math.min(decimalsFor(rows.map((t) => t.quantity)), 6);
  /** What the size column shows: base size, or price × size. */
  const value = (t: { price: string; quantity: string }) =>
    amount ? Number(t.price) * Number(t.quantity) : Number(t.quantity);
  // Trades in the top tenth by size of the sample stand out (none when sizes barely vary).
  const sizes = sample.map(value).sort((a, b) => a - b);
  const p90 = sizes.length >= 10 ? sizes[Math.floor(sizes.length * 0.9)]! : Infinity;
  const median = sizes[Math.floor(sizes.length / 2)] ?? 0;
  const large = p90 > median ? p90 : Infinity;
  const flow = tape && now !== null ? tape.flow(now - FLOW_WINDOW_MS) : undefined;
  const total = flow ? flow.buy + flow.sell : 0;
  const buyShare = total > 0 ? flow!.buy / total : undefined;

  return (
    <section aria-label="Trades" className={`${styles.panel} ${styles.trades}`}>
      <div className={styles.head}>
        <h2 className={styles.title}>
          Trades<small>{market.symbol}</small>
        </h2>
        {market.trades && state?.status === "live" && (
          <span className="muted mono" style={{ fontSize: 11 }}>
            {fmt(state.rate, 0)}/s
          </span>
        )}
      </div>
      {!market.trades ? (
        <p className={styles.placeholder}>No trade topic is published for {market.symbol} on {market.venue}.</p>
      ) : state?.status === "error" ? (
        <p className={styles.placeholder}>{state.error}</p>
      ) : (
        <>
          <div className={styles.bookCols}>
            <span>Time (UTC)</span>
            <span>Price</span>
            <SizeUnitToggle symbol={market.symbol} compact />
          </div>
          <div className={styles.tape} role="list" aria-label={`Latest ${market.symbol} trades`}>
            {rows.length === 0 && <p className={styles.placeholder}>Waiting for trades…</p>}
            {rows.map((t) => (
              <div
                key={t.id}
                role="listitem"
                className={`${styles.bookRow} ${value(t) >= large ? styles.largeTrade : ""}`}
              >
                <span className="muted">{utcTime(t.time)}</span>
                <span className={t.side === "buy" ? "up" : "down"}>{fmt(Number(t.price), priceDecimals)}</span>
                <span>{fmt(value(t), qtyDecimals)}</span>
              </div>
            ))}
          </div>
          <div className={styles.flow}>
            <div className={styles.flowBar} aria-hidden="true">
              <div className={styles.flowBuy} style={{ width: `${(buyShare ?? 0.5) * 100}%` }} />
            </div>
            <p className={`${styles.flowText} mono`}>
              {buyShare === undefined ? (
                <span className="muted">Taker flow · no trades in the last minute</span>
              ) : (
                <>
                  <span className="up">Buy {fmt(buyShare * 100, 0)}%</span>
                  <span className="muted"> · {fmt(flow!.count, 0)} trades, 60 s · </span>
                  <span className="down">Sell {fmt((1 - buyShare) * 100, 0)}%</span>
                </>
              )}
            </p>
            <p className={`${styles.largeNote} mono`}>
              <b>Bold</b> = top 10% by {amount ? "amount" : "size"} of the last {fmt(sample.length, 0)} trades
              {large === Infinity
                ? sizes.length < 10
                  ? " · too few trades yet"
                  : " · sizes too even, none marked"
                : ` · ${amount ? "amount" : "size"} ≥ ${fmt(large, qtyDecimals)}`}
            </p>
          </div>
        </>
      )}
    </section>
  );
}
