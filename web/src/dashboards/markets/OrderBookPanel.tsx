"use client";

import { age, decimalsFor, fmt } from "@/lib/format";
import type { BookLevel } from "@/lib/marketdata/book";
import type { TopicState } from "@/lib/marketdata/client";
import { useNow, useTopic } from "@/lib/marketdata/react";
import { BOOK_INTERVALS, intervalLabel, setBookInterval, useBookInterval } from "@/lib/marketdata/settings";

import type { Market } from "./markets";
import styles from "./markets.module.css";

const DEPTH = 12;

export function bookChip(state: TopicState | undefined): { label: string; className: string } {
  if (!state) return { label: "—", className: styles.chipWait! };
  if (state.status === "error") return { label: "ERROR", className: styles.chipError! };
  if (state.status === "live" && state.book?.synced !== false) return { label: "SYNCED", className: styles.chipLive! };
  if (state.status === "stale") return { label: "RESYNCING", className: styles.chipWait! };
  return { label: "WAITING", className: styles.chipWait! };
}

export function OrderBookPanel({ market }: { market: Market }) {
  const interval = useBookInterval();
  const state = useTopic(market.depth, interval);
  const now = useNow(1000);
  const book = state?.book;
  const { bids, asks } = book ? book.top(DEPTH) : { bids: [], asks: [] };
  const priceDecimals = decimalsFor([...bids, ...asks].map((l) => l.price));
  const qtyDecimals = Math.min(decimalsFor([...bids, ...asks].map((l) => l.quantity)), 6);
  const maxCum = Math.max(bids[bids.length - 1]?.cumulative ?? 0, asks[asks.length - 1]?.cumulative ?? 0) || 1;
  const bestBid = bids[0];
  const bestAsk = asks[0];
  const synced = !!book?.synced && state?.status === "live";
  const spread = bestBid && bestAsk ? bestAsk.p - bestBid.p : undefined;
  const mid = bestBid && bestAsk ? (bestAsk.p + bestBid.p) / 2 : undefined;
  const chip = bookChip(state);

  const row = (level: BookLevel, side: "bid" | "ask") => (
    <div key={level.price} className={styles.bookRow}>
      <div
        className={`${styles.bar} ${side === "bid" ? styles.barBid : styles.barAsk}`}
        style={{ width: `${(level.cumulative / maxCum) * 100}%` }}
      />
      <span className={side === "bid" ? "up" : "down"}>{fmt(level.p, priceDecimals)}</span>
      <span>{fmt(level.q, qtyDecimals)}</span>
      <span className="muted">{fmt(level.cumulative, Math.min(qtyDecimals, 3))}</span>
    </div>
  );

  return (
    <section aria-label="Order book" className={`${styles.panel} ${styles.book}`}>
      <div className={styles.head}>
        <h2 className={styles.title}>
          Order book<small>{market.symbol}</small>
        </h2>
        {market.depth && (
          <div className={styles.headRight}>
            <div className={styles.rate} role="group" aria-label="Refresh rate">
              {BOOK_INTERVALS.map((ms) => (
                <button
                  key={ms}
                  type="button"
                  aria-pressed={ms === interval}
                  title={ms === 0 ? "Every frame" : `At most once per ${intervalLabel(ms)}`}
                  onClick={() => setBookInterval(ms)}
                >
                  {intervalLabel(ms)}
                </button>
              ))}
            </div>
            <span className={`${styles.chip} ${chip.className}`}>{chip.label}</span>
          </div>
        )}
      </div>
      {!market.depth ? (
        <p className={styles.placeholder}>No depth topic is published for {market.symbol} on {market.venue}.</p>
      ) : state?.status === "error" ? (
        <p className={styles.placeholder}>{state.error}</p>
      ) : (
        <>
          <div className={styles.bookCols}>
            <span>Price</span>
            <span>Size</span>
            <span>Total</span>
          </div>
          <div className={styles.ladder}>
            <div className={synced ? undefined : styles.unsynced}>
              {[...asks].reverse().map((l) => row(l, "ask"))}
              <div className={styles.spread}>
                <span className={styles.mid}>{fmt(mid, priceDecimals + 1)}</span>
                <span className="muted mono" style={{ fontSize: 11 }}>
                  spread {fmt(spread, priceDecimals)}
                  {spread !== undefined && mid ? ` · ${fmt((spread / mid) * 1e4, 3)} bp` : ""}
                </span>
              </div>
              {bids.map((l) => row(l, "bid"))}
            </div>
            {!synced && <div className={styles.overlay}>{state?.status === "stale" ? "RESYNCING" : "WAITING FOR SNAPSHOT"}</div>}
          </div>
          <p className={`${styles.note} mono`}>
            update_id {book?.updateId ? fmt(book.updateId, 0) : "—"} · {now !== null && state?.lastAt ? `${age(now - state.lastAt)} ago` : "—"}
          </p>
        </>
      )}
    </section>
  );
}
