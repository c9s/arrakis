"use client";

import { age, decimalsFor, fmt } from "@/lib/format";
import type { BookLevel } from "@/lib/marketdata/book";
import type { TopicState } from "@/lib/marketdata/client";
import { useNow, useTopic } from "@/lib/marketdata/react";
import { useSizeUnit } from "@/lib/marketdata/settings";
import { amountDecimals, splitSymbol } from "@/lib/symbols";

import { dustLevelCeiling, largeLevelFloor, type Market } from "./markets";
import styles from "./markets.module.css";
import { SizeUnitToggle } from "./SizeUnitToggle";

const DEPTH = 12;

export function bookChip(state: TopicState | undefined): { label: string; className: string } {
  if (!state) return { label: "—", className: styles.chipWait! };
  if (state.status === "error") return { label: "ERROR", className: styles.chipError! };
  if (state.status === "live" && state.book?.synced !== false) return { label: "SYNCED", className: styles.chipLive! };
  if (state.status === "stale") return { label: "RESYNCING", className: styles.chipWait! };
  return { label: "WAITING", className: styles.chipWait! };
}

export function OrderBookPanel({ market }: { market: Market }) {
  const state = useTopic(market.depth);
  const now = useNow(1000);
  const book = state?.book;
  const { bids, asks } = book ? book.top(DEPTH) : { bids: [], asks: [] };
  const priceDecimals = decimalsFor([...bids, ...asks].map((l) => l.price));
  const amount = useSizeUnit() === "amount";
  const baseDecimals = Math.min(decimalsFor([...bids, ...asks].map((l) => l.quantity)), 6);
  const qtyDecimals = amount ? amountDecimals(splitSymbol(market.symbol)[1]) : baseDecimals;
  const totalDecimals = amount ? qtyDecimals : Math.min(qtyDecimals, 3);
  // What each row shows: base size and its running total, or price × size.
  const shown = (side: BookLevel[]) => {
    let total = 0;
    return side.map((level) => {
      const value = amount ? level.p * level.q : level.q;
      total += value;
      return { level, value, total };
    });
  };
  const askRows = shown(asks);
  const bidRows = shown(bids);
  const maxCum = Math.max(bidRows[bidRows.length - 1]?.total ?? 0, askRows[askRows.length - 1]?.total ?? 0) || 1;
  const bestBid = bids[0];
  const bestAsk = asks[0];
  const synced = !!book?.synced && state?.status === "live";
  const spread = bestBid && bestAsk ? bestAsk.p - bestBid.p : undefined;
  const mid = bestBid && bestAsk ? (bestAsk.p + bestBid.p) / 2 : undefined;
  const chip = bookChip(state);
  // Levels holding at least 20,000 (dollar quotes) stand out.
  const levelFloor = largeLevelFloor(splitSymbol(market.symbol)[1]);
  // Levels worth under 30 (dust: often 0.0001 BTC quotes) recede, still in place and in the totals.
  const dust = dustLevelCeiling(splitSymbol(market.symbol)[1]);
  const levelClass = (level: BookLevel) => {
    const notional = level.p * level.q;
    if (levelFloor !== undefined && notional >= levelFloor) return `${styles.bookRow} ${styles.largeLevel}`;
    if (dust !== undefined && notional < dust) return `${styles.bookRow} ${styles.dustLevel}`;
    return styles.bookRow;
  };

  const row = ({ level, value, total }: { level: BookLevel; value: number; total: number }, side: "bid" | "ask") => (
    <div
      key={level.price}
      className={levelClass(level)}
    >
      <div
        className={`${styles.bar} ${side === "bid" ? styles.barBid : styles.barAsk}`}
        style={{ width: `${(total / maxCum) * 100}%` }}
      />
      <span className={side === "bid" ? "up" : "down"}>{fmt(level.p, priceDecimals)}</span>
      <span>{fmt(value, qtyDecimals)}</span>
      <span className="muted">{fmt(total, totalDecimals)}</span>
    </div>
  );

  return (
    <section
      aria-label="Order book"
      className={`${styles.panel} ${styles.book}`}
      data-topic={market.depth}
      data-version={state?.version}
    >
      <div className={styles.head}>
        <h2 className={styles.title}>
          Order book<small>{market.symbol}</small>
        </h2>
        {market.depth && <span className={`${styles.chip} ${chip.className}`}>{chip.label}</span>}
      </div>
      {!market.depth ? (
        <p className={styles.placeholder}>No depth topic is published for {market.symbol} on {market.venue}.</p>
      ) : state?.status === "error" ? (
        <p className={styles.placeholder}>{state.error}</p>
      ) : (
        <>
          <div className={styles.bookCols}>
            <span>Price</span>
            <SizeUnitToggle symbol={market.symbol} />
            <span>Total</span>
          </div>
          <div className={styles.ladder}>
            <div className={synced ? undefined : styles.unsynced}>
              {[...askRows].reverse().map((r) => row(r, "ask"))}
              <div className={styles.spread}>
                <span className={styles.mid}>{fmt(mid, priceDecimals + 1)}</span>
                <span className="muted mono" style={{ fontSize: 11 }}>
                  spread {fmt(spread, priceDecimals)}
                  {spread !== undefined && mid ? ` · ${fmt((spread / mid) * 1e4, 3)} bp` : ""}
                </span>
              </div>
              {bidRows.map((r) => row(r, "bid"))}
            </div>
            {!synced && <div className={styles.overlay}>{state?.status === "stale" ? "RESYNCING" : "WAITING FOR SNAPSHOT"}</div>}
          </div>
          <p className={`${styles.note} mono`}>
            {levelFloor !== undefined && (
              <>
                <b className={styles.largeLevelKey}>Bold</b> ≥ {fmt(levelFloor, 0)}
                {dust !== undefined && <> · dim &lt; {fmt(dust, 0)}</>} {splitSymbol(market.symbol)[1]} ·{" "}
              </>
            )}
            update_id {book?.updateId ? fmt(book.updateId, 0) : "—"} · {now !== null && state?.lastAt ? `${age(now - state.lastAt)} ago` : "—"}
          </p>
        </>
      )}
    </section>
  );
}
