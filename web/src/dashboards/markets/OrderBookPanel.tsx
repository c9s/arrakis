"use client";

import { age, decimalsFor, decimalsForMagnitude, fmt } from "@/lib/format";
import type { TopicState } from "@/lib/marketdata/client";
import { useNow, useTopic } from "@/lib/marketdata/react";
import { useSizeUnit } from "@/lib/marketdata/settings";
import { amountDecimals, splitSymbol } from "@/lib/symbols";

import { setBookGroup, useBookGroup } from "./bookGroup";
import { dustLevelCeiling, groupSide, groupSteps, largeLevelFloor, stepDecimals, type BookRow, type Market, type PriceUnit } from "./markets";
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

/** A market's book, in its own quote or, with a `unit`, in another currency. */
export function OrderBookPanel({ market, unit }: { market: Market; unit?: PriceUnit }) {
  const state = useTopic(market.depth);
  const now = useNow(1000);
  const book = state?.book;
  const [base, ownQuote] = splitSymbol(market.symbol);
  const quote = unit ? unit.quote : ownQuote;
  const symbol = quote === ownQuote ? market.symbol : `${base}${quote}`;
  const rate = unit ? unit.rate : 1;
  const priced = <L extends { p: number }>(levels: readonly L[]) => (rate === 1 ? levels : levels.map((l) => ({ ...l, p: l.p * (rate ?? NaN) })));
  const top = book && rate ? book.top(DEPTH) : { bids: [], asks: [] };
  const bids = priced(top.bids);
  const asks = priced(top.asks);
  // A converted price has no tick of its own.
  const priceDecimals = rate === 1 ? decimalsFor([...bids, ...asks].map((l) => l.price)) : decimalsForMagnitude(bids[0]?.p ?? asks[0]?.p ?? 0);
  const amount = useSizeUnit() === "amount";
  const bestBid = bids[0];
  const bestAsk = asks[0];
  const mid = bestBid && bestAsk ? (bestAsk.p + bestBid.p) / 2 : undefined;
  // Grouping: levels merged by a price step (per symbol, shared by Compare's columns).
  const steps = groupSteps(priceDecimals, mid);
  const chosen = useBookGroup(symbol);
  const step = chosen && Math.pow(10, -priceDecimals) < chosen ? chosen : undefined;
  const all = step && book && rate ? book.sides() : undefined;
  const groupedBids = groupSide(all ? priced(all.bids) : bids, "bid", step, DEPTH);
  const groupedAsks = groupSide(all ? priced(all.asks) : asks, "ask", step, DEPTH);
  const rowDecimals = step ? stepDecimals(step) : priceDecimals;
  const baseDecimals = Math.min(decimalsFor([...bids, ...asks].map((l) => l.quantity)), 6);
  const qtyDecimals = amount ? amountDecimals(quote) : baseDecimals;
  const totalDecimals = amount ? qtyDecimals : Math.min(qtyDecimals, 3);
  // What each row shows: base size and its running total, or price × size.
  const shown = (side: BookRow[]) => {
    let total = 0;
    return side.map((row) => {
      const value = amount ? row.notional : row.q;
      total += value;
      return { row, value, total };
    });
  };
  const askRows = shown(groupedAsks);
  const bidRows = shown(groupedBids);
  const maxCum = Math.max(bidRows[bidRows.length - 1]?.total ?? 0, askRows[askRows.length - 1]?.total ?? 0) || 1;
  const synced = !!book?.synced && state?.status === "live";
  const spread = bestBid && bestAsk ? bestAsk.p - bestBid.p : undefined;
  const chip = bookChip(state);
  // Rows holding at least 20,000 dollars stand out.
  const levelFloor = largeLevelFloor(quote, unit?.dollars);
  // Rows worth under 30 (dust: often 0.0001 BTC quotes) recede, still in place and in the totals.
  const dust = dustLevelCeiling(quote, unit?.dollars);
  const rowClass = (row: BookRow) => {
    if (levelFloor !== undefined && row.notional >= levelFloor) return `${styles.bookRow} ${styles.largeLevel}`;
    if (dust !== undefined && row.notional < dust) return `${styles.bookRow} ${styles.dustLevel}`;
    return styles.bookRow;
  };

  const line = ({ row, value, total }: { row: BookRow; value: number; total: number }, side: "bid" | "ask") => (
    <div
      key={row.p}
      className={rowClass(row)}
      title={row.levels > 1 ? `${row.levels} levels` : undefined}
    >
      <div
        className={`${styles.bar} ${side === "bid" ? styles.barBid : styles.barAsk}`}
        style={{ width: `${(total / maxCum) * 100}%` }}
      />
      <span className={side === "bid" ? "up" : "down"}>{fmt(row.p, rowDecimals)}</span>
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
          Order book<small>{market.symbol}{symbol !== market.symbol && ` in ${quote}`}</small>
        </h2>
        <span className={styles.headTools}>
          {market.depth && steps.length > 0 && (
            <select
              className={styles.groupSelect}
              aria-label="Group price levels by"
              title="Group price levels by"
              value={chosen ?? ""}
              onChange={(e) => setBookGroup(symbol, e.target.value ? Number(e.target.value) : undefined)}
            >
              <option value="">Levels</option>
              {[...new Set([...steps, ...(chosen ? [chosen] : [])])]
                .sort((a, b) => a - b)
                .map((s) => (
                  <option key={s} value={s}>
                    {fmt(s, stepDecimals(s))}
                  </option>
                ))}
            </select>
          )}
          {market.depth && <span className={`${styles.chip} ${chip.className}`}>{chip.label}</span>}
        </span>
      </div>
      {!market.depth ? (
        <p className={styles.placeholder}>No depth topic is published for {market.symbol} on {market.venue}.</p>
      ) : state?.status === "error" ? (
        <p className={styles.placeholder}>{state.error}</p>
      ) : rate === undefined ? (
        <p className={styles.placeholder}>No {ownQuote} to {quote} rate right now: its book is not in sync.</p>
      ) : (
        <>
          <div className={styles.bookCols}>
            <span>Price</span>
            <SizeUnitToggle symbol={symbol} />
            <span>Total</span>
          </div>
          <div className={styles.ladder}>
            <div className={synced ? undefined : styles.unsynced}>
              {[...askRows].reverse().map((r) => line(r, "ask"))}
              <div className={styles.spread}>
                <span className={styles.mid}>{fmt(mid, priceDecimals + 1)}</span>
                <span className="muted mono" style={{ fontSize: 11 }}>
                  spread {fmt(spread, priceDecimals)}
                  {spread !== undefined && mid ? ` · ${fmt((spread / mid) * 1e4, 3)} bp` : ""}
                </span>
              </div>
              {bidRows.map((r) => line(r, "bid"))}
            </div>
            {!synced && <div className={styles.overlay}>{state?.status === "stale" ? "RESYNCING" : "WAITING FOR SNAPSHOT"}</div>}
          </div>
          <p className={`${styles.note} mono`}>
            {levelFloor !== undefined && (
              <>
                <b className={styles.largeLevelKey}>Bold</b> ≥ {fmt(levelFloor, 0)}
                {dust !== undefined && <> · dim &lt; {fmt(dust, 0)}</>} {quote} ·{" "}
              </>
            )}
            update_id {book?.updateId ? fmt(book.updateId, 0) : "—"} · {now !== null && state?.lastAt ? `${age(now - state.lastAt)} ago` : "—"}
          </p>
        </>
      )}
    </section>
  );
}
