"use client";

import { compact } from "@/lib/format";
import type { BookLevel } from "@/lib/marketdata/book";
import { useTopic } from "@/lib/marketdata/react";

import type { Market } from "./markets";
import styles from "./markets.module.css";

/** How far from the mid the chart reaches, as a fraction of it. */
const RANGE = 0.005;
const W = 400;
const H = 120;

/** A cumulative step line from the mid outwards, closed down to the axis. */
function area(levels: BookLevel[], mid: number, maxCum: number, dir: 1 | -1): string {
  const x = (p: number) => W / 2 + (dir * Math.min(Math.abs(p - mid), mid * RANGE) * (W / 2)) / (mid * RANGE);
  const y = (q: number) => H - (q / maxCum) * (H - 8);
  let d = `M${W / 2} ${H}`;
  let cum = 0;
  for (const l of levels) {
    d += `H${x(l.p).toFixed(1)}`;
    cum = l.cumulative;
    d += `V${y(cum).toFixed(1)}`;
  }
  return `${d}H${dir === 1 ? W : 0}V${H}Z`;
}

export function DepthChart({ market }: { market: Market }) {
  const state = useTopic(market.depth);
  const book = state?.book;
  const mid = book?.mid();
  const sides = book?.sides();
  const within = (l: BookLevel) => mid !== undefined && Math.abs(l.p - mid) <= mid * RANGE;
  const bids = sides?.bids.filter(within) ?? [];
  const asks = sides?.asks.filter(within) ?? [];
  const bidTotal = bids[bids.length - 1]?.cumulative ?? 0;
  const askTotal = asks[asks.length - 1]?.cumulative ?? 0;
  const maxCum = Math.max(bidTotal, askTotal) || 1;
  const base = market.symbol.replace(/(USDT|USDC|USD|BTC|ETH)$/, "") || market.symbol;

  return (
    <section aria-label="Depth chart" className={`${styles.panel} ${styles.card}`}>
      <h2 className={styles.cardTitle}>
        Depth<small>± {RANGE * 100}% of mid</small>
      </h2>
      {mid === undefined ? (
        <p className="muted" style={{ margin: 0, fontSize: 12 }}>
          {market.depth ? "Waiting for a synced book…" : "No depth topic for this market."}
        </p>
      ) : (
        <>
          <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" className={styles.depthSvg} role="img" aria-label={`Bids ${bidTotal} and asks ${askTotal} within ${RANGE * 100}% of the mid`}>
            <path d={`M${W / 2} 0V${H}`} stroke="#2a3544" strokeDasharray="3 3" vectorEffect="non-scaling-stroke" />
            <path d={area(bids, mid, maxCum, -1)} fill="var(--up-bg)" stroke="var(--up)" strokeWidth="1.5" vectorEffect="non-scaling-stroke" />
            <path d={area(asks, mid, maxCum, 1)} fill="var(--down-bg)" stroke="var(--down)" strokeWidth="1.5" vectorEffect="non-scaling-stroke" />
          </svg>
          <div className={`${styles.depthLegend} mono`}>
            <span>bids {compact(bidTotal)} {base}</span>
            <span>asks {compact(askTotal)} {base}</span>
          </div>
        </>
      )}
    </section>
  );
}
