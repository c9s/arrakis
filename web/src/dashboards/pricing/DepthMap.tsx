"use client";

import { useState } from "react";

import { compact, signed } from "@/lib/format";

import { cumulativeDepth } from "./execution";
import type { Venue } from "./ExecutionPage";
import { niceTicks } from "./ImpactChart";
import styles from "./pricing.module.css";

const W = 600;
const H = 240;
const STEPS = 100;
const BAND = 0.01;
const PAD = { left: 8, right: 52, top: 10, bottom: 22 };

/**
 * Cumulative USD on each side of the index out to ±1%, stacked by venue:
 * bids to the left, asks to the right. How much a market order of any
 * size would find, and where.
 */
export function DepthMap({ venues, index, usdtPerUsd }: { venues: Venue[]; index: number; usdtPerUsd: number }) {
  const [hover, setHover] = useState<number | null>(null);
  const live = venues.filter((v) => v.input);
  if (!live.length) return <div className={styles.placeholder}>Waiting for books…</div>;
  const depths = live.map((v) => cumulativeDepth(v.input!, index, BAND, STEPS, usdtPerUsd));
  // Stacked totals per step.
  const stack = (side: "bids" | "asks") => {
    const running = new Array<number>(STEPS).fill(0);
    return depths.map((d) => d[side].map((v, k) => (running[k]! += v)));
  };
  const bidTops = stack("bids");
  const askTops = stack("asks");
  const max = Math.max(1, bidTops.at(-1)!.at(-1)!, askTops.at(-1)!.at(-1)!);
  const plotW = W - PAD.left - PAD.right;
  const mid = PAD.left + plotW / 2;
  // Step k on the bid side ends at mid - (k+1)/STEPS of the half width.
  const xb = (k: number) => mid - ((k + 1) / STEPS) * (plotW / 2);
  const xa = (k: number) => mid + ((k + 1) / STEPS) * (plotW / 2);
  const y = (v: number) => PAD.top + (1 - v / max) * (H - PAD.top - PAD.bottom);
  const area = (tops: number[][], i: number, xs: (k: number) => number) => {
    const below = i === 0 ? null : tops[i - 1]!;
    const up = tops[i]!.map((v, k) => `${xs(k).toFixed(1)},${y(v).toFixed(1)}`);
    const down = tops[i]!.map((_, k) => `${xs(k).toFixed(1)},${y(below ? below[k]! : 0).toFixed(1)}`).reverse();
    return `M${mid},${y(below ? below[0]! : 0)}L${up.join("L")}L${down.join("L")}Z`;
  };
  const ticks = niceTicks(0, max, 4);
  const pctTicks = [-1, -0.5, 0, 0.5, 1];
  // Hover: a step on one side (negative: bids).
  const hk = hover === null ? null : Math.min(STEPS - 1, Math.abs(hover));
  const hoverSide = hover === null ? null : hover < 0 ? "bids" : "asks";

  return (
    <div className={styles.chartBox}>
      <ul className={styles.legend} aria-label="Venues">
        {live.map((v, i) => {
          const value = hk === null ? depths[i]!.bids.at(-1)! + depths[i]!.asks.at(-1)! : depths[i]![hoverSide!][hk]!;
          return (
            <li key={v.info.topic}>
              <span
                className={v.info.converted ? `${styles.swatch} ${styles.swatchDashed}` : styles.swatch}
                style={{ color: v.info.color }}
                aria-hidden="true"
              />
              <span className={styles.legendLabel}>{v.info.label}</span>
              <span className="mono">${compact(value)}</span>
            </li>
          );
        })}
        <li className="muted mono">
          {hk === null
            ? "both sides, ±1%"
            : `${hoverSide === "bids" ? "bids" : "asks"} to ${signed((hoverSide === "bids" ? -1 : 1) * ((hk + 1) / STEPS) * BAND * 100, 2)}%`}
        </li>
      </ul>
      <svg
        viewBox={`0 0 ${W} ${H}`}
        className={styles.svgChart}
        role="img"
        aria-label="Cumulative depth within 1% of the index, stacked by venue"
        onPointerMove={(e) => {
          const box = e.currentTarget.getBoundingClientRect();
          const px = ((e.clientX - box.left) / box.width) * W;
          const k = Math.round(((px - mid) / (plotW / 2)) * STEPS);
          setHover(Math.max(-STEPS, Math.min(STEPS, k === 0 ? 1 : k)));
        }}
        onPointerLeave={() => setHover(null)}
      >
        {ticks.map((t) => (
          <g key={t}>
            <line x1={PAD.left} x2={W - PAD.right} y1={y(t)} y2={y(t)} className={styles.gridLine} />
            <text x={W - PAD.right + 6} y={y(t) + 3} className={styles.axisText}>
              ${compact(t).replace(".00", "")}
            </text>
          </g>
        ))}
        {pctTicks.map((p) => (
          <text key={p} x={mid + (p / (BAND * 100)) * (plotW / 2)} y={H - 6} textAnchor="middle" className={styles.axisText}>
            {p === 0 ? "index" : `${signed(p, 1)}%`}
          </text>
        ))}
        {live.map((v, i) => (
          <g key={v.info.topic}>
            <path d={area(bidTops, i, xb)} fill={v.info.color} fillOpacity={v.info.converted ? 0.55 : 0.85} stroke="var(--panel)" strokeWidth="1" />
            <path d={area(askTops, i, xa)} fill={v.info.color} fillOpacity={v.info.converted ? 0.55 : 0.85} stroke="var(--panel)" strokeWidth="1" />
          </g>
        ))}
        <line x1={mid} x2={mid} y1={PAD.top} y2={H - PAD.bottom} className={styles.axisZero} />
        {hk !== null && (
          <line
            x1={hoverSide === "bids" ? xb(hk) : xa(hk)}
            x2={hoverSide === "bids" ? xb(hk) : xa(hk)}
            y1={PAD.top}
            y2={H - PAD.bottom}
            className={styles.hoverLine}
          />
        )}
      </svg>
    </div>
  );
}
