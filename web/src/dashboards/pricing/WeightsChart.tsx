"use client";

import { useState } from "react";

import type { History } from "@/lib/pricing/history";

import type { SourceInfo } from "./pricing";
import styles from "./pricing.module.css";

const W = 600;
const H = 100;

/**
 * Each source's share of the index over time, stacked to 100%; a source
 * that drops out (outlier, no book) leaves a hole the others fill.
 */
export function WeightsChart({ history, sources }: { history: History; sources: SourceInfo[] }) {
  const [hover, setHover] = useState<number | null>(null);
  const base = history.get("index");
  if (!base || base.t.length < 2) return <div className={styles.placeholder}>Collecting…</div>;

  // At most ~300 columns: the chart is a few hundred pixels wide.
  const step = Math.ceil(base.t.length / 300);
  const t = base.t.filter((_, k) => k % step === 0 || k === base.t.length - 1);
  // Each source's weight per second of the index series.
  const weights = sources.map((s) => {
    const series = history.get(`w:${s.topic}`);
    const at = new Map<number, number>();
    if (series) series.t.forEach((sec, k) => at.set(sec, series.v[k]!));
    return t.map((sec) => at.get(sec) ?? 0);
  });
  const totals = t.map((_, k) => weights.reduce((sum, w) => sum + w[k]!, 0));
  const t0 = t[0]!;
  const span = t[t.length - 1]! - t0 || 1;
  const x = (k: number) => ((t[k]! - t0) / span) * W;

  // Cumulative tops, bottom-up in source order.
  const tops: number[][] = [];
  const running = t.map(() => 0);
  for (const w of weights) {
    tops.push(
      w.map((v, k) => {
        running[k]! += totals[k] ? v / totals[k]! : 0;
        return running[k]!;
      }),
    );
  }
  const yOf = (share: number) => H - share * H;
  const areas = tops.map((top, i) => {
    const below = i === 0 ? t.map(() => 0) : tops[i - 1]!;
    const up = top.map((v, k) => `${x(k).toFixed(1)},${yOf(v).toFixed(1)}`);
    const down = below.map((v, k) => `${x(k).toFixed(1)},${yOf(v).toFixed(1)}`).reverse();
    return `M${up.join("L")}L${down.join("L")}Z`;
  });
  const k = hover ?? t.length - 1;

  return (
    <div className={styles.weights}>
      <svg
        viewBox={`0 0 ${W} ${H}`}
        preserveAspectRatio="none"
        role="img"
        aria-label="Source weights over time"
        onPointerMove={(e) => {
          const box = e.currentTarget.getBoundingClientRect();
          const at = t0 + ((e.clientX - box.left) / box.width) * span;
          let lo = 0;
          let hi = t.length - 1;
          while (lo < hi) {
            const mid = (lo + hi) >> 1;
            if (t[mid]! < at) lo = mid + 1;
            else hi = mid;
          }
          setHover(lo);
        }}
        onPointerLeave={() => setHover(null)}
      >
        {areas.map((d, i) => (
          <path
            key={sources[i]!.topic}
            d={d}
            fill={sources[i]!.color}
            fillOpacity={sources[i]!.converted ? 0.55 : 0.85}
            stroke="var(--panel)"
            strokeWidth="2"
            vectorEffect="non-scaling-stroke"
          />
        ))}
        {hover !== null && (
          <line x1={x(k)} x2={x(k)} y1={0} y2={H} stroke="var(--text)" strokeWidth="1" vectorEffect="non-scaling-stroke" />
        )}
      </svg>
      <ul className={styles.legend} aria-label="Weights">
        {sources.map((s, i) => (
          <li key={s.topic}>
            <span
              className={s.converted ? `${styles.swatch} ${styles.swatchDashed}` : styles.swatch}
              style={{ color: s.color }}
              aria-hidden="true"
            />
            <span className={styles.legendLabel}>{s.label}</span>
            <span className="mono">{totals[k] ? `${((weights[i]![k]! / totals[k]!) * 100).toFixed(1)}%` : "—"}</span>
          </li>
        ))}
        <li className="muted mono">
          {hover === null ? "latest" : `${new Date(t[k]! * 1000).toISOString().slice(11, 19)} UTC`}
        </li>
      </ul>
    </div>
  );
}
