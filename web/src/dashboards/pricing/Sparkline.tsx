"use client";

import { useState } from "react";

import type { Series } from "@/lib/pricing/history";

import styles from "./pricing.module.css";

const W = 240;
const H = 48;

/** A small line of the last `seconds`, hoverable; one series, so no legend. */
export function Sparkline({
  series,
  seconds = 900,
  format,
  label,
}: {
  series: Series | undefined;
  seconds?: number;
  format: (v: number) => string;
  label: string;
}) {
  const [hover, setHover] = useState<number | null>(null);
  if (!series || series.t.length < 2) {
    return <div className={styles.sparkEmpty}>Collecting…</div>;
  }
  const end = series.t[series.t.length - 1]!;
  let from = series.t.findIndex((t) => t >= end - seconds);
  if (from < 0) from = 0;
  const t = series.t.slice(from);
  const v = series.v.slice(from);
  const lo = Math.min(...v);
  const hi = Math.max(...v);
  const span = hi - lo || 1;
  const t0 = t[0]!;
  const tSpan = end - t0 || 1;
  const x = (k: number) => ((t[k]! - t0) / tSpan) * W;
  const y = (k: number) => H - 3 - ((v[k]! - lo) / span) * (H - 6);
  const points = t.map((_, k) => `${x(k).toFixed(1)},${y(k).toFixed(1)}`).join(" ");
  const k = hover ?? t.length - 1;

  return (
    <div className={styles.spark}>
      <svg
        viewBox={`0 0 ${W} ${H}`}
        preserveAspectRatio="none"
        role="img"
        aria-label={`${label}, last ${Math.round(tSpan / 60)} min`}
        onPointerMove={(e) => {
          const box = e.currentTarget.getBoundingClientRect();
          const at = t0 + ((e.clientX - box.left) / box.width) * tSpan;
          let best = 0;
          for (let i = 1; i < t.length; i++) if (Math.abs(t[i]! - at) < Math.abs(t[best]! - at)) best = i;
          setHover(best);
        }}
        onPointerLeave={() => setHover(null)}
      >
        <polyline points={points} fill="none" stroke="var(--accent)" strokeWidth="2" vectorEffect="non-scaling-stroke" />
        {hover !== null && (
          <line x1={x(k)} x2={x(k)} y1={0} y2={H} stroke="var(--muted)" strokeWidth="1" vectorEffect="non-scaling-stroke" />
        )}
      </svg>
      {hover !== null && (
        <span className={`${styles.sparkTip} mono`}>
          {format(v[k]!)} <span className="muted">{new Date(t[k]! * 1000).toISOString().slice(11, 19)}</span>
        </span>
      )}
    </div>
  );
}
