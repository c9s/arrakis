"use client";

import { useState } from "react";

import { signed } from "@/lib/format";

import { CURVE_SIZES, usdShort } from "./execution";
import type { SourceInfo } from "./pricing";
import styles from "./pricing.module.css";

const W = 600;
const H = 240;
const PAD = { left: 8, right: 52, top: 10, bottom: 22 };

/**
 * Cost (bps) against order size on a log scale, one line per venue; a line
 * stops at the last size its book can fill. Hover picks the nearest size.
 */
export function ImpactChart({
  curves,
  selected,
}: {
  curves: { info: SourceInfo; points: (number | undefined)[] }[];
  selected: number;
}) {
  const [hover, setHover] = useState<number | null>(null);
  const values = curves.flatMap((c) => c.points.filter((p): p is number => p !== undefined));
  if (!values.length) return <div className={styles.placeholder}>Waiting for books…</div>;
  const lo = Math.min(0, ...values);
  const hi = Math.max(1, ...values);
  const span = hi - lo || 1;
  const n = CURVE_SIZES.length;
  const lx = (size: number) => Math.log10(size);
  const x0 = lx(CURVE_SIZES[0]);
  const x1 = lx(CURVE_SIZES[n - 1]!);
  const x = (size: number) => PAD.left + ((lx(size) - x0) / (x1 - x0)) * (W - PAD.left - PAD.right);
  const y = (v: number) => PAD.top + (1 - (v - lo) / span) * (H - PAD.top - PAD.bottom);
  const ticks = niceTicks(lo, hi, 4);
  const k = hover;

  return (
    <div className={styles.chartBox}>
      <ul className={styles.legend} aria-label="Venues">
        {curves.map((c) => {
          const v = k === null ? lastDefined(c.points) : c.points[k];
          return (
            <li key={c.info.topic}>
              <span
                className={c.info.converted ? `${styles.swatch} ${styles.swatchDashed}` : styles.swatch}
                style={{ color: c.info.color }}
                aria-hidden="true"
              />
              <span className={styles.legendLabel}>{c.info.label}</span>
              <span className="mono">{v === undefined ? (k === null ? "—" : "too thin") : `${signed(v, 1)} bps`}</span>
            </li>
          );
        })}
        <li className="muted mono">{k === null ? "largest fill" : `at ${usdShort(CURVE_SIZES[k]!)}`}</li>
      </ul>
      <svg
        viewBox={`0 0 ${W} ${H}`}
        className={styles.svgChart}
        role="img"
        aria-label="Cost in bps by order size, per venue"
        onPointerMove={(e) => {
          const box = e.currentTarget.getBoundingClientRect();
          const px = ((e.clientX - box.left) / box.width) * W;
          let best = 0;
          for (let i = 1; i < n; i++) if (Math.abs(x(CURVE_SIZES[i]!) - px) < Math.abs(x(CURVE_SIZES[best]!) - px)) best = i;
          setHover(best);
        }}
        onPointerLeave={() => setHover(null)}
      >
        {ticks.map((t) => (
          <g key={t}>
            <line x1={PAD.left} x2={W - PAD.right} y1={y(t)} y2={y(t)} className={t === 0 ? styles.axisZero : styles.gridLine} />
            <text x={W - PAD.right + 6} y={y(t) + 3} className={styles.axisText}>
              {signed(t, 0)}
            </text>
          </g>
        ))}
        {CURVE_SIZES.map((s, i) => (
          <text
            key={s}
            x={x(s)}
            y={H - 6}
            textAnchor={i === 0 ? "start" : i === n - 1 ? "end" : "middle"}
            className={styles.axisText}
          >
            {usdShort(s)}
          </text>
        ))}
        <line
          x1={x(selected)}
          x2={x(selected)}
          y1={PAD.top}
          y2={H - PAD.bottom}
          className={styles.selectedLine}
        />
        {curves.map((c) => {
          const pts = c.points
            .map((v, i) => (v === undefined ? null : `${x(CURVE_SIZES[i]!).toFixed(1)},${y(v).toFixed(1)}`))
            .filter(Boolean);
          const last = c.points.findLastIndex((v) => v !== undefined);
          return (
            <g key={c.info.topic}>
              <polyline
                points={pts.join(" ")}
                fill="none"
                stroke={c.info.color}
                strokeWidth="2"
                strokeDasharray={c.info.converted ? "5 4" : undefined}
              />
              {last >= 0 && last < n - 1 && (
                <circle cx={x(CURVE_SIZES[last]!)} cy={y(c.points[last]!)} r="4" fill={c.info.color} stroke="var(--panel)" strokeWidth="2" />
              )}
            </g>
          );
        })}
        {k !== null && <line x1={x(CURVE_SIZES[k]!)} x2={x(CURVE_SIZES[k]!)} y1={PAD.top} y2={H - PAD.bottom} className={styles.hoverLine} />}
      </svg>
    </div>
  );
}

function lastDefined(points: (number | undefined)[]): number | undefined {
  for (let i = points.length - 1; i >= 0; i--) if (points[i] !== undefined) return points[i];
  return undefined;
}

/** A few round tick values covering lo..hi. */
export function niceTicks(lo: number, hi: number, count: number): number[] {
  const raw = (hi - lo) / count;
  const mag = 10 ** Math.floor(Math.log10(raw || 1));
  const step = [1, 2, 5, 10].map((m) => m * mag).find((s) => s >= raw) ?? raw;
  const out: number[] = [];
  for (let t = Math.ceil(lo / step) * step; t <= hi + 1e-9; t += step) out.push(Math.round(t / step) * step);
  return out;
}
