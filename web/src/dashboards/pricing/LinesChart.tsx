"use client";

import {
  ColorType,
  createChart,
  CrosshairMode,
  LineSeries,
  LineStyle,
  type IChartApi,
  type ISeriesApi,
  type UTCTimestamp,
} from "lightweight-charts";
import { useEffect, useRef, useState } from "react";

import type { Series } from "@/lib/pricing/history";

import styles from "./pricing.module.css";

export interface Line {
  id: string;
  label: string;
  color: string;
  dashed?: boolean;
  series: Series | undefined;
}

interface Props {
  lines: Line[];
  /** Changes whenever any series has new points. */
  version: number;
  format: (value: number) => string;
  /** A horizontal reference line (e.g. 0 bps). */
  baseline?: number;
  height?: number;
  label: string;
}

interface Drawn {
  api: ISeriesApi<"Line">;
  length: number;
  first: number;
}

/** The value at second `t`, or the last one before it. */
function valueAt(s: Series | undefined, t: number): number | undefined {
  if (!s || s.t.length === 0 || s.t[0]! > t) return undefined;
  let lo = 0;
  let hi = s.t.length - 1;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (s.t[mid]! <= t) lo = mid;
    else hi = mid - 1;
  }
  return s.v[lo];
}

/**
 * Several lines on one scale over time (one point a second), with a legend
 * that reads the hovered second (or the latest). Only new points are drawn
 * on each update.
 */
export function LinesChart({ lines, version, format, baseline, height = 260, label }: Props) {
  const host = useRef<HTMLDivElement>(null);
  const chart = useRef<IChartApi | null>(null);
  const drawn = useRef(new Map<string, Drawn>());
  const formatRef = useRef(format);
  formatRef.current = format;
  const [hover, setHover] = useState<number | null>(null);

  useEffect(() => {
    const el = host.current;
    if (!el) return;
    const css = getComputedStyle(document.documentElement);
    const muted = css.getPropertyValue("--muted").trim() || "#8d98a8";
    const grid = css.getPropertyValue("--grid").trim() || "#18202a";
    const c = createChart(el, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: muted,
        fontFamily: getComputedStyle(document.body).getPropertyValue("--font-mono") || "monospace",
        fontSize: 11,
        attributionLogo: false,
      },
      grid: { vertLines: { color: grid }, horzLines: { color: grid } },
      rightPriceScale: { borderVisible: false },
      timeScale: { borderVisible: false, timeVisible: true, secondsVisible: true },
      crosshair: { mode: CrosshairMode.Normal },
      // The whole history always fits: no scrolling or zooming away from it.
      handleScroll: false,
      handleScale: false,
      localization: { priceFormatter: (v: number) => formatRef.current(v) },
    });
    c.subscribeCrosshairMove((param) => setHover(param.time === undefined ? null : (param.time as number)));
    chart.current = c;
    const map = drawn.current;
    return () => {
      map.clear();
      chart.current = null;
      c.remove();
    };
  }, []);

  useEffect(() => {
    const c = chart.current;
    if (!c) return;
    const map = drawn.current;
    const ids = new Set(lines.map((l) => l.id));
    for (const [id, d] of map) {
      if (!ids.has(id)) {
        c.removeSeries(d.api);
        map.delete(id);
      }
    }
    lines.forEach((line, i) => {
      let d = map.get(line.id);
      if (!d) {
        const api = c.addSeries(LineSeries, {
          color: line.color,
          lineWidth: 2,
          lineStyle: line.dashed ? LineStyle.Dashed : LineStyle.Solid,
          priceLineVisible: false,
          lastValueVisible: false,
          crosshairMarkerRadius: 4,
        });
        if (i === 0 && baseline !== undefined) {
          api.createPriceLine({ price: baseline, color: "#3a4554", lineWidth: 1, lineStyle: LineStyle.Solid, axisLabelVisible: false });
        }
        d = { api, length: 0, first: -1 };
        map.set(line.id, d);
      }
      const s = line.series;
      if (!s || s.t.length === 0) {
        if (d.length) d.api.setData([]);
        d.length = 0;
        return;
      }
      // Trimmed at the front, or nothing drawn yet: draw it all.
      if (d.length === 0 || s.t[0] !== d.first || s.t.length < d.length) {
        d.api.setData(s.t.map((t, k) => ({ time: t as UTCTimestamp, value: s.v[k]! })));
      } else {
        // The last drawn point may have changed within its second.
        for (let k = d.length - 1; k < s.t.length; k++) d.api.update({ time: s.t[k]! as UTCTimestamp, value: s.v[k]! });
      }
      d.length = s.t.length;
      d.first = s.t[0]!;
    });
    c.timeScale().fitContent();
  }, [lines, version, baseline]);

  const legend = lines.map((line) => {
    const s = line.series;
    const v = hover === null ? s?.v[s.v.length - 1] : valueAt(s, hover);
    return { line, value: v };
  });

  return (
    <div className={styles.chartBox}>
      <ul className={styles.legend} aria-label={`${label} legend`}>
        {legend.map(({ line, value }) => (
          <li key={line.id}>
            <span
              className={line.dashed ? `${styles.swatch} ${styles.swatchDashed}` : styles.swatch}
              style={{ color: line.color }}
              aria-hidden="true"
            />
            <span className={styles.legendLabel}>{line.label}</span>
            <span className="mono">{value === undefined ? "—" : format(value)}</span>
          </li>
        ))}
        {hover !== null && <li className="muted mono">{new Date(hover * 1000).toISOString().slice(11, 19)} UTC</li>}
      </ul>
      <div ref={host} className={styles.chart} style={{ height }} role="img" aria-label={label} />
    </div>
  );
}
