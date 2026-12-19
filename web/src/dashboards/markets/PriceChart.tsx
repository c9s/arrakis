"use client";

import {
  CandlestickSeries,
  ColorType,
  createChart,
  CrosshairMode,
  HistogramSeries,
  type CandlestickData,
  type HistogramData,
  type IChartApi,
  type ISeriesApi,
  type UTCTimestamp,
} from "lightweight-charts";
import { useEffect, useRef, useState } from "react";

import { compact, fmt, pct } from "@/lib/format";
import type { KLine } from "@/lib/marketdata/protocol";
import { useTopic } from "@/lib/marketdata/react";

import { klineDecimals, quoteFromTicker, type Market } from "./markets";
import styles from "./markets.module.css";

const UP = "#3fd68f";
const DOWN = "#ff6b6b";

interface Props {
  market: Market;
  topic?: string;
  interval?: string;
  onInterval: (interval: string) => void;
}

interface Chart {
  chart: IChartApi;
  candles: ISeriesApi<"Candlestick">;
  volume: ISeriesApi<"Histogram">;
}

/** What the chart was last given, so an update only redraws what changed. */
interface Drawn {
  topic?: string;
  epoch: number;
  lastStart: number;
  decimals: number;
}

const time = (k: KLine) => (k.start_time / 1000) as UTCTimestamp;

function candle(k: KLine): CandlestickData<UTCTimestamp> {
  return { time: time(k), open: Number(k.open), high: Number(k.high), low: Number(k.low), close: Number(k.close) };
}

function bar(k: KLine): HistogramData<UTCTimestamp> {
  const up = Number(k.close) >= Number(k.open);
  return { time: time(k), value: Number(k.volume), color: up ? "rgba(63,214,143,0.35)" : "rgba(255,107,107,0.35)" };
}

export function PriceChart({ market, topic, interval, onInterval }: Props) {
  const state = useTopic(topic);
  const tickerState = useTopic(market.ticker);
  const series = state?.klines;
  const host = useRef<HTMLDivElement>(null);
  const chart = useRef<Chart | null>(null);
  const drawn = useRef<Drawn>({ epoch: -1, lastStart: 0, decimals: -1 });
  const [hoverTime, setHoverTime] = useState<number | null>(null);

  // The chart itself, once.
  useEffect(() => {
    const el = host.current;
    if (!el) return;
    const css = getComputedStyle(document.documentElement);
    const c = createChart(el, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: css.getPropertyValue("--muted").trim() || "#8d98a8",
        fontFamily: getComputedStyle(document.body).getPropertyValue("--font-mono") || "monospace",
        fontSize: 11,
      },
      grid: { vertLines: { color: "#161d26" }, horzLines: { color: "#161d26" } },
      crosshair: { mode: CrosshairMode.Normal },
      rightPriceScale: { borderColor: "#1e2631" },
      timeScale: { borderColor: "#1e2631", timeVisible: true, secondsVisible: false, rightOffset: 4 },
      localization: { locale: "en-US", priceFormatter: (p: number) => fmt(p, drawn.current.decimals < 0 ? 2 : drawn.current.decimals) },
    });
    const candles = c.addSeries(CandlestickSeries, {
      upColor: UP,
      downColor: DOWN,
      wickUpColor: UP,
      wickDownColor: DOWN,
      borderVisible: false,
    });
    candles.priceScale().applyOptions({ scaleMargins: { top: 0.08, bottom: 0.24 } });
    const volume = c.addSeries(HistogramSeries, { priceScaleId: "", priceFormat: { type: "volume" }, lastValueVisible: false, priceLineVisible: false });
    volume.priceScale().applyOptions({ scaleMargins: { top: 0.8, bottom: 0 } });
    c.subscribeCrosshairMove((param) => setHoverTime(typeof param.time === "number" ? param.time * 1000 : null));
    chart.current = { chart: c, candles, volume };
    drawn.current = { epoch: -1, lastStart: 0, decimals: -1 };
    return () => {
      c.remove();
      chart.current = null;
    };
  }, []);

  // Feed it: everything on a new topic or rewritten history, else only the newest klines.
  const version = state?.version;
  useEffect(() => {
    const c = chart.current;
    if (!c) return;
    const list = series?.list ?? [];
    const d = drawn.current;
    const decimals = klineDecimals(list);
    if (decimals !== d.decimals) {
      c.candles.applyOptions({ priceFormat: { type: "price", precision: decimals, minMove: 10 ** -decimals } });
      d.decimals = decimals;
    }
    if (d.topic !== topic || d.epoch !== (series?.epoch ?? -1)) {
      c.candles.setData(list.map(candle));
      c.volume.setData(list.map(bar));
      if (d.topic !== topic) c.chart.timeScale().scrollToRealTime();
      d.topic = topic;
      d.epoch = series?.epoch ?? -1;
      d.lastStart = list[list.length - 1]?.start_time ?? 0;
      return;
    }
    let from = list.length;
    while (from > 0 && list[from - 1]!.start_time >= d.lastStart) from--;
    for (const k of list.slice(from)) {
      c.candles.update(candle(k));
      c.volume.update(bar(k));
    }
    d.lastStart = list[list.length - 1]?.start_time ?? d.lastStart;
  }, [topic, series, version]);

  const list = series?.list ?? [];
  const last = list[list.length - 1];
  const shown = (hoverTime !== null && list.find((k) => k.start_time === hoverTime)) || last;
  const decimals = klineDecimals(list);
  const before = list[list.length - 2];
  const tone = last ? (Number(last.close) >= Number(before?.close ?? last.open) ? "up" : "down") : "";
  const ticker = tickerState?.ticker;
  const day = quoteFromTicker(ticker);
  const dayTone = day?.change === undefined ? "" : day.change > 0 ? "up" : day.change < 0 ? "down" : "";

  return (
    <section aria-label="Price chart" className={`${styles.panel} ${styles.chart}`}>
      <div className={styles.chartHead}>
        <h2 className={styles.symbol}>{market.symbol}</h2>
        <span className="muted mono" style={{ fontSize: 11 }}>{topic ?? market.venue}</span>
        <span className={`${styles.lastPrice} ${tone}`}>{last ? fmt(Number(last.close), decimals) : "—"}</span>
        {ticker && day && (
          <span className={styles.day} aria-label="24 hour change, high and low">
            <span className={dayTone}>
              <span className="muted">24h </span>
              {pct(day.change)}
            </span>
            <span><span className="muted">H </span>{fmt(Number(ticker.high), day.decimals)}</span>
            <span><span className="muted">L </span>{fmt(Number(ticker.low), day.decimals)}</span>
          </span>
        )}
        {market.klines.length > 0 && (
          <div role="group" aria-label="Interval" className={styles.intervals}>
            {market.klines.map((k) => (
              <button
                key={k.interval}
                type="button"
                className={styles.intervalButton}
                aria-pressed={k.interval === interval}
                onClick={() => onInterval(k.interval)}
              >
                {k.interval}
              </button>
            ))}
          </div>
        )}
      </div>
      <div className={`${styles.ohlc} mono`}>
        {shown ? (
          <>
            <span><span className="muted">O </span>{fmt(Number(shown.open), decimals)}</span>
            <span><span className="muted">H </span>{fmt(Number(shown.high), decimals)}</span>
            <span><span className="muted">L </span>{fmt(Number(shown.low), decimals)}</span>
            <span><span className="muted">C </span>{fmt(Number(shown.close), decimals)}</span>
            <span><span className="muted">Vol </span>{compact(Number(shown.volume))}</span>
            <span><span className="muted">Trades </span>{fmt(shown.trade_count, 0)}</span>
            <span className={shown.closed ? "muted" : "accent"}>{shown.closed ? "closed" : "● forming"}</span>
          </>
        ) : (
          <span className="muted">
            {!topic ? "No kline topic is published for this market." : state?.status === "error" ? state.error : "Waiting for the kline snapshot…"}
          </span>
        )}
      </div>
      <div className={styles.canvas}>
        <div ref={host} className={styles.canvasInner} />
      </div>
    </section>
  );
}
