"use client";

import { useEffect, useRef, useState } from "react";

import { decimalsForMagnitude, fmt, utcTime } from "@/lib/format";
import { amountDecimals, splitSymbol } from "@/lib/symbols";

import { type BarMode, type LiquidityStore, LiquidityView, type RANGES, rowPrices, type SPANS, TICK_MS, UNKNOWN, type Scale } from "./liquidity";
import styles from "./liquidity.module.css";
import { clock, DELAY_MS } from "./recorder";
import { LiquidityScene, type Hit } from "./scene";

export interface WaveProps {
  symbol: string;
  store: LiquidityStore;
  hasTrades: boolean;
  range: (typeof RANGES)[number];
  span: (typeof SPANS)[number];
  scale: Scale;
  bars: BarMode;
  paused: boolean;
  /** Changes to put the camera back. */
  cameraReset: number;
}

const decimalsOf = (price: number) => String(price).split(".")[1]?.length ?? 0;

/** One market's wave. It draws what `useRecording` records. */
export default function LiquidityWave(props: WaveProps) {
  const { symbol, store, hasTrades, range, span, scale, bars, paused, cameraReset } = props;
  const canvas = useRef<HTMLCanvasElement>(null);
  const overlay = useRef<HTMLDivElement>(null);
  const tip = useRef<HTMLDivElement>(null);
  const stats = useRef<HTMLDivElement>(null);
  const scene = useRef<LiquidityScene>(null);
  const view = useRef<LiquidityView>(null);
  const frozenAt = useRef<number>(null);
  const [failed, setFailed] = useState<string>();
  const [, quote] = splitSymbol(symbol);

  // The scene lives as long as the canvas.
  useEffect(() => {
    const element = canvas.current!;
    let s: LiquidityScene;
    try {
      s = new LiquidityScene(element, overlay.current!, window.matchMedia("(pointer: coarse)").matches ? 1.5 : 2);
    } catch {
      setFailed("This page needs WebGL 2, which this browser does not offer or has turned off.");
      return;
    }
    scene.current = s;
    const lost = (e: Event) => {
      e.preventDefault();
      setFailed("The graphics context was lost. Reload the page to draw again.");
    };
    element.addEventListener("webglcontextlost", lost);
    return () => {
      element.removeEventListener("webglcontextlost", lost);
      scene.current = null;
      s.dispose();
    };
  }, []);

  useEffect(() => {
    // Phones draw half the columns and rows.
    const small = window.matchMedia("(max-width: 700px)").matches ? 2 : 1;
    const v = new LiquidityView({
      columns: span.columns / small,
      ticks: span.ticks * small,
      rows: range.rows / small,
      bps: range.bps,
    });
    v.update(store);
    view.current = v;
    scene.current?.setView(v, span.seconds);
  }, [range, span, store]);

  // After the view above is made: a new one starts per price.
  useEffect(() => {
    view.current?.setMode(bars);
    scene.current?.refit();
  }, [bars, range, span, store]);

  useEffect(() => scene.current?.setScale(scale), [scale]);
  useEffect(() => scene.current?.resetCamera(), [cameraReset]);
  useEffect(() => {
    frozenAt.current = paused ? clock() - DELAY_MS : null;
  }, [paused]);

  // Drawing.
  useEffect(() => {
    const element = canvas.current!;
    const still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    let pointer: { x: number; y: number } | undefined;
    let drawn = -1;
    let uploaded = -1;
    let told = 0;
    let frame = 0;
    const move = (e: PointerEvent) => {
      pointer = e.buttons ? undefined : { x: e.offsetX, y: e.offsetY };
    };
    const leave = () => (pointer = undefined);
    element.addEventListener("pointermove", move);
    element.addEventListener("pointerdown", move);
    element.addEventListener("pointerleave", leave);

    const amount = (v: number) => `${fmt(v, v >= 1000 ? 0 : amountDecimals(quote))} ${quote ?? ""}`;
    const describe = (hit: Hit, v: LiquidityView): string[] => {
      const slot = v.slot(hit.group);
      const mid = v.mids[slot]!;
      const time = `${utcTime(hit.group * v.columnMs)} UTC`;
      if (hit.kind === "trade") return [`${hit.side === "buy" ? "Buys" : "Sells"} (taker)`, amount(hit.amount), `${time}, ${v.columnMs} ms`];
      const step = v.options.bps / v.options.rows;
      const sign = hit.side === "ask" ? "+" : "−";
      const distance = `${sign}${hit.row * step} to ${sign}${(hit.row + 1) * step} bps`;
      if (hit.amount === UNKNOWN) return [hit.side === "ask" ? "Ask" : "Bid", mid ? "Beyond the published book" : "Book out of sync", `${time}, ${distance}`];
      const [low, high] = rowPrices(hit.side, hit.row, mid, v.options);
      const d = decimalsForMagnitude(mid);
      if (bars === "cumulative") {
        const { rows } = v.options;
        const own = v.amounts[slot * rows * 2 + (hit.side === "ask" ? 0 : rows) + hit.row]!;
        const ask = hit.side === "ask";
        return [
          `${ask ? "Asks up to" : "Bids down to"} ${fmt(ask ? high : low, d)}`,
          amount(hit.amount),
          `${time}, within ${(hit.row + 1) * step} bps; last step ${amount(own)}`,
        ];
      }
      return [`${hit.side === "ask" ? "Ask" : "Bid"} ${fmt(low, d)} – ${fmt(high, d)}`, amount(hit.amount), `${time}, ${distance}`];
    };

    const draw = () => {
      frame = requestAnimationFrame(draw);
      const s = scene.current;
      const v = view.current;
      if (!s || !v) return;
      const { last, version } = store;
      if (frozenAt.current === null && version !== uploaded) {
        // The newest column also changes between ticks, as trades arrive.
        v.update(store);
        s.upload();
        uploaded = version;
        drawn = last;
      }
      const at = frozenAt.current ?? clock() - DELAY_MS;
      const now = still ? Math.max(drawn * TICK_MS, v.newest * v.columnMs + v.columnMs * 0.99) : at;
      const hit = pointer && s.pick(pointer.x, pointer.y);
      s.render(now, hit);

      const box = tip.current;
      if (box) {
        box.hidden = !hit;
        if (hit && pointer) {
          const lines = describe(hit, v);
          for (let i = 0; i < 3; i++) if (box.children[i]!.textContent !== lines[i]) box.children[i]!.textContent = lines[i]!;
          const right = pointer.x > element.clientWidth - 260;
          box.style.transform = `translate(${pointer.x + (right ? -12 : 14)}px, ${pointer.y + 14}px) translateX(${right ? "-100%" : "0"})`;
        }
      }
      // By the running clock, not `at`: a range picked while paused has new numbers too.
      const wall = clock();
      if (stats.current && wall - told > 250) {
        told = wall;
        const totals = v.totals();
        const set = (name: string, text: string) => {
          const e = stats.current!.querySelector(`[data-stat="${name}"]`);
          if (e && e.textContent !== text) e.textContent = text;
        };
        const price = (value: (mid: number) => number, decimals = decimalsForMagnitude(totals?.mid ?? 0)) =>
          totals ? fmt(value(totals.mid), decimals) : "—";
        const last = v.options.rows - 1;
        // Best prices are the market's own: every digit of them.
        const best = totals && v.best;
        const digits = best ? Math.max(decimalsForMagnitude(best.bid), decimalsOf(best.bid), decimalsOf(best.ask)) : 0;
        // One more digit for the mid, which falls between two prices: rounded, it would read as the best ask.
        const mid = price((m) => m, digits + 1);
        set("mid", mid);
        s.setPrices({
          high: price((m) => rowPrices("ask", last, m, v.options)[1]),
          ask: best ? fmt(best.ask, digits) : "—",
          mid,
          bid: best ? fmt(best.bid, digits) : "—",
          low: price((m) => rowPrices("bid", last, m, v.options)[0]),
        });
        set("ask", totals ? amount(totals.ask) : "—");
        set("bid", totals ? amount(totals.bid) : "—");
        set("peak", v.peak ? amount(v.peak) : "—");
        set("trade", v.tradePeak ? amount(v.tradePeak) : "—");
      }
    };
    frame = requestAnimationFrame(draw);
    return () => {
      cancelAnimationFrame(frame);
      element.removeEventListener("pointermove", move);
      element.removeEventListener("pointerdown", move);
      element.removeEventListener("pointerleave", leave);
    };
  }, [bars, quote, store]);

  return (
    <>
      <div className={styles.stats} ref={stats}>
        <span>Mid <b className="mono" data-stat="mid">—</b></span>
        <span><i className={styles.ask} />Asks in range <b className="mono" data-stat="ask">—</b></span>
        <span><i className={styles.bid} />Bids in range <b className="mono" data-stat="bid">—</b></span>
        <span className={styles.gapLeft}>Tallest order bar <b className="mono" data-stat="peak">—</b></span>
        <span>Tallest trade bar <b className="mono" data-stat="trade">—</b></span>
      </div>
      <div className={styles.stage}>
        <canvas
          ref={canvas}
          className={styles.canvas}
          role="img"
          aria-label={`Order book liquidity of ${symbol} over the last ${span.label}, asks behind, bids in front, trades between them. Drag to turn, scroll to zoom.`}
        />
        <div ref={overlay} className={styles.labels} aria-hidden="true" />
        <div ref={tip} className={styles.tip} hidden>
          <div className={styles.tipHead} />
          <div className="mono" />
          <div className={styles.tipFoot} />
        </div>
        {failed && <p className={styles.failed}>{failed}</p>}
      </div>
      <ul className={styles.legend}>
        <li><i className={styles.ask} />Asks</li>
        <li><i className={styles.bid} />Bids</li>
        {hasTrades ? (
          <>
            <li><i className={styles.buy} />Taker buys</li>
            <li><i className={styles.sell} />Taker sells</li>
          </>
        ) : (
          <li>No trades published for this market</li>
        )}
        <li><i className={styles.unknown} />No data</li>
        <li className={styles.note}>{bars === "cumulative" && "Each bar adds up the orders from the mid out to its price. "}Orders and trades have separate height scales. History starts when the market is opened.</li>
      </ul>
    </>
  );
}
