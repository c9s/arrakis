"use client";

import { useEffect, useRef, useState } from "react";

import { decimalsForMagnitude, fmt, utcTime } from "@/lib/format";
import { useClient, useRetain } from "@/lib/marketdata/react";
import type { TopicState } from "@/lib/marketdata/client";
import { amountDecimals, splitSymbol } from "@/lib/symbols";

import { LiquidityStore, LiquidityView, RANGES, rowPrices, sampleBook, SPANS, TICK_MS, UNKNOWN, type Scale } from "./liquidity";
import styles from "./liquidity.module.css";
import { LiquidityScene, type Hit } from "./scene";

export interface WaveProps {
  symbol: string;
  depth: string;
  trades?: string;
  range: (typeof RANGES)[number];
  span: (typeof SPANS)[number];
  scale: Scale;
  paused: boolean;
  /** Changes to put the camera back. */
  cameraReset: number;
}

/** The picture runs this far behind, so a column is always sampled before it is due and the slide never waits. */
const DELAY_MS = 80;

/** Wall clock that never steps back, so columns stay in order. */
const clock = () => performance.timeOrigin + performance.now();

/**
 * Calls `run` every `ms`, in background tabs too: the browser slows a page's
 * own timers to one a second there, but not a worker's. Returns its end.
 */
function steadyTimer(ms: number, run: () => void): () => void {
  try {
    const url = URL.createObjectURL(new Blob([`setInterval(() => postMessage(0), ${ms})`], { type: "text/javascript" }));
    const worker = new Worker(url);
    worker.onmessage = run;
    return () => {
      worker.terminate();
      URL.revokeObjectURL(url);
    };
  } catch {
    const timer = setInterval(run, ms);
    return () => clearInterval(timer);
  }
}

/** One market's wave. Mount it with a `key` per market: its recording starts when it mounts. */
export default function LiquidityWave(props: WaveProps) {
  const { symbol, depth, trades, range, span, scale, paused, cameraReset } = props;
  const client = useClient();
  useRetain(trades ? [depth, trades] : [depth]);
  const canvas = useRef<HTMLCanvasElement>(null);
  const overlay = useRef<HTMLDivElement>(null);
  const tip = useRef<HTMLDivElement>(null);
  const stats = useRef<HTMLDivElement>(null);
  const store = useRef<LiquidityStore>(null);
  store.current ??= new LiquidityStore();
  const scene = useRef<LiquidityScene>(null);
  const view = useRef<LiquidityView>(null);
  const frozenAt = useRef<number>(null);
  const [failed, setFailed] = useState<string>();
  const [, quote] = splitSymbol(symbol);

  // Recording: independent of drawing, so it goes on while paused or hidden.
  useEffect(() => {
    const s = store.current!;
    const scratch = new Float32Array(800);
    let tape: TopicState | undefined;
    let seen = 0;
    return steadyTimer(TICK_MS / 5, () => {
      const t = trades ? client.state(trades) : undefined;
      if (t !== tape) {
        tape = t;
        seen = t?.trades?.pushed ?? 0;
      }
      const pushed = t?.trades?.pushed ?? 0;
      if (pushed > seen) s.trade(t!.trades!.recent(pushed - seen));
      seen = pushed;
      s.record(clock(), () => {
        const state = client.state(depth);
        return state?.book && state.status === "live" ? sampleBook(state.book, scratch) : undefined;
      }, t?.status === "live");
    });
  }, [client, depth, trades]);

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
    v.update(store.current!);
    view.current = v;
    scene.current?.setView(v, span.seconds);
  }, [range, span]);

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
      return [`${hit.side === "ask" ? "Ask" : "Bid"} ${fmt(low, d)} – ${fmt(high, d)}`, amount(hit.amount), `${time}, ${distance}`];
    };

    const draw = () => {
      frame = requestAnimationFrame(draw);
      const s = scene.current;
      const v = view.current;
      if (!s || !v) return;
      const { last, version } = store.current!;
      if (frozenAt.current === null && version !== uploaded) {
        // The newest column also changes between ticks, as trades arrive.
        v.update(store.current!);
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
      if (stats.current && at - told > 250) {
        told = at;
        const totals = v.totals();
        const set = (name: string, text: string) => {
          const e = stats.current!.querySelector(`[data-stat="${name}"]`);
          if (e && e.textContent !== text) e.textContent = text;
        };
        set("mid", totals ? fmt(totals.mid, decimalsForMagnitude(totals.mid)) : "—");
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
  }, [quote]);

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
        {trades ? (
          <>
            <li><i className={styles.buy} />Taker buys</li>
            <li><i className={styles.sell} />Taker sells</li>
          </>
        ) : (
          <li>No trades published for this market</li>
        )}
        <li><i className={styles.unknown} />No data</li>
        <li className={styles.note}>Orders and trades have separate height scales. History starts when the market is opened.</li>
      </ul>
    </>
  );
}
