"use client";

import { useEffect, useRef, useState } from "react";

import { fmt, utcTime } from "@/lib/format";
import { amountDecimals, splitSymbol } from "@/lib/symbols";

import { HEAT_COLORS, HeatRenderer, RAMP_CSS } from "./heat.gl";
import { binPrices, Circles, COLUMN_MS, COLUMNS, type HeatStore, lod, niceStep, profile, type Profile, timeStep } from "./heatmap";
import { NOTHING, UNKNOWN } from "./liquidity";
import styles from "./liquidity.module.css";
import { clock, DELAY_MS } from "./recorder";

export interface HeatmapProps {
  symbol: string;
  store: HeatStore;
  hasTrades: boolean;
  /** Bps each side of the middle. */
  bps: number;
  seconds: number;
  /** Smallest circle drawn, in quote currency. */
  minTrade: number;
  /** Doublings of brightness from the automatic one. */
  brightness: number;
  paused: boolean;
  /** Changes to go back to now and to following the price. */
  liveReset: number;
  /** Whether the picture follows the market, when that changes: dragging ends it. */
  onFollow: (following: boolean) => void;
}

const TIME_AXIS = 22;
const MUTED = "#8494a8";
const TEXT = "#d6dee8";
const LINE = "#1f2937";

/** What part of the record is on screen; moved by the pointer, the settings and the market. */
interface Viewport {
  /** Column at the right edge while held still; null follows the clock. */
  end: number | null;
  seconds: number;
  bps: number;
  /** Price in the middle; 0 until the first book. */
  center: number;
  followPrice: boolean;
  /** Moving the middle to the price, which had come near an edge. */
  gliding: boolean;
}

/** The liquidity heatmap: resting amounts by price and time, trades on top, traded amounts by price beside it. */
export default function LiquidityHeatmap(props: HeatmapProps) {
  const { symbol, store, hasTrades, bps, seconds, minTrade, brightness, paused, liveReset, onFollow } = props;
  const stage = useRef<HTMLDivElement>(null);
  const plot = useRef<HTMLCanvasElement>(null);
  const over = useRef<HTMLCanvasElement>(null);
  const tip = useRef<HTMLDivElement>(null);
  const stats = useRef<HTMLDivElement>(null);
  const view = useRef<Viewport>({ end: null, seconds, bps, center: 0, followPrice: true, gliding: false });
  const settings = useRef({ minTrade, brightness, bps, seconds, onFollow, changed: 0 });
  const held = useRef(paused);
  const [failed, setFailed] = useState<string>();
  const [, quote] = splitSymbol(symbol);

  useEffect(() => {
    settings.current = { minTrade, brightness, bps, seconds, onFollow, changed: settings.current.changed + 1 };
  }, [minTrade, brightness, bps, seconds, onFollow]);
  useEffect(() => void (view.current.seconds = seconds), [seconds]);
  useEffect(() => void (view.current.bps = bps), [bps]);
  useEffect(() => {
    held.current = paused;
    // Pausing a picture already dragged back leaves it there.
    if (!paused) view.current.end = null;
    else view.current.end ??= (clock() - DELAY_MS) / COLUMN_MS;
  }, [paused]);
  useEffect(() => {
    const v = view.current;
    v.followPrice = v.gliding = true;
    if (liveReset > 0) v.end = null;
  }, [liveReset]);

  useEffect(() => {
    const element = over.current!;
    const canvas = plot.current!;
    const context = element.getContext("2d")!;
    let gl: HeatRenderer;
    try {
      gl = new HeatRenderer(canvas);
    } catch (e) {
      console.error(e);
      setFailed("This page needs WebGL 2, which this browser does not offer or has turned off.");
      return;
    }
    const lost = (e: Event) => {
      e.preventDefault();
      setFailed("The graphics context was lost. Reload the page to draw again.");
    };
    canvas.addEventListener("webglcontextlost", lost);

    const v = view.current;
    const still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    const ratio = Math.min(window.devicePixelRatio || 1, 2);
    const font = `11px ${getComputedStyle(document.body).fontFamily}`;
    const circles = new Circles();
    let volume: Profile = { binsPerRow: 1, rows: new Map() };
    let pointer: { x: number; y: number } | undefined;
    let drag: { x: number; y: number } | undefined;
    let ceiling = 0;
    let target = 0;
    let summed = 0;
    let summedFor = "";
    let drawn = "";
    let uploaded = -1;
    let lastFrame = 0;
    let frame = 0;
    let following = true;
    /** Sizes in CSS pixels. */
    let size = { width: 0, height: 0, plotWidth: 1, plotHeight: 1, axis: 0, profile: 0 };

    const now = () => {
      const t = (clock() - DELAY_MS) / COLUMN_MS;
      return still ? Math.floor(t) : t;
    };
    const columnsPerPx = () => v.seconds / size.plotWidth;
    const binsPerPx = () => (2 * v.bps * v.center) / 1e4 / (store.grid?.step ?? 1) / size.plotHeight;
    const middle = () => v.center / (store.grid?.step ?? 1);
    const tellFollow = () => {
      const f = v.end === null && v.followPrice;
      if (f !== following) settings.current.onFollow((following = f));
    };
    const oldest = () => Math.max(store.first, store.last - COLUMNS + 1);

    const move = (e: PointerEvent) => {
      pointer = { x: e.offsetX, y: e.offsetY };
      if (!drag || !store.grid) return;
      const dx = e.offsetX - drag.x;
      const dy = e.offsetY - drag.y;
      drag = pointer;
      if (dy) {
        v.followPrice = v.gliding = false;
        v.center = Math.max(store.grid.step, v.center + dy * binsPerPx() * store.grid.step);
      }
      if (dx) {
        const end = (v.end ?? now()) - dx * columnsPerPx();
        // Not past now (there it is live again), nor before there is anything.
        v.end = end >= now() ? (held.current ? now() : null) : Math.max(end, Math.min(now(), oldest() + v.seconds * 0.1));
      }
      tellFollow();
    };
    const down = (e: PointerEvent) => {
      if (e.button !== 0) return;
      element.setPointerCapture(e.pointerId);
      drag = pointer = { x: e.offsetX, y: e.offsetY };
    };
    const up = () => (drag = undefined);
    const leave = () => (pointer = undefined);
    const reset = () => {
      v.bps = settings.current.bps;
      v.seconds = settings.current.seconds;
    };
    const wheel = (e: WheelEvent) => {
      if (!store.grid || !v.center) return;
      e.preventDefault();
      // Shift turns the wheel sideways on some systems, not on others.
      const amount = e.deltaY || e.deltaX;
      const factor = Math.exp(Math.max(-120, Math.min(120, amount * (e.deltaMode === 1 ? 30 : 1))) * 0.002);
      if (e.shiftKey || Math.abs(e.deltaX) > Math.abs(e.deltaY)) {
        v.seconds = Math.min(COLUMNS, Math.max(60, v.seconds * factor));
      } else {
        const next = Math.min(300, Math.max(2, v.bps * factor));
        // The price under the pointer stays there, unless the view follows the market's.
        if (!v.followPrice) {
          const away = (size.plotHeight / 2 - e.offsetY) * binsPerPx() * store.grid.step;
          v.center += away * (1 - next / v.bps);
        }
        v.bps = next;
      }
    };
    element.addEventListener("pointermove", move);
    element.addEventListener("pointerdown", down);
    element.addEventListener("pointerup", up);
    element.addEventListener("pointercancel", up);
    element.addEventListener("pointerleave", leave);
    element.addEventListener("wheel", wheel, { passive: false });
    element.addEventListener("dblclick", reset);

    const measure = () => {
      // Gone for the last frame before the effect ends, when the page is left.
      if (!stage.current) return;
      const { clientWidth: width, clientHeight: height } = stage.current;
      if (width === size.width && height === size.height) return;
      const small = width < 700;
      const axis = small ? 62 : 76;
      const beside = small ? 56 : 140;
      size = { width, height, axis, profile: beside, plotWidth: Math.max(1, width - axis - beside), plotHeight: Math.max(1, height - TIME_AXIS) };
      element.width = Math.round(width * ratio);
      element.height = Math.round(height * ratio);
      canvas.style.width = `${size.plotWidth}px`;
      canvas.style.height = `${size.plotHeight}px`;
      gl.resize(Math.round(size.plotWidth * ratio), Math.round(size.plotHeight * ratio));
    };
    const amount = (n: number) => `${fmt(n, n >= 1000 ? 0 : amountDecimals(quote))} ${quote ?? ""}`;

    const draw = (time: number) => {
      frame = requestAnimationFrame(draw);
      measure();
      const elapsed = Math.min(0.1, (time - lastFrame) / 1000);
      lastFrame = time;
      const grid = store.grid;
      if (!size.width || !grid || store.last < 0) return;

      if (!v.center) v.center = store.mid;
      if (v.followPrice && v.end === null) {
        const half = (v.bps * v.center) / 1e4;
        const off = store.mid - v.center;
        // Still while the price is near the middle: a picture that always moves is hard to read.
        if (Math.abs(off) > half * 0.5) v.gliding = true;
        if (v.gliding) {
          v.center = still || Math.abs(off) > half * 3 ? store.mid : v.center + off * (1 - Math.exp(-elapsed * 5));
          if (Math.abs(store.mid - v.center) < half * 0.01) v.gliding = false;
        }
      }
      const perColumn = columnsPerPx();
      const perBin = binsPerPx();
      // Slides by whole device pixels, so cells keep crisp, steady edges.
      const pixel = perColumn / ratio;
      const end = Math.floor((v.end ?? now()) / pixel) * pixel;
      const low = middle() - (size.plotHeight / 2) * perBin;
      const from = Math.floor(end - v.seconds);
      const to = Math.floor(end);
      const top = low + size.plotHeight * perBin;

      const rowBins = Math.max(1, Math.round(niceStep(Math.max(1, 4 * perBin))));
      const { minTrade: least, brightness: boost, changed } = settings.current;
      const shape = `${size.plotWidth} ${v.seconds} ${rowBins} ${changed} ${v.end !== null ? to : ""}`;
      if (summedFor !== shape || time - summed > 250) {
        summedFor = shape;
        summed = time;
        volume = profile(store, from, to, rowBins);
        circles.update(store, from, to, lod(1 / perColumn, 9), lod(1 / perBin, 9), least);
        gl.setCircles(circles);
        target = store.ceiling(from, to, Math.floor(low), Math.ceil(top)) / 2 ** boost;
        tell();
      }
      ceiling = ceiling && target ? ceiling + (target - ceiling) * (1 - Math.exp(-elapsed * 4)) : target;
      if (Math.abs(target - ceiling) < target * 0.005) ceiling = target;

      const key = [end, low, perColumn, perBin, store.version, ceiling, summed, pointer?.x, pointer?.y, size.width, size.height].join();
      if (key === drawn) return;
      drawn = key;
      if (uploaded !== store.version) {
        gl.upload(store);
        uploaded = store.version;
      }
      gl.draw(
        store.last,
        { end, low, columnsPerPx: perColumn / ratio, binsPerPx: perBin / ratio, ceiling, circlePeak: circles.peak, radius: (size.width < 700 ? 11 : 16) * ratio },
        circles,
      );
      overlay(end, low, perColumn, perBin);
      point(end, low, perColumn, perBin);
    };

    const overlay = (end: number, low: number, perColumn: number, perBin: number) => {
      const { width, height, plotWidth, plotHeight } = size;
      const { step, decimals, tick, tickDecimals } = store.grid!;
      const c = context;
      const x = (column: number) => plotWidth - (end - column) / perColumn;
      const y = (bin: number) => plotHeight - (bin - low) / perBin;
      // A price is the middle of its tick, as its cell is when the bins are ticks.
      const priceY = (price: number) => y((price + tick / 2) / step);
      c.setTransform(ratio, 0, 0, ratio, 0, 0);
      c.clearRect(0, 0, width, height);
      c.font = font;
      c.lineWidth = 1;

      // Best bid and ask, broken where there was no book.
      c.save();
      c.beginPath();
      c.rect(0, 0, plotWidth, plotHeight);
      c.clip();
      const stride = Math.max(1, Math.floor(perColumn * 1.5));
      const first = Math.floor(Math.max(end - v.seconds, oldest()) / stride) * stride;
      c.lineWidth = 1.25;
      c.strokeStyle = "rgb(255 255 255 / 80%)";
      for (const best of [store.bids, store.asks]) {
        c.beginPath();
        let on = false;
        for (let column = first; column <= Math.min(store.last, Math.floor(end)); column += stride) {
          if (store.state(column) !== 2) {
            on = false;
            continue;
          }
          const py = priceY(best[column % COLUMNS]!);
          if (on) c.lineTo(x(column), py);
          else c.moveTo(x(column), py);
          c.lineTo(Math.min(x(column + stride), x(end)), py);
          on = true;
        }
        c.stroke();
      }
      c.restore();
      c.lineWidth = 1;

      // Traded amounts by price.
      const rowPx = volume.binsPerRow / perBin;
      let most = 0;
      for (const row of volume.rows.values()) if (y(row.bin) > 0 && y(row.bin + volume.binsPerRow) < plotHeight) most = Math.max(most, row.buy + row.sell);
      const named = size.profile > 100;
      const scale = (size.profile - (named ? 42 : 8)) / (most || 1);
      for (const row of volume.rows.values()) {
        const bottom = y(row.bin);
        if (bottom < 0 || bottom - rowPx > plotHeight) continue;
        const tall = Math.max(1, rowPx - 1);
        const point = row === volume.poc;
        c.globalAlpha = point ? 1 : 0.62;
        c.fillStyle = HEAT_COLORS.buy;
        c.fillRect(plotWidth + 4, bottom - tall, row.buy * scale, tall);
        c.fillStyle = HEAT_COLORS.sell;
        c.fillRect(plotWidth + 4 + row.buy * scale, bottom - tall, row.sell * scale, tall);
      }
      c.globalAlpha = 1;
      c.clearRect(0, plotHeight, width, TIME_AXIS);

      c.strokeStyle = LINE;
      c.beginPath();
      for (const px of [plotWidth + 0.5, width - size.axis + 0.5]) {
        c.moveTo(px, 0);
        c.lineTo(px, plotHeight);
      }
      c.moveTo(0, plotHeight + 0.5);
      c.lineTo(width, plotHeight + 0.5);
      c.stroke();

      // Prices.
      c.textBaseline = "middle";
      c.textAlign = "left";
      c.fillStyle = MUTED;
      const every = Math.max(step, niceStep(48 * perBin * step));
      const places = Math.min(decimals, Math.max(0, Math.ceil(-Math.log10(every) - 1e-9)));
      const midY = priceY(store.mid);
      const label = width - size.axis + 8;
      for (let k = Math.ceil((low * step) / every); k * every < (low + plotHeight * perBin) * step; k++) {
        const py = priceY(k * every);
        if (py < 8 || py > plotHeight - 8 || Math.abs(py - midY) < 15) continue;
        c.fillText(fmt(k * every, places), label, py);
      }
      if (midY > 0 && midY < plotHeight) {
        c.fillStyle = "#2f81f7";
        c.fillRect(width - size.axis + 1, midY - 9, size.axis - 1, 18);
        c.fillStyle = "#fff";
        c.fillText(fmt(store.mid, tickDecimals), label, midY);
      }
      // The point of control, named where it does not cover the bars' price.
      if (volume.poc && named) {
        const py = y(volume.poc.bin + volume.binsPerRow / 2);
        if (py > 6 && py < plotHeight - 6) {
          c.fillStyle = TEXT;
          c.textAlign = "right";
          c.fillText("POC", width - size.axis - 6, py);
        }
      }

      // Times, on round seconds.
      const mark = timeStep(84 * perColumn);
      c.textAlign = "center";
      c.fillStyle = MUTED;
      for (let t = Math.ceil((end - v.seconds) / mark) * mark; t <= end; t += mark) {
        const px = x(t);
        if (px < 28 || px > plotWidth - 28) continue;
        c.fillText(mark >= 60 ? utcTime(t * COLUMN_MS).slice(0, 5) : utcTime(t * COLUMN_MS), px, plotHeight + TIME_AXIS / 2 + 1);
      }
      c.textAlign = "right";
      c.fillText("UTC", width - 6, plotHeight + TIME_AXIS / 2 + 1);

      if (pointer && !drag && pointer.y < plotHeight) {
        c.strokeStyle = "rgb(214 222 232 / 45%)";
        c.setLineDash([3, 3]);
        c.beginPath();
        c.moveTo(0, Math.round(pointer.y) + 0.5);
        c.lineTo(width - size.axis, Math.round(pointer.y) + 0.5);
        if (pointer.x < plotWidth) {
          c.moveTo(Math.round(pointer.x) + 0.5, 0);
          c.lineTo(Math.round(pointer.x) + 0.5, plotHeight);
        }
        c.stroke();
        c.setLineDash([]);
      }
    };

    const pricesText = (bin: number, bins?: number) => {
      const grid = store.grid!;
      const [first, last] = binPrices(grid, bin, bins).map((p) => fmt(p, grid.tickDecimals));
      return first === last ? first! : `${first} – ${last}`;
    };

    /** The tooltip: what rested at the pointer, and what traded at that price. */
    const point = (end: number, low: number, perColumn: number, perBin: number) => {
      const box = tip.current;
      if (!box) return;
      const inside = pointer !== undefined && !drag && pointer.y < size.plotHeight && pointer.x < size.width - size.axis;
      box.hidden = !inside;
      if (!inside || !pointer) return;
      const { step } = store.grid!;
      const at = low + (size.plotHeight - pointer.y) * perBin;
      const lines = ["", "", "", ""];
      const row = volume.rows.get(Math.floor(at / volume.binsPerRow) * volume.binsPerRow);
      const start = Math.floor(at / volume.binsPerRow) * volume.binsPerRow;
      if (pointer.x < size.plotWidth) {
        const column = Math.floor(end - (size.plotWidth - pointer.x) * perColumn);
        // As drawn: the largest of the prices a pixel covers.
        const covers = Math.max(1, Math.ceil(perBin));
        let bin = Math.floor(at);
        for (let i = 1; i < covers; i++) if (store.at(column, Math.floor(at) + i) > store.at(column, bin)) bin = Math.floor(at) + i;
        const resting = store.at(column, bin);
        const slot = ((column % COLUMNS) + COLUMNS) % COLUMNS;
        const side = resting < 0 ? "" : (bin + 0.5) * step < (store.bids[slot]! + store.asks[slot]!) / 2 ? "Bid " : "Ask ";
        lines[0] = `${side}${pricesText(bin)}`;
        lines[1] =
          resting === NOTHING ? "Not recorded" : resting === UNKNOWN ? (store.state(column) === 2 ? "Beyond the published book" : "Book out of sync") : `${amount(resting)} resting`;
        lines[2] = `${utcTime(column * COLUMN_MS)} UTC`;
      } else {
        lines[0] = pricesText(start, volume.binsPerRow);
        lines[1] = `${amount((row?.buy ?? 0) + (row?.sell ?? 0))} traded`;
      }
      lines[3] = row ? `Traded around here: ${amount(row.buy)} bought, ${amount(row.sell)} sold` : "No trades around this price on screen";
      lines.forEach((text, i) => {
        const e = box.children[i]!;
        if (e.textContent !== text) e.textContent = text;
      });
      const right = pointer.x > size.width / 2;
      const below = pointer.y < size.plotHeight - 110;
      box.style.transform = `translate(${pointer.x + (right ? -14 : 14)}px, ${pointer.y + (below ? 14 : -14)}px) translate(${right ? "-100%" : "0"}, ${below ? "0" : "-100%"})`;
    };

    const tell = () => {
      const set = (name: string, text: string) => {
        const e = stats.current?.querySelector(`[data-stat="${name}"]`);
        if (e && e.textContent !== text) e.textContent = text;
      };
      const { tickDecimals } = store.grid!;
      const slot = store.last % COLUMNS;
      const known = store.state(store.last) === 2;
      set("bid", fmt(known ? store.bids[slot] : undefined, tickDecimals));
      set("ask", fmt(known ? store.asks[slot] : undefined, tickDecimals));
      set("poc", volume.poc ? pricesText(volume.poc.bin, volume.binsPerRow) : "—");
      set("ceiling", target ? amount(target) : "—");
      set("circle", circles.peak ? amount(circles.peak) : "—");
    };

    frame = requestAnimationFrame(draw);
    return () => {
      cancelAnimationFrame(frame);
      canvas.removeEventListener("webglcontextlost", lost);
      element.removeEventListener("pointermove", move);
      element.removeEventListener("pointerdown", down);
      element.removeEventListener("pointerup", up);
      element.removeEventListener("pointercancel", up);
      element.removeEventListener("pointerleave", leave);
      element.removeEventListener("wheel", wheel);
      element.removeEventListener("dblclick", reset);
      gl.dispose();
    };
  }, [store, quote]);

  return (
    <>
      <div className={styles.stats} ref={stats}>
        <span>Best bid <b className="mono" data-stat="bid">—</b></span>
        <span>Best ask <b className="mono" data-stat="ask">—</b></span>
        <span>Most traded price (POC) <b className="mono" data-stat="poc">—</b></span>
        <span className={styles.gapLeft}>
          Resting 0 <i className={styles.ramp} style={{ background: RAMP_CSS }} />
          <b className="mono" data-stat="ceiling">—</b> or more
        </span>
        <span>Largest circle <b className="mono" data-stat="circle">—</b></span>
      </div>
      <div className={styles.stage} ref={stage}>
        <canvas ref={plot} className={styles.plot} aria-hidden="true" />
        <canvas
          ref={over}
          className={styles.canvas}
          role="img"
          aria-label={`Order book heatmap of ${symbol}: resting amounts by price and time, trades as circles, traded amounts by price on the right. Drag to move, scroll to zoom the price, shift and scroll to zoom the time.`}
        />
        <div ref={tip} className={styles.tip} hidden>
          <div className={styles.tipHead} />
          <div className="mono" />
          <div className={styles.tipFoot} />
          <div className={styles.tipFoot} />
        </div>
        {failed && <p className={styles.failed}>{failed}</p>}
      </div>
      <ul className={styles.legend}>
        {hasTrades ? (
          <>
            <li><i className={styles.dot} style={{ background: HEAT_COLORS.buy }} />Taker buys</li>
            <li><i className={styles.dot} style={{ background: HEAT_COLORS.sell }} />Taker sells</li>
          </>
        ) : (
          <li>No trades published for this market</li>
        )}
        <li><i className={styles.line} />Best bid and ask</li>
        <li><i className={styles.unknown} />No data</li>
        <li className={styles.note}>Drag to move, scroll to zoom the price, Shift + scroll the time, double-click to undo. History starts when the market is opened.</li>
      </ul>
    </>
  );
}
