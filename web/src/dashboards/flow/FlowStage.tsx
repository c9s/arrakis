"use client";

import { useEffect, useRef, useState, type CSSProperties } from "react";

import { HEAT_COLORS } from "@/dashboards/liquidity/heat.gl";
import { timeStep } from "@/dashboards/liquidity/heatmap";
import { decimalsForMagnitude, fmt, signed, utcTime } from "@/lib/format";
import { symbolLabel } from "@/lib/symbols";

import { CAPACITY, dollars, type Lane, largeFrom, largest, nearest, place, roundDown, type View } from "./flow";
import { FlowRenderer } from "./flow.gl";
import styles from "./flow.module.css";
import { type Recording, useFlowRecording } from "./recorder";

export interface FlowStageProps {
  base: string;
  /** Top to bottom; must not change while mounted. */
  lanes: readonly Lane[];
  seconds: number;
  /** Smallest dot drawn, in dollars; totals always count every trade. */
  least: number;
  paused: boolean;
}

const TIME_AXIS = 22;
/** Room right of "now", so a new dot is seen whole. */
const MARGIN = 14;
const MUTED = "#8d98a8";
const TEXT = "#e7ecf2";
const LINE = "#1e2631";
const HATCH = "#2a3340";

interface Totals {
  lanes: { rate?: number; buyShare?: number }[];
  net?: number;
  price?: number;
  /** Change of the index over the time shown, bps. */
  moved?: number;
  large: number;
  peak: number;
}

/** What the side columns say, over the whole seconds on screen. */
function totals({ store, index }: Recording, from: number, to: number, large: number, peak: number): Totals {
  const [first, last] = [Math.ceil(from / 1000), Math.floor(to / 1000)];
  const lanes = [];
  for (let lane = 0; lane < store.lanes; lane++) {
    const { buy, sell } = store.totals(first, last, lane);
    const known = store.coverage(lane, first * 1000, last * 1000) * (last - first);
    lanes.push(known < 0.5 ? {} : { rate: (buy + sell) / known, buyShare: buy + sell > 0 ? buy / (buy + sell) : undefined });
  }
  const all = store.totals(first, last);
  const now = index.price[index.find(to)];
  const then = index.price[Math.max(0, index.find(from))];
  const price = Number.isFinite(now) ? now : undefined;
  return {
    lanes,
    net: all.buy + all.sell > 0 ? all.buy - all.sell : undefined,
    price,
    moved: price && then ? Math.round((price / then - 1) * 1e5) / 10 || 0 : undefined,
    large,
    peak,
  };
}

/** The lanes: every venue's trades moving left from now, over the index price and the net of them all. */
export default function FlowStage({ base, lanes, seconds, least, paused }: FlowStageProps) {
  const recording = useFlowRecording(lanes, `index:${base}USDT`);
  const stage = useRef<HTMLDivElement>(null);
  const plot = useRef<HTMLCanvasElement>(null);
  const over = useRef<HTMLCanvasElement>(null);
  const tip = useRef<HTMLDivElement>(null);
  const settings = useRef({ seconds, least, paused });
  const [shown, setShown] = useState<Totals>();
  const [failed, setFailed] = useState<string>();

  useEffect(() => {
    settings.current = { seconds, least, paused };
  }, [seconds, least, paused]);

  useEffect(() => {
    const { store, index } = recording;
    const markets = lanes.flatMap((l) => l.markets.map((m) => m.symbol));
    const element = over.current!;
    const canvas = plot.current!;
    const c = element.getContext("2d")!;
    let gl: FlowRenderer;
    try {
      gl = new FlowRenderer(canvas);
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
    const still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    const ratio = Math.min(window.devicePixelRatio || 1, 2);
    const font = `11px ${getComputedStyle(document.body).fontFamily}`;
    c.font = font;

    let size = { width: 0, height: 0, price: 0, net: 0, lane: 1 };
    let pointer: { x: number; y: number } | undefined;
    let edge = 0;
    let large = 10_000;
    let peak = 40_000;
    let netScale = 0;
    let told = 0;
    let toldFor = "";
    let labels: number[] = [];
    let labelled = "";
    let drawn = "";
    let last = 0;
    let frame = 0;

    const move = (e: PointerEvent) => void (pointer = { x: e.offsetX, y: e.offsetY });
    const leave = () => void (pointer = undefined);
    element.addEventListener("pointermove", move);
    element.addEventListener("pointerdown", move);
    element.addEventListener("pointerleave", leave);

    const measure = () => {
      // Gone for the last frame before the effect ends, when the page is left.
      if (!stage.current) return;
      const { clientWidth: width, clientHeight: height } = stage.current;
      if (width === size.width && height === size.height) return;
      const css = getComputedStyle(stage.current);
      const price = parseFloat(css.getPropertyValue("--price-h"));
      const net = parseFloat(css.getPropertyValue("--net-h"));
      size = { width, height, price, net, lane: (height - price - net - TIME_AXIS) / lanes.length };
      element.width = Math.round(width * ratio);
      element.height = Math.round(height * ratio);
      gl.resize(Math.round(width * ratio), Math.round(height * ratio));
    };

    const draw = (time: number) => {
      frame = requestAnimationFrame(draw);
      measure();
      if (size.width < 40 || size.lane < 4) return;
      const elapsed = Math.min(0.1, (time - last) / 1000);
      last = time;
      const { seconds: span, least: smallest, paused: held } = settings.current;
      if (!held || !edge) {
        const now = recording.now();
        // Moves with the clock; a better idea of the delay is eased into, never jumped to, nor backwards.
        const next = edge + elapsed * 1000;
        const off = now - next;
        edge = !edge || Math.abs(off) > 3000 ? now : Math.max(edge, next + off * (1 - Math.exp(-elapsed * 2)));
      }
      const at = still ? Math.floor(edge / 1000) * 1000 : edge;
      const right = size.width - MARGIN;
      const pxPerMs = right / (span * 1000);
      const from = at - span * 1000;

      const shape = `${span} ${size.width} ${size.height}`;
      if (time - told > 500 || toldFor !== shape) {
        told = time;
        toldFor = shape;
        large = largeFrom(store, from, at);
        setShown(totals(recording, from, at, large, roundDown(large * 4)));
      }
      const goal = roundDown(large * 4);
      peak = Math.abs(goal - peak) < goal * 0.01 ? goal : peak + (goal - peak) * (1 - Math.exp(-elapsed * 4));

      const key = [at, store.version, smallest, large, peak, pointer?.x, pointer?.y, shape, held].join();
      if (key === drawn) return;
      drawn = key;
      const view: View = {
        edge: at,
        pxPerMs,
        right,
        top: size.price + size.net,
        laneHeight: size.lane,
        // Smaller when five minutes share the width.
        radius: Math.min(15, size.lane * 0.24) * (span > 60 ? 0.75 : 1),
        peak,
      };
      gl.draw(
        store,
        { ...view, pxPerMs: pxPerMs * ratio, right: right * ratio, top: view.top * ratio, laneHeight: view.laneHeight * ratio, radius: view.radius * ratio },
        smallest,
        still ? Infinity : large,
        ratio,
      );
      const named = `${store.version} ${large} ${smallest} ${Math.floor(at / 250)} ${shape}`;
      if (named !== labelled) {
        labelled = named;
        labels = largest(store, from, at, Math.max(large, smallest), 80);
      }
      overlay(view, from, elapsed);
      point(view, from, smallest);
    };

    const overlay = (v: View, from: number, elapsed: number) => {
      const { width, height, price: priceHeight, net: netHeight, lane } = size;
      const bottom = height - TIME_AXIS;
      const x = (t: number) => v.right - (v.edge - t) * v.pxPerMs;
      c.setTransform(ratio, 0, 0, ratio, 0, 0);
      c.clearRect(0, 0, width, height);
      c.lineWidth = 1;

      // Times, on round seconds.
      const mark = timeStep(90 / v.pxPerMs / 1000) * 1000;
      c.strokeStyle = "rgb(30 38 49 / 70%)";
      c.beginPath();
      for (let t = Math.ceil(from / mark) * mark; t <= v.edge; t += mark) {
        c.moveTo(x(t), 0);
        c.lineTo(x(t), bottom);
      }
      c.stroke();

      // Rows, and each lane's middle.
      c.strokeStyle = LINE;
      c.beginPath();
      const rows = [priceHeight, v.top];
      for (let i = 1; i <= lanes.length; i++) rows.push(v.top + i * lane);
      for (const y of rows) {
        c.moveTo(0, Math.round(y) - 0.5);
        c.lineTo(width, Math.round(y) - 0.5);
      }
      c.stroke();
      c.strokeStyle = "rgb(141 152 168 / 28%)";
      c.beginPath();
      for (const y of [priceHeight + netHeight / 2, ...lanes.map((_, i) => v.top + (i + 0.5) * lane)]) {
        c.moveTo(0, Math.round(y) + 0.5);
        c.lineTo(width, Math.round(y) + 0.5);
      }
      c.stroke();

      // Where a lane's trades are not known.
      c.strokeStyle = HATCH;
      for (const gap of store.gaps) {
        const [a, b] = [Math.max(0, x(gap.from)), Math.min(v.right, x(gap.to))];
        if (b - a < 1) continue;
        const y = v.top + gap.lane * lane;
        c.save();
        c.beginPath();
        c.rect(a, y + 1, b - a, lane - 2);
        c.clip();
        c.beginPath();
        // Fixed to the time, so the hatching moves with the trades.
        const offset = (((-v.edge * v.pxPerMs) % 10) + 10) % 10;
        for (let px = Math.floor((a - lane) / 10) * 10 + offset - 10; px < b; px += 10) {
          c.moveTo(px, y + lane);
          c.lineTo(px + lane, y);
        }
        c.stroke();
        c.restore();
      }

      // Bought less sold in each second, every lane together.
      const first = Math.floor(from / 1000);
      const sums: { second: number; net: number; whole: boolean }[] = [];
      let most = 0;
      for (let second = first; second <= Math.floor(v.edge / 1000); second++) {
        const { buy, sell } = store.totals(second, second + 1);
        if (buy + sell === 0) continue;
        most = Math.max(most, Math.abs(buy - sell));
        sums.push({ second, net: buy - sell, whole: store.missing(second * 1000, (second + 1) * 1000) === 0 });
      }
      netScale = netScale ? netScale + (most - netScale) * (1 - Math.exp(-elapsed * 5)) : most;
      const middle = priceHeight + netHeight / 2;
      const tall = netHeight / 2 - 4;
      const bar = Math.max(1, 1000 * v.pxPerMs - (1000 * v.pxPerMs > 4 ? 1.5 : 0.5));
      for (const { second, net, whole } of sums) {
        const h = Math.min(tall, (Math.abs(net) / (netScale || 1)) * tall);
        const left = x(second * 1000);
        c.globalAlpha = whole ? 0.9 : 0.35;
        c.fillStyle = net > 0 ? HEAT_COLORS.buy : HEAT_COLORS.sell;
        c.fillRect(left, net > 0 ? middle - h : middle, Math.min(bar, v.right - left), h);
      }
      c.globalAlpha = 1;

      // The index price, held until the next one was published.
      let low = Infinity;
      let high = -Infinity;
      const begin = Math.max(0, index.find(from));
      const end = index.find(v.edge);
      for (let i = begin; i <= end; i++) {
        const p = index.price[i]!;
        if (p < low) low = p;
        if (p > high) high = p;
      }
      const priceY = (p: number) => (high > low ? 9 + ((high - p) / (high - low)) * (priceHeight - 18) : priceHeight / 2);
      if (high > 0) {
        c.strokeStyle = TEXT;
        c.lineWidth = 1.5;
        c.lineJoin = "round";
        c.beginPath();
        let before = NaN;
        for (let i = begin; i <= end; i++) {
          const y = priceY(index.price[i]!);
          const px = Math.max(0, x(index.at[i]!));
          if (Number.isNaN(before)) c.moveTo(px, y);
          else c.lineTo(px, before);
          c.lineTo(px, y);
          before = y;
        }
        if (!Number.isNaN(before)) c.lineTo(v.right, before);
        c.stroke();
        c.lineWidth = 1;
      }

      // Scales, on a backing so the bars and the line do not run into them.
      c.textBaseline = "middle";
      c.textAlign = "left";
      const note = (text: string, y: number) => {
        c.fillStyle = "rgb(10 14 19 / 75%)";
        c.fillRect(2, y - 7, c.measureText(text).width + 8, 14);
        c.fillStyle = MUTED;
        c.fillText(text, 6, y + 0.5);
      };
      if (high > 0) {
        // Enough to tell the two apart: a stablecoin moves in the fifth decimal.
        const places = Math.min(8, Math.max(decimalsForMagnitude(high), high > low ? 1 - Math.floor(Math.log10(high - low)) : 0));
        note(fmt(high, places), 9);
        if (high > low) note(fmt(low, places), priceHeight - 9);
      }
      if (most > 0) {
        note(`+${dollars(most)}`, priceHeight + 9);
        note(dollars(-most), priceHeight + netHeight - 9);
      }

      // Large trades say how large, where there is room: the largest first.
      const taken: { x: number; y: number; w: number }[] = [];
      for (const i of labels) {
        const s = i % CAPACITY;
        if (store.time[s]! > v.edge) continue;
        const p = place(v, store.time[s]!, store.code[s]!, store.usd[s]!);
        const text = dollars(store.usd[s]!);
        const w = c.measureText(text).width;
        const left = p.x - p.r - 4 - w;
        if (left < 2 || taken.some((o) => Math.abs(o.y - p.y) < 12 && left < o.x + o.w + 6 && o.x < left + w + 6)) continue;
        taken.push({ x: left, y: p.y, w });
        c.lineWidth = 3;
        c.strokeStyle = "rgb(10 14 19 / 85%)";
        c.strokeText(text, left, p.y);
        c.fillStyle = TEXT;
        c.fillText(text, left, p.y);
      }
      c.lineWidth = 1;

      c.strokeStyle = "rgb(76 154 255 / 60%)";
      c.beginPath();
      c.moveTo(Math.round(v.right) + 0.5, 0);
      c.lineTo(Math.round(v.right) + 0.5, bottom);
      c.stroke();
      c.textAlign = "center";
      c.fillStyle = MUTED;
      for (let t = Math.ceil(from / mark) * mark; t <= v.edge; t += mark) {
        const px = x(t);
        if (px > 28 && px < width - 60) c.fillText(utcTime(t), px, bottom + TIME_AXIS / 2 + 1);
      }
      c.textAlign = "right";
      c.fillText("UTC", width - 4, bottom + TIME_AXIS / 2 + 1);
    };

    /** The line through every lane at the pointer, and what is there. */
    const point = (v: View, from: number, smallest: number) => {
      const box = tip.current;
      if (!box) return;
      const bottom = size.height - TIME_AXIS;
      const inside = pointer !== undefined && pointer.y < bottom && pointer.x <= v.right;
      box.hidden = !inside;
      if (!inside || !pointer) return;
      const lane = Math.floor((pointer.y - v.top) / size.lane);
      const hit = lane >= 0 ? nearest(store, v, pointer.x, pointer.y, smallest, 10) : undefined;
      let time = from + pointer.x / v.pxPerMs;
      const lines: string[] = [];
      if (hit !== undefined) {
        const s = hit % CAPACITY;
        const usd = store.usd[s]!;
        const p = place(v, store.time[s]!, store.code[s]!, usd);
        time = store.time[s]!;
        c.strokeStyle = TEXT;
        c.lineWidth = 1.5;
        c.beginPath();
        c.arc(p.x, p.y, p.r + 2.5, 0, 7);
        c.stroke();
        c.lineWidth = 1;
        const [low, high] = [store.low[s]!, store.high[s]!];
        const average = usd / store.quantity[s]!;
        const places = decimalsForMagnitude(average);
        const fills = store.fills[s]!;
        lines.push(
          `${lanes[Math.abs(store.code[s]!) - 1]!.label} · ${symbolLabel(markets[store.market[s]!]!)}`,
          `${store.code[s]! > 0 ? "Bought" : "Sold"} ${dollars(usd)} at ${fmt(average, places)}`,
          `${Number(store.quantity[s]!.toPrecision(6))} ${base}${fills > 1 ? ` in ${fills} fills${high > low ? `, ${fmt(low, places)} – ${fmt(high, places)}` : ""}` : ""}`,
          `${new Date(time).toISOString().slice(11, 23)} UTC`,
        );
      } else {
        const second = Math.floor(time / 1000);
        const from1 = second * 1000;
        if (lane < 0) {
          const { buy, sell } = store.totals(second, second + 1);
          const missing = store.missing(from1, from1 + 1000);
          const i = index.find(time);
          const p = index.price[i];
          lines.push(
            missing ? `${lanes.length - missing} of ${lanes.length} exchanges` : "All exchanges",
            `${buy >= sell ? "+" : ""}${dollars(buy - sell)} net in this second`,
            `${dollars(buy)} bought, ${dollars(sell)} sold`,
            `${utcTime(from1)} UTC${p ? ` · index ${fmt(p, decimalsForMagnitude(p))}` : ""}`,
          );
        } else {
          const at = Math.min(lane, lanes.length - 1);
          const { buy, sell } = store.totals(second, second + 1, at);
          const known = store.coverage(at, from1, from1 + 1000) > 0;
          lines.push(
            lanes[at]!.label,
            known ? `${dollars(buy + sell)} traded in this second` : "Not recorded",
            known ? `${dollars(buy)} bought, ${dollars(sell)} sold` : "",
            `${utcTime(from1)} UTC`,
          );
        }
      }
      const px = Math.round(v.right - (v.edge - time) * v.pxPerMs) + 0.5;
      c.strokeStyle = "rgb(214 222 232 / 45%)";
      c.setLineDash([3, 3]);
      c.beginPath();
      c.moveTo(px, 0);
      c.lineTo(px, bottom);
      c.stroke();
      c.setLineDash([]);
      lines.forEach((text, i) => {
        const e = box.children[i]!;
        if (e.textContent !== text) e.textContent = text;
      });
      const flip = pointer.x > size.width / 2;
      const below = pointer.y < bottom - 110;
      box.style.transform = `translate(${pointer.x + (flip ? -16 : 16)}px, ${pointer.y + (below ? 14 : -14)}px) translate(${flip ? "-100%" : "0"}, ${below ? "0" : "-100%"})`;
    };

    frame = requestAnimationFrame(draw);
    return () => {
      cancelAnimationFrame(frame);
      canvas.removeEventListener("webglcontextlost", lost);
      element.removeEventListener("pointermove", move);
      element.removeEventListener("pointerdown", move);
      element.removeEventListener("pointerleave", leave);
      gl.dispose();
    };
    // `lanes` does not change while mounted.
  }, [recording, lanes, base]);

  return (
    <>
      <div className={styles.grid} style={{ "--lanes": lanes.length } as CSSProperties}>
        <div className={styles.names}>
          <div className={styles.priceRow}>
            <span>Index price</span>
            <b className="mono">{shown?.price ? fmt(shown.price, decimalsForMagnitude(shown.price)) : "—"}</b>
          </div>
          <div className={styles.netRow}>
            <span>Net per second</span>
            <small>bought − sold, all lanes</small>
          </div>
          {lanes.map((l) => {
            const [exchange, product] = l.label.split(" · ");
            return (
              <div key={l.venue} className={styles.lane}>
                <span className={styles.exchange}>{exchange}</span>
                <small>{product}</small>
              </div>
            );
          })}
          <div className={styles.axis} />
        </div>
        <div className={styles.stage} ref={stage}>
          <canvas ref={plot} className={styles.canvas} aria-hidden="true" />
          <canvas
            ref={over}
            className={styles.canvas}
            role="img"
            aria-label={`${base} trades over the last ${seconds} seconds, one lane per exchange: taker buys above each lane's middle, sells below, area by amount. The figures beside it sum them up.`}
          />
          <div ref={tip} className={styles.tip} hidden>
            <div className={styles.tipHead} />
            <div className="mono" />
            <div className={styles.tipFoot} />
            <div className={styles.tipFoot} />
          </div>
          {failed && <p className={styles.failed}>{failed}</p>}
        </div>
        <div className={styles.figures}>
          <div className={styles.priceRow}>
            <span>Change on screen</span>
            <b className="mono">{shown?.moved === undefined ? "—" : `${signed(shown.moved, 1)} bps`}</b>
          </div>
          <div className={styles.netRow}>
            <span>Net on screen</span>
            <b className={`mono ${shown?.net === undefined ? "" : shown.net >= 0 ? "up" : "down"}`}>
              {shown?.net === undefined ? "—" : `${shown.net >= 0 ? "+" : ""}${dollars(shown.net)}`}
            </b>
          </div>
          {lanes.map((l, i) => {
            const { rate, buyShare } = shown?.lanes[i] ?? {};
            return (
              <div key={l.venue} className={styles.lane}>
                <b className="mono">{rate === undefined ? "—" : `${dollars(rate)}/s`}</b>
                <span className={styles.share}>
                  <i className={styles.bar} style={buyShare === undefined ? undefined : { background: `linear-gradient(90deg, ${HEAT_COLORS.buy} ${buyShare * 100}%, ${HEAT_COLORS.sell} 0)` }} />
                  <small className="mono">{buyShare === undefined ? "no trades" : `${Math.round(buyShare * 100)}% buy`}</small>
                </span>
              </div>
            );
          })}
          <div className={styles.axis} />
        </div>
      </div>
      <ul className={styles.legend}>
        <li><i style={{ background: HEAT_COLORS.buy }} />Taker buys, above the line</li>
        <li><i style={{ background: HEAT_COLORS.sell }} />Taker sells, below it</li>
        <li>Farther from the line and larger: more dollars (largest at {dollars(shown?.peak ?? 40_000)})</li>
        <li>Labelled and ringed: the top 1%, from {dollars(shown?.large ?? 10_000)}</li>
        <li><i className={styles.unknown} />Not recorded</li>
        <li className={styles.note}>Placed by the exchanges&apos; own times, whose clocks differ: read nothing into leads under 0.1 s.</li>
      </ul>
    </>
  );
}
