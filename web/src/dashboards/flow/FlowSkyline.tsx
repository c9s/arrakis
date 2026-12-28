"use client";

import { useEffect, useRef, useState } from "react";

import { HEAT_COLORS } from "@/dashboards/liquidity/heat.gl";
import lstyles from "@/dashboards/liquidity/liquidity.module.css";
import { decimalsForMagnitude, fmt, signed, utcTime } from "@/lib/format";

import { CAPACITY, dollars, type Lane, largeFrom, largest } from "./flow";
import styles from "./flow.module.css";
import { type Totals, totals } from "./FlowStage";
import type { Recording } from "./recorder";
import { COLUMNS, type HeightScale, MISSING, samplePrice, Skyline } from "./skyline";
import { LABELS, PRICE_STEPS, RING_MS, type Ring, RINGS, SkylineScene } from "./skyline.scene";

export interface SkylineProps {
  recording: Recording;
  base: string;
  /** Back to front; must not change while mounted. */
  lanes: readonly Lane[];
  seconds: number;
  /** Smallest trade counted in the bars, in dollars. */
  least: number;
  paused: boolean;
  scale: HeightScale;
  /** Changes to put the camera back. */
  cameraReset: number;
}

/** The lanes in 3D: what each venue bought and sold in each short stretch of time, as bars. */
export default function FlowSkyline({ recording, base, lanes, seconds, least, paused, scale, cameraReset }: SkylineProps) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const overlay = useRef<HTMLDivElement>(null);
  const tip = useRef<HTMLDivElement>(null);
  const scene = useRef<SkylineScene>(null);
  const view = useRef<Skyline>(null);
  const held = useRef(paused);
  const [shown, setShown] = useState<Totals & { tallest: number }>();
  const [failed, setFailed] = useState<string>();

  useEffect(() => void (held.current = paused), [paused]);

  // The scene lives as long as the canvas.
  useEffect(() => {
    const element = canvas.current!;
    let s: SkylineScene;
    try {
      s = new SkylineScene(element, overlay.current!, lanes.map((l) => l.label), window.matchMedia("(pointer: coarse)").matches ? 1.5 : 2);
    } catch (e) {
      console.error(e);
      setFailed("This view needs WebGL 2, which this browser does not offer or has turned off.");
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
  }, [lanes]);

  useEffect(() => {
    // Phones draw half the columns.
    const columns = window.matchMedia("(max-width: 700px)").matches ? COLUMNS / 2 : COLUMNS;
    const v = new Skyline({ columns, columnMs: (seconds * 1000) / columns, lanes: lanes.length, least });
    view.current = v;
    scene.current?.setView(v, seconds);
  }, [lanes, seconds, least]);
  useEffect(() => scene.current?.setScale(scale), [scale, lanes]);
  useEffect(() => scene.current?.resetCamera(), [cameraReset]);

  useEffect(() => {
    const { store, index, playhead } = recording;
    const element = canvas.current!;
    const still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    let pointer: { x: number; y: number } | undefined;
    let last = 0;
    let filled = 0;
    let told = 0;
    let large = 10_000;
    let current: Skyline | null = null;
    let frame = 0;
    const move = (e: PointerEvent) => void (pointer = e.buttons ? undefined : { x: e.offsetX, y: e.offsetY });
    const leave = () => void (pointer = undefined);
    element.addEventListener("pointermove", move);
    element.addEventListener("pointerdown", move);
    element.addEventListener("pointerleave", leave);

    const draw = (time: number) => {
      frame = requestAnimationFrame(draw);
      const s = scene.current;
      const v = view.current;
      if (!s || !v) return;
      const at = playhead.advance(Math.min(0.1, (time - last) / 1000), held.current);
      last = time;
      const edge = still ? Math.floor(at / 1000) * 1000 : at;
      const from = edge - seconds * 1000;
      const { columnMs, lanes: count } = v.options;
      const changed = v !== current;
      if (changed || time - told > 500) {
        told = time;
        large = largeFrom(store, from, edge);
        const sums = totals(recording, from, edge, large, 0);
        setShown({ ...sums, tallest: v.peak });
        const small = element.clientWidth < 700;
        s.setLaneText(lanes.map((l, i) => small ? l.label.replace(" · SPOT", "").replace(" · ", " ") : `${l.label}  ${sums.lanes[i]!.rate === undefined ? "—" : `${dollars(sums.lanes[i]!.rate)}/s`}`));
      }
      // A few times a second, and at once when a column begins.
      if (changed || time - filled > 100 || Math.floor(edge / columnMs) !== v.newest) {
        filled = time;
        current = v;
        v.update(store, edge);
        const top = v.tallest(LABELS, large);
        const rings: Ring[] = still
          ? []
          : largest(store, edge - RING_MS, edge, Math.max(large, least), RINGS).map((i) => {
              const code = store.code[i % CAPACITY]!;
              return { time: store.time[i % CAPACITY]!, row: code > 0 ? code - 1 : count - code - 1 };
            });
        s.upload(top, top.map((b) => dollars(b.usd)), rings);
        const line = samplePrice(index, from, edge, (seconds * 1000) / PRICE_STEPS);
        const places = line.high > line.low ? Math.min(8, Math.max(decimalsForMagnitude(line.high), 1 - Math.floor(Math.log10(line.high - line.low)))) : decimalsForMagnitude(line.high);
        const known = line.high > 0;
        s.setPrice(line, edge, known ? `${line.high > line.low ? "High" : "Index"} ${fmt(line.high, places)}` : "No index price", known && line.high > line.low ? `Low ${fmt(line.low, places)}` : "");
      }
      const hit = pointer && s.pick(pointer.x, pointer.y, edge);
      s.render(edge, time, hit);

      const box = tip.current;
      if (!box) return;
      box.hidden = !hit;
      if (!hit || !pointer) return;
      const bar = v.index(hit.group, hit.row);
      const fills = v.fills[bar]!;
      const start = new Date(hit.group * columnMs).toISOString().slice(11, 23);
      const lines =
        hit.usd === MISSING
          ? [lanes[hit.row % count]!.label, "Not recorded", "", `${utcTime(hit.group * columnMs)} UTC`]
          : [
              lanes[hit.row % count]!.label,
              `${hit.row < count ? "Bought" : "Sold"} ${dollars(hit.usd)}`,
              `${fmt(fills, 0)} ${fills === 1 ? "fill" : "fills"}, largest trade ${dollars(v.most[bar]!)}`,
              `${start} UTC, ${columnMs} ms`,
            ];
      lines.forEach((text, i) => {
        const e = box.children[i]!;
        if (e.textContent !== text) e.textContent = text;
      });
      const flip = pointer.x > element.clientWidth / 2;
      const below = pointer.y < element.clientHeight - 110;
      box.style.transform = `translate(${pointer.x + (flip ? -14 : 14)}px, ${pointer.y + (below ? 14 : -14)}px) translate(${flip ? "-100%" : "0"}, ${below ? "0" : "-100%"})`;
    };
    frame = requestAnimationFrame(draw);
    return () => {
      cancelAnimationFrame(frame);
      element.removeEventListener("pointermove", move);
      element.removeEventListener("pointerdown", move);
      element.removeEventListener("pointerleave", leave);
    };
  }, [recording, lanes, seconds, least]);

  return (
    <>
      <div className={lstyles.stats}>
        <span>Index price <b className="mono">{shown?.price ? fmt(shown.price, decimalsForMagnitude(shown.price)) : "—"}</b></span>
        <span>Change on screen <b className="mono">{shown?.moved === undefined ? "—" : `${signed(shown.moved, 1)} bps`}</b></span>
        <span>
          Net on screen{" "}
          <b className="mono">{shown?.net === undefined ? "—" : `${shown.net >= 0 ? "+" : ""}${dollars(shown.net)}`}</b>
        </span>
        <span className={lstyles.gapLeft}>Tallest bar <b className="mono">{shown?.tallest ? dollars(shown.tallest) : "—"}</b></span>
      </div>
      <div className={styles.skyline}>
        <canvas
          ref={canvas}
          className={lstyles.canvas}
          role="img"
          aria-label={`${base} trades over the last ${seconds} seconds in 3D: a lane per exchange, bars as tall as the dollars bought and sold, the index price on the wall behind. Drag to turn, scroll to zoom.`}
        />
        <div ref={overlay} className={lstyles.labels} aria-hidden="true" />
        <div ref={tip} className={styles.tip} hidden>
          <div className={styles.tipHead} />
          <div className="mono" />
          <div className={styles.tipFoot} />
          <div className={styles.tipFoot} />
        </div>
        {failed && <p className={styles.failed}>{failed}</p>}
      </div>
      <ul className={styles.legend}>
        <li><i style={{ background: HEAT_COLORS.buy }} />Taker buys, behind</li>
        <li><i style={{ background: HEAT_COLORS.sell }} />Taker sells, in front</li>
        <li>{scale === "sqrt" ? "Height: square root of the dollars, so four times the amount is twice as tall" : "Height: in proportion to the dollars"}</li>
        <li><i className={styles.unknown} style={{ background: HEAT_COLORS.unknown }} />Not recorded</li>
        <li className={styles.note}>Drag to turn, scroll to zoom. Farther bars look smaller: compare amounts by their figures.</li>
      </ul>
    </>
  );
}
