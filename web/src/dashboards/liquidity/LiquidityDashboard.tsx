"use client";

import dynamic from "next/dynamic";
import { useMemo, useState } from "react";

import { symbolOrder } from "@/dashboards/compare/compare";
import cstyles from "@/dashboards/compare/compare.module.css";
import { groupMarkets } from "@/dashboards/markets/markets";
import mstyles from "@/dashboards/markets/markets.module.css";
import { useQueryParam } from "@/dashboards/pricing/useQueryParam";
import { useConnection } from "@/lib/marketdata/react";
import { symbolLabel } from "@/lib/symbols";

import { HEAT_RANGES, HEAT_SPANS, MIN_TRADES } from "./heatmap";
import { BAR_MODES, RANGES, SCALES, SPANS } from "./liquidity";
import styles from "./liquidity.module.css";
import type { HeatmapProps } from "./LiquidityHeatmap";
import type { WaveProps } from "./LiquidityWave";
import { useRecording } from "./recorder";

const loading = () => <div className={styles.stage} />;
const LiquidityHeatmap = dynamic(() => import("./LiquidityHeatmap"), { ssr: false, loading });
// three.js comes with it: not loaded for the heatmap, and only in the browser.
const LiquidityWave = dynamic(() => import("./LiquidityWave"), { ssr: false, loading });

const DEFAULT_VENUE = "binance:spot";

export function Options<T extends { value: string; label: string }>({
  label,
  options,
  value,
  onPick,
}: {
  label: string;
  options: readonly T[];
  value: string;
  onPick: (value: string) => void;
}) {
  return (
    <div className={cstyles.controlRow}>
      <span className={styles.label}>{label}</span>
      <div className={cstyles.options} role="group" aria-label={label}>
        {options.map((o) => (
          <button key={o.value} type="button" className={cstyles.option} aria-pressed={o.value === value} onClick={() => onPick(o.value)}>
            {o.label}
          </button>
        ))}
      </div>
    </div>
  );
}

const VIEWS = [
  { value: "heatmap", label: "Heatmap" },
  { value: "3d", label: "3D" },
] as const;

/** One market's recording and the view of it shown: changing views keeps what was recorded. */
function Market({
  depth,
  trades,
  heatmap,
  wave,
}: {
  depth: string;
  trades?: string;
  /** The heatmap's settings, or the wave's: one of them is shown. */
  heatmap?: Omit<HeatmapProps, "store" | "hasTrades">;
  wave: Omit<WaveProps, "store" | "hasTrades">;
}) {
  const recording = useRecording(depth, trades);
  const hasTrades = trades !== undefined;
  return heatmap ? (
    <LiquidityHeatmap {...heatmap} store={recording.heat} hasTrades={hasTrades} />
  ) : (
    <LiquidityWave {...wave} store={recording.wave} hasTrades={hasTrades} />
  );
}

/** One market's order book over time, as a heatmap by price or a 3D wave by distance from the mid, with its trades. */
export function LiquidityDashboard() {
  const client = useConnection();
  const topics = client.topics;
  const venues = useMemo(
    () =>
      groupMarkets(topics ?? [])
        .map((g) => ({ ...g, markets: g.markets.filter((m) => m.depth).sort((a, b) => symbolOrder(a.symbol, b.symbol)) }))
        .filter((g) => g.markets.length > 0),
    [topics],
  );
  const [venueParam, setVenue] = useQueryParam("venue", DEFAULT_VENUE);
  const [symbolParam, setSymbol] = useQueryParam("symbol", "BTCUSDT");
  const [rangeParam, setRange] = useQueryParam("range", "25");
  const [spanParam, setSpan] = useQueryParam("span", "60");
  const [scaleParam, setScale] = useQueryParam("scale", "sqrt");
  const [barsParam, setBars] = useQueryParam("bars", "step");
  const [viewParam, setView] = useQueryParam("view", "3d");
  // The heatmap's own: it covers other ranges and times than the wave.
  const [priceParam, setPrice] = useQueryParam("price", "25");
  const [timeParam, setTime] = useQueryParam("time", "300");
  const [minParam, setMin] = useQueryParam("min", "0");
  const [brightness, setBrightness] = useState(0);
  const [following, setFollowing] = useState(true);
  const [paused, setPaused] = useState(false);
  const [viewReset, setViewReset] = useState(0);

  if (topics === null) {
    // The same text whatever the connection is doing: this page hydrates
    // after the client has started, and must match what the server sent.
    return (
      <main className={mstyles.empty}>
        <p>Connecting to the market data service…</p>
      </main>
    );
  }
  const venue = venues.find((g) => g.venue === venueParam) ?? venues[0];
  if (!venue) {
    return (
      <main className={mstyles.empty}>
        <p>The market data service publishes no order books.</p>
      </main>
    );
  }
  const market = venue.markets.find((m) => m.symbol === symbolParam) ?? venue.markets[0]!;
  const range = RANGES.find((r) => String(r.bps) === rangeParam) ?? RANGES[1];
  const span = SPANS.find((s) => String(s.seconds) === spanParam) ?? SPANS[0];
  const scale = SCALES.find((s) => s.scale === scaleParam)?.scale ?? "sqrt";
  const bars = BAR_MODES.find((m) => m.value === barsParam)?.value ?? "step";
  const heat = viewParam === "heatmap";
  const price = HEAT_RANGES.find((r) => String(r) === priceParam) ?? 25;
  const time = HEAT_SPANS.find((t) => String(t.seconds) === timeParam) ?? HEAT_SPANS[0];
  const least = MIN_TRADES.find((m) => String(m.value) === minParam) ?? MIN_TRADES[0];
  // Another view or market starts out live.
  const goLive = () => {
    setPaused(false);
    setFollowing(true);
    setViewReset((n) => n + 1);
  };

  return (
    <main className={`${cstyles.main} ${styles.page}`}>
      <section aria-label="Liquidity settings" className={`${mstyles.panel} ${styles.controls}`}>
        <label className={styles.select}>
          Exchange
          <select value={venue.venue} onChange={(e) => {
              setVenue(e.target.value);
              goLive();
            }}>
            {venues.map((g) => (
              <option key={g.venue} value={g.venue}>
                {g.label}
              </option>
            ))}
          </select>
        </label>
        <label className={styles.select}>
          Symbol
          <select value={market.symbol} onChange={(e) => {
              setSymbol(e.target.value);
              goLive();
            }}>
            {venue.markets.map((m) => (
              <option key={m.symbol} value={m.symbol}>
                {symbolLabel(m.symbol)}
              </option>
            ))}
          </select>
        </label>
        <Options
          label="View"
          options={VIEWS}
          value={heat ? "heatmap" : "3d"}
          onPick={(v) => {
            setView(v);
            goLive();
          }}
        />
        {heat ? (
          <>
            <Options label="Range" options={HEAT_RANGES.map((r) => ({ value: String(r), label: `±${r} bps` }))} value={String(price)} onPick={setPrice} />
            <Options label="Time" options={HEAT_SPANS.map((t) => ({ value: String(t.seconds), label: t.label }))} value={String(time.seconds)} onPick={setTime} />
            <Options label="Circles" options={MIN_TRADES.map((m) => ({ value: String(m.value), label: m.label }))} value={String(least.value)} onPick={setMin} />
            <label className={styles.select}>
              Brightness
              <input
                type="range"
                className={styles.slider}
                min={-3}
                max={3}
                step={0.25}
                value={brightness}
                onChange={(e) => setBrightness(Number(e.target.value))}
                onDoubleClick={() => setBrightness(0)}
              />
            </label>
          </>
        ) : (
          <>
            <Options label="Range" options={RANGES.map((r) => ({ value: String(r.bps), label: `±${r.bps} bps` }))} value={String(range.bps)} onPick={setRange} />
            <Options label="Time" options={SPANS.map((s) => ({ value: String(s.seconds), label: s.label }))} value={String(span.seconds)} onPick={setSpan} />
            <Options label="Bars" options={BAR_MODES} value={bars} onPick={setBars} />
            <Options label="Height" options={SCALES.map((s) => ({ value: s.scale, label: s.label }))} value={scale} onPick={setScale} />
          </>
        )}
        <div className={cstyles.options}>
          <button type="button" className={cstyles.option} aria-pressed={paused} onClick={() => setPaused(!paused)}>
            {paused ? "Resume" : "Pause"}
          </button>
          {heat ? (
            <button type="button" className={cstyles.option} aria-pressed={following && !paused} onClick={goLive}>
              Live
            </button>
          ) : (
            <button type="button" className={cstyles.option} onClick={() => setViewReset(viewReset + 1)}>
              Reset view
            </button>
          )}
        </div>
      </section>
      <section aria-label="Liquidity over time" className={`${mstyles.panel} ${styles.panel}`}>
        <Market
          key={market.id}
          depth={market.depth!}
          trades={market.trades}
          heatmap={
            heat
              ? {
                  symbol: market.symbol,
                  bps: price,
                  seconds: time.seconds,
                  minTrade: least.value,
                  brightness,
                  paused,
                  liveReset: viewReset,
                  onFollow: setFollowing,
                }
              : undefined
          }
          wave={{ symbol: market.symbol, range, span, scale, bars, paused, cameraReset: viewReset }}
        />
      </section>
    </main>
  );
}
