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

import { RANGES, SCALES, SPANS } from "./liquidity";
import styles from "./liquidity.module.css";

// three.js comes with it: only this page loads it, and only in the browser.
const LiquidityWave = dynamic(() => import("./LiquidityWave"), {
  ssr: false,
  loading: () => <div className={styles.stage} />,
});

const DEFAULT_VENUE = "binance:spot";

function Options<T extends { value: string; label: string }>({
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

/** One market's order book as a wave: liquidity by distance from the mid, over time, its trades down the middle. */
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
  const [paused, setPaused] = useState(false);
  const [cameraReset, setCameraReset] = useState(0);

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

  return (
    <main className={cstyles.main}>
      <section aria-label="Liquidity settings" className={`${mstyles.panel} ${styles.controls}`}>
        <label className={styles.select}>
          Exchange
          <select value={venue.venue} onChange={(e) => setVenue(e.target.value)}>
            {venues.map((g) => (
              <option key={g.venue} value={g.venue}>
                {g.label}
              </option>
            ))}
          </select>
        </label>
        <label className={styles.select}>
          Symbol
          <select value={market.symbol} onChange={(e) => setSymbol(e.target.value)}>
            {venue.markets.map((m) => (
              <option key={m.symbol} value={m.symbol}>
                {symbolLabel(m.symbol)}
              </option>
            ))}
          </select>
        </label>
        <Options label="Range" options={RANGES.map((r) => ({ value: String(r.bps), label: `±${r.bps} bps` }))} value={String(range.bps)} onPick={setRange} />
        <Options label="Time" options={SPANS.map((s) => ({ value: String(s.seconds), label: s.label }))} value={String(span.seconds)} onPick={setSpan} />
        <Options label="Height" options={SCALES.map((s) => ({ value: s.scale, label: s.label }))} value={scale} onPick={setScale} />
        <div className={cstyles.options}>
          <button type="button" className={cstyles.option} aria-pressed={paused} onClick={() => setPaused(!paused)}>
            {paused ? "Resume" : "Pause"}
          </button>
          <button type="button" className={cstyles.option} onClick={() => setCameraReset(cameraReset + 1)}>
            Reset view
          </button>
        </div>
      </section>
      <section aria-label="Liquidity wave" className={`${mstyles.panel} ${styles.panel}`}>
        <LiquidityWave
          key={market.id}
          symbol={market.symbol}
          depth={market.depth!}
          trades={market.trades}
          range={range}
          span={span}
          scale={scale}
          paused={paused}
          cameraReset={cameraReset}
        />
      </section>
    </main>
  );
}
