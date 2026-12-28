"use client";

import dynamic from "next/dynamic";
import { useMemo, useState } from "react";

import cstyles from "@/dashboards/compare/compare.module.css";
import { Options } from "@/dashboards/liquidity/LiquidityDashboard";
import lstyles from "@/dashboards/liquidity/liquidity.module.css";
import { groupMarkets } from "@/dashboards/markets/markets";
import mstyles from "@/dashboards/markets/markets.module.css";
import { useQueryParam } from "@/dashboards/pricing/useQueryParam";
import { useConnection } from "@/lib/marketdata/react";

import { type Asset, FLOW_MINIMUMS, FLOW_SPANS, flowAssets, type Lane } from "./flow";
import styles from "./flow.module.css";
import type { FlowStageProps } from "./FlowStage";
import type { SkylineProps } from "./FlowSkyline";
import { useFlowRecording, useLaneOrder } from "./recorder";

const FlowStage = dynamic(() => import("./FlowStage"), { ssr: false });
// three.js comes with it: loaded once the 3D view is opened.
const FlowSkyline = dynamic(() => import("./FlowSkyline"), { ssr: false });

const VIEWS = [
  { value: "2d", label: "2D" },
  { value: "3d", label: "3D" },
] as const;
/** Bar heights by the square root, so small exchanges are seen next to large ones, or in proportion. */
const HEIGHTS = [
  { value: "sqrt", label: "√" },
  { value: "linear", label: "Linear" },
] as const;

type Settings = { view: "2d" | "3d" } & Omit<SkylineProps, "recording" | "base" | "lanes"> & Omit<FlowStageProps, "recording" | "base" | "lanes">;

/** The record of a coin and the view of it shown: changing views keeps what was recorded. */
function Lanes({ base, lanes, view, scale, cameraReset, ...settings }: { base: string; lanes: Lane[] } & Settings) {
  const recording = useFlowRecording(lanes, `index:${base}USDT`);
  const shared = { recording, base, lanes, ...settings };
  return view === "3d" ? <FlowSkyline {...shared} scale={scale} cameraReset={cameraReset} /> : <FlowStage {...shared} />;
}

/** One coin's lanes, once their order is known: it then stays. */
function Coin({ asset, ...settings }: { asset: Asset } & Settings) {
  const lanes = useLaneOrder(asset.lanes);
  if (!lanes) return <p className={mstyles.empty}>Ranking the exchanges by volume…</p>;
  return <Lanes base={asset.base} lanes={lanes} {...settings} />;
}

/** One coin's trades on every venue at once: who trades first, how much, and which way. */
export function FlowDashboard() {
  const client = useConnection();
  const topics = client.topics;
  const assets = useMemo(() => flowAssets(groupMarkets(topics ?? [])), [topics]);
  const [assetParam, setAsset] = useQueryParam("asset", "BTC");
  const [timeParam, setTime] = useQueryParam("time", "60");
  const [minParam, setMin] = useQueryParam("min", "0");
  const [viewParam, setView] = useQueryParam("view", "2d");
  const [scaleParam, setScale] = useQueryParam("scale", "sqrt");
  const [cameraReset, setCameraReset] = useState(0);
  const [paused, setPaused] = useState(false);

  if (topics === null) {
    // The same text whatever the connection is doing, as this page hydrates after the client has started.
    return (
      <main className={mstyles.empty}>
        <p>Connecting to the market data service…</p>
      </main>
    );
  }
  const asset = assets.find((a) => a.base === assetParam) ?? assets[0];
  if (!asset) {
    return (
      <main className={mstyles.empty}>
        <p>The market data service publishes no coin&apos;s trades from two exchanges.</p>
      </main>
    );
  }
  const span = FLOW_SPANS.find((s) => String(s.seconds) === timeParam) ?? FLOW_SPANS[1];
  const least = FLOW_MINIMUMS.find((m) => String(m.value) === minParam) ?? FLOW_MINIMUMS[0];

  const view = viewParam === "3d" ? "3d" : "2d";
  const scale = scaleParam === "linear" ? "linear" : "sqrt";

  return (
    <main className={`${cstyles.main} ${styles.page}`}>
      <section aria-label="Trade flow settings" className={`${mstyles.panel} ${lstyles.controls}`}>
        <label className={lstyles.select}>
          Coin
          <select
            value={asset.base}
            onChange={(e) => {
              setAsset(e.target.value);
              setPaused(false);
            }}
          >
            {assets.map((a) => (
              <option key={a.base} value={a.base}>
                {a.base}
              </option>
            ))}
          </select>
        </label>
        <Options label="View" options={VIEWS} value={view} onPick={setView} />
        <Options label="Time" options={FLOW_SPANS.map((s) => ({ value: String(s.seconds), label: s.label }))} value={String(span.seconds)} onPick={setTime} />
        <Options label="Trades" options={FLOW_MINIMUMS.map((m) => ({ value: String(m.value), label: m.label }))} value={String(least.value)} onPick={setMin} />
        {view === "3d" && <Options label="Height" options={HEIGHTS} value={scale} onPick={setScale} />}
        <div className={cstyles.options}>
          <button type="button" className={cstyles.option} aria-pressed={paused} onClick={() => setPaused(!paused)}>
            {paused ? "Resume" : "Pause"}
          </button>
          {view === "3d" && (
            <button type="button" className={cstyles.option} onClick={() => setCameraReset(cameraReset + 1)}>
              Reset view
            </button>
          )}
        </div>
      </section>
      <section aria-label={`${asset.base} trade flow`} className={`${mstyles.panel} ${styles.panel}`}>
        <Coin key={asset.base} asset={asset} seconds={span.seconds} least={least.value} paused={paused} view={view} scale={scale} cameraReset={cameraReset} />
      </section>
    </main>
  );
}
