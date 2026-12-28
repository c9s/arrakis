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

import { type Asset, FLOW_MINIMUMS, FLOW_SPANS, flowAssets } from "./flow";
import styles from "./flow.module.css";
import type { FlowStageProps } from "./FlowStage";
import { useLaneOrder } from "./recorder";

const FlowStage = dynamic(() => import("./FlowStage"), { ssr: false });

/** One coin's lanes, once their order is known: it then stays. */
function Coin({ asset, ...settings }: { asset: Asset } & Omit<FlowStageProps, "base" | "lanes">) {
  const lanes = useLaneOrder(asset.lanes);
  if (!lanes) return <p className={mstyles.empty}>Ranking the exchanges by volume…</p>;
  return <FlowStage base={asset.base} lanes={lanes} {...settings} />;
}

/** One coin's trades on every venue at once: who trades first, how much, and which way. */
export function FlowDashboard() {
  const client = useConnection();
  const topics = client.topics;
  const assets = useMemo(() => flowAssets(groupMarkets(topics ?? [])), [topics]);
  const [assetParam, setAsset] = useQueryParam("asset", "BTC");
  const [timeParam, setTime] = useQueryParam("time", "60");
  const [minParam, setMin] = useQueryParam("min", "0");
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
        <Options label="Time" options={FLOW_SPANS.map((s) => ({ value: String(s.seconds), label: s.label }))} value={String(span.seconds)} onPick={setTime} />
        <Options label="Trades" options={FLOW_MINIMUMS.map((m) => ({ value: String(m.value), label: m.label }))} value={String(least.value)} onPick={setMin} />
        <div className={cstyles.options}>
          <button type="button" className={cstyles.option} aria-pressed={paused} onClick={() => setPaused(!paused)}>
            {paused ? "Resume" : "Pause"}
          </button>
        </div>
      </section>
      <section aria-label={`${asset.base} trade flow`} className={`${mstyles.panel} ${styles.panel}`}>
        <Coin key={asset.base} asset={asset} seconds={span.seconds} least={least.value} paused={paused} />
      </section>
    </main>
  );
}
