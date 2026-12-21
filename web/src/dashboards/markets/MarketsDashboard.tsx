"use client";

import { useMemo, useState } from "react";

import { useConnection } from "@/lib/marketdata/react";

import { BasisPanel } from "./BasisPanel";
import { DepthChart } from "./DepthChart";
import { EventLog } from "./EventLog";
import { counterpart, defaultMarket, groupMarkets } from "./markets";
import { OrderBookPanel } from "./OrderBookPanel";
import { PriceChart } from "./PriceChart";
import { SessionPanel } from "./SessionPanel";
import { StreamHealth } from "./StreamHealth";
import { TickerStrip } from "./TickerStrip";
import { TradesPanel } from "./TradesPanel";
import { Watchlist } from "./Watchlist";
import styles from "./markets.module.css";

export function MarketsDashboard() {
  const client = useConnection();
  const topics = client.topics;
  const groups = useMemo(() => groupMarkets(topics ?? []), [topics]);
  const [selectedId, setSelectedId] = useState<string>();
  const [intervals, setIntervals] = useState<Record<string, string>>({});

  const all = groups.flatMap((g) => g.markets);
  const market = all.find((m) => m.id === selectedId) ?? defaultMarket(groups);
  const interval = market && (intervals[market.id] ?? market.klines[0]?.interval);
  const klineTopic = market?.klines.find((k) => k.interval === interval)?.topic;
  const spot = market && (market.product === "spot" ? market : counterpart(market, groups, "spot"));
  const perp = market && (market.product === "usdt_futures" ? market : counterpart(market, groups, "usdt_futures"));

  if (topics === null) {
    return (
      <main className={styles.empty}>
        <p>
          {client.status === "open" ? "Loading topics…" : `Connecting to ${client.endpoint || "the market data service"}…`}
        </p>
        <p className="muted">
          Start one with <code className="mono">arrakis marketdata serve -c examples/marketdata.toml</code>, or set{" "}
          <code className="mono">MARKETDATA_URL</code> on the web server.
        </p>
      </main>
    );
  }
  if (!market) {
    return (
      <main className={styles.empty}>
        <p>The service publishes no kline, depth, trade or ticker topics.</p>
        <p className="muted">Add some under [marketdata.feeds] in its config.</p>
      </main>
    );
  }

  return (
    <>
      <TickerStrip groups={groups} spot={spot} perp={perp} />
      <main className={styles.main}>
        <div className={styles.primary}>
          <div className={styles.left}>
            <Watchlist groups={groups} selected={market.id} onSelect={setSelectedId} />
            <TradesPanel market={market} />
          </div>
          <PriceChart
            market={market}
            topic={klineTopic}
            interval={interval}
            onInterval={(i) => setIntervals((prev) => ({ ...prev, [market.id]: i }))}
          />
          <OrderBookPanel market={market} />
        </div>
        <div className={styles.secondary}>
          <DepthChart market={market} />
          <BasisPanel symbol={market.symbol} spot={spot} perp={perp} />
          <SessionPanel market={market} topic={klineTopic} interval={interval} />
        </div>
        <div className={styles.bottom}>
          <StreamHealth />
          <EventLog />
        </div>
      </main>
    </>
  );
}
