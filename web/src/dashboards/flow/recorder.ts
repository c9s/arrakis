import { useEffect, useState } from "react";

import { clock, steadyTimer } from "@/dashboards/liquidity/recorder";
import { useClient, useRetain } from "@/lib/marketdata/react";
import { num } from "@/lib/pricing/protocol";
import { usePricingClient } from "@/lib/pricing/react";

import { FlowStore, Lag, type Lane, Playhead, PriceLine, TopicFeed } from "./flow";

/** Behind the trades by this much more than their way here, so venues farther away are on time too. */
const DELAY_MS = 350;

export interface Recording {
  store: FlowStore;
  /** The coin's index price; empty for a coin without one. */
  index: PriceLine;
  /** Trade time at "now" on screen; one for both views, so changing them keeps a paused moment. */
  playhead: Playhead;
}

/** Records every lane while mounted, in background tabs too. Use under a `key` per coin; `lanes` must not change. */
export function useFlowRecording(lanes: readonly Lane[], indexTopic: string): Recording {
  const client = useClient();
  const pricing = usePricingClient();
  const [held] = useState(() => {
    const store = new FlowStore(lanes.length);
    let market = 0;
    const feeds = lanes.flatMap((l, lane) => l.markets.map((m) => ({ lane, topic: m.trades, feed: new TopicFeed(store, lane, market++) })));
    const index = new PriceLine();
    const lag = new Lag();
    // One object for good: the stage is rebuilt, WebGL and all, when it changes.
    const recording: Recording = { store, index, playhead: new Playhead(() => clock() - lag.value - DELAY_MS) };
    return { feeds, index, lag, recording };
  });
  useRetain(held.feeds.map((f) => f.topic));
  useEffect(() => pricing.retain([indexTopic]), [pricing, indexTopic]);
  useEffect(() => {
    const { feeds, index, lag } = held;
    return steadyTimer(50, () => {
      const received = clock();
      for (const { lane, topic, feed } of feeds) {
        const state = client.state(topic);
        const at = feed.read(state?.trades, state?.status === "live", received - lag.value);
        if (at !== undefined) lag.sample(lane, received - at);
      }
      const state = pricing.state(indexTopic);
      const value = state?.value;
      if (state?.status === "live" && value?.type === "index") index.push(value.at, num(value.index) ?? num(value.median) ?? NaN);
      else if (index.at.length) index.push(received - lag.value, NaN);
    });
  }, [held, client, pricing, indexTopic]);
  return held.recording;
}

/**
 * The lanes by dollars traded in 24 hours, most first; undefined until the
 * tickers are in (or a moment has passed). Decided once, so lanes stay put.
 */
export function useLaneOrder(lanes: readonly Lane[]): Lane[] | undefined {
  const client = useClient();
  const [order, setOrder] = useState<Lane[]>();
  useEffect(() => {
    const topics = lanes.flatMap((l) => l.markets.flatMap((m) => m.ticker ?? []));
    const release = topics.length ? client.retain(topics) : () => {};
    const ticker = (topic: string | undefined) => (topic ? client.state(topic)?.ticker : undefined);
    const started = clock();
    const timer = setInterval(() => {
      if (!topics.every((t) => ticker(t)) && clock() - started < 3000) return;
      clearInterval(timer);
      const traded = (l: Lane) =>
        l.markets.reduce((sum, m) => {
          const t = ticker(m.ticker);
          return sum + (t ? Number(t.volume) * Number(t.last) : 0);
        }, 0);
      setOrder(
        lanes
          .map((lane) => ({ lane, usd: traded(lane) }))
          .sort((a, b) => b.usd - a.usd)
          .map((l) => l.lane),
      );
      release();
    }, 100);
    return () => {
      clearInterval(timer);
      release();
    };
    // The lanes at mounting: a coin's page is keyed by the coin.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [client]);
  return order;
}
