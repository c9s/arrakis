import { useEffect, useRef } from "react";

import type { MarketDataClient, TopicState } from "@/lib/marketdata/client";
import { useClient, useRetain } from "@/lib/marketdata/react";

import { HeatStore } from "./heatmap";
import { BookRead, LiquidityStore, sampleRead, TICK_MS } from "./liquidity";

/** Pictures run this far behind, so a column is always sampled before it is due and the slide never waits. */
export const DELAY_MS = 80;

/** Wall clock that never steps back, so columns stay in order. */
export const clock = () => performance.timeOrigin + performance.now();

/** What is recorded of one market: the wave's record and the heatmap's, both whichever is shown. */
export interface Recording {
  wave: LiquidityStore;
  heat: HeatStore;
}

/**
 * Calls `run` every `ms`, in background tabs too: the browser slows a page's
 * own timers to one a second there, but not a worker's. Returns its end.
 */
export function steadyTimer(ms: number, run: () => void): () => void {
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

function recordInto({ wave, heat }: Recording, client: MarketDataClient, depth: string, trades: string | undefined): () => void {
  const scratch = new Float32Array(800);
  const read = new BookRead();
  let tape: TopicState | undefined;
  let seen = 0;
  return steadyTimer(TICK_MS / 5, () => {
    const t = trades ? client.state(trades) : undefined;
    if (t !== tape) {
      tape = t;
      seen = t?.trades?.pushed ?? 0;
    }
    const pushed = t?.trades?.pushed ?? 0;
    if (pushed > seen) {
      const fresh = t!.trades!.recent(pushed - seen);
      wave.trade(fresh);
      heat.trade(fresh);
    }
    seen = pushed;
    const now = clock();
    const state = client.state(depth);
    const book = state?.status === "live" ? state.book : undefined;
    let known = false;
    // The book is read once a tick, for both.
    const ticked = wave.record(
      now,
      () => {
        known = book !== undefined && read.read(book);
        return known ? sampleRead(read, scratch) : undefined;
      },
      t?.status === "live",
    );
    if (ticked) heat.record(now, known ? read : undefined, book ?? undefined);
  });
}

/** Records a market while mounted, whatever is drawn, paused or hidden. Use under a `key` per market. */
export function useRecording(depth: string, trades: string | undefined): Recording {
  const client = useClient();
  useRetain(trades ? [depth, trades] : [depth]);
  const recording = useRef<Recording>(null);
  recording.current ??= { wave: new LiquidityStore(), heat: new HeatStore() };
  useEffect(() => recordInto(recording.current!, client, depth, trades), [client, depth, trades]);
  return recording.current;
}
