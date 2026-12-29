"use client";

import { createContext, useCallback, useContext, useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from "react";

import { MarketDataClient, type TopicState } from "./client";
import { useRefreshInterval } from "./settings";
import { Throttle } from "./throttle";

const ClientContext = createContext<MarketDataClient | null>(null);

/**
 * The WebSocket URL when the server passes none (`MARKETDATA_URL` at run
 * time, see `app/layout.tsx`): `NEXT_PUBLIC_MARKETDATA_URL` when set at build
 * time, else the service's default port on the host that served the page.
 */
export function defaultUrl(): string {
  const configured = process.env.NEXT_PUBLIC_MARKETDATA_URL;
  if (configured) return configured;
  const { protocol, hostname } = window.location;
  return `${protocol === "https:" ? "wss" : "ws"}://${hostname}:50051/ws`;
}

/** One client for the whole app, so every dashboard shares the socket. */
export function MarketDataProvider({ url, children }: { url?: string; children: ReactNode }) {
  const [client] = useState(() => new MarketDataClient(url ?? defaultUrl));
  useEffect(() => {
    client.start();
    // For scripts/perf.mjs (and the console): counters such as gaps and resyncs.
    (window as { __arrakis?: MarketDataClient }).__arrakis = client;
    return () => client.stop();
  }, [client]);
  return <ClientContext.Provider value={client}>{children}</ClientContext.Provider>;
}

export function useClient(): MarketDataClient {
  const client = useContext(ClientContext);
  if (!client) throw new Error("useClient needs a <MarketDataProvider>");
  return client;
}

const noVersion = () => -1;

/** Re-renders on connection status, rtt, topic list and event changes. */
export function useConnection(): MarketDataClient {
  const client = useClient();
  useSyncExternalStore(client.listen, () => client.metaVersion, noVersion);
  return client;
}

/** Holds `topics` while mounted; empty strings (no topic) are skipped. */
export function useRetain(topics: readonly string[]): void {
  const client = useClient();
  const key = topics.filter(Boolean).join("\n");
  useEffect(() => {
    if (!key) return;
    return client.retain(key.split("\n"));
  }, [client, key]);
}

/**
 * Re-renders when `read()` changes, at most once per animation frame, and at
 * most once per refresh interval (the global setting, or `minIntervalMs`).
 * The newest state is always rendered after a burst. `identity` names what
 * `read` looks at: a new identity reads afresh at once.
 */
function useThrottledVersion(identity: string, read: () => string, minIntervalMs?: number): void {
  const client = useClient();
  const globalMs = useRefreshInterval();
  const ms = minIntervalMs ?? globalMs;
  const readRef = useRef(read);
  readRef.current = read;
  // The version last let through; rendering reads it, so a change held back
  // by the throttle does not render until the throttle releases it.
  const shown = useRef<{ identity: string; version: string | undefined }>({ identity, version: undefined });
  const subscribe = useCallback(
    (listener: () => void) => {
      const throttle = new Throttle(ms);
      const unlisten = client.listen(() => {
        if (readRef.current() === shown.current.version) return;
        throttle.offer(() => {
          shown.current = { identity, version: readRef.current() };
          listener();
        });
      });
      return () => {
        unlisten();
        throttle.dispose();
      };
    },
    [client, identity, ms],
  );
  useSyncExternalStore(
    subscribe,
    () => {
      if (shown.current.identity !== identity || shown.current.version === undefined) {
        shown.current = { identity, version: read() };
      }
      return shown.current.version;
    },
    () => "",
  );
}

/** Holds one topic and re-renders when it changes (throttled, see the refresh setting). */
export function useTopic(topic: string | undefined, minIntervalMs?: number): TopicState | undefined {
  const client = useClient();
  useRetain(topic ? [topic] : []);
  useThrottledVersion(topic ?? "", () => String(topic ? client.versionOf(topic) : -1), minIntervalMs);
  return topic ? client.state(topic) : undefined;
}

/** Holds several topics and re-renders when any changes (throttled). */
export function useTopics(topics: readonly string[], minIntervalMs?: number): (TopicState | undefined)[] {
  const client = useClient();
  useRetain(topics);
  useThrottledVersion(topics.join("\n"), () => topics.map((t) => client.versionOf(t)).join(","), minIntervalMs);
  return topics.map((t) => client.state(t));
}

/** The mid of each depth topic, undefined while its book is not live; re-renders only when a mid moves. */
export function useMids(topics: readonly string[], minIntervalMs?: number): (number | undefined)[] {
  const client = useClient();
  useRetain(topics);
  const mid = (t: string) => {
    const s = client.state(t);
    return s?.status === "live" ? s.book?.mid() : undefined;
  };
  useThrottledVersion(topics.join("\n"), () => topics.map(mid).join(","), minIntervalMs);
  return topics.map(mid);
}

/** Every retained topic, for the stream health view; re-renders on any change (throttled). */
export function useAllTopics(minIntervalMs?: number): TopicState[] {
  const client = useClient();
  useThrottledVersion(
    "*",
    () => client.allStates().map((s) => s.version).join(",") + "|" + client.metaVersion,
    minIntervalMs,
  );
  return client.allStates();
}

/** The current time, ticking; `null` until mounted (no hydration mismatch). */
export function useNow(every = 1000): number | null {
  const [now, setNow] = useState<number | null>(null);
  useEffect(() => {
    setNow(Date.now());
    const timer = setInterval(() => setNow(Date.now()), every);
    return () => clearInterval(timer);
  }, [every]);
  return now;
}
