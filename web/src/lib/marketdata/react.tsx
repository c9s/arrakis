"use client";

import { createContext, useCallback, useContext, useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from "react";

import { MarketDataClient, type TopicState } from "./client";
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
 * Holds one topic and re-renders when it changes: at most once per animation
 * frame, or once per `minIntervalMs` when given (the newest state is always
 * rendered in the end).
 */
export function useTopic(topic: string | undefined, minIntervalMs = 0): TopicState | undefined {
  const client = useClient();
  useRetain(topic ? [topic] : []);
  // The version last let through; rendering reads it, so a change held back
  // by the throttle does not render until the throttle releases it.
  const shown = useRef({ topic, version: -1 });
  const subscribe = useCallback(
    (listener: () => void) => {
      const throttle = new Throttle(minIntervalMs);
      const unlisten = client.listen(() => {
        const version = topic ? client.versionOf(topic) : -1;
        if (version === shown.current.version) return;
        throttle.offer(() => {
          shown.current = { topic, version: topic ? client.versionOf(topic) : -1 };
          listener();
        });
      });
      return () => {
        unlisten();
        throttle.dispose();
      };
    },
    [client, topic, minIntervalMs],
  );
  useSyncExternalStore(
    subscribe,
    () => {
      if (shown.current.topic !== topic || shown.current.version === -1) {
        shown.current = { topic, version: topic ? client.versionOf(topic) : -1 };
      }
      return shown.current.version;
    },
    noVersion,
  );
  return topic ? client.state(topic) : undefined;
}

/** Holds several topics and re-renders when any changes. */
export function useTopics(topics: readonly string[]): (TopicState | undefined)[] {
  const client = useClient();
  useRetain(topics);
  useSyncExternalStore(
    client.listen,
    () => topics.map((t) => client.versionOf(t)).join(","),
    () => "",
  );
  return topics.map((t) => client.state(t));
}

/** Every retained topic, for the stream health view; re-renders on any change. */
export function useAllTopics(): TopicState[] {
  const client = useClient();
  useSyncExternalStore(
    client.listen,
    () => client.allStates().map((s) => s.version).join(",") + "|" + client.metaVersion,
    () => "",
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
