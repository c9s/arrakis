"use client";

import { createContext, useCallback, useContext, useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from "react";

import { useRefreshInterval } from "../marketdata/settings";
import { Throttle } from "../marketdata/throttle";

import { PricingClient, type PriceTopic } from "./client";

const ClientContext = createContext<PricingClient | null>(null);

/**
 * The pricing WebSocket URL when the server passes none (`PRICING_URL` at
 * run time, see `app/pricing/layout.tsx`): `NEXT_PUBLIC_PRICING_URL` when set
 * at build time, else the service's default port on the host that served the page.
 */
export function defaultPricingUrl(): string {
  const configured = process.env.NEXT_PUBLIC_PRICING_URL;
  if (configured) return configured;
  const { protocol, hostname } = window.location;
  return `${protocol === "https:" ? "wss" : "ws"}://${hostname}:50061/ws`;
}

/**
 * One client for the pricing pages. Every index and mark is held for as long as the
 * pages are open, so their history carries across pages; `keep` false holds only
 * the topics in use, for a page that needs one or two.
 */
export function PricingProvider({ url, keep = true, children }: { url?: string; keep?: boolean; children: ReactNode }) {
  const [client] = useState(
    () => new PricingClient(url ?? defaultPricingUrl, { keep: keep ? (topic) => topic.startsWith("index:") || topic.startsWith("mark:") : undefined }),
  );
  useEffect(() => {
    client.start();
    (window as { __pricing?: PricingClient }).__pricing = client;
    return () => client.stop();
  }, [client]);
  return <ClientContext.Provider value={client}>{children}</ClientContext.Provider>;
}

export function usePricingClient(): PricingClient {
  const client = useContext(ClientContext);
  if (!client) throw new Error("usePricingClient needs a <PricingProvider>");
  return client;
}

const noVersion = () => -1;

/** Re-renders on connection status, rtt and topic list changes. */
export function usePricingConnection(): PricingClient {
  const client = usePricingClient();
  useSyncExternalStore(client.listen, () => client.metaVersion, noVersion);
  return client;
}

function useRetain(topics: readonly string[]): void {
  const client = usePricingClient();
  const key = topics.filter(Boolean).join("\n");
  useEffect(() => {
    if (!key) return;
    return client.retain(key.split("\n"));
  }, [client, key]);
}

/** As the market data hooks: re-render when `read()` changes, throttled to the refresh setting. */
function useThrottledVersion(identity: string, read: () => string, minIntervalMs?: number): void {
  const client = usePricingClient();
  const globalMs = useRefreshInterval();
  const ms = minIntervalMs ?? globalMs;
  const readRef = useRef(read);
  readRef.current = read;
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

/** Holds one topic and re-renders when it changes (throttled). */
export function usePrice(topic: string | undefined, minIntervalMs?: number): PriceTopic | undefined {
  const client = usePricingClient();
  useRetain(topic ? [topic] : []);
  useThrottledVersion(topic ?? "", () => String(topic ? client.versionOf(topic) : -1), minIntervalMs);
  return topic ? client.state(topic) : undefined;
}

/** Holds several topics and re-renders when any changes (throttled). */
export function usePrices(topics: readonly string[], minIntervalMs?: number): (PriceTopic | undefined)[] {
  const client = usePricingClient();
  useRetain(topics);
  useThrottledVersion(topics.join("\n"), () => topics.map((t) => client.versionOf(t)).join(","), minIntervalMs);
  return topics.map((t) => client.state(t));
}
