"use client";

import { createContext, useCallback, useContext, useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from "react";

import { useRefreshInterval } from "../marketdata/settings";
import { Throttle } from "../marketdata/throttle";

import { FeatureStore, type FeatureFrame } from "./store";

/**
 * The feature topics from `/api/features/stream`, held in one store for the
 * page. Frames arrive as they come; listeners are told at most once per
 * animation frame.
 */
export class FeatureClient {
  readonly store = new FeatureStore();
  private source: EventSource | null = null;
  private readonly listeners = new Set<() => void>();
  private scheduled = false;

  constructor(private readonly url = "/api/features/stream") {}

  start(): void {
    if (this.source) return;
    const source = new EventSource(this.url);
    source.onmessage = (e) => {
      try {
        this.store.apply(JSON.parse(e.data as string) as FeatureFrame);
      } catch {
        return;
      }
      this.notify();
    };
    source.onerror = () => {
      // EventSource reconnects by itself; say so meanwhile.
      if (this.store.relay !== "connecting") {
        this.store.apply({ type: "relay", status: "closed", message: "reconnecting" });
        this.notify();
      }
    };
    this.source = source;
  }

  stop(): void {
    this.source?.close();
    this.source = null;
  }

  listen = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  private notify(): void {
    if (this.scheduled) return;
    this.scheduled = true;
    requestAnimationFrame(() => {
      this.scheduled = false;
      for (const l of this.listeners) l();
    });
  }
}

const ClientContext = createContext<FeatureClient | null>(null);

export function FeatureProvider({ children }: { children: ReactNode }) {
  const [client] = useState(() => new FeatureClient());
  useEffect(() => {
    client.start();
    return () => client.stop();
  }, [client]);
  return <ClientContext.Provider value={client}>{children}</ClientContext.Provider>;
}

export function useFeatureClient(): FeatureClient {
  const client = useContext(ClientContext);
  if (!client) throw new Error("useFeatureClient needs a <FeatureProvider>");
  return client;
}

/** Re-renders when `read()` changes, at most once per the refresh setting (or `minIntervalMs`). */
export function useFeatureVersion(read: () => string, minIntervalMs?: number): void {
  const client = useFeatureClient();
  const globalMs = useRefreshInterval();
  const ms = minIntervalMs ?? globalMs;
  const readRef = useRef(read);
  readRef.current = read;
  const shown = useRef<string | undefined>(undefined);
  const subscribe = useCallback(
    (listener: () => void) => {
      const throttle = new Throttle(ms);
      const unlisten = client.listen(() => {
        if (readRef.current() === shown.current) return;
        throttle.offer(() => {
          shown.current = readRef.current();
          listener();
        });
      });
      return () => {
        unlisten();
        throttle.dispose();
      };
    },
    [client, ms],
  );
  useSyncExternalStore(
    subscribe,
    () => {
      if (shown.current === undefined) shown.current = read();
      return shown.current;
    },
    () => "",
  );
}
