"use client";

import { createContext, useCallback, useContext, useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from "react";

import { useRefreshInterval } from "../marketdata/settings";
import { Throttle } from "../marketdata/throttle";

import { FeatureStore, type FeatureFrame } from "./store";

/**
 * The feature WebSocket URL when the server passes none (`FEATURE_URL` at run
 * time, see `app/features/layout.tsx`): `NEXT_PUBLIC_FEATURE_URL` when set at
 * build time, else the service's default port on the host that served the page.
 */
export function defaultFeatureUrl(): string {
  const configured = process.env.NEXT_PUBLIC_FEATURE_URL;
  if (configured) return configured;
  const { protocol, hostname } = window.location;
  return `${protocol === "https:" ? "wss" : "ws"}://${hostname}:50071/ws`;
}

const TOPICS_EVERY_MS = 60_000;
const RETRY_MIN_MS = 1_000;
const RETRY_MAX_MS = 30_000;

/**
 * Every feature topic from the feature service's `/ws`, held in one store for
 * the page: subscribes to everything (later topics included), asks for the
 * topic list again every minute so topics a reload adds get their kind, and
 * reconnects with backoff (the service sends fresh snapshots). Frames arrive
 * as they come; listeners are told at most once per animation frame.
 */
export class FeatureClient {
  readonly store = new FeatureStore();
  private ws: WebSocket | null = null;
  private stopped = true;
  private retryMs = RETRY_MIN_MS;
  private retryTimer: ReturnType<typeof setTimeout> | undefined;
  private topicsTimer: ReturnType<typeof setInterval> | undefined;
  private readonly listeners = new Set<() => void>();
  private scheduled = false;

  constructor(private readonly url: string | (() => string) = defaultFeatureUrl) {}

  start(): void {
    if (!this.stopped) return;
    this.stopped = false;
    this.connect();
  }

  stop(): void {
    this.stopped = true;
    clearTimeout(this.retryTimer);
    clearInterval(this.topicsTimer);
    const ws = this.ws;
    this.ws = null;
    ws?.close();
  }

  private connect(): void {
    const ws = new WebSocket(typeof this.url === "function" ? this.url() : this.url);
    this.ws = ws;
    const send = (op: object) => ws.readyState === WebSocket.OPEN && ws.send(JSON.stringify(op));
    ws.onopen = () => {
      this.retryMs = RETRY_MIN_MS;
      this.apply({ type: "connection", status: "open" });
      send({ op: "topics", id: 1 });
      send({ op: "subscribe", id: 2 });
      clearInterval(this.topicsTimer);
      this.topicsTimer = setInterval(() => send({ op: "topics" }), TOPICS_EVERY_MS);
    };
    ws.onmessage = (e) => {
      if (typeof e.data !== "string") return;
      let frame: FeatureFrame;
      try {
        frame = JSON.parse(e.data) as FeatureFrame;
      } catch {
        return;
      }
      this.apply(frame);
    };
    ws.onclose = () => {
      if (this.ws !== ws) return;
      this.ws = null;
      clearInterval(this.topicsTimer);
      if (this.stopped) return;
      this.apply({ type: "connection", status: "closed", message: "reconnecting" });
      this.retryTimer = setTimeout(() => this.connect(), this.retryMs);
      this.retryMs = Math.min(this.retryMs * 2, RETRY_MAX_MS);
    };
  }

  private apply(frame: FeatureFrame): void {
    this.store.apply(frame);
    this.notify();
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

/** `url` comes from the server (`FEATURE_URL` at run time); see `defaultFeatureUrl`. */
export function FeatureProvider({ url, children }: { url?: string; children: ReactNode }) {
  const [client] = useState(() => new FeatureClient(url ?? defaultFeatureUrl));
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
