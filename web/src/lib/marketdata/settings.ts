"use client";

import { useSyncExternalStore } from "react";

/** Refresh choices for every live view, in ms; 0 is every animation frame. */
export const REFRESH_INTERVALS = [0, 100, 250, 1000] as const;
export type RefreshInterval = (typeof REFRESH_INTERVALS)[number];

/**
 * 100 ms: Binance's diff stream already arrives at that pace, so books from
 * every venue move together, and prices stay readable; Kraken and MAX send
 * each change (and busy markets each trade) as it happens, often far faster
 * than anyone can read.
 */
export const DEFAULT_REFRESH_INTERVAL: RefreshInterval = 100;

const KEY = "arrakis.refreshInterval";
/** Where the setting lived when only order books used it. */
const OLD_KEY = "arrakis.bookInterval";
const listeners = new Set<() => void>();
let current: RefreshInterval | undefined;

function read(): RefreshInterval {
  if (current !== undefined) return current;
  let stored: string | null = null;
  try {
    stored = window.localStorage.getItem(KEY) ?? window.localStorage.getItem(OLD_KEY);
  } catch {
    // storage unavailable
  }
  const value = Number(stored);
  current = stored !== null && (REFRESH_INTERVALS as readonly number[]).includes(value) ? (value as RefreshInterval) : DEFAULT_REFRESH_INTERVAL;
  return current;
}

export function setRefreshInterval(value: RefreshInterval): void {
  current = value;
  try {
    window.localStorage.setItem(KEY, String(value));
  } catch {
    // storage unavailable (private mode): keep it for this page only
  }
  for (const listener of listeners) listener();
}

/** How often live views re-render at most; one setting for the whole app, remembered. */
export function useRefreshInterval(): RefreshInterval {
  return useSyncExternalStore(
    (listener) => {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    read,
    () => DEFAULT_REFRESH_INTERVAL,
  );
}

export function intervalLabel(ms: RefreshInterval): string {
  return ms === 0 ? "Live" : ms >= 1000 ? `${ms / 1000}s` : `${ms}ms`;
}
