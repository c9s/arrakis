"use client";

import { useSyncExternalStore } from "react";

/**
 * One app-wide display choice, remembered in localStorage and shared by every
 * component that reads it (they all re-render when it changes).
 */
export function setting<T extends string | number>(key: string, choices: readonly T[], fallback: T, oldKeys: string[] = []) {
  const listeners = new Set<() => void>();
  let current: T | undefined;

  const read = (): T => {
    if (current !== undefined) return current;
    let stored: string | null = null;
    try {
      for (const k of [key, ...oldKeys]) {
        stored = window.localStorage.getItem(k);
        if (stored !== null) break;
      }
    } catch {
      // storage unavailable
    }
    current = choices.find((c) => String(c) === stored) ?? fallback;
    return current;
  };

  const set = (value: T): void => {
    current = value;
    try {
      window.localStorage.setItem(key, String(value));
    } catch {
      // storage unavailable (private mode): keep it for this page only
    }
    for (const listener of listeners) listener();
  };

  const subscribe = (listener: () => void) => {
    listeners.add(listener);
    return () => {
      listeners.delete(listener);
    };
  };

  const use = (): T => useSyncExternalStore(subscribe, read, () => fallback);
  return { use, set };
}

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

// "arrakis.bookInterval": where it lived when only order books used it.
const refresh = setting<RefreshInterval>("arrakis.refreshInterval", REFRESH_INTERVALS, DEFAULT_REFRESH_INTERVAL, [
  "arrakis.bookInterval",
]);

/** How often live views re-render at most; one setting for the whole app, remembered. */
export const useRefreshInterval = refresh.use;
export const setRefreshInterval = refresh.set;

export function intervalLabel(ms: RefreshInterval): string {
  return ms === 0 ? "Live" : ms >= 1000 ? `${ms / 1000}s` : `${ms}ms`;
}

/** Sizes in the base asset (`size`), or as price × size in the quote asset (`amount`). */
export type SizeUnit = "size" | "amount";
const sizeUnit = setting<SizeUnit>("arrakis.sizeUnit", ["size", "amount"], "size");

/** How order books and trades show quantities; one setting for the whole app, remembered. */
export const useSizeUnit = sizeUnit.use;
export const setSizeUnit = sizeUnit.set;
