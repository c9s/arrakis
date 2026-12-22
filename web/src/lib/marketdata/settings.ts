"use client";

import { useSyncExternalStore } from "react";

/** Order book refresh choices, in ms; 0 is every animation frame. */
export const BOOK_INTERVALS = [0, 100, 250, 1000] as const;
export type BookInterval = (typeof BOOK_INTERVALS)[number];

/**
 * 100 ms: Binance's diff stream already arrives at that pace, so books from
 * every venue move together, and prices stay readable; Kraken and MAX send
 * each change as it happens, often far faster than anyone can read.
 */
export const DEFAULT_BOOK_INTERVAL: BookInterval = 100;

const KEY = "arrakis.bookInterval";
const listeners = new Set<() => void>();
let current: BookInterval | undefined;

function read(): BookInterval {
  if (current !== undefined) return current;
  let stored: string | null = null;
  try {
    stored = window.localStorage.getItem(KEY);
  } catch {
    // storage unavailable
  }
  const value = Number(stored);
  current = stored !== null && (BOOK_INTERVALS as readonly number[]).includes(value) ? (value as BookInterval) : DEFAULT_BOOK_INTERVAL;
  return current;
}

export function setBookInterval(value: BookInterval): void {
  current = value;
  try {
    window.localStorage.setItem(KEY, String(value));
  } catch {
    // storage unavailable (private mode): keep it for this page only
  }
  for (const listener of listeners) listener();
}

/** The order book refresh interval, shared by every book panel and remembered. */
export function useBookInterval(): BookInterval {
  return useSyncExternalStore(
    (listener) => {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    read,
    () => DEFAULT_BOOK_INTERVAL,
  );
}

export function intervalLabel(ms: BookInterval): string {
  return ms === 0 ? "Live" : ms >= 1000 ? `${ms / 1000}s` : `${ms}ms`;
}
