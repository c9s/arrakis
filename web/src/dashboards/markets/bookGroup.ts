"use client";

import { useSyncExternalStore } from "react";

// The price step each symbol's order books are grouped by, remembered in
// localStorage; one per symbol, so Compare's columns move together.

const KEY = "arrakis.bookGroup";
const listeners = new Set<() => void>();
let steps: Record<string, number> | null = null;

function read(): Record<string, number> {
  if (steps) return steps;
  try {
    const parsed = JSON.parse(window.localStorage.getItem(KEY) ?? "{}");
    steps = parsed && typeof parsed === "object" ? (parsed as Record<string, number>) : {};
  } catch {
    steps = {};
  }
  return steps;
}

export function setBookGroup(symbol: string, step: number | undefined): void {
  const next = { ...read() };
  if (step) next[symbol] = step;
  else delete next[symbol];
  steps = next;
  try {
    window.localStorage.setItem(KEY, JSON.stringify(next));
  } catch {
    // storage unavailable: this page only
  }
  for (const l of listeners) l();
}

const subscribe = (l: () => void) => {
  listeners.add(l);
  return () => listeners.delete(l);
};

/** The step `symbol`'s books are grouped by; undefined: not grouped. */
export function useBookGroup(symbol: string): number | undefined {
  return useSyncExternalStore(
    subscribe,
    () => read()[symbol],
    () => undefined,
  );
}
