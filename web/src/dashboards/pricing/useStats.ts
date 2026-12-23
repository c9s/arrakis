"use client";

import { useEffect, useState } from "react";

/** Polls `/api/stats/<service>` every `everyMs`; keeps the previous reading for rates. */
export function useStats<T extends { now: number }>(
  service: "pricing" | "marketdata",
  everyMs = 5000,
): { data?: T; prev?: T; error?: string } {
  const [state, setState] = useState<{ data?: T; prev?: T; error?: string }>({});
  useEffect(() => {
    let alive = true;
    const load = async () => {
      try {
        const response = await fetch(`/api/stats/${service}`, { cache: "no-store" });
        const body = await response.json();
        if (!alive) return;
        if (!response.ok) setState((s) => ({ ...s, error: body.error ?? `HTTP ${response.status}` }));
        else setState((s) => ({ data: body as T, prev: s.data, error: undefined }));
      } catch {
        if (alive) setState((s) => ({ ...s, error: "stats unreachable" }));
      }
    };
    load();
    const timer = setInterval(load, everyMs);
    return () => {
      alive = false;
      clearInterval(timer);
    };
  }, [service, everyMs]);
  return state;
}
