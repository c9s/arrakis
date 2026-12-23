"use client";

import { useEffect, useMemo, useRef, useState } from "react";

import { History, type Series } from "@/lib/pricing/history";

/**
 * Records `values` once a second into a page-local history (for numbers no
 * single topic carries, such as a pair of venues); starts over when
 * `identity` changes. Kept while the page is open.
 */
export function useRecorder(
  identity: string,
  values: Record<string, number | undefined>,
  maxPoints = 1800,
): { history: History; version: number } {
  const ref = useRef<{ identity: string; history: History } | null>(null);
  if (!ref.current || ref.current.identity !== identity) ref.current = { identity, history: new History(maxPoints) };
  const latest = useRef(values);
  latest.current = values;
  const [version, setVersion] = useState(0);
  useEffect(() => {
    const record = () => {
      const h = ref.current!.history;
      h.record(Math.floor(Date.now() / 1000), latest.current);
      setVersion(h.version);
    };
    record();
    const timer = setInterval(record, 1000);
    return () => clearInterval(timer);
  }, [identity]);
  return useMemo(() => ({ history: ref.current!.history, version }), [version, identity]);
}

/** `a / b` at the seconds both have. */
export function ratioSeries(a: Series | undefined, b: Series | undefined, scale = 1): Series | undefined {
  if (!a || !b) return undefined;
  const at = new Map<number, number>();
  b.t.forEach((t, k) => at.set(t, b.v[k]!));
  const out: Series = { t: [], v: [] };
  a.t.forEach((t, k) => {
    const d = at.get(t);
    if (d) {
      out.t.push(t);
      out.v.push((a.v[k]! / d) * scale);
    }
  });
  return out;
}

/** A series mapped value by value. */
export function mapSeries(s: Series | undefined, f: (v: number) => number): Series | undefined {
  return s && { t: s.t, v: s.v.map(f) };
}
