"use client";

import { usePathname, useSearchParams } from "next/navigation";
import { useCallback } from "react";

/**
 * One value kept in the URL's query (`?asset=BTCUSDT`), so a view can be
 * shared or reloaded as it is, and carried across the pricing pages.
 * Setting it to the fallback removes it. The URL changes at once, without
 * asking the server for the page again, so quick clicks add up.
 */
export function useQueryParam(key: string, fallback: string): [string, (value: string) => void] {
  const params = useSearchParams();
  const pathname = usePathname();
  const value = params.get(key) ?? fallback;
  const set = useCallback(
    (next: string) => {
      const q = new URLSearchParams(window.location.search);
      if (next === fallback) q.delete(key);
      else q.set(key, next);
      const s = q.toString();
      window.history.replaceState(null, "", s ? `${pathname}?${s}` : pathname);
    },
    [key, fallback, pathname],
  );
  return [value, set];
}
