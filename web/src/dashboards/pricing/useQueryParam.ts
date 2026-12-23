"use client";

import { usePathname, useRouter, useSearchParams } from "next/navigation";
import { useCallback } from "react";

/**
 * One value kept in the URL's query (`?asset=BTCUSDT`), so a view can be
 * shared or reloaded as it is, and carried across the pricing pages.
 * Setting it to the fallback removes it.
 */
export function useQueryParam(key: string, fallback: string): [string, (value: string) => void] {
  const params = useSearchParams();
  const router = useRouter();
  const pathname = usePathname();
  const value = params.get(key) ?? fallback;
  const set = useCallback(
    (next: string) => {
      const q = new URLSearchParams(window.location.search);
      if (next === fallback) q.delete(key);
      else q.set(key, next);
      const s = q.toString();
      router.replace(s ? `${pathname}?${s}` : pathname, { scroll: false });
    },
    [key, fallback, pathname, router],
  );
  return [value, set];
}
