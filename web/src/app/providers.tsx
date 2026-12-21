"use client";

import type { ReactNode } from "react";

import { MarketDataProvider } from "@/lib/marketdata/react";

/** `url` comes from the server (`MARKETDATA_URL` at run time); see `defaultUrl`. */
export function Providers({ url, children }: { url?: string; children: ReactNode }) {
  return <MarketDataProvider url={url}>{children}</MarketDataProvider>;
}
