"use client";

import type { ReactNode } from "react";

import { MarketDataProvider } from "@/lib/marketdata/react";

export function Providers({ children }: { children: ReactNode }) {
  return <MarketDataProvider>{children}</MarketDataProvider>;
}
