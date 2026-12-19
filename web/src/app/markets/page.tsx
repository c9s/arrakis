import type { Metadata } from "next";

import { MarketsDashboard } from "@/dashboards/markets/MarketsDashboard";

export const metadata: Metadata = { title: "Markets" };

export default function MarketsPage() {
  return <MarketsDashboard />;
}
