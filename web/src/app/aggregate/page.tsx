import type { Metadata } from "next";

import { AggregateDashboard } from "@/dashboards/aggregate/AggregateDashboard";

export const metadata: Metadata = { title: "Aggregated book" };

export default function AggregatePage() {
  return <AggregateDashboard />;
}
