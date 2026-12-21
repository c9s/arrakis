import type { Metadata } from "next";

import { CompareDashboard } from "@/dashboards/compare/CompareDashboard";

export const metadata: Metadata = { title: "Compare" };

export default function ComparePage() {
  return <CompareDashboard />;
}
