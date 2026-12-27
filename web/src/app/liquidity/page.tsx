import type { Metadata } from "next";
import { Suspense } from "react";

import { LiquidityDashboard } from "@/dashboards/liquidity/LiquidityDashboard";

export const metadata: Metadata = { title: "Liquidity" };

export default function LiquidityPage() {
  return (
    <Suspense>
      <LiquidityDashboard />
    </Suspense>
  );
}
