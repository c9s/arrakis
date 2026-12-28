import type { Metadata } from "next";
import { connection } from "next/server";
import { Suspense } from "react";

import { FlowDashboard } from "@/dashboards/flow/FlowDashboard";
import { PricingProvider } from "@/lib/pricing/react";

export const metadata: Metadata = { title: "Trade flow" };

export default async function FlowPage() {
  // Read at request time, like MARKETDATA_URL: one build serves any host.
  await connection();
  return (
    <PricingProvider url={process.env.PRICING_URL || undefined} keep={false}>
      <Suspense>
        <FlowDashboard />
      </Suspense>
    </PricingProvider>
  );
}
