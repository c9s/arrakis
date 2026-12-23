import { connection } from "next/server";
import { Suspense, type ReactNode } from "react";

import { PricingNav } from "@/dashboards/pricing/PricingNav";
import { PricingProvider } from "@/lib/pricing/react";

/** The pricing pages share one connection to the pricing service, so history carries across them. */
export default async function PricingLayout({ children }: { children: ReactNode }) {
  // Read at request time, like MARKETDATA_URL: one build serves any host.
  await connection();
  const url = process.env.PRICING_URL || undefined;
  return (
    <PricingProvider url={url}>
      <Suspense>
        <PricingNav />
      </Suspense>
      {children}
    </PricingProvider>
  );
}
