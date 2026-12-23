import type { Metadata } from "next";
import { Suspense } from "react";

import { DerivativesPage } from "@/dashboards/pricing/DerivativesPage";

export const metadata: Metadata = { title: "Pricing · Derivatives" };

export default function Page() {
  return (
    <Suspense>
      <DerivativesPage />
    </Suspense>
  );
}
