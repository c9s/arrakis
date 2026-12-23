import type { Metadata } from "next";
import { Suspense } from "react";

import { HealthPage } from "@/dashboards/pricing/HealthPage";

export const metadata: Metadata = { title: "Pricing · Health" };

export default function Page() {
  return (
    <Suspense>
      <HealthPage />
    </Suspense>
  );
}
