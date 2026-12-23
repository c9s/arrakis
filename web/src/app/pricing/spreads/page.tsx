import type { Metadata } from "next";
import { Suspense } from "react";

import { SpreadsPage } from "@/dashboards/pricing/SpreadsPage";

export const metadata: Metadata = { title: "Pricing · Spreads" };

export default function Page() {
  return (
    <Suspense>
      <SpreadsPage />
    </Suspense>
  );
}
