import type { Metadata } from "next";
import { Suspense } from "react";

import { FxPage } from "@/dashboards/pricing/FxPage";

export const metadata: Metadata = { title: "Pricing · FX" };

export default function Page() {
  return (
    <Suspense>
      <FxPage />
    </Suspense>
  );
}
