import type { Metadata } from "next";
import { Suspense } from "react";

import { ExecutionPage } from "@/dashboards/pricing/ExecutionPage";

export const metadata: Metadata = { title: "Pricing · Execution" };

export default function Page() {
  return (
    <Suspense>
      <ExecutionPage />
    </Suspense>
  );
}
