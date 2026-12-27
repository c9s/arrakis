import type { Metadata } from "next";
import { Suspense } from "react";

import { FeaturesDashboard } from "@/dashboards/features/FeaturesDashboard";

export const metadata: Metadata = { title: "Features" };

export default function FeaturesPage() {
  return (
    <Suspense>
      <FeaturesDashboard />
    </Suspense>
  );
}
