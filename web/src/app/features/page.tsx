import type { Metadata } from "next";
import { connection } from "next/server";
import { Suspense } from "react";

import { FeaturesDashboard } from "@/dashboards/features/FeaturesDashboard";

export const metadata: Metadata = { title: "Features" };

export default async function FeaturesPage() {
  // Read at request time, like MARKETDATA_URL: one build serves any host.
  await connection();
  const url = process.env.FEATURE_URL || undefined;
  return (
    <Suspense>
      <FeaturesDashboard url={url} />
    </Suspense>
  );
}
