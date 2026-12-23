import type { Metadata } from "next";

import { IndexOverview } from "@/dashboards/pricing/IndexOverview";

export const metadata: Metadata = { title: "Pricing · Index" };

export default function PricingPage() {
  return <IndexOverview />;
}
