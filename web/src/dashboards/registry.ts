/**
 * The dashboards the tabs bar offers, in tab order. Adding one: a route at
 * `src/app/<slug>/page.tsx` and an entry here.
 */
export interface DashboardEntry {
  slug: string;
  title: string;
  description: string;
}

export const dashboards: readonly DashboardEntry[] = [
  { slug: "markets", title: "Markets", description: "Prices, order books and stream health" },
  { slug: "compare", title: "Compare", description: "One symbol's order books and trades across exchanges" },
  { slug: "aggregate", title: "Aggregated book", description: "One symbol's order books merged, each level split by exchange" },
  { slug: "liquidity", title: "Liquidity", description: "One order book over time, as a heatmap or in 3D, with its trades" },
  { slug: "flow", title: "Trade flow", description: "One coin's trades on every exchange, as they happen, side by side or in 3D" },
  { slug: "pricing", title: "Pricing", description: "Index, mark and executable prices from the pricing service" },
  { slug: "features", title: "Features", description: "Every feature the feature service computes, live, with charts" },
];

export const defaultDashboard = dashboards[0]!;

export function dashboardHref(entry: DashboardEntry): string {
  return `/${entry.slug}`;
}
