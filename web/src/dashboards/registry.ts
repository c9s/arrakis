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
];

export const defaultDashboard = dashboards[0]!;

export function dashboardHref(entry: DashboardEntry): string {
  return `/${entry.slug}`;
}
