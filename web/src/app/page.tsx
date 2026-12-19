import { redirect } from "next/navigation";

import { dashboardHref, defaultDashboard } from "@/dashboards/registry";

export default function Home() {
  redirect(dashboardHref(defaultDashboard));
}
