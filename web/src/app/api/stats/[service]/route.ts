import { NextResponse } from "next/server";

import { statsUrl } from "@/lib/stats";

/**
 * `/api/stats/pricing`, `/api/stats/marketdata`: the services' `/stats`,
 * fetched by the server (they send no CORS headers). Only the two configured
 * services, never a URL from the request.
 */
export async function GET(_request: Request, { params }: { params: Promise<{ service: string }> }) {
  const { service } = await params;
  const env = service === "pricing" ? process.env.PRICING_URL : service === "marketdata" ? process.env.MARKETDATA_URL : null;
  if (env === null) return NextResponse.json({ error: "unknown service" }, { status: 404 });
  const url = statsUrl(env, service === "pricing" ? 50061 : 50051);
  try {
    const response = await fetch(url, { cache: "no-store", signal: AbortSignal.timeout(4000) });
    if (!response.ok) return NextResponse.json({ error: `${service} answered ${response.status}` }, { status: 502 });
    return NextResponse.json(await response.json(), { headers: { "cache-control": "no-store" } });
  } catch {
    return NextResponse.json({ error: `${service} unreachable` }, { status: 502 });
  }
}
