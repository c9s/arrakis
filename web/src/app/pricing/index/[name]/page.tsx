import type { Metadata } from "next";

import { IndexDetail } from "@/dashboards/pricing/IndexDetail";

interface Params {
  params: Promise<{ name: string }>;
}

export async function generateMetadata({ params }: Params): Promise<Metadata> {
  const { name } = await params;
  return { title: `${decodeURIComponent(name)} index` };
}

export default async function IndexPage({ params }: Params) {
  const { name } = await params;
  return <IndexDetail name={decodeURIComponent(name)} />;
}
