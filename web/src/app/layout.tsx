import type { Metadata, Viewport } from "next";
import { connection } from "next/server";
import { IBM_Plex_Mono, IBM_Plex_Sans } from "next/font/google";
import type { ReactNode } from "react";

import { TabsBar } from "@/components/TabsBar";

import { Providers } from "./providers";
import "./globals.css";

const sans = IBM_Plex_Sans({ subsets: ["latin"], weight: ["400", "500", "600"], variable: "--font-sans" });
const mono = IBM_Plex_Mono({ subsets: ["latin"], weight: ["400", "500", "600"], variable: "--font-mono" });

export const metadata: Metadata = {
  title: { default: "Arrakis", template: "%s · Arrakis" },
  description: "Live market data from the arrakis market data service",
};

export const viewport: Viewport = { themeColor: "#0a0e13" };

export default async function RootLayout({ children }: { children: ReactNode }) {
  // Read at request time, not baked into the build: one build serves any host.
  await connection();
  const url = process.env.MARKETDATA_URL || undefined;
  return (
    <html lang="en" className={`${sans.variable} ${mono.variable}`}>
      <body>
        <Providers url={url}>
          <TabsBar />
          {children}
        </Providers>
      </body>
    </html>
  );
}
