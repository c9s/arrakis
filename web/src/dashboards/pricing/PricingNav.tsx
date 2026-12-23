"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

import type { ConnectionStatus } from "@/lib/marketdata/client";
import { usePricingConnection } from "@/lib/pricing/react";

import { setDisplayCurrency, useDisplayCurrency, type DisplayCurrency } from "./pricing";
import styles from "./pricing.module.css";

/** The pricing pages, each with one question to answer. Those without `href` are not built yet. */
export const PRICING_PAGES: { title: string; question: string; href?: string }[] = [
  { title: "Index", question: "What is each asset worth now, and can the price be trusted?", href: "/pricing" },
  { title: "Execution", question: "Where to trade N USD, and at what cost?" },
  { title: "Derivatives", question: "How far are contracts from spot?" },
  { title: "Spreads", question: "Do cross-venue spreads pay after fees?" },
  { title: "FX", question: "Are the conversion rates and stablecoin pegs steady?" },
  { title: "Health", question: "Can the prices shown be trusted right now?" },
];

const STATUS: Record<ConnectionStatus, { label: string; tone: string }> = {
  idle: { label: "IDLE", tone: styles.toneWarn! },
  connecting: { label: "CONNECTING", tone: styles.toneWarn! },
  open: { label: "LIVE", tone: styles.toneOk! },
  reconnecting: { label: "RECONNECTING", tone: styles.toneWarn! },
  closed: { label: "OFFLINE", tone: styles.toneBad! },
};

const CURRENCIES: { value: DisplayCurrency; label: string }[] = [
  { value: "quote", label: "Quote" },
  { value: "TWD", label: "TWD" },
];

/** The second bar of the pricing pages: the pages, the pricing connection, the display currency. */
export function PricingNav() {
  const pathname = usePathname();
  const client = usePricingConnection();
  const status = STATUS[client.status];
  const currency = useDisplayCurrency();
  return (
    <div className={styles.nav}>
      <nav aria-label="Pricing pages" className={styles.pages}>
        {PRICING_PAGES.map((p) => {
          if (!p.href) {
            return (
              <span key={p.title} className={`${styles.page} ${styles.pageSoon}`} title={`${p.question} (not built yet)`}>
                {p.title}
              </span>
            );
          }
          const active = pathname === p.href || pathname.startsWith(`${p.href}/index/`);
          return (
            <Link
              key={p.title}
              href={p.href}
              title={p.question}
              aria-current={active ? "page" : undefined}
              className={active ? `${styles.page} ${styles.pageActive}` : styles.page}
            >
              {p.title}
            </Link>
          );
        })}
      </nav>
      <div className={`${styles.navMeta} mono`}>
        <span className={styles.segmented} role="group" aria-label="Display currency">
          {CURRENCIES.map((c) => (
            <button key={c.value} type="button" aria-pressed={currency === c.value} onClick={() => setDisplayCurrency(c.value)}>
              {c.label}
            </button>
          ))}
        </span>
        <span className={`${styles.badge} ${status.tone}`} role="status" title={client.endpoint}>
          <span aria-hidden="true">●</span> PRICING {status.label}
        </span>
        <span>
          <span className="muted">RTT </span>
          {client.status === "open" && client.rtt !== undefined ? `${client.rtt} ms` : "—"}
        </span>
      </div>
    </div>
  );
}
