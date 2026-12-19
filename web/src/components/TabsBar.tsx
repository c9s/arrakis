"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

import { dashboardHref, dashboards } from "@/dashboards/registry";
import { utcTime } from "@/lib/format";
import type { ConnectionStatus } from "@/lib/marketdata/client";
import { useConnection, useNow } from "@/lib/marketdata/react";

import styles from "./TabsBar.module.css";

const STATUS: Record<ConnectionStatus, { label: string; tone: string }> = {
  idle: { label: "IDLE", tone: styles.off! },
  connecting: { label: "CONNECTING", tone: styles.wait! },
  open: { label: "LIVE", tone: styles.live! },
  reconnecting: { label: "RECONNECTING", tone: styles.wait! },
  closed: { label: "OFFLINE", tone: styles.off! },
};

/** The thin bar at the very top: dashboard tabs, then what all dashboards share. */
export function TabsBar() {
  const pathname = usePathname();
  const client = useConnection();
  const now = useNow(1000);
  const status = STATUS[client.status];

  return (
    <header className={styles.bar}>
      <Link href="/" className={styles.brand} aria-label="Arrakis home">
        <svg width="14" height="14" viewBox="0 0 22 22" fill="none" stroke="currentColor" strokeWidth="2.2" aria-hidden="true">
          <path d="M3 17 L9 9 L13 13 L19 4" />
          <path d="M3 20 H19" />
        </svg>
        ARRAKIS
      </Link>
      <nav aria-label="Dashboards" className={styles.tabs}>
        {dashboards.map((d) => {
          const href = dashboardHref(d);
          const active = pathname === href || pathname.startsWith(`${href}/`);
          return (
            <Link
              key={d.slug}
              href={href}
              title={d.description}
              aria-current={active ? "page" : undefined}
              className={active ? `${styles.tab} ${styles.active}` : styles.tab}
            >
              {d.title}
            </Link>
          );
        })}
      </nav>
      <div className={styles.spacer} />
      <div className={`${styles.meta} mono`}>
        <span className={`${styles.pill} ${status.tone}`} role="status">
          <span className={styles.dot} aria-hidden="true" />
          {status.label}
        </span>
        <span className={`${styles.endpoint} muted`}>{client.endpoint}</span>
        <span>
          <span className="muted">RTT </span>
          {client.status === "open" && client.rtt !== undefined ? `${client.rtt} ms` : "—"}
        </span>
        <span>
          {now === null ? "--:--:--" : utcTime(now)} <span className="muted">UTC</span>
        </span>
      </div>
    </header>
  );
}
