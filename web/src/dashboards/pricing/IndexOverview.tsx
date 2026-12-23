"use client";

import Link from "next/link";
import { useMemo } from "react";

import { decimalsForMagnitude, fmt, pct } from "@/lib/format";
import { useNow } from "@/lib/marketdata/react";
import type { PriceTopic } from "@/lib/pricing/client";
import type { IndexPrice } from "@/lib/pricing/protocol";
import { usePricingConnection, usePrices } from "@/lib/pricing/react";
import { symbolLabel } from "@/lib/symbols";

import { HealthBadge } from "./HealthBadge";
import {
  STATUS_LABELS,
  deviationFill,
  deviations,
  displayPrice,
  indexHealth,
  sourceColumns,
  sourceInfo,
  useDisplayCurrency,
  type DisplayCurrency,
} from "./pricing";
import styles from "./pricing.module.css";
import { Sparkline } from "./Sparkline";

/** `/pricing`: every index at a glance, then who is off from each. */
export function IndexOverview() {
  const client = usePricingConnection();
  const topics = useMemo(() => (client.topics ?? []).filter((t) => t.startsWith("index:")), [client.topics]);
  const states = usePrices(topics);
  const now = useNow(1000);
  const currency = useDisplayCurrency();

  if (client.topics === null) {
    return (
      <main className={styles.empty}>
        <p>{client.status === "open" ? "Loading topics…" : `Connecting to ${client.endpoint || "the pricing service"}…`}</p>
      </main>
    );
  }
  const indexes = states
    .map((s) => (s?.value?.type === "index" ? { state: s, value: s.value } : null))
    .filter((x): x is { state: PriceTopic; value: IndexPrice } => x !== null);

  return (
    <main className={styles.main}>
      <header className={styles.pageHead}>
        <h1>Index</h1>
        <p className="muted">What is each asset worth now, and can the price be trusted? Each index is the median
          of its sources&apos; mids, then their mean without outliers; click one for how it is made.</p>
      </header>
      <section className={styles.cards} aria-label="Indexes">
        {topics.map((topic, i) => {
          const s = states[i];
          const value = s?.value?.type === "index" ? s.value : null;
          return value && s ? (
            <IndexCard key={topic} state={s} value={value} now={now} currency={currency} />
          ) : (
            <div key={topic} className={`${styles.panel} ${styles.card}`}>
              <h2 className={styles.cardTitle}>{symbolLabel(topic.slice("index:".length))}</h2>
              <p className="muted">{s?.status === "error" ? s.error : "Waiting for a price…"}</p>
            </div>
          );
        })}
      </section>
      <DeviationMatrix indexes={indexes.map((x) => x.value)} />
    </main>
  );
}

function IndexCard({
  state,
  value,
  now,
  currency,
}: {
  state: PriceTopic;
  value: IndexPrice;
  now: number | null;
  currency: DisplayCurrency;
}) {
  const health = indexHealth(value, now ?? value.at);
  const [price, shownIn] = displayPrice(value, currency);
  const key = shownIn === value.quote ? "index" : `fx:${shownIn}`;
  const series = state.history.get(key);
  const decimals = price === undefined ? 2 : decimalsForMagnitude(price);
  const first = series?.v[0];
  const change = price !== undefined && first ? price / first - 1 : undefined;
  const format = (v: number) => fmt(v, decimals);

  return (
    <Link href={`/pricing/index/${value.name}`} className={`${styles.panel} ${styles.card} ${styles.cardLink}`}>
      <div className={styles.cardHead}>
        <h2 className={styles.cardTitle}>{symbolLabel(value.name)}</h2>
        <HealthBadge tone={health.tone} label={health.label} />
      </div>
      <div className={styles.price}>
        <span className="mono">{price === undefined ? "—" : format(price)}</span>
        <small>{shownIn}</small>
      </div>
      <Sparkline series={series} format={format} label={`${symbolLabel(value.name)} index in ${shownIn}`} />
      <dl className={styles.facts}>
        <div>
          <dt>Since open</dt>
          <dd className={`mono ${change === undefined || change === 0 ? "" : change > 0 ? "up" : "down"}`}>{pct(change, 3)}</dd>
        </div>
        <div>
          <dt title="Highest minus lowest included source">Source spread</dt>
          <dd className="mono">{health.spreadBps === undefined ? "—" : `${fmt(health.spreadBps, 1)} bps`}</dd>
        </div>
        <div>
          <dt>Sources</dt>
          <dd className="mono">
            {health.included}/{health.total}
          </dd>
        </div>
      </dl>
    </Link>
  );
}

/** Rows: indexes; columns: venues; cells: bps from the index (blue below, orange above). */
function DeviationMatrix({ indexes }: { indexes: IndexPrice[] }) {
  const columns = sourceColumns(indexes.flatMap((v) => v.sources.map((s) => sourceInfo(s.topic, v.quote))));
  if (!indexes.length) return null;
  return (
    <section className={styles.panel} aria-label="Deviation from the index">
      <div className={styles.head}>
        <h2 className={styles.title}>
          Each venue vs the index <small>bps, mid in the index&apos;s quote</small>
        </h2>
        <span className={`${styles.scale} mono`} aria-hidden="true">
          <span style={{ background: deviationFill(-20) }}>−20</span>
          <span style={{ background: deviationFill(-8) }}>below</span>
          <span>0</span>
          <span style={{ background: deviationFill(8) }}>above</span>
          <span style={{ background: deviationFill(20) }}>+20</span>
        </span>
      </div>
      <div className={styles.tableWrap}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th scope="col">Index</th>
              {columns.map((c) => (
                <th key={c.column} scope="col">
                  <span className={styles.swatch} style={{ color: c.color }} aria-hidden="true" />
                  {c.label}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {indexes.map((v) => {
              const devs = deviations(v);
              return (
                <tr key={v.name}>
                  <th scope="row">
                    <Link href={`/pricing/index/${v.name}`}>{symbolLabel(v.name)}</Link>
                  </th>
                  {columns.map((c) => {
                    const d = devs.get(c.column);
                    if (!d) return <td key={c.column} className="muted" />;
                    const excluded = d.status !== "included";
                    return (
                      <td
                        key={c.column}
                        style={{ background: deviationFill(d.bps) }}
                        className={excluded ? styles.excludedCell : undefined}
                        title={`${d.info.label}: ${d.bps === undefined ? "no price" : `${fmt(d.bps, 2)} bps`} · ${STATUS_LABELS[d.status]}`}
                      >
                        {d.bps === undefined ? "—" : fmt(d.bps, 1)}
                        {excluded && <span className={styles.cellTag}>{STATUS_LABELS[d.status]}</span>}
                      </td>
                    );
                  })}
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      <p className={styles.note}>
        A source quoted in another currency (USD, USDC) is converted first, so its distance includes the rate&apos;s.
        Struck-through cells are left out of the index.
      </p>
    </section>
  );
}
