"use client";

import Link from "next/link";
import { useMemo } from "react";

import { age, compact, decimalsForMagnitude, fmt, signed } from "@/lib/format";
import { useNow } from "@/lib/marketdata/react";
import { bps } from "@/lib/pricing/history";
import { num, quoteTopic, type BookQuote, type IndexPrice } from "@/lib/pricing/protocol";
import { usePrice, usePricingConnection, usePrices } from "@/lib/pricing/react";
import { symbolLabel } from "@/lib/symbols";

import { HealthBadge } from "./HealthBadge";
import { LinesChart, type Line } from "./LinesChart";
import { STATUS_LABELS, displayPrice, indexHealth, sourceInfo, useDisplayCurrency, type SourceInfo } from "./pricing";
import styles from "./pricing.module.css";
import { WeightsChart } from "./WeightsChart";

/** Charts redraw at most once a second: their points are one a second. */
const CHART_MS = 1000;

/** `/pricing/index/<name>`: how one index is made, and who moves it. */
export function IndexDetail({ name }: { name: string }) {
  const topic = `index:${name}`;
  const client = usePricingConnection();
  const state = usePrice(topic);
  const now = useNow(1000);
  const currency = useDisplayCurrency();
  const others = (client.topics ?? []).filter((t) => t.startsWith("index:"));
  const value = state?.value?.type === "index" ? state.value : null;

  const nav = (
    <nav className={styles.indexPicker} aria-label="Indexes">
      {others.map((t) => {
        const n = t.slice("index:".length);
        return (
          <Link key={t} href={`/pricing/index/${n}`} aria-current={n === name ? "page" : undefined}>
            {symbolLabel(n)}
          </Link>
        );
      })}
    </nav>
  );

  if (client.topics !== null && !client.topics.includes(topic)) {
    return (
      <main className={styles.main}>
        {nav}
        <p className={styles.placeholder}>No index named {name}.</p>
      </main>
    );
  }
  if (!value) {
    return (
      <main className={styles.main}>
        {nav}
        <p className={styles.placeholder}>{state?.status === "error" ? state.error : "Waiting for a price…"}</p>
      </main>
    );
  }

  const health = indexHealth(value, now ?? value.at);
  const [price, shownIn] = displayPrice(value, currency);
  const decimals = price === undefined ? 2 : decimalsForMagnitude(price);

  return (
    <main className={styles.main}>
      {nav}
      <section className={`${styles.panel} ${styles.summary}`} aria-label="Summary">
        <div>
          <h1 className={styles.summaryTitle}>
            {symbolLabel(value.name)} <small>index</small>
          </h1>
          <div className={styles.price}>
            <span className="mono">{price === undefined ? "—" : fmt(price, decimals)}</span>
            <small>{shownIn}</small>
          </div>
        </div>
        <dl className={styles.facts}>
          <div>
            <dt>Median</dt>
            <dd className="mono">{fmt(num(value.median), decimalsForMagnitude(num(value.median) ?? 1))}</dd>
          </div>
          <div>
            <dt title="Mean without outliers">Index ({value.quote})</dt>
            <dd className="mono">{fmt(num(value.index), decimalsForMagnitude(num(value.index) ?? 1))}</dd>
          </div>
          {Object.entries(value.converted).map(([c, p]) => (
            <div key={c}>
              <dt>In {c}</dt>
              <dd className="mono">{fmt(num(p), decimalsForMagnitude(num(p) ?? 1))}</dd>
            </div>
          ))}
          <div>
            <dt>Source spread</dt>
            <dd className="mono">{health.spreadBps === undefined ? "—" : `${fmt(health.spreadBps, 1)} bps`}</dd>
          </div>
          <div>
            <dt>Updated</dt>
            <dd className="mono">{age(health.ageMs)} ago</dd>
          </div>
        </dl>
        <div className={styles.summarySide}>
          {health.tone === "ok" ? (
            <HealthBadge tone={health.tone} label={health.label} />
          ) : (
            <Link href="/pricing/health" title="See why on the Health page">
              <HealthBadge tone={health.tone} label={`${health.label} →`} />
            </Link>
          )}
          <nav className={styles.jumps} aria-label={`More on ${symbolLabel(value.name)}`}>
            <Link href={`/pricing/execution?asset=${value.name}`}>Cost to trade →</Link>
            <Link href={`/pricing/spreads?asset=${value.name}`}>Spreads →</Link>
            {client.topics?.includes(`mark:${value.name}-PERP`) && (
              <Link href={`/pricing/derivatives?asset=${value.name}`}>Perpetual →</Link>
            )}
          </nav>
        </div>
      </section>
      <IndexCharts topic={topic} />
      <SourcesTable value={value} now={now} />
    </main>
  );
}

/** The charts, from the topic's history; re-rendered once a second. */
function IndexCharts({ topic }: { topic: string }) {
  const state = usePrice(topic, CHART_MS);
  const value = state?.value?.type === "index" ? state.value : null;
  const history = state?.history;
  const sources: SourceInfo[] = useMemo(
    () => (value ? value.sources.map((s) => sourceInfo(s.topic, value.quote)) : []),
    // The source list only changes with the config.
    [value?.sources.map((s) => s.topic).join(",")],
  );
  if (!value || !history) return null;
  const version = history.version;
  const reference = num(value.index) ?? 1;
  const decimals = decimalsForMagnitude(reference);

  const priceLines: Line[] = [
    { id: "index", label: "Index", color: "#4c9aff", series: history.get("index") },
    { id: "median", label: "Median", color: "#8d98a8", dashed: true, series: history.get("median") },
  ];
  const devLines: Line[] = sources.map((s) => ({
    id: s.topic,
    label: s.label,
    color: s.color,
    dashed: s.converted,
    series: history.get(`dev:${s.topic}`),
  }));

  return (
    <div className={styles.chartGrid}>
      <section className={styles.panel} aria-label="Index over time">
        <div className={styles.head}>
          <h2 className={styles.title}>
            Index and median <small>{value.quote}, one point a second since this page opened</small>
          </h2>
        </div>
        <LinesChart lines={priceLines} version={version} format={(v) => fmt(v, decimals)} label="Index and median" />
      </section>
      <section className={styles.panel} aria-label="Each source vs the index">
        <div className={styles.head}>
          <h2 className={styles.title}>
            Each source vs the index <small>bps; dashed: converted from another quote</small>
          </h2>
        </div>
        <LinesChart
          lines={devLines}
          version={version}
          format={(v) => `${signed(v, 1)} bps`}
          baseline={0}
          label="Source deviation from the index, bps"
        />
      </section>
      <section className={`${styles.panel} ${styles.wide}`} aria-label="Weights">
        <div className={styles.head}>
          <h2 className={styles.title}>
            Weights <small>each source&apos;s share of the index; a dropped source leaves a gap the rest fill</small>
          </h2>
        </div>
        <WeightsChart history={history} sources={sources} />
      </section>
    </div>
  );
}

/** Each source now: its price and distance, weight, status, and its book's spread, liquidity and age. */
function SourcesTable({ value, now }: { value: IndexPrice; now: number | null }) {
  const quoteTopics = value.sources.map((s) => quoteTopic(s.topic));
  const quotes = usePrices(quoteTopics);
  const index = num(value.index);
  const decimals = decimalsForMagnitude(index ?? 1);
  return (
    <section className={styles.panel} aria-label="Sources">
      <div className={styles.head}>
        <h2 className={styles.title}>
          Sources <small>{value.sources.length} order books</small>
        </h2>
      </div>
      <div className={styles.tableWrap}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th scope="col">Source</th>
              <th scope="col">Price ({value.quote})</th>
              <th scope="col">vs index</th>
              <th scope="col">Weight</th>
              <th scope="col">Status</th>
              <th scope="col">Spread</th>
              <th scope="col" title="Order book value within the band of the mid, bid / ask, in USD">
                Liquidity ±1%
              </th>
              <th scope="col">Book age</th>
            </tr>
          </thead>
          <tbody>
            {value.sources.map((s, i) => {
              const info = sourceInfo(s.topic, value.quote);
              const q = quotes[i]?.value?.type === "book" ? (quotes[i]!.value as BookQuote) : null;
              const price = num(s.price);
              const dev = bps(price, index);
              const weight = num(s.weight) ?? 0;
              const bid = num(q?.bid);
              const ask = num(q?.ask);
              const mid = num(q?.mid);
              const spread = bid !== undefined && ask !== undefined && mid ? ((ask - bid) / mid) * 10_000 : undefined;
              const band = num(q?.liquidity.band);
              return (
                <tr key={s.topic} className={s.status === "included" ? undefined : styles.excludedRow}>
                  <th scope="row">
                    <span
                      className={info.converted ? `${styles.swatch} ${styles.swatchDashed}` : styles.swatch}
                      style={{ color: info.color }}
                      aria-hidden="true"
                    />
                    {info.label}
                  </th>
                  <td>{fmt(price, decimals)}</td>
                  <td>{dev === undefined ? "—" : `${signed(dev, 2)} bps`}</td>
                  <td>
                    <span className={styles.weightBar}>
                      <span style={{ width: `${Math.round(weight * 100)}%`, background: info.color }} />
                    </span>
                    {s.status === "included" ? `${(weight * 100).toFixed(1)}%` : "—"}
                  </td>
                  <td>
                    {s.status === "included" ? (
                      STATUS_LABELS[s.status]
                    ) : (
                      <Link href="/pricing/health" title="See this source on the Health page">
                        {STATUS_LABELS[s.status]} →
                      </Link>
                    )}
                  </td>
                  <td>{spread === undefined ? "—" : `${fmt(spread, spread < 0.1 ? 3 : 2)} bps`}</td>
                  <td title={band === undefined ? undefined : `within ±${band * 100}% of the mid`}>
                    {compact(num(q?.liquidity.bid_in_currency))} / {compact(num(q?.liquidity.ask_in_currency))}
                  </td>
                  <td>{q && now !== null ? age(now - q.book_time) : "—"}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}
