"use client";

import Link from "next/link";
import { useMemo, useState } from "react";

import { fmt, signed } from "@/lib/format";
import { useNow } from "@/lib/marketdata/react";
import { quoteTopic, type BookQuote, type IndexPrice } from "@/lib/pricing/protocol";
import { usePrices, usePricingConnection } from "@/lib/pricing/react";
import { rates, type MarketDataStats, type PricingStats } from "@/lib/stats";

import { countedShare, duration, sourceRows, strip, type Cell, type SourceRow } from "./health";
import { HealthBadge } from "./HealthBadge";
import { indexHealth } from "./pricing";
import styles from "./pricing.module.css";
import { useStats } from "./useStats";

const WINDOWS = [
  { label: "5 min", seconds: 300 },
  { label: "15 min", seconds: 900 },
  { label: "1 h", seconds: 3600 },
];
const CELLS = 120;

/** `/pricing/health`: can the prices shown right now be trusted? */
export function HealthPage() {
  const client = usePricingConnection();
  const now = useNow(1000);
  const indexTopics = useMemo(() => (client.topics ?? []).filter((t) => t.startsWith("index:")), [client.topics]);
  const indexStates = usePrices(indexTopics, 1000);
  const indexes = indexStates.flatMap((s) => (s?.value?.type === "index" ? [s.value] : []));
  const sourceTopics = indexes.flatMap((v) => v.sources.map((s) => s.topic));
  const quoteStates = usePrices(
    sourceTopics.map((t) => quoteTopic(t)),
    1000,
  );
  const quotes = new Map<string, BookQuote>();
  sourceTopics.forEach((t, i) => {
    const v = quoteStates[i]?.value;
    if (v?.type === "book") quotes.set(t, v as BookQuote);
  });
  const pricing = useStats<PricingStats>("pricing");
  const md = useStats<MarketDataStats>("marketdata");
  const mdTopics = new Map((md.data?.topics ?? []).map((t) => [t.topic, t]));
  const mdRates = md.data
    ? rates(
        md.prev && { now: md.prev.now, items: md.prev.topics },
        { now: md.data.now, items: md.data.topics },
        (t) => t.topic,
        (t) => t.updates,
      )
    : new Map<string, number>();

  if (client.topics === null || now === null) return <main className={styles.empty}><p>Connecting to the pricing service…</p></main>;
  const rows = sourceRows(indexes, quotes, mdTopics, mdRates, now);
  const problems = rows.filter((r) => r.tone !== "ok");
  const healths = indexes.map((v) => [v, indexHealth(v, now)] as const);
  const badIndexes = healths.filter(([, h]) => h.tone === "bad");

  return (
    <main className={styles.main}>
      <section
        className={`${styles.panel} ${styles.verdict} ${badIndexes.length ? styles.verdictBad : problems.length ? styles.verdictWarn : ""}`}
        aria-live="polite"
        aria-label="Verdict"
      >
        <p className={styles.verdictLead}>
          {badIndexes.length
            ? `${badIndexes.length} of ${indexes.length} indexes cannot be trusted right now.`
            : problems.length
              ? `Every index is priced; ${problems.length} of ${rows.length} sources need a look.`
              : `Every index is priced from all ${rows.length} sources.`}
        </p>
        <div className={styles.verdictBadges}>
          {healths.map(([v, h]) => (
            <Link key={v.name} href={`/pricing/index/${v.name}`} className={styles.verdictIndex}>
              <b>{v.name}</b> <HealthBadge tone={h.tone} label={h.label} />
            </Link>
          ))}
        </div>
      </section>

      <CountingTimeline indexes={indexes} states={indexStates} />
      <SourcesTable rows={rows} />
      <div className={styles.chartGrid3}>
        <PricingServicePanel stats={pricing.data} error={pricing.error} now={now} />
        <MarketDataPanel stats={md.data} error={md.error} now={now} />
        <BrowserPanel now={now} />
      </div>
    </main>
  );
}

function CountingTimeline({ indexes, states }: { indexes: IndexPrice[]; states: ReturnType<typeof usePrices> }) {
  const [window, setWindow] = useState(WINDOWS[0]!.seconds);
  const to = Math.floor(Date.now() / 1000) + 1;
  const from = to - window;
  return (
    <section className={styles.panel} aria-label="Sources counted over time">
      <div className={styles.head}>
        <h2 className={styles.title}>
          Counted in the index <small>per source, since this visit to the pricing pages</small>
        </h2>
        <div className={`${styles.legend} ${styles.legendRow}`}>
          <span>
            <i className={`${styles.cellKey} ${styles.cellIn}`} /> Counted
          </span>
          <span>
            <i className={`${styles.cellKey} ${styles.cellOut}`} /> Left out
          </span>
          <span>
            <i className={`${styles.cellKey} ${styles.cellNone}`} /> No data
          </span>
          <span className={styles.segmentedLarge} role="group" aria-label="Window">
            {WINDOWS.map((w) => (
              <button key={w.seconds} type="button" aria-pressed={w.seconds === window} onClick={() => setWindow(w.seconds)}>
                {w.label}
              </button>
            ))}
          </span>
        </div>
      </div>
      <div className={styles.strips}>
        {indexes.map((v) => {
          const history = states.find((s) => s?.key === `index:${v.name}`)?.history;
          return (
            <div key={v.name} className={styles.stripGroup}>
              <h3>{v.name}</h3>
              {v.sources.map((s) => {
                const series = history?.get(`w:${s.topic}`);
                const cells = strip(series, from, to, CELLS);
                const share = countedShare(series);
                const label = `${s.topic.replace(":depth:", " ")}`;
                return (
                  <div key={s.topic} className={styles.stripRow}>
                    <span className={styles.stripLabel} title={label}>
                      {label.split(":")[0]} {label.split(" ")[1]}
                    </span>
                    <StripCells cells={cells} label={`${v.name} ${label}`} />
                    <span className={`${styles.stripShare} mono`}>{share === undefined ? "—" : `${fmt(share * 100, share < 1 && share > 0.995 ? 1 : 0)}%`}</span>
                  </div>
                );
              })}
            </div>
          );
        })}
      </div>
      <p className={styles.note}>
        A cell is left out when the source was not counted at any second in it (outlier, no book, no rate). The share is
        over everything recorded since the visit started.
      </p>
    </section>
  );
}

function StripCells({ cells, label }: { cells: Cell[]; label: string }) {
  const out = cells.filter((c) => c === "out").length;
  return (
    <svg
      className={styles.stripSvg}
      viewBox={`0 0 ${cells.length * 4} 10`}
      preserveAspectRatio="none"
      role="img"
      aria-label={`${label}: ${out ? `left out in ${out} of ${cells.length} cells` : "never left out"}`}
    >
      {cells.map((c, i) =>
        c === "none" ? null : <rect key={i} x={i * 4} y={0} width={3.4} height={10} className={c === "in" ? styles.cellIn : styles.cellOut} />,
      )}
    </svg>
  );
}

function SourcesTable({ rows }: { rows: SourceRow[] }) {
  return (
    <section className={styles.panel} aria-label="Sources">
      <div className={styles.head}>
        <h2 className={styles.title}>
          Sources <small>the ones to look at first; book age is since the book last changed</small>
        </h2>
      </div>
      <div className={styles.tableWrap}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th scope="col">Index</th>
              <th scope="col" className={styles.leftCell}>
                Source
              </th>
              <th scope="col" className={styles.leftCell}>
                State
              </th>
              <th scope="col">vs index</th>
              <th scope="col">Weight</th>
              <th scope="col">Book age</th>
              <th scope="col" title="Book updates a second, from the market data service">
                Updates/s
              </th>
              <th scope="col" title="Book resyncs: sequence gaps, and drops for lagging behind">
                Resyncs
              </th>
              <th scope="col">Last resync</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={`${r.index}|${r.source}`}>
                <th scope="row">
                  <Link href={`/pricing/index/${r.index}`}>{r.index}</Link>
                </th>
                <td className={styles.leftCell}>
                  <span className={r.info.converted ? `${styles.swatch} ${styles.swatchDashed}` : styles.swatch} style={{ color: r.info.color }} aria-hidden="true" />
                  <span className={styles.textInk}>{r.info.label}</span>
                </td>
                <td className={styles.leftCell}>
                  <HealthBadge tone={r.tone} label={r.note} />
                </td>
                <td>{r.deviationBps === undefined ? "—" : `${signed(r.deviationBps, 1)} bps`}</td>
                <td>{r.weight === undefined ? "—" : `${fmt(r.weight * 100, 1)}%`}</td>
                <td>{r.bookAgeMs === undefined ? "—" : duration(r.bookAgeMs)}</td>
                <td>{r.updatesPerSecond === undefined ? "—" : fmt(r.updatesPerSecond, r.updatesPerSecond < 10 ? 1 : 0)}</td>
                <td>{r.gaps === undefined ? "—" : r.gaps + (r.drops ?? 0)}</td>
                <td>{r.lastStale ? `${duration(Date.now() - r.lastStale)} ago` : "never"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function Facts({ items }: { items: [string, string][] }) {
  return (
    <dl className={styles.kv}>
      {items.map(([k, v]) => (
        <div key={k}>
          <dt>{k}</dt>
          <dd className="mono">{v}</dd>
        </div>
      ))}
    </dl>
  );
}

function PricingServicePanel({ stats, error, now }: { stats?: PricingStats; error?: string; now: number }) {
  const fresh = stats?.topics.filter((t) => t.last_update !== null && stats.now - t.last_update < 10_000).length;
  return (
    <section className={styles.panel} aria-label="Pricing service">
      <div className={styles.head}>
        <h2 className={styles.title}>Pricing service</h2>
        {error ? (
          <HealthBadge tone="bad" label={error} />
        ) : stats ? (
          <HealthBadge tone={stats.feed_connects > stats.feed_disconnects ? "ok" : "bad"} label={stats.feed_connects > stats.feed_disconnects ? "Fed" : "No feed"} />
        ) : null}
      </div>
      {stats && (
        <Facts
          items={[
            ["Up", duration(now - stats.started_at)],
            ["Market data feed connects / losses", `${stats.feed_connects} / ${stats.feed_disconnects}`],
            ["Last feed loss", stats.last_disconnected ? `${duration(now - stats.last_disconnected)} ago` : "never"],
            ["Topics updated in 10 s", `${fresh} of ${stats.topics.length}`],
          ]}
        />
      )}
    </section>
  );
}

function MarketDataPanel({ stats, error, now }: { stats?: MarketDataStats; error?: string; now: number }) {
  const connected = stats?.sessions.filter((s) => s.connects > s.disconnects).length;
  return (
    <section className={styles.panel} aria-label="Market data service">
      <div className={styles.head}>
        <h2 className={styles.title}>Market data service</h2>
        {error ? (
          <HealthBadge tone="bad" label={error} />
        ) : stats ? (
          <HealthBadge tone={connected === stats.sessions.length ? "ok" : "warn"} label={`${connected} of ${stats.sessions.length} venues connected`} />
        ) : null}
      </div>
      {stats && (
        <>
          <Facts items={[["Up", duration(now - stats.started_at)]]} />
          <table className={styles.table}>
            <thead>
              <tr>
                <th scope="col">Venue</th>
                <th scope="col">Connects / losses</th>
                <th scope="col">Connected for</th>
              </tr>
            </thead>
            <tbody>
              {stats.sessions.map((s) => (
                <tr key={s.session}>
                  <th scope="row">{s.session}</th>
                  <td>
                    {s.connects} / {s.disconnects}
                  </td>
                  <td>{s.connects > s.disconnects && s.last_connected ? duration(now - s.last_connected) : "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </section>
  );
}

function BrowserPanel({ now }: { now: number }) {
  const client = usePricingConnection();
  const states = client.allStates();
  const total = (f: (s: (typeof states)[number]) => number) => states.reduce((a, s) => a + f(s), 0);
  const resyncs = total((s) => s.resyncs);
  const gaps = total((s) => s.gaps);
  const oldest = Math.max(0, ...states.filter((s) => s.lastAt).map((s) => now - s.lastAt!));
  return (
    <section className={styles.panel} aria-label="This browser">
      <div className={styles.head}>
        <h2 className={styles.title}>This browser</h2>
        <HealthBadge
          tone={client.status === "open" ? (resyncs + gaps ? "warn" : "ok") : "bad"}
          label={client.status === "open" ? (resyncs + gaps ? "Caught up after falling behind" : "Keeping up") : client.status}
        />
      </div>
      <Facts
        items={[
          ["Round trip", client.rtt === undefined ? "—" : `${fmt(client.rtt, 0)} ms`],
          ["Topics held", String(states.length)],
          ["Updates a second", fmt(total((s) => s.rate), 0)],
          ["Resyncs (fell behind) / gaps", `${resyncs} / ${gaps}`],
          ["Longest wait for a topic", states.length ? duration(oldest) : "—"],
        ]}
      />
    </section>
  );
}
