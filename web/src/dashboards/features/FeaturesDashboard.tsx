"use client";

import { useState } from "react";

import { VENUE_COLORS } from "@/dashboards/aggregate/aggregate";
import { LinesChart, type Line } from "@/dashboards/pricing/LinesChart";
import { useQueryParam } from "@/dashboards/pricing/useQueryParam";
import { age } from "@/lib/format";
import { FeatureProvider, useFeatureClient, useFeatureVersion } from "@/lib/features/react";
import { formatValue, statusCounts, type FeatureGroup, type FeatureStatus, type FeatureTopic } from "@/lib/features/store";

import styles from "./features.module.css";

/** `url`: the feature service's WebSocket, from `FEATURE_URL` on the server. */
export function FeaturesDashboard({ url }: { url?: string }) {
  return (
    <FeatureProvider url={url}>
      <Features />
    </FeatureProvider>
  );
}

const STATUS_CLASS: Record<FeatureStatus, string> = {
  ready: styles.ready!,
  warming: styles.warming!,
  stale: styles.stale!,
};

function Features() {
  const client = useFeatureClient();
  const store = client.store;
  // The list re-renders when topics come and go or statuses change, at most once a second.
  useFeatureVersion(() => `${store.listVersion}:${[...store.topics.values()].map((t) => t.status[0]).join("")}`, 1000);
  const groups = store.features();
  const [selected, setSelected] = useQueryParam("feature", "");
  const [filter, setFilter] = useState("");
  const shown = groups.filter((g) => !filter || g.name.includes(filter) || (g.kind ?? "").includes(filter));
  const group = groups.find((g) => g.name === selected) ?? shown[0];
  const all = [...store.topics.values()];
  const counts = statusCounts(all);

  return (
    <main className={styles.main}>
      <header className={styles.top}>
        <div>
          <h1>Features</h1>
          <p className="muted">
            Every feature the feature service computes, live. Click a value to chart it; history is kept in this page from when it opened.
          </p>
        </div>
        <div className={styles.meta}>
          <span className={`${styles.badge} ${store.connection === "open" ? styles.ready : store.connection === "connecting" ? styles.warming : styles.stale}`}>
            {store.connection === "open" ? "live" : store.connection === "connecting" ? "connecting" : (store.connectionMessage ?? "disconnected")}
          </span>
          <span className="mono muted">
            {all.length} topics · <span className={styles.readyText}>{counts.ready} ready</span> · {counts.warming} warming ·{" "}
            <span className={counts.stale ? styles.staleText : undefined}>{counts.stale} stale</span>
          </span>
        </div>
      </header>
      <div className={styles.body}>
        <nav className={styles.list} aria-label="Features">
          <input
            className={styles.search}
            placeholder="Filter by name or kind"
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
            aria-label="Filter features"
          />
          {shown.map((g) => (
            <GroupButton key={g.name} group={g} active={g === group} onClick={() => setSelected(g.name)} />
          ))}
          {groups.length === 0 && <p className={styles.placeholder}>Waiting for the feature service…</p>}
        </nav>
        {group ? <FeaturePanel key={group.name} group={group} /> : <div className={styles.empty}>No features yet</div>}
      </div>
    </main>
  );
}

function GroupButton({ group, active, onClick }: { group: FeatureGroup; active: boolean; onClick: () => void }) {
  const c = statusCounts(group.topics);
  return (
    <button type="button" className={`${styles.item} ${active ? styles.itemActive : ""}`} onClick={onClick} aria-pressed={active}>
      <span className={styles.itemName}>{group.name}</span>
      <span className={styles.itemMeta}>
        <span className="muted">{group.kind ?? "…"}</span>
        <span className="mono" title={`${c.ready} ready, ${c.warming} warming, ${c.stale} stale`}>
          {c.stale > 0 && <span className={styles.staleText}>{c.stale} stale · </span>}
          <span className={c.ready === group.topics.length ? styles.readyText : "muted"}>{c.ready}</span>
          <span className="muted">/{group.topics.length}</span>
        </span>
      </span>
    </button>
  );
}

/** The fields of a group's topics (a number: one column, ""). */
function fieldsOf(group: FeatureGroup): string[] {
  for (const t of group.topics) if (t.fields.length > 0) return t.fields;
  return [""];
}

function FeaturePanel({ group }: { group: FeatureGroup }) {
  // Values re-render with the refresh setting.
  useFeatureVersion(() => group.topics.map((t) => t.version).join(","));
  const fields = fieldsOf(group);
  const [pick, setPick] = useState<{ key: string; field: string } | null>(null);
  const [compare, setCompare] = useState(false);
  const chosen = pick && group.topics.some((t) => t.key === pick.key) ? pick : { key: group.topics[0]?.key ?? "", field: fields[0] ?? "" };
  const now = Date.now();

  return (
    <section className={styles.panel}>
      <div className={styles.head}>
        <h2 className={styles.title}>
          {group.name} <small>{group.kind}</small>
        </h2>
        <span className="muted mono">{group.topics.length} keys</span>
      </div>
      <FeatureChart group={group} field={chosen.field} keyName={chosen.key} compare={compare} onCompare={setCompare} />
      <div className={styles.tableWrap}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th>Key</th>
              <th>Status</th>
              <th className={styles.num}>Age</th>
              {fields.map((f) => (
                <th key={f} className={styles.num}>
                  {f || "value"}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {group.topics.map((t) => (
              <Row key={t.key} topic={t} fields={fields} now={now} chosen={chosen} onPick={setPick} />
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function Row({
  topic,
  fields,
  now,
  chosen,
  onPick,
}: {
  topic: FeatureTopic;
  fields: string[];
  now: number;
  chosen: { key: string; field: string };
  onPick: (p: { key: string; field: string }) => void;
}) {
  return (
    <tr className={topic.status === "stale" ? styles.rowStale : undefined}>
      <td className="mono">{topic.key}</td>
      <td>
        <span className={`${styles.dot} ${STATUS_CLASS[topic.status]}`} aria-hidden />
        {topic.status}
      </td>
      <td className={`${styles.num} mono muted`}>{topic.at ? age(now - topic.at) : "—"}</td>
      {fields.map((f) => {
        const active = chosen.key === topic.key && chosen.field === f;
        return (
          <td key={f} className={`${styles.num} mono`}>
            <button
              type="button"
              className={`${styles.cell} ${active ? styles.cellActive : ""}`}
              onClick={() => onPick({ key: topic.key, field: f })}
              title={`Chart ${f || "value"} of ${topic.key}`}
            >
              {formatValue(topic.number(f))}
            </button>
          </td>
        );
      })}
    </tr>
  );
}

function FeatureChart({
  group,
  field,
  keyName,
  compare,
  onCompare,
}: {
  group: FeatureGroup;
  field: string;
  keyName: string;
  compare: boolean;
  onCompare: (on: boolean) => void;
}) {
  const many = group.topics.length > 1;
  const topics = compare && many ? group.topics.slice(0, VENUE_COLORS.length) : group.topics.filter((t) => t.key === keyName);
  const lines: Line[] = topics.map((t, i) => ({
    id: `${t.key}|${field}`,
    label: t.key,
    color: VENUE_COLORS[i % VENUE_COLORS.length]!,
    series: t.history.get(field),
  }));
  const version = topics.reduce((sum, t) => sum + t.history.version, 0);
  return (
    <div className={styles.chart}>
      <div className={styles.chartHead}>
        <span>
          <strong>{field || "value"}</strong> <span className="muted">{compare && many ? "every key" : keyName}</span>
        </span>
        {many && (
          <label className={styles.toggle}>
            <input type="checkbox" checked={compare} onChange={(e) => onCompare(e.target.checked)} /> Compare keys
            {group.topics.length > VENUE_COLORS.length && <span className="muted"> (first {VENUE_COLORS.length})</span>}
          </label>
        )}
      </div>
      {lines.some((l) => (l.series?.t.length ?? 0) > 1) ? (
        <LinesChart key={lines.map((l) => l.id).join()} lines={lines} version={version} format={(v) => formatValue(v)} height={220} label={`${group.name} ${field}`} />
      ) : (
        <div className={styles.chartEmpty}>Collecting… a point a second while the value is ready or stale</div>
      )}
    </div>
  );
}
