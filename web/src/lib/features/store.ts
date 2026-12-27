import { History } from "../pricing/history";

/**
 * The feature service's frames (`crates/arrakis-feature-service/src/ws.rs`),
 * read by `FeatureClient` from its `/ws`: `topics` lists every topic with its kind
 * and fields; `snapshot` / `update` carry a topic's value (`seq` + 1 each);
 * `removed` ends one after a reload.
 */
export type FeatureStatus = "warming" | "ready" | "stale";
export type FeatureValue = number | null | Record<string, number | null>;

export interface TopicInfo {
  topic: string;
  kind: string;
  fields: string[];
}

export type FeatureFrame =
  | { type: "topics"; topics: TopicInfo[] }
  | { type: "snapshot" | "update"; seq: number; topic: string; at: number | null; status: FeatureStatus; value: FeatureValue }
  | { type: "removed"; seq: number; topic: string }
  /** Not from the service: the client's own connection opened or closed. */
  | { type: "connection"; status: "open" | "closed"; message?: string };

/** One feature topic as the page holds it; mutated in place, `version` changes with it. */
export class FeatureTopic {
  kind?: string;
  /** Field names of a record; empty for a number. */
  fields: string[] = [];
  status: FeatureStatus = "warming";
  at: number | null = null;
  value: FeatureValue = null;
  seq = -1;
  /** Snapshots after the first: the server resent the topic (a reload, or we read too slowly). */
  resyncs = 0;
  version = 0;
  readonly history: History;

  constructor(
    readonly topic: string,
    readonly feature: string,
    readonly key: string,
    historyPoints: number,
  ) {
    this.history = new History(historyPoints);
  }

  /** The number of one field (`""` for a number), or undefined. */
  number(field: string): number | undefined {
    const v = this.value;
    const x = v === null ? null : typeof v === "number" ? (field === "" ? v : null) : (v[field] ?? null);
    return x === null || !Number.isFinite(x) ? undefined : x;
  }
}

/** `feature:<name>:<key>` split; undefined for anything else. */
export function splitTopic(topic: string): { feature: string; key: string } | undefined {
  if (!topic.startsWith("feature:")) return undefined;
  const rest = topic.slice("feature:".length);
  const colon = rest.indexOf(":");
  if (colon <= 0) return undefined;
  return { feature: rest.slice(0, colon), key: rest.slice(colon + 1) };
}

/** Every topic's state, built from frames. Pure apart from mutation, so it is tested directly. */
export class FeatureStore {
  readonly topics = new Map<string, FeatureTopic>();
  /** Changes when topics come or go, or kinds become known. */
  listVersion = 0;
  /** Changes with any frame applied. */
  version = 0;
  connection: "connecting" | "open" | "closed" = "connecting";
  connectionMessage?: string;

  constructor(readonly historyPoints = 3600) {}

  private ensure(topic: string): FeatureTopic | undefined {
    let t = this.topics.get(topic);
    if (t) return t;
    const parts = splitTopic(topic);
    if (!parts) return undefined;
    t = new FeatureTopic(topic, parts.feature, parts.key, this.historyPoints);
    this.topics.set(topic, t);
    this.listVersion++;
    return t;
  }

  apply(frame: FeatureFrame): void {
    this.version++;
    switch (frame.type) {
      case "connection":
        this.connection = frame.status;
        this.connectionMessage = frame.message;
        this.listVersion++;
        return;
      case "topics":
        for (const info of frame.topics) {
          const t = this.ensure(info.topic);
          if (!t) continue;
          if (t.kind !== info.kind || t.fields.join() !== info.fields.join()) {
            t.kind = info.kind;
            t.fields = info.fields;
            t.version++;
            this.listVersion++;
          }
        }
        return;
      case "removed": {
        if (this.topics.delete(frame.topic)) this.listVersion++;
        return;
      }
      case "snapshot":
      case "update": {
        const t = this.ensure(frame.topic);
        if (!t) return;
        if (frame.type === "snapshot") {
          if (t.seq >= 0) t.resyncs++;
        } else if (t.seq >= 0 && frame.seq <= t.seq) {
          return; // already applied
        }
        t.seq = frame.seq;
        t.status = frame.status;
        t.at = frame.at;
        t.value = frame.value;
        // A record's fields before the topic list says them.
        if (frame.value !== null && typeof frame.value === "object" && t.fields.length === 0) {
          t.fields = Object.keys(frame.value);
          this.listVersion++;
        }
        if (frame.at !== null && frame.status !== "warming") {
          const second = Math.floor(frame.at / 1000);
          const v = frame.value;
          if (typeof v === "number") t.history.record(second, { "": v });
          else if (v !== null) {
            const values: Record<string, number | undefined> = {};
            for (const [k, x] of Object.entries(v)) values[k] = x ?? undefined;
            t.history.record(second, values);
          }
        }
        t.version++;
        return;
      }
    }
  }

  /** Topics grouped by feature name, sorted by name then key. */
  features(): FeatureGroup[] {
    const groups = new Map<string, FeatureTopic[]>();
    for (const t of this.topics.values()) {
      const list = groups.get(t.feature) ?? [];
      list.push(t);
      groups.set(t.feature, list);
    }
    return [...groups.entries()]
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([name, topics]) => {
        topics.sort((a, b) => a.key.localeCompare(b.key));
        return { name, kind: topics.find((t) => t.kind)?.kind, topics };
      });
  }
}

export interface FeatureGroup {
  name: string;
  kind?: string;
  topics: FeatureTopic[];
}

/** Counts per status. */
export function statusCounts(topics: readonly FeatureTopic[]): Record<FeatureStatus, number> {
  const out = { warming: 0, ready: 0, stale: 0 };
  for (const t of topics) out[t.status]++;
  return out;
}

/** A feature value for a table cell: about 4 significant digits, thousands grouped. */
export function formatValue(x: number | undefined): string {
  if (x === undefined) return "—";
  if (x === 0) return "0";
  const a = Math.abs(x);
  if (a >= 1e6) return x.toLocaleString("en-US", { maximumFractionDigits: 0 });
  if (a >= 1000) return x.toLocaleString("en-US", { maximumFractionDigits: 1 });
  if (a >= 1) return x.toFixed(Math.max(0, 3 - Math.floor(Math.log10(a))));
  if (a >= 1e-4) return x.toFixed(Math.min(8, 3 - Math.floor(Math.log10(a))));
  return x.toExponential(2);
}
