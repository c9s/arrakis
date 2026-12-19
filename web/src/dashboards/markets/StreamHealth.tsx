"use client";

import { age, fmt } from "@/lib/format";
import type { TopicState } from "@/lib/marketdata/client";
import { useAllTopics, useNow } from "@/lib/marketdata/react";

import styles from "./markets.module.css";

function stateCell(s: TopicState) {
  switch (s.status) {
    case "live":
      return <span className="up">● ok</span>;
    case "stale":
      return <span className="warn">◐ stale</span>;
    case "error":
      return <span className="down" title={s.error}>✕ error</span>;
    default:
      return <span className="muted">○ waiting</span>;
  }
}

/** Every topic this page holds: is what it shows current? */
export function StreamHealth() {
  const states = useAllTopics();
  const now = useNow(1000);

  return (
    <section aria-label="Stream health" className={`${styles.panel} ${styles.health}`}>
      <div className={styles.head}>
        <h2 className={styles.title}>
          Stream health<small>{states.length} topics</small>
        </h2>
      </div>
      <div className={styles.scroll}>
        <table className={styles.t} style={{ minWidth: 640 }}>
          <thead>
            <tr>
              <th scope="col" style={{ width: "40%" }}>Topic</th>
              <th scope="col" style={{ width: "10%" }}>Type</th>
              <th scope="col" className={styles.num} style={{ width: "12%" }}>Seq</th>
              <th scope="col" className={styles.num} style={{ width: "10%" }}>Msg/s</th>
              <th scope="col" className={styles.num} style={{ width: "9%" }}>Resyncs</th>
              <th scope="col" className={styles.num} style={{ width: "10%" }}>Last</th>
              <th scope="col" style={{ width: "9%" }}>State</th>
            </tr>
          </thead>
          <tbody>
            {states.map((s) => (
              <tr key={s.key}>
                <th scope="row" className="mono" style={{ fontWeight: 400 }}>{s.key}</th>
                <td>{s.info?.channel === "depth" ? "book" : (s.info?.channel ?? "?")}</td>
                <td className={styles.num}>{s.seq >= 0 ? fmt(s.seq, 0) : "—"}</td>
                <td className={styles.num}>{fmt(s.rate, 0)}</td>
                <td className={`${styles.num} ${s.resyncs + s.gaps > 0 ? "warn" : ""}`} title={s.gaps ? `${s.gaps} gaps seen by this page` : undefined}>
                  {fmt(s.resyncs + s.gaps, 0)}
                </td>
                <td className={styles.num}>{now !== null && s.lastAt ? age(now - s.lastAt) : "—"}</td>
                <td>{stateCell(s)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}
