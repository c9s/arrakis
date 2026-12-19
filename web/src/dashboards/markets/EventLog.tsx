"use client";

import { utcTime } from "@/lib/format";
import type { EventKind } from "@/lib/marketdata/client";
import { useConnection } from "@/lib/marketdata/react";

import styles from "./markets.module.css";

const TONE: Record<EventKind, string> = {
  connected: "up",
  subscribed: "up",
  recovered: "up",
  resync: "accent",
  stale: "warn",
  gap: "warn",
  closed: "down",
  error: "down",
};

/** Short topic names in the log: drop the exchange. */
function shortTopic(topic: string): string {
  return topic.split(":").slice(1).join(":");
}

export function EventLog() {
  const client = useConnection();
  const events = client.events.slice(0, 100);

  return (
    <section aria-label="Event log" className={`${styles.panel} ${styles.events}`}>
      <div className={styles.head}>
        <h2 className={styles.title}>Events</h2>
      </div>
      {events.length === 0 ? (
        <p className={styles.placeholder}>Nothing yet.</p>
      ) : (
        <ol className={`${styles.eventList} mono`}>
          {events.map((e, i) => (
            <li key={`${e.at}-${i}`}>
              <span className="muted">{utcTime(e.at)}</span>
              <span className={TONE[e.kind]}>{e.kind}</span>
              <span className={styles.eventText} title={e.topic ? `${e.topic} ${e.text}` : e.text}>
                {e.topic ? (e.kind === "subscribed" ? shortTopic(e.topic) : `${shortTopic(e.topic)} ${e.text}`) : e.text}
              </span>
            </li>
          ))}
        </ol>
      )}
    </section>
  );
}
