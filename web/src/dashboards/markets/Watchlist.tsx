"use client";

import { useState } from "react";

import { fmt, pct, span } from "@/lib/format";
import { useNow, useTopics } from "@/lib/marketdata/react";

import { priceTopic, quoteOf, type VenueGroup } from "./markets";
import styles from "./markets.module.css";

interface Props {
  groups: VenueGroup[];
  selected: string;
  onSelect: (id: string) => void;
}

/** Every market the service publishes, by venue; the last price comes from its shortest kline topic. */
export function Watchlist({ groups, selected, onSelect }: Props) {
  const [filter, setFilter] = useState("");
  const markets = groups.flatMap((g) => g.markets);
  const topics = markets.flatMap((m) => priceTopic(m) ?? []);
  const states = useTopics(topics);
  const byTopic = new Map(topics.map((t, i) => [t, states[i]]));
  const now = useNow(60_000);

  const needle = filter.trim().toUpperCase();
  let oldest: number | undefined;

  return (
    <section aria-label="Watchlist" className={`${styles.panel} ${styles.watchlist}`}>
      <div className={styles.head}>
        <h2 className={styles.title}>Watchlist</h2>
        <label>
          <span className="visually-hidden">Filter symbols</span>
          <input
            className={styles.filter}
            placeholder="Filter…"
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
            spellCheck={false}
          />
        </label>
      </div>
      {groups.map((group) => {
        const rows = group.markets.filter((m) => !needle || m.symbol.includes(needle));
        if (!rows.length) return null;
        return (
          <div key={group.venue}>
            <h3 className={styles.venue}>{group.label}</h3>
            <table className={styles.t}>
              <thead>
                <tr>
                  <th scope="col" style={{ width: "44%" }}>Symbol</th>
                  <th scope="col" className={styles.num} style={{ width: "32%" }}>Last</th>
                  <th scope="col" className={styles.num} style={{ width: "24%" }}>Chg</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((m) => {
                  const topic = priceTopic(m);
                  const quote = quoteOf(topic ? byTopic.get(topic) : undefined);
                  if (quote?.since !== undefined) oldest = Math.min(oldest ?? Infinity, quote.since);
                  const isSelected = m.id === selected;
                  const tone = quote?.change === undefined ? "" : quote.change > 0 ? "up" : quote.change < 0 ? "down" : "";
                  return (
                    <tr
                      key={m.id}
                      className={isSelected ? `${styles.row} ${styles.rowSelected}` : styles.row}
                      onClick={() => onSelect(m.id)}
                    >
                      <th scope="row">
                        <button type="button" className={styles.rowButton} aria-pressed={isSelected} onClick={() => onSelect(m.id)}>
                          {m.symbol}
                        </button>
                      </th>
                      <td className={styles.num} title={m.klines.length ? undefined : "book mid"}>{quote ? fmt(quote.last, quote.decimals) : "…"}</td>
                      <td className={`${styles.num} ${tone}`}>{quote ? pct(quote.change) : "—"}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        );
      })}
      <p className={styles.note}>
        Change vs the first kline held{oldest !== undefined && now !== null ? ` (${span(now - oldest)})` : ""}, not a 24h ticker
      </p>
    </section>
  );
}
