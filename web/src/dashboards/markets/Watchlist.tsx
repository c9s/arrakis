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

/** Every market the service publishes, by venue, priced from its 24h ticker, else its shortest kline topic, else its book. */
export function Watchlist({ groups, selected, onSelect }: Props) {
  const [filter, setFilter] = useState("");
  const markets = groups.flatMap((g) => g.markets);
  const topics = markets.flatMap((m) => priceTopic(m) ?? []);
  const states = useTopics(topics);
  const byTopic = new Map(topics.map((t, i) => [t, states[i]]));
  const now = useNow(60_000);

  const needle = filter.trim().toUpperCase();
  const quotes = new Map(markets.map((m) => {
    const topic = priceTopic(m);
    return [m.id, quoteOf(topic ? byTopic.get(topic) : undefined)];
  }));
  let oldest: number | undefined;
  const bases = new Set<string>();
  for (const quote of quotes.values()) {
    if (!quote) continue;
    bases.add(quote.basis);
    if (quote.basis === "klines" && quote.since !== undefined) oldest = Math.min(oldest ?? Infinity, quote.since);
  }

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
                  <th scope="col" className={styles.num} style={{ width: "24%" }}>
                    {bases.size === 1 && bases.has("24h") ? "24h" : "Chg"}
                  </th>
                </tr>
              </thead>
              <tbody>
                {rows.map((m) => {
                  const quote = quotes.get(m.id);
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
                      <td
                        className={`${styles.num} ${tone}`}
                        title={quote?.basis === "24h" ? "24h change (exchange ticker)" : quote?.basis === "klines" ? "change vs the first kline held" : undefined}
                      >
                        {quote ? pct(quote.change) : "—"}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        );
      })}
      <p className={styles.note}>
        {!bases.has("klines")
          ? "Change over 24h, from the exchange's rolling ticker"
          : `${bases.has("24h") ? "24h change where a ticker is published; elsewhere change" : "Change"} vs the first kline held${
              oldest !== undefined && now !== null ? ` (${span(now - oldest)})` : ""
            }`}
      </p>
    </section>
  );
}
