"use client";

import { fmt, pct, signed } from "@/lib/format";
import { useTopics } from "@/lib/marketdata/react";

import { priceTopic, quoteOf, type Market, type VenueGroup } from "./markets";
import styles from "./markets.module.css";

interface Props {
  groups: VenueGroup[];
  spot?: Market;
  perp?: Market;
}

/** One line under the tabs: every market's last price, then the selected symbol's basis. */
export function TickerStrip({ groups, spot, perp }: Props) {
  const markets = groups.flatMap((g) => g.markets).filter((m) => priceTopic(m));
  const topics = markets.map((m) => priceTopic(m)!);
  const books = [spot?.depth, perp?.depth];
  const states = useTopics(topics);
  const [spotBook, perpBook] = useTopics(books.filter((t): t is string => !!t).length === 2 ? (books as string[]) : []);
  const spotMid = spotBook?.book?.mid();
  const perpMid = perpBook?.book?.mid();

  return (
    <div className={`${styles.ticker} mono`} aria-label="Ticker">
      {markets.map((m, i) => {
        const q = quoteOf(states[i]);
        const tone = q?.change === undefined ? "muted" : q.change >= 0 ? "up" : "down";
        const label = m.product === "spot" ? m.symbol : `${m.symbol}.P`;
        return (
          <span key={m.id}>
            <span className="muted">{label} </span>
            {q ? fmt(q.last, q.decimals) : "—"}{" "}
            <span className={tone}>
              {q?.change === undefined ? "" : q.change >= 0 ? "▲ " : "▼ "}
              {pct(q?.change)}
            </span>
          </span>
        );
      })}
      {spotMid !== undefined && perpMid !== undefined && (
        <span>
          <span className="muted">BASIS {spot!.symbol} </span>
          {signed(perpMid - spotMid, 2)} <span className="muted">({signed(((perpMid - spotMid) / spotMid) * 1e4, 1)} bp)</span>
        </span>
      )}
    </div>
  );
}
