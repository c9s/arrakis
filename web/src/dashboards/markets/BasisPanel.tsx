"use client";

import { decimalsFor, fmt, signed } from "@/lib/format";
import type { TopicState } from "@/lib/marketdata/client";
import { useTopics } from "@/lib/marketdata/react";

import { quoteFromKlines, type Market } from "./markets";
import styles from "./markets.module.css";

interface Props {
  symbol: string;
  spot?: Market;
  perp?: Market;
}

/** The book mid when there is a synced book, else the last kline close. */
function reference(market: Market | undefined, book: TopicState | undefined, klines: TopicState | undefined) {
  const mid = book?.book?.mid();
  if (mid !== undefined) {
    const top = book!.book!.top(5);
    return { value: mid, source: "book mid", decimals: decimalsFor([...top.bids, ...top.asks].map((l) => l.price)) + 1 };
  }
  const q = quoteFromKlines(klines?.klines);
  if (q) return { value: q.last, source: "last close", decimals: q.decimals };
  return market ? { value: undefined, source: "waiting", decimals: 2 } : undefined;
}

export function BasisPanel({ symbol, spot, perp }: Props) {
  const topics = [spot?.depth, spot?.klines[0]?.topic, perp?.depth, perp?.klines[0]?.topic];
  const states = useTopics(topics.filter((t): t is string => !!t));
  const stateOf = (t?: string) => (t ? states[topics.filter((x) => !!x).indexOf(t)] : undefined);
  const s = reference(spot, stateOf(spot?.depth), stateOf(spot?.klines[0]?.topic));
  const p = reference(perp, stateOf(perp?.depth), stateOf(perp?.klines[0]?.topic));
  const basis = s?.value !== undefined && p?.value !== undefined ? p.value - s.value : undefined;
  const decimals = Math.max(s?.decimals ?? 2, p?.decimals ?? 2);

  return (
    <section aria-label="Spot and perpetual basis" className={`${styles.panel} ${styles.card}`}>
      <h2 className={styles.cardTitle}>
        Spot / perp basis<small>{symbol}</small>
      </h2>
      {!spot || !perp ? (
        <p className="muted" style={{ margin: 0, fontSize: 12 }}>
          Needs {symbol} on both spot and USDT-M from the same exchange; the service publishes {spot ? "spot" : "USDT-M"} only.
        </p>
      ) : (
        <div className={styles.stats}>
          <div>
            <div className={styles.statLabel}>Spot · {s?.source}</div>
            <div className={styles.statValue}>{fmt(s?.value, decimals)}</div>
          </div>
          <div>
            <div className={styles.statLabel}>Perp · {p?.source}</div>
            <div className={styles.statValue}>{fmt(p?.value, decimals)}</div>
          </div>
          <div>
            <div className={styles.statLabel}>Basis</div>
            <div className={`${styles.statValue} accent`}>{signed(basis, decimals)}</div>
          </div>
          <div>
            <div className={styles.statLabel}>Basis (bp)</div>
            <div className={`${styles.statValue} accent`}>
              {basis !== undefined && s?.value ? signed((basis / s.value) * 1e4, 2) : "—"}
            </div>
          </div>
        </div>
      )}
    </section>
  );
}
