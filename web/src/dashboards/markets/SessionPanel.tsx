"use client";

import { compact, fmt, span, utcMinute } from "@/lib/format";
import { klineStats } from "@/lib/marketdata/klines";
import { useTopic } from "@/lib/marketdata/react";

import { klineDecimals, type Market } from "./markets";
import styles from "./markets.module.css";

interface Props {
  market: Market;
  topic?: string;
  interval?: string;
}

/** High, low, volume and VWAP over the klines held for the chart's topic. */
export function SessionPanel({ market, topic, interval }: Props) {
  const state = useTopic(topic);
  const list = state?.klines?.list ?? [];
  const stats = klineStats(list);
  const decimals = klineDecimals(list);
  const base = market.symbol.replace(/(USDT|USDC|USD|BTC|ETH)$/, "") || market.symbol;

  return (
    <section aria-label="Statistics over the klines held" className={`${styles.panel} ${styles.card}`}>
      <h2 className={styles.cardTitle}>
        Session
        <small>{stats ? `${stats.count} × ${interval} since ${utcMinute(stats.from)} (${span(stats.to - stats.from)})` : "klines held"}</small>
      </h2>
      {!stats ? (
        <p className="muted" style={{ margin: 0, fontSize: 12 }}>
          {topic ? "Waiting for klines…" : "No kline topic for this market."}
        </p>
      ) : (
        <div className={styles.stats}>
          <div>
            <div className={styles.statLabel}>High</div>
            <div className={styles.statValue}>{fmt(stats.high, decimals)}</div>
          </div>
          <div>
            <div className={styles.statLabel}>Low</div>
            <div className={styles.statValue}>{fmt(stats.low, decimals)}</div>
          </div>
          <div>
            <div className={styles.statLabel}>Volume</div>
            <div className={styles.statValue}>
              {compact(stats.volume)} <span className="muted" style={{ fontSize: 12 }}>{base}</span>
            </div>
          </div>
          <div>
            <div className={styles.statLabel}>VWAP</div>
            <div className={styles.statValue}>{fmt(stats.vwap, decimals)}</div>
          </div>
        </div>
      )}
    </section>
  );
}
