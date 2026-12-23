"use client";

import { compact, fmt, pct, span, utcMinute } from "@/lib/format";
import { klineStats } from "@/lib/marketdata/klines";
import type { Ticker } from "@/lib/marketdata/protocol";
import { useTopic } from "@/lib/marketdata/react";

import { klineDecimals, tickerDecimals, type Market } from "./markets";
import styles from "./markets.module.css";

interface Props {
  market: Market;
  topic?: string;
  interval?: string;
}

function baseAsset(symbol: string): string {
  return symbol.replace(/(USDT|USDC|USD|BTC|ETH)$/, "") || symbol;
}

function Stat({ label, children, tone }: { label: string; children: React.ReactNode; tone?: string }) {
  return (
    <div>
      <div className={styles.statLabel}>{label}</div>
      <div className={`${styles.statValue} ${tone ?? ""}`}>{children}</div>
    </div>
  );
}

/** The exchange's rolling 24h statistics when the market has a ticker topic, else stats over the klines held. */
export function SessionPanel({ market, topic, interval }: Props) {
  const ticker = useTopic(market.ticker);
  if (market.ticker) {
    return <TickerStats market={market} ticker={ticker?.ticker ?? null} error={ticker?.status === "error" ? ticker.error : undefined} />;
  }
  return <KLineStats market={market} topic={topic} interval={interval} />;
}

function TickerStats({ market, ticker, error }: { market: Market; ticker: Ticker | null; error?: string }) {
  const decimals = ticker ? tickerDecimals(ticker) : 2;
  const open = Number(ticker?.open);
  const last = Number(ticker?.last);
  const change = ticker && open > 0 ? last / open - 1 : undefined;
  const volume = Number(ticker?.volume);
  // MAX sends no quote volume (0): unknown, not zero turnover.
  const quoteVolume = Number(ticker?.quote_volume) > 0 ? Number(ticker?.quote_volume) : undefined;
  const vwap = volume > 0 && quoteVolume !== undefined ? quoteVolume / volume : undefined;
  const tone = change === undefined ? "" : change > 0 ? "up" : change < 0 ? "down" : "";

  return (
    <section aria-label="24 hour statistics" className={`${styles.panel} ${styles.card}`}>
      <h2 className={styles.cardTitle}>
        24h
        <small>rolling window · exchange ticker</small>
      </h2>
      {!ticker ? (
        <p className="muted" style={{ margin: 0, fontSize: 12 }}>
          {error ?? "Waiting for the first ticker…"}
        </p>
      ) : (
        <div className={styles.stats3}>
          <Stat label="Change" tone={tone}>{pct(change)}</Stat>
          <Stat label="High">{fmt(Number(ticker.high), decimals)}</Stat>
          <Stat label="Low">{fmt(Number(ticker.low), decimals)}</Stat>
          <Stat label="Volume">
            {compact(volume)} <span className="muted" style={{ fontSize: 12 }}>{baseAsset(market.symbol)}</span>
          </Stat>
          <Stat label="Turnover">{compact(quoteVolume)}</Stat>
          <Stat label="VWAP">{fmt(vwap, decimals)}</Stat>
        </div>
      )}
    </section>
  );
}

function KLineStats({ market, topic, interval }: Props) {
  const state = useTopic(topic);
  const list = state?.klines?.list ?? [];
  const stats = klineStats(list);
  const decimals = klineDecimals(list);

  return (
    <section aria-label="Statistics over the klines held" className={`${styles.panel} ${styles.card}`}>
      <h2 className={styles.cardTitle}>
        Session
        <small>{stats ? `${stats.count} × ${interval} since ${utcMinute(stats.from)} (${span(stats.to - stats.from)})` : "klines held"}</small>
      </h2>
      {!stats ? (
        <p className="muted" style={{ margin: 0, fontSize: 12 }}>
          {topic ? "Waiting for klines…" : "No kline or ticker topic for this market."}
        </p>
      ) : (
        <div className={styles.stats}>
          <Stat label="High">{fmt(stats.high, decimals)}</Stat>
          <Stat label="Low">{fmt(stats.low, decimals)}</Stat>
          <Stat label="Volume">
            {compact(stats.volume)} <span className="muted" style={{ fontSize: 12 }}>{baseAsset(market.symbol)}</span>
          </Stat>
          <Stat label="VWAP">{fmt(stats.vwap, decimals)}</Stat>
        </div>
      )}
    </section>
  );
}
