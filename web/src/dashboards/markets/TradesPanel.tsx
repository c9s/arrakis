"use client";

import { decimalsFor, fmt, utcTime } from "@/lib/format";
import { useNow, useTopic } from "@/lib/marketdata/react";
import { useSizeUnit } from "@/lib/marketdata/settings";
import { amountDecimals, splitSymbol } from "@/lib/symbols";

import { classifyTrades, ICEBERG_MIN_FILLS, ICEBERG_MIN_USD, venueLabel, type Market } from "./markets";
import styles from "./markets.module.css";
import { SizeUnitToggle } from "./SizeUnitToggle";

/** More rows than fit: the panel clips to the height its row gives it. */
const ROWS = 60;
/** Trades the large-trade threshold is taken from (more than are shown, for a steadier cut). */
const SAMPLE = 120;
const FLOW_WINDOW_MS = 60_000;

/** Time and sales for the selected market, newest first, with taker flow over the last minute. */
export function TradesPanel({ market }: { market: Market }) {
  const state = useTopic(market.trades);
  const now = useNow(1000);
  const tape = state?.trades;
  const sample = tape ? tape.recent(SAMPLE) : [];
  // Identical trades in the same millisecond show as one row with a count;
  // large trades: in the top tenth by notional of the sample (none when sizes
  // barely vary) and worth at least the floor (10,000 in dollar quotes).
  const { runs: allRuns, cut, floor } = classifyTrades(sample, splitSymbol(market.symbol)[1]);
  const runs = allRuns.slice(0, ROWS);
  const rows = runs.map((r) => r.trade);
  const priceDecimals = decimalsFor(rows.map((t) => t.price));
  const amount = useSizeUnit() === "amount";
  const [base, quote] = splitSymbol(market.symbol);
  const qtyDecimals = amount ? amountDecimals(quote) : Math.min(decimalsFor(rows.map((t) => t.quantity)), 6);
  /** What the size column shows: base size, or price × size. */
  const value = (t: { price: string; quantity: string }) => (amount ? Number(t.price) * Number(t.quantity) : Number(t.quantity));
  // The cut in the shown unit, for the footer (in base size at the latest price).
  const latestPrice = rows[0] ? Number(rows[0].price) : undefined;
  const inUnit = (v: number) => (amount ? v : latestPrice ? v / latestPrice : 0);
  const shownCut = Math.max(inUnit(cut), floor === undefined ? 0 : inUnit(floor));
  const unit = (amount ? quote : base) ?? "";
  const flow = tape && now !== null ? tape.flow(now - FLOW_WINDOW_MS) : undefined;
  const total = flow ? flow.buy + flow.sell : 0;
  const buyShare = total > 0 ? flow!.buy / total : undefined;

  return (
    <section
      aria-label="Trades"
      className={`${styles.panel} ${styles.trades}`}
      data-topic={market.trades}
      data-version={state?.version}
    >
      <div className={styles.head}>
        <h2 className={styles.title}>
          Trades
          <small>
            {venueLabel(market.exchange, market.product, market.testnet)} · {market.symbol}
          </small>
        </h2>
        {market.trades && state?.status === "live" && (
          <span className="muted mono" style={{ fontSize: 11 }}>
            {fmt(state.rate, 0)}/s
          </span>
        )}
      </div>
      {!market.trades ? (
        <p className={styles.placeholder}>No trade topic is published for {market.symbol} on {market.venue}.</p>
      ) : state?.status === "error" ? (
        <p className={styles.placeholder}>{state.error}</p>
      ) : (
        <>
          <div className={styles.bookCols}>
            <span>Time (UTC)</span>
            <span>Price</span>
            <SizeUnitToggle symbol={market.symbol} compact />
          </div>
          <div className={styles.tape} role="list" aria-label={`Latest ${market.symbol} trades`}>
            {rows.length === 0 && <p className={styles.placeholder}>Waiting for trades…</p>}
            {runs.map(({ trade: t, count, large, iceberg, notional }) => (
              <div
                key={t.id}
                role="listitem"
                className={`${styles.bookRow} ${large || iceberg ? styles.largeTrade : ""}`}
              >
                <span className="muted">{utcTime(t.time)}</span>
                <span className={t.side === "buy" ? "up" : "down"}>{fmt(Number(t.price), priceDecimals)}</span>
                <span>
                  {iceberg && (
                    <span
                      className={styles.iceberg}
                      title={`Possible iceberg: ${count} identical fills in one millisecond, ${fmt(notional, 0)} ${quote} in all`}
                    >
                      ICE
                    </span>
                  )}
                  {count > 1 && (
                    <span className={styles.repeat} title={`${count} identical trades in the same millisecond`}>
                      ×{count}
                    </span>
                  )}
                  {fmt(value(t), qtyDecimals)}
                </span>
              </div>
            ))}
          </div>
          <div className={styles.flow}>
            <div className={styles.flowBar} aria-hidden="true">
              <div className={styles.flowBuy} style={{ width: `${(buyShare ?? 0.5) * 100}%` }} />
            </div>
            <p className={`${styles.flowText} mono`}>
              {buyShare === undefined ? (
                <span className="muted">Taker flow · no trades in the last minute</span>
              ) : (
                <>
                  <span className="up">Buy {fmt(buyShare * 100, 0)}%</span>
                  <span className="muted"> · {fmt(flow!.count, 0)} trades, 60 s · </span>
                  <span className="down">Sell {fmt((1 - buyShare) * 100, 0)}%</span>
                </>
              )}
            </p>
            <p
              className={`${styles.largeNote} mono`}
              title={`Bold: in the top 10% by amount of the last ${sample.length} trades${
                floor === undefined ? "" : ` and worth at least ${fmt(floor, 0)} ${quote}`
              }. ICE: possible iceberg, at least ${ICEBERG_MIN_FILLS} identical fills in one millisecond worth ${fmt(ICEBERG_MIN_USD, 0)} or more in all`}
            >
              <b>Bold</b> = top 10% of last {fmt(sample.length, 0)}
              {floor !== undefined && `, ≥ ${fmt(floor, 0)} ${quote}`}
              {cut === Infinity
                ? sample.length < 10
                  ? " · too few trades yet"
                  : " · sizes too even, none marked"
                : ` · now ≥ ${fmt(shownCut, qtyDecimals)} ${unit}`}
            </p>
          </div>
        </>
      )}
    </section>
  );
}
