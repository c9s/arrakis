"use client";

import { useMemo, useState } from "react";

import { groupMarkets, quoteFromTicker, type Market, type VenueGroup } from "@/dashboards/markets/markets";
import { OrderBookPanel } from "@/dashboards/markets/OrderBookPanel";
import { TradesPanel } from "@/dashboards/markets/TradesPanel";
import mstyles from "@/dashboards/markets/markets.module.css";
import { compact, decimalsFor, fmt, pct } from "@/lib/format";
import { useConnection, useTopics } from "@/lib/marketdata/react";

import { commonSymbols, compareQuotes, compareVenues, defaultVenues, symbolLabel } from "./compare";
import styles from "./compare.module.css";
import { LargeTradesPanel } from "./LargeTradesPanel";

/** One symbol across venues: a summary, then each venue's book and trades side by side. */
export function CompareDashboard() {
  const client = useConnection();
  const topics = client.topics;
  const venues = useMemo(() => compareVenues(groupMarkets(topics ?? [])), [topics]);
  const [picked, setPicked] = useState<string[]>();
  const [pickedSymbol, setPickedSymbol] = useState<string>();

  const selected = (picked ?? defaultVenues(venues)).filter((v) => venues.some((g) => g.venue === v));
  const symbols = commonSymbols(venues, selected);
  const symbol = pickedSymbol && symbols.includes(pickedSymbol) ? pickedSymbol : symbols[0];
  const columns: { group: VenueGroup; market: Market }[] = venues
    .filter((g) => selected.includes(g.venue))
    .flatMap((group) => {
      const market = group.markets.find((m) => m.symbol === symbol);
      return market ? [{ group, market }] : [];
    });

  const toggle = (venue: string) =>
    setPicked((prev) => {
      const current = prev ?? defaultVenues(venues);
      return current.includes(venue) ? current.filter((v) => v !== venue) : [...current, venue];
    });

  if (topics === null) {
    return (
      <main className={mstyles.empty}>
        <p>{client.status === "open" ? "Loading topics…" : `Connecting to ${client.endpoint || "the market data service"}…`}</p>
      </main>
    );
  }

  return (
    <main className={styles.main}>
      <section aria-label="Comparison settings" className={`${mstyles.panel} ${styles.controls}`}>
        <div className={styles.controlRow}>
          <span className={styles.label}>Venues</span>
          <div className={styles.options} role="group" aria-label="Venues">
            {venues.map((g) => (
              <button
                key={g.venue}
                type="button"
                className={styles.option}
                aria-pressed={selected.includes(g.venue)}
                onClick={() => toggle(g.venue)}
              >
                {g.label}
              </button>
            ))}
          </div>
        </div>
        <div className={styles.controlRow}>
          <span className={styles.label}>Symbol</span>
          <div className={styles.options} role="group" aria-label="Symbol">
            {symbols.length === 0 ? (
              <span className="muted" style={{ fontSize: 12 }}>
                {selected.length === 0 ? "Pick at least one venue." : "These venues share no symbol."}
              </span>
            ) : (
              symbols.map((s) => (
                <button
                  key={s}
                  type="button"
                  className={`${styles.option} mono`}
                  aria-pressed={s === symbol}
                  onClick={() => setPickedSymbol(s)}
                >
                  {symbolLabel(s)}
                </button>
              ))
            )}
          </div>
        </div>
      </section>

      {columns.length > 0 && symbol && (
        <>
          <Summary symbol={symbol} columns={columns} />
          <LargeTradesPanel
            key={symbol}
            symbol={symbol}
            columns={columns.map(({ group, market }) => ({ label: group.label, market }))}
          />
          <div className={styles.columns} style={{ ["--cols" as string]: columns.length }}>
            {columns.map(({ group, market }) => (
              <div key={market.id} className={styles.column}>
                <h2 className={styles.venue}>
                  {group.label}
                  <small className="mono">{market.symbol}</small>
                </h2>
                <OrderBookPanel market={market} />
                <TradesPanel market={market} />
              </div>
            ))}
          </div>
        </>
      )}
    </main>
  );
}

function Summary({ symbol, columns }: { symbol: string; columns: { group: VenueGroup; market: Market }[] }) {
  const depthStates = useTopics(columns.map((c) => c.market.depth ?? ""));
  const tradeStates = useTopics(columns.map((c) => c.market.trades ?? ""));
  const tickerStates = useTopics(columns.map((c) => c.market.ticker ?? ""));
  const tops = depthStates.map((s) => (s?.status === "live" && s.book?.synced ? s.book.top(1) : undefined));
  const { rows, crossed } = compareQuotes(
    columns.map((c, i) => ({ venue: c.group.venue, bid: tops[i]?.bids[0]?.p, ask: tops[i]?.asks[0]?.p })),
  );
  const prices = tops.flatMap((t) => [t?.bids[0]?.price, t?.asks[0]?.price]).filter((p): p is string => !!p);
  const decimals = decimalsFor(prices);
  const signed = (v: number | undefined, d: number) => (v === undefined ? "—" : `${v > 0 ? "+" : ""}${fmt(v, d)}`);

  return (
    <section aria-label={`${symbolLabel(symbol)} across venues`} className={mstyles.panel}>
      <div className={mstyles.head}>
        <h2 className={mstyles.title}>
          {symbolLabel(symbol)}
          <small>best bid and ask per venue</small>
        </h2>
        {crossed && <span className={`${mstyles.chip} ${styles.crossed}`}>CROSSED · bid above another venue&apos;s ask</span>}
      </div>
      <div className={styles.tableWrap}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th>Venue</th>
              <th>Bid</th>
              <th>Ask</th>
              <th>Mid</th>
              <th>Spread (bp)</th>
              <th>Mid vs avg (bp)</th>
              <th>Last</th>
              <th>24h</th>
              <th>24h high</th>
              <th>24h low</th>
              <th>24h volume</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r, i) => {
              const last = tradeStates[i]?.trades?.last;
              const ticker = tickerStates[i]?.ticker;
              const day = quoteFromTicker(ticker);
              const dayTone = day?.change === undefined ? undefined : day.change > 0 ? "up" : day.change < 0 ? "down" : undefined;
              const noTicker = columns[i]!.market.ticker ? "…" : "—";
              return (
                <tr key={r.venue}>
                  <td>{columns[i]!.group.label}</td>
                  <td className={r.bestBid ? styles.bestBid : undefined}>{fmt(r.bid, decimals)}</td>
                  <td className={r.bestAsk ? styles.bestAsk : undefined}>{fmt(r.ask, decimals)}</td>
                  <td>{fmt(r.mid, decimals + 1)}</td>
                  <td>{fmt(r.spreadBp, 2)}</td>
                  <td className={r.vsAverageBp === undefined ? undefined : r.vsAverageBp >= 0 ? "up" : "down"}>
                    {signed(r.vsAverageBp, 2)}
                  </td>
                  <td className={last ? (last.side === "buy" ? "up" : "down") : undefined}>
                    {last ? fmt(Number(last.price), decimals) : "—"}
                  </td>
                  <td className={dayTone} title={columns[i]!.market.ticker ? undefined : "no ticker topic published"}>
                    {day ? pct(day.change) : noTicker}
                  </td>
                  <td>{ticker ? fmt(Number(ticker.high), day!.decimals) : noTicker}</td>
                  <td>{ticker ? fmt(Number(ticker.low), day!.decimals) : noTicker}</td>
                  <td>{ticker ? compact(Number(ticker.volume)) : noTicker}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      <p className={mstyles.note}>
        Highlighted: the highest bid and the lowest ask across venues. Books shown only while in sync. 24h: each
        exchange&apos;s rolling ticker, volume in the base asset.
      </p>
    </section>
  );
}
