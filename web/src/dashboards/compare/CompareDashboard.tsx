"use client";

import { useMemo } from "react";

import { groupMarkets, quoteFromTicker, type Market, type VenueGroup } from "@/dashboards/markets/markets";
import { OrderBookPanel } from "@/dashboards/markets/OrderBookPanel";
import { TradesPanel } from "@/dashboards/markets/TradesPanel";
import { useQueryParam } from "@/dashboards/pricing/useQueryParam";
import mstyles from "@/dashboards/markets/markets.module.css";
import { compact, decimalsFor, decimalsForMagnitude, fmt, pct } from "@/lib/format";
import { useConnection, useTopics } from "@/lib/marketdata/react";

import {
  coinMarkets,
  commonCoins,
  compareQuotes,
  compareVenues,
  defaultVenues,
  formatQuotes,
  parseQuotes,
  pickMarket,
  splitSymbol,
  symbolLabel,
} from "./compare";
import styles from "./compare.module.css";
import { LargeTradesPanel } from "./LargeTradesPanel";
import { priceUnit, rate, rateNote, useRates, type Rates } from "./rates";

/** Currencies every price can be shown in, besides each market's own. */
const SHOW_IN = ["USDT", "USD", "TWD"];
const AS_TRADED = "own";

interface Column {
  group: VenueGroup;
  market: Market;
  /** The market's own quote. */
  quote: string | undefined;
  /** Every market the venue has for the coin. */
  choices: Market[];
}

/** One coin across venues, each venue in a quote of its own: a summary, then each venue's book and trades side by side. */
export function CompareDashboard() {
  const client = useConnection();
  const topics = client.topics;
  const venues = useMemo(() => compareVenues(groupMarkets(topics ?? [])), [topics]);
  const [venuesText, setVenuesText] = useQueryParam("venues", "");
  const [pickedCoin, setCoin] = useQueryParam("coin", "");
  const [quotesText, setQuotesText] = useQueryParam("quotes", "");
  const [shownIn, setShownIn] = useQueryParam("prices", AS_TRADED);

  // "none": every venue was unpicked, unlike no choice yet.
  const picked = venuesText === "" ? defaultVenues(venues) : venuesText.split(",");
  const selected = picked.filter((v) => venues.some((g) => g.venue === v));
  const coins = commonCoins(venues, selected);
  const coin = coins.includes(pickedCoin) ? pickedCoin : coins[0];
  const quotes = parseQuotes(quotesText);
  const columns: Column[] = venues
    .filter((g) => selected.includes(g.venue))
    .flatMap((group) => {
      const choices = coin ? coinMarkets(group, coin) : [];
      const market = pickMarket(choices, quotes.get(group.venue));
      return market ? [{ group, market, choices, quote: splitSymbol(market.symbol)[1] }] : [];
    });

  const target = SHOW_IN.includes(shownIn) ? shownIn : undefined;
  const own = [...new Set(columns.map((c) => c.quote))];
  // What venues are compared in: the currency shown, else the quote they share, else USDT.
  const common = target ?? (own.length > 1 ? "USDT" : own[0]);
  const rates = useRates([...own, common].filter((q): q is string => !!q), topics ?? []);
  const unitOf = (c: Column) => priceUnit(rates, c.quote, target ?? c.quote);

  const toggle = (venue: string) => {
    const next = selected.includes(venue) ? selected.filter((v) => v !== venue) : [...selected, venue];
    setVenuesText(next.length === 0 ? "none" : next.join(","));
  };
  const pickQuote = (venue: string, symbol: string, preferred: boolean) => {
    const next = new Map(quotes);
    const quote = splitSymbol(symbol)[1];
    if (preferred || !quote) next.delete(venue);
    else next.set(venue, quote);
    setQuotesText(formatQuotes(next));
  };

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
          <span className={styles.label}>Coin</span>
          <div className={styles.options} role="group" aria-label="Coin">
            {coins.length === 0 ? (
              <span className="muted" style={{ fontSize: 12 }}>
                {selected.length === 0 ? "Pick at least one venue." : "These venues share no coin."}
              </span>
            ) : (
              coins.map((s) => (
                <button
                  key={s}
                  type="button"
                  className={`${styles.option} mono`}
                  aria-pressed={s === coin}
                  onClick={() => setCoin(s)}
                >
                  {s}
                </button>
              ))
            )}
          </div>
        </div>
        <div className={styles.controlRow}>
          <span className={styles.label}>Prices</span>
          <div className={styles.options} role="group" aria-label="Prices">
            {[AS_TRADED, ...SHOW_IN].map((q) => (
              <button
                key={q}
                type="button"
                className={styles.option}
                aria-pressed={q === (target ?? AS_TRADED)}
                title={q === AS_TRADED ? "Each venue in its market's own quote" : `Every price and amount converted to ${q}`}
                onClick={() => setShownIn(q)}
              >
                {q === AS_TRADED ? "As traded" : `In ${q}`}
              </button>
            ))}
          </div>
        </div>
      </section>

      {columns.length > 0 && coin && (
        <>
          <Summary coin={coin} columns={columns} rates={rates} common={common} target={target} />
          <LargeTradesPanel
            key={coin}
            coin={coin}
            columns={columns.map(({ group, market }) => ({ label: group.label, market }))}
            rates={rates}
            common={common}
            target={target}
          />
          <div className={styles.columns} style={{ ["--cols" as string]: columns.length }}>
            {columns.map((c) => (
              <div key={c.group.venue} className={styles.column}>
                <div className={styles.venueHead}>
                  <h2 className={styles.venue}>
                    {c.group.label}
                    <small className="mono">{symbolLabel(c.market.symbol)}</small>
                  </h2>
                  {c.choices.length > 1 && (
                    <div className={styles.quotes} role="group" aria-label={`${c.group.label} quote`}>
                      {c.choices.map((m, i) => (
                        <button
                          key={m.id}
                          type="button"
                          className={`${styles.option} mono`}
                          aria-pressed={m.id === c.market.id}
                          title={`Show ${symbolLabel(m.symbol)}`}
                          onClick={() => pickQuote(c.group.venue, m.symbol, i === 0)}
                        >
                          {splitSymbol(m.symbol)[1] ?? m.symbol}
                        </button>
                      ))}
                    </div>
                  )}
                </div>
                <OrderBookPanel key={`book ${c.market.id}`} market={c.market} unit={unitOf(c)} />
                <TradesPanel key={`trades ${c.market.id}`} market={c.market} unit={unitOf(c)} />
              </div>
            ))}
          </div>
        </>
      )}
    </main>
  );
}

interface SummaryProps {
  coin: string;
  columns: Column[];
  rates: Rates;
  /** The currency venues are compared in. */
  common: string | undefined;
  /** The currency prices are shown in; undefined: each market's own. */
  target: string | undefined;
}

function Summary({ coin, columns, rates, common, target }: SummaryProps) {
  const depthStates = useTopics(columns.map((c) => c.market.depth ?? ""));
  const tradeStates = useTopics(columns.map((c) => c.market.trades ?? ""));
  const tickerStates = useTopics(columns.map((c) => c.market.ticker ?? ""));
  const tops = depthStates.map((s) => (s?.status === "live" && s.book?.synced ? s.book.top(1) : undefined));
  const inCommon = (i: number, price: number | undefined) => {
    const r = rate(rates, columns[i]!.quote, common);
    return price === undefined || r === undefined ? undefined : price * r;
  };
  const { rows, crossed } = compareQuotes(
    columns.map((c, i) => ({ venue: c.group.venue, bid: inCommon(i, tops[i]?.bids[0]?.p), ask: inCommon(i, tops[i]?.asks[0]?.p) })),
  );
  const mixed = new Set(columns.map((c) => c.quote)).size > 1;
  // Venues in one quote share their decimals, so their prices line up.
  const decimalsOf = (quote: string | undefined) =>
    decimalsFor(
      tops.flatMap((t, i) => (columns[i]!.quote === quote ? [t?.bids[0]?.price, t?.asks[0]?.price] : [])).filter((p): p is string => !!p),
    );
  const signed = (v: number | undefined, d: number) => (v === undefined ? "—" : `${v > 0 ? "+" : ""}${fmt(v, d)}`);

  return (
    <section aria-label={`${coin} across venues`} className={mstyles.panel}>
      <div className={mstyles.head}>
        <h2 className={mstyles.title}>
          {coin}
          <small>best bid and ask per venue{target ? `, in ${target}` : ""}</small>
        </h2>
        {crossed && <span className={`${mstyles.chip} ${styles.crossed}`}>CROSSED{mixed && ` in ${common}`} · bid above another venue&apos;s ask</span>}
      </div>
      <div className={styles.tableWrap}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th>Venue</th>
              <th>Market</th>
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
              const c = columns[i]!;
              const { quote } = c;
              const shown = rate(rates, quote, target ?? quote);
              const price = (value: string | number | undefined, own: number, extra = 0) => {
                if (value === undefined || shown === undefined) return "—";
                const v = Number(value) * shown;
                return fmt(v, (shown === 1 ? own : decimalsForMagnitude(v)) + extra);
              };
              const top = tops[i];
              const [bid, ask] = [top?.bids[0]?.p, top?.asks[0]?.p];
              const decimals = decimalsOf(quote);
              const last = tradeStates[i]?.trades?.last;
              const ticker = tickerStates[i]?.ticker;
              const day = quoteFromTicker(ticker);
              const dayTone = day?.change === undefined ? undefined : day.change > 0 ? "up" : day.change < 0 ? "down" : undefined;
              const noTicker = c.market.ticker ? "…" : "—";
              return (
                <tr key={r.venue}>
                  <td>{c.group.label}</td>
                  <td>{symbolLabel(c.market.symbol)}</td>
                  <td className={r.bestBid ? styles.bestBid : undefined}>{price(bid, decimals)}</td>
                  <td className={r.bestAsk ? styles.bestAsk : undefined}>{price(ask, decimals)}</td>
                  <td>{price(bid !== undefined && ask !== undefined ? (bid + ask) / 2 : undefined, decimals, 1)}</td>
                  <td>{fmt(r.spreadBp, 2)}</td>
                  <td className={r.vsAverageBp === undefined ? undefined : r.vsAverageBp >= 0 ? "up" : "down"}>
                    {signed(r.vsAverageBp, 2)}
                  </td>
                  <td className={last ? (last.side === "buy" ? "up" : "down") : undefined}>
                    {price(last?.price, decimals)}
                  </td>
                  <td className={dayTone} title={c.market.ticker ? undefined : "no ticker topic published"}>
                    {day ? pct(day.change) : noTicker}
                  </td>
                  <td>{ticker ? price(ticker.high, day!.decimals) : noTicker}</td>
                  <td>{ticker ? price(ticker.low, day!.decimals) : noTicker}</td>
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
        {(mixed || target) && (
          <>
            {" "}
            Venues are compared in {common}, at the live mid of the books between the quotes
            {rateNote(rates, [...columns.map((c) => c.quote), common])}; past prices are converted at the same rate.
          </>
        )}
      </p>
    </section>
  );
}
