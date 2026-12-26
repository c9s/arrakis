"use client";

import { useMemo, useState } from "react";

import { symbolLabel, symbolOrder } from "@/dashboards/compare/compare";
import cstyles from "@/dashboards/compare/compare.module.css";
import { setBookGroup, useBookGroup } from "@/dashboards/markets/bookGroup";
import { groupMarkets, stepDecimals, type VenueGroup } from "@/dashboards/markets/markets";
import mstyles from "@/dashboards/markets/markets.module.css";
import { SizeUnitToggle } from "@/dashboards/markets/SizeUnitToggle";
import { decimalsFor, fmt } from "@/lib/format";
import { takerFee } from "@/lib/fees";
import { useConnection, useTopics } from "@/lib/marketdata/react";
import { useSizeUnit } from "@/lib/marketdata/settings";
import { amountDecimals, splitSymbol } from "@/lib/symbols";

import {
  aggregate,
  aggregateSteps,
  assignSlots,
  defaultStep,
  MAX_VENUES,
  VENUE_COLORS,
  type AggregateRow,
  type VenueBook,
} from "./aggregate";
import styles from "./aggregate.module.css";

const ROWS = 20;

/** 0.346 -> "35%"; unsigned, unlike `pct`. */
const percent = (ratio: number, decimals = 0) => `${(ratio * 100).toFixed(decimals)}%`;
/** Picked first, when published. */
const PREFERRED = ["binance:spot", "coinbase:spot", "okx:spot", "bybit:spot", "kraken:spot"];

/** Venues with at least one order book. */
function bookVenues(groups: readonly VenueGroup[]): VenueGroup[] {
  return groups.map((g) => ({ ...g, markets: g.markets.filter((m) => !!m.depth) })).filter((g) => g.markets.length > 0);
}

/** Several venues' books for one symbol merged into one ladder, each row split by venue. */
export function AggregateDashboard() {
  const client = useConnection();
  const topics = client.topics;
  const venues = useMemo(() => bookVenues(groupMarkets(topics ?? [])), [topics]);
  const [picked, setPicked] = useState<string[]>();
  const [slotMemo, setSlotMemo] = useState<Record<string, number>>({});
  const [pickedSymbol, setPickedSymbol] = useState<string>();
  const [withFees, setWithFees] = useState(false);

  const fallback = useMemo(() => {
    const present = PREFERRED.filter((v) => venues.some((g) => g.venue === v));
    return present.length > 0 ? present : venues.slice(0, 4).map((g) => g.venue);
  }, [venues]);
  const selected = (picked ?? fallback).filter((v) => venues.some((g) => g.venue === v)).slice(0, MAX_VENUES);
  const slots = assignSlots(selected, slotMemo);
  // Every symbol a picked venue has, with how many of them have it.
  const coverage = new Map<string, number>();
  for (const g of venues.filter((g) => selected.includes(g.venue)))
    for (const m of g.markets) coverage.set(m.symbol, (coverage.get(m.symbol) ?? 0) + 1);
  const symbols = [...coverage.keys()].sort(symbolOrder);
  const widest = symbols.reduce<string | undefined>(
    (best, s) => (best === undefined || coverage.get(s)! > coverage.get(best)! ? s : best),
    undefined,
  );
  const symbol = pickedSymbol && symbols.includes(pickedSymbol) ? pickedSymbol : widest;

  const toggle = (venue: string) => {
    const current = selected;
    const next = current.includes(venue) ? current.filter((v) => v !== venue) : [...current, venue];
    if (next.length > MAX_VENUES) return;
    setSlotMemo(assignSlots(next, slots));
    setPicked(next);
  };

  if (topics === null) {
    return (
      <main className={mstyles.empty}>
        <p>{client.status === "open" ? "Loading topics…" : `Connecting to ${client.endpoint || "the market data service"}…`}</p>
      </main>
    );
  }

  return (
    <main className={cstyles.main}>
      <section aria-label="Aggregated book settings" className={`${mstyles.panel} ${cstyles.controls}`}>
        <div className={cstyles.controlRow}>
          <span className={cstyles.label}>Venues</span>
          <div className={cstyles.options} role="group" aria-label="Venues">
            {venues.map((g) => {
              const on = selected.includes(g.venue);
              const full = !on && selected.length >= MAX_VENUES;
              return (
                <button
                  key={g.venue}
                  type="button"
                  className={cstyles.option}
                  aria-pressed={on}
                  disabled={full}
                  title={full ? `At most ${MAX_VENUES} venues: one color each` : undefined}
                  onClick={() => toggle(g.venue)}
                >
                  {on && <span className={styles.swatch} style={{ background: VENUE_COLORS[slots[g.venue]!] }} />}
                  {g.label}
                </button>
              );
            })}
          </div>
        </div>
        <div className={cstyles.controlRow}>
          <span className={cstyles.label}>Symbol</span>
          <div className={cstyles.options} role="group" aria-label="Symbol">
            {symbols.length === 0 ? (
              <span className="muted" style={{ fontSize: 12 }}>
                Pick at least one venue.
              </span>
            ) : (
              symbols.map((s) => (
                <button
                  key={s}
                  type="button"
                  className={`${cstyles.option} mono`}
                  aria-pressed={s === symbol}
                  title={`${coverage.get(s)} of ${selected.length} picked venues`}
                  onClick={() => setPickedSymbol(s)}
                >
                  {symbolLabel(s)}
                  <span className={styles.count}>{coverage.get(s)}</span>
                </button>
              ))
            )}
          </div>
        </div>
        <div className={cstyles.controlRow}>
          <span className={cstyles.label}>Fees</span>
          <div className={cstyles.options} role="group" aria-label="Taker fees">
            <button type="button" className={cstyles.option} aria-pressed={!withFees} onClick={() => setWithFees(false)}>
              Book prices
            </button>
            <button type="button" className={cstyles.option} aria-pressed={withFees} onClick={() => setWithFees(true)}>
              After taker fee
            </button>
          </div>
        </div>
      </section>

      {symbol && (
        <AggregatedBook
          symbol={symbol}
          venues={venues.filter((g) => selected.includes(g.venue))}
          slots={slots}
          withFees={withFees}
        />
      )}
    </main>
  );
}

function AggregatedBook({
  symbol,
  venues,
  slots,
  withFees,
}: {
  symbol: string;
  venues: VenueGroup[];
  slots: Record<string, number>;
  withFees: boolean;
}) {
  // Every picked venue in color-slot order, so stacked segments keep the palette's order.
  const ordered = [...venues].sort((a, b) => slots[a.venue]! - slots[b.venue]!);
  const markets = ordered.map((g) => g.markets.find((m) => m.symbol === symbol));
  const states = useTopics(markets.map((m) => m?.depth ?? ""));
  // The hovered row by side and price, looked up each render so the tooltip follows the book.
  const [hover, setHover] = useState<{ p: number; side: "bid" | "ask"; x: number; y: number }>();
  const amount = useSizeUnit() === "amount";
  const quote = splitSymbol(symbol)[1];

  const live = ordered.map((g, i) => {
    const s = states[i];
    const book = markets[i] && s?.status === "live" && s.book?.synced ? s.book : undefined;
    return { group: g, market: markets[i], book, state: s };
  });
  const books: VenueBook[] = live.flatMap(({ group, book }) => {
    if (!book) return [];
    const { bids, asks } = book.sides();
    return [{ venue: group.venue, bids, asks, fee: takerFee(group.venue) }];
  });

  // Steps from the coarsest tick among the venues.
  const tops = live.flatMap(({ book }) => (book ? [book.bestBid()?.price, book.bestAsk()?.price] : [])).filter(
    (p): p is string => !!p,
  );
  const tickDecimals = Math.min(
    ...live.flatMap(({ book }) => {
      const t = book?.top(5);
      return t ? [decimalsFor([...t.bids, ...t.asks].map((l) => l.price))] : [];
    }),
  );
  const mids = live.flatMap(({ book }) => (book?.mid() ? [book.mid()!] : []));
  const mid = mids.length ? mids.reduce((a, b) => a + b, 0) / mids.length : undefined;
  const steps = Number.isFinite(tickDecimals) ? aggregateSteps(tickDecimals, mid) : [];
  const chosen = useBookGroup(`aggregate:${symbol}`);
  const step = chosen && steps.includes(chosen) ? chosen : defaultStep(steps, mid);

  const agg = step ? aggregate(books, step, ROWS, withFees) : undefined;
  const priceDecimals = step ? stepDecimals(step) : decimalsFor(tops);
  const baseDecimals = Math.min(
    decimalsFor(live.flatMap(({ book }) => (book ? book.top(5).bids.map((l) => l.quantity) : []))),
    4,
  );
  const qtyDecimals = amount ? amountDecimals(quote) : baseDecimals;
  const value = (x: { q: number; notional: number }) => (amount ? x.notional : x.q);

  const totals = (rows: AggregateRow[]) => {
    let total = 0;
    return rows.map((row) => {
      total += value(row);
      return { row, total };
    });
  };
  const askRows = totals(agg?.asks ?? []);
  const bidRows = totals(agg?.bids ?? []);
  const maxRow = Math.max(1e-12, ...[...askRows, ...bidRows].map(({ row }) => value(row)));

  // Each venue's share of everything on screen.
  const shown = new Map<string, number>();
  for (const { row } of [...askRows, ...bidRows])
    for (const p of row.parts) shown.set(p.venue, (shown.get(p.venue) ?? 0) + p.notional);
  const shownTotal = [...shown.values()].reduce((a, b) => a + b, 0);
  const color = (venue: string) => VENUE_COLORS[slots[venue]!];
  const label = (venue: string) => venues.find((g) => g.venue === venue)?.label ?? venue;

  const spread = agg?.bestBid && agg.bestAsk ? agg.bestAsk.p - agg.bestBid.p : undefined;
  const bestMid = agg?.bestBid && agg.bestAsk ? (agg.bestAsk.p + agg.bestBid.p) / 2 : undefined;
  const fineDecimals = decimalsFor(tops) + (withFees ? 1 : 0);

  const hovered = hover && (hover.side === "bid" ? agg?.bids : agg?.asks)?.find((r) => r.p === hover.p);

  const line = ({ row, total }: { row: AggregateRow; total: number }, side: "bid" | "ask") => (
    <div
      key={row.p}
      className={styles.row}
      onMouseMove={(e) => setHover({ p: row.p, side, x: e.clientX, y: e.clientY })}
      onMouseLeave={() => setHover(undefined)}
    >
      <span className={side === "bid" ? "up" : "down"}>{fmt(row.p, priceDecimals)}</span>
      <span>{fmt(value(row), qtyDecimals)}</span>
      <span className="muted">{fmt(total, qtyDecimals)}</span>
      <span className={styles.bar} aria-hidden>
        {row.parts.map((p) => (
          <span
            key={p.venue}
            className={styles.segment}
            style={{ width: `${(value(p) / maxRow) * 100}%`, background: color(p.venue) }}
          />
        ))}
      </span>
    </div>
  );

  return (
    <section aria-label="Aggregated order book" className={`${mstyles.panel} ${styles.panel}`}>
      <div className={mstyles.head}>
        <h2 className={mstyles.title}>
          {symbolLabel(symbol)}
          <small>
            {books.length} of {ordered.length} venues merged{withFees ? " · after taker fees" : ""}
          </small>
        </h2>
        <span className={mstyles.headTools}>
          {agg?.crossed && (
            <span className={`${mstyles.chip} ${cstyles.crossed}`}>
              CROSSED{withFees ? " AFTER FEES" : ""} · {label(agg.bestBid!.venue)} bid &gt; {label(agg.bestAsk!.venue)} ask
            </span>
          )}
          {steps.length > 0 && (
            <select
              className={mstyles.groupSelect}
              aria-label="Group price levels by"
              title="Group price levels by"
              value={step ?? ""}
              onChange={(e) => setBookGroup(`aggregate:${symbol}`, Number(e.target.value))}
            >
              {steps.map((s) => (
                <option key={s} value={s}>
                  {fmt(s, stepDecimals(s))}
                </option>
              ))}
            </select>
          )}
        </span>
      </div>

      <ul className={styles.legend} aria-label="Venues">
        {live.map(({ group, market, book, state }) => {
          const fee = takerFee(group.venue);
          const share = shownTotal ? (shown.get(group.venue) ?? 0) / shownTotal : 0;
          const status = !market ? `no ${symbol}` : !book ? (state?.status === "stale" ? "resyncing" : "waiting") : undefined;
          return (
            <li key={group.venue} className={status ? styles.off : undefined}>
              <span className={styles.swatch} style={{ background: color(group.venue) }} />
              {group.label}
              <span className="muted mono">
                {status ?? percent(share)}
                {withFees && ` · fee ${fee === undefined ? "unknown (0)" : percent(fee, 2)}`}
              </span>
            </li>
          );
        })}
      </ul>

      {books.length === 0 ? (
        <p className={mstyles.placeholder}>No picked venue has an order book for {symbol} in sync.</p>
      ) : (
        <>
          <div className={styles.cols}>
            <span>Price</span>
            <SizeUnitToggle symbol={symbol} />
            <span>Total</span>
            <span>Liquidity by venue</span>
          </div>
          <div className={styles.ladder}>
            {[...askRows].reverse().map((r) => line(r, "ask"))}
            <div className={mstyles.spread}>
              <span className={mstyles.mid}>{fmt(bestMid, fineDecimals + 1)}</span>
              <span className="muted mono" style={{ fontSize: 11 }}>
                best bid {fmt(agg?.bestBid?.p, fineDecimals)} {agg?.bestBid && `(${label(agg.bestBid.venue)})`} · best ask{" "}
                {fmt(agg?.bestAsk?.p, fineDecimals)} {agg?.bestAsk && `(${label(agg.bestAsk.venue)})`}
                {spread !== undefined && bestMid ? ` · ${fmt((spread / bestMid) * 1e4, 2)} bp` : ""}
              </span>
            </div>
            {bidRows.map((r) => line(r, "bid"))}
          </div>
        </>
      )}
      <p className={mstyles.note}>
        Levels grouped by {step ? fmt(step, stepDecimals(step)) : "—"} {quote ?? ""}: bids round down, asks up. Bar length:
        the row&apos;s size against the largest row shown; one color per venue. Share: each venue&apos;s part of the
        amount shown.
        {withFees &&
          " After taker fee: every price moved by its venue's base-tier taker fee (bids down, asks up), so rows rank what a taker gets."}{" "}
        Books only while in sync.
      </p>

      {hover && hovered && (
        <div className={styles.tip} style={{ left: hover.x + 14, top: hover.y + 14 }} role="tooltip">
          <div className={styles.tipHead}>
            {hover.side === "bid" ? "Bids" : "Asks"} at {fmt(hovered.p, priceDecimals)}
            {withFees ? " (after fees)" : ""}
          </div>
          {hovered.parts.map((p) => (
            <div key={p.venue} className={styles.tipRow}>
              <span className={styles.swatch} style={{ background: color(p.venue) }} />
              <span>{label(p.venue)}</span>
              <span className="mono">{fmt(value(p), qtyDecimals)}</span>
              <span className="mono muted">{percent(value(p) / value(hovered))}</span>
            </div>
          ))}
          <div className={`${styles.tipRow} ${styles.tipTotal}`}>
            <span />
            <span>Total</span>
            <span className="mono">{fmt(value(hovered), qtyDecimals)}</span>
            <span />
          </div>
        </div>
      )}
    </section>
  );
}
