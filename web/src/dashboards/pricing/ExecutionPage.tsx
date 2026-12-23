"use client";

import { useMemo, useState } from "react";

import { compact, decimalsForMagnitude, fmt, signed } from "@/lib/format";
import { useTopics } from "@/lib/marketdata/react";
import { num, quoteTopic, type BookQuote, type IndexPrice } from "@/lib/pricing/protocol";
import { usePrice, usePricingConnection, usePrices } from "@/lib/pricing/react";
import { symbolLabel } from "@/lib/symbols";

import { AssetPicker } from "./AssetPicker";
import { DepthMap } from "./DepthMap";
import { SIZES, impactCurve, usdShort, usdtPer, venueCost, type TradeSide, type VenueCost, type VenueInput } from "./execution";
import { ImpactChart } from "./ImpactChart";
import { assetOf, sourceInfo, type SourceInfo } from "./pricing";
import styles from "./pricing.module.css";
import { useQueryParam } from "./useQueryParam";

export interface Venue {
  info: SourceInfo;
  input: VenueInput | undefined;
  /** Why there is no input: no book yet, out of sync, no rate. */
  missing?: string;
  liquidity?: { bid?: number; ask?: number };
}

/** `/pricing/execution`: where to trade N USD of an asset, and what it costs at each venue. */
export function ExecutionPage() {
  const client = usePricingConnection();
  const assets = (client.topics ?? []).filter((t) => t.startsWith("index:")).map((t) => t.slice("index:".length));
  const [asset, setAsset] = useQueryParam("asset", "BTCUSDT");
  const [side, setSide] = useQueryParam("side", "buy");
  const [sizeText, setSize] = useQueryParam("size", "10000");
  const [withFee, setWithFee] = useState(true);
  const size = Math.max(1, Number(sizeText) || 10_000);
  const tradeSide: TradeSide = side === "sell" ? "sell" : "buy";

  const indexState = usePrice(`index:${asset}`);
  const usdcState = usePrice("index:USDCUSDT");
  const value = indexState?.value?.type === "index" ? indexState.value : null;
  const usdcUsdt = usdcState?.value?.type === "index" ? num(usdcState.value.index) : undefined;
  const venues = useVenues(value, usdcUsdt);
  const index = num(value?.index);
  // USDT per USD: USD counts as USDC.
  const usdtPerUsd = usdcUsdt;

  const costs = useMemo(() => {
    if (index === undefined || usdtPerUsd === undefined) return [];
    return venues
      .map((v) => ({ venue: v, cost: v.input ? venueCost(v.input, tradeSide, size, index, usdtPerUsd, withFee) : undefined }))
      .sort((a, b) => rank(a.cost) - rank(b.cost));
  }, [venues, tradeSide, size, index, usdtPerUsd, withFee]);

  const curves = useMemo(() => {
    if (index === undefined || usdtPerUsd === undefined) return [];
    return venues.map((v) => ({ info: v.info, points: v.input ? impactCurve(v.input, tradeSide, index, usdtPerUsd, withFee) : [] }));
  }, [venues, tradeSide, index, usdtPerUsd, withFee]);

  const best = costs.find((c) => c.cost?.fill.complete);
  const next = costs.filter((c) => c.cost?.fill.complete)[1];
  const decimals = decimalsForMagnitude(index ?? 1);
  const verb = tradeSide === "buy" ? "buy" : "sell";

  return (
    <main className={styles.main}>
      <section className={`${styles.panel} ${styles.controls}`} aria-label="Order">
        <AssetPicker assets={assets} value={asset} onChange={setAsset} />
        <div className={styles.controlRow}>
          <span className={styles.controlLabel}>Side</span>
          <span className={styles.segmentedLarge} role="group" aria-label="Side">
            {(["buy", "sell"] as const).map((s) => (
              <button key={s} type="button" aria-pressed={tradeSide === s} onClick={() => setSide(s)}>
                {s === "buy" ? "Buy" : "Sell"}
              </button>
            ))}
          </span>
          <span className={styles.controlLabel}>Size</span>
          <span className={styles.segmentedLarge} role="group" aria-label="Size in USD">
            {SIZES.map((s) => (
              <button key={s} type="button" aria-pressed={size === s} onClick={() => setSize(String(s))}>
                {usdShort(s)}
              </button>
            ))}
          </span>
          <label className={styles.sizeInput}>
            <span className="visually-hidden">Size in USD</span>$
            <input
              type="number"
              min={1}
              step={1000}
              value={size}
              onChange={(e) => setSize(String(Math.max(1, Math.round(Number(e.target.value) || 0))))}
              className="mono"
            />
            USD
          </label>
          <label className={styles.check}>
            <input type="checkbox" checked={withFee} onChange={(e) => setWithFee(e.target.checked)} /> Taker fees
          </label>
        </div>
      </section>

      {!value || index === undefined ? (
        <p className={styles.placeholder}>{indexState?.status === "error" ? indexState.error : "Waiting for the index…"}</p>
      ) : (
        <>
          <section className={`${styles.panel} ${styles.verdict}`} aria-live="polite" aria-label="Best venue">
            {best?.cost ? (
              <>
                <p className={styles.verdictLead}>
                  Best place to {verb} <b className="mono">${fmt(size, 0)}</b> of {assetOf(asset)}:{" "}
                  <span className={styles.verdictVenue}>
                    <span className={styles.swatch} style={{ color: best.venue.info.color }} aria-hidden="true" />
                    {best.venue.info.label}
                  </span>
                </p>
                <dl className={styles.facts}>
                  <div>
                    <dt>Average price{withFee ? " incl. fee" : ""}</dt>
                    <dd className="mono">{fmt(best.cost.price, decimals)} USDT</dd>
                  </div>
                  <div>
                    <dt>Cost vs index</dt>
                    <dd className="mono">{signed(best.cost.totalBps, 1)} bps</dd>
                  </div>
                  <div>
                    <dt>That is</dt>
                    <dd className="mono">${fmt((best.cost.totalBps / 10_000) * size, 2)}</dd>
                  </div>
                  {next?.cost && (
                    <div>
                      <dt>Saves vs {next.venue.info.label}</dt>
                      <dd className="mono">
                        {fmt(next.cost.totalBps - best.cost.totalBps, 1)} bps · $
                        {fmt(((next.cost.totalBps - best.cost.totalBps) / 10_000) * size, 2)}
                      </dd>
                    </div>
                  )}
                  <div>
                    <dt>Index</dt>
                    <dd className="mono">{fmt(index, decimals)} USDT</dd>
                  </div>
                </dl>
              </>
            ) : (
              <p className={styles.verdictLead}>No venue can fill ${fmt(size, 0)} of {symbolLabel(asset)} from its book.</p>
            )}
          </section>

          <CostTable costs={costs} size={size} decimals={decimals} withFee={withFee} />

          <div className={styles.chartGrid}>
            <section className={styles.panel} aria-label="Cost by order size">
              <div className={styles.head}>
                <h2 className={styles.title}>
                  Cost by order size <small>bps vs the index; a line ends where the book runs out</small>
                </h2>
              </div>
              <ImpactChart curves={curves} selected={size} />
            </section>
            <section className={styles.panel} aria-label="Depth around the index">
              <div className={styles.head}>
                <h2 className={styles.title}>
                  Where the liquidity is <small>USD resting within 1% of the index, stacked by venue</small>
                </h2>
              </div>
              <DepthMap venues={venues} index={index} usdtPerUsd={usdtPerUsd ?? 1} />
            </section>
          </div>
        </>
      )}
    </main>
  );
}

/** Bps with more decimals when small: a one-tick spread on BTC is 0.002 bps. */
function bpsText(v: number): string {
  const a = Math.abs(v);
  return fmt(v, a === 0 ? 1 : a < 0.1 ? 3 : a < 1 ? 2 : 1);
}

function rank(cost: VenueCost | undefined): number {
  if (!cost) return Infinity;
  return cost.fill.complete ? cost.totalBps : 1e9 + cost.totalBps;
}

/** The index's sources as venues: full books from market data, fees and rates from pricing. */
function useVenues(value: IndexPrice | null, usdcUsdt: number | undefined): Venue[] {
  const sources = value?.sources ?? [];
  const books = useTopics(sources.map((s) => s.topic));
  const quotes = usePrices(sources.map((s) => quoteTopic(s.topic)));
  return sources.map((s, i) => {
    const info = sourceInfo(s.topic, value!.quote);
    const book = books[i]?.book;
    const q = quotes[i]?.value?.type === "book" ? (quotes[i]!.value as BookQuote) : null;
    const liquidity = { bid: num(q?.liquidity.bid_in_currency), ask: num(q?.liquidity.ask_in_currency) };
    const rate = usdtPer(info.quote, usdcUsdt);
    if (!book || !book.synced) return { info, input: undefined, missing: book ? "out of sync" : "no book", liquidity };
    if (rate === undefined) return { info, input: undefined, missing: "no rate", liquidity };
    const { bids, asks } = book.sides();
    return { info, input: { bids, asks, rate, fee: num(q?.fee) ?? 0 }, liquidity };
  });
}

/** Every venue's cost for the order, best first, with its parts as a bar. */
function CostTable({
  costs,
  size,
  decimals,
  withFee,
}: {
  costs: { venue: Venue; cost: VenueCost | undefined }[];
  size: number;
  decimals: number;
  withFee: boolean;
}) {
  // Scaled to the venues that fill: a partial fill's cost would flatten the rest.
  const scale = Math.max(5, ...costs.map((c) => (c.cost?.fill.complete ? Math.abs(c.cost.totalBps) : 0)));
  const parts = [
    { key: "venueBps", label: "Venue vs index", className: styles.partVenue },
    { key: "spreadBps", label: "Half spread", className: styles.partSpread },
    { key: "impactBps", label: "Book impact", className: styles.partImpact },
    { key: "feeBps", label: "Fee", className: styles.partFee },
  ] as const;
  return (
    <section className={styles.panel} aria-label="Cost at each venue">
      <div className={styles.head}>
        <h2 className={styles.title}>
          Cost at each venue <small>${fmt(size, 0)}, best first</small>
        </h2>
        <ul className={styles.legend} aria-label="Cost parts">
          {parts.map((p) => (
            <li key={p.key}>
              <span className={`${styles.partSwatch} ${p.className}`} aria-hidden="true" />
              <span className={styles.legendLabel}>{p.label}</span>
            </li>
          ))}
        </ul>
      </div>
      <div className={styles.tableWrap}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th scope="col">Venue</th>
              <th scope="col">Avg price (USDT)</th>
              <th scope="col">Cost</th>
              <th scope="col" className={styles.barCol}>
                Breakdown
              </th>
              <th scope="col">Venue</th>
              <th scope="col">Spread</th>
              <th scope="col">Impact</th>
              <th scope="col">Fee</th>
              <th scope="col">Levels</th>
              <th scope="col">Quantity</th>
            </tr>
          </thead>
          <tbody>
            {costs.map(({ venue, cost }, i) => (
              <tr key={venue.info.topic} className={!cost || !cost.fill.complete ? styles.excludedRow : i === 0 ? styles.bestRow : undefined}>
                <th scope="row">
                  <span
                    className={venue.info.converted ? `${styles.swatch} ${styles.swatchDashed}` : styles.swatch}
                    style={{ color: venue.info.color }}
                    aria-hidden="true"
                  />
                  {venue.info.label}
                  {i === 0 && cost?.fill.complete && <span className={styles.bestTag}>Best</span>}
                </th>
                {!cost ? (
                  <td colSpan={9} className={styles.leftCell}>
                    {venue.missing ?? "—"}
                  </td>
                ) : (
                  <>
                    <td>{fmt(cost.price, decimals)}</td>
                    <td>
                      {signed(cost.totalBps, 1)} bps
                      <div className={styles.subValue}>${fmt((cost.totalBps / 10_000) * size, 2)}</div>
                    </td>
                    <td className={styles.barCol}>
                      <CostBar cost={cost} scale={scale} parts={parts} />
                      {!cost.fill.complete && <span className={styles.cellTag}>Book too thin</span>}
                    </td>
                    <td>{signed(cost.venueBps, Math.abs(cost.venueBps) < 1 ? 2 : 1)}</td>
                    <td>{bpsText(cost.spreadBps)}</td>
                    <td>{bpsText(cost.impactBps)}</td>
                    <td>{withFee ? bpsText(cost.feeBps) : "—"}</td>
                    <td>{cost.fill.levels}</td>
                    <td>{fmt(cost.fill.quantity, 4)}</td>
                  </>
                )}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <p className={styles.note}>
        Bps are against the index in USDT: the venue&apos;s mid off the index, half its spread, walking its book, then the
        taker fee. Prices in USD and USDC are converted at the USDC/USDT index.
      </p>
    </section>
  );
}

/** The parts of a cost side by side; a negative venue part (better than the index) to the left of zero. */
function CostBar({
  cost,
  scale,
  parts,
}: {
  cost: VenueCost;
  scale: number;
  parts: readonly { key: "venueBps" | "spreadBps" | "impactBps" | "feeBps"; label: string; className: string | undefined }[];
}) {
  // The bar spans -scale/4 .. scale: room for a small negative venue part.
  const min = -scale / 4;
  const span = scale - min;
  const x = (v: number) => ((v - min) / span) * 100;
  let at = 0;
  const segments = parts.map((p) => {
    const v = cost[p.key];
    const from = v < 0 ? at + v : at;
    const to = v < 0 ? at : at + v;
    at += v;
    return { ...p, from: Math.max(min, from), to: Math.min(scale, to), v };
  });
  return (
    <span className={styles.costBar} title={segments.map((s) => `${s.label} ${signed(s.v, 1)} bps`).join(" · ")}>
      <span className={styles.costZero} style={{ left: `${x(0)}%` }} />
      {segments.map((s) =>
        s.to > s.from ? (
          <span
            key={s.key}
            className={`${styles.costPart} ${s.className}`}
            style={{ left: `${x(s.from)}%`, width: `${x(s.to) - x(s.from)}%` }}
          />
        ) : null,
      )}
    </span>
  );
}
