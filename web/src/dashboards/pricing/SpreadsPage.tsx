"use client";

import { useEffect, useMemo, useRef, useState } from "react";

import { decimalsForMagnitude, fmt, signed } from "@/lib/format";
import { History } from "@/lib/pricing/history";
import { num, quoteTopic, type BookQuote } from "@/lib/pricing/protocol";
import { usePrice, usePricingConnection, usePrices } from "@/lib/pricing/react";

import { AssetPicker } from "./AssetPicker";
import { LinesChart } from "./LinesChart";
import { sourceInfo } from "./pricing";
import styles from "./pricing.module.css";
import { bestPair, matrix, offer, spreadFill, type SpreadDepth } from "./spreads";
import { useQueryParam } from "./useQueryParam";

const bpsFmt = (v: number) => `${signed(v, 2)} bps`;

/** `/pricing/spreads`: buy at one venue, sell at another; what is left after fees. */
export function SpreadsPage() {
  const client = usePricingConnection();
  const assets = (client.topics ?? []).filter((t) => t.startsWith("index:")).map((t) => t.slice("index:".length));
  const [asset, setAsset] = useQueryParam("asset", "BTCUSDT");
  const [depthText, setDepth] = useQueryParam("depth", "top");
  const depth: SpreadDepth = depthText === "notional" ? "notional" : "top";
  const [withFee, setWithFee] = useState(true);
  const [picked, setPicked] = useState<[number, number] | null>(null);

  const indexState = usePrice(`index:${asset}`);
  const usdcState = usePrice("index:USDCUSDT");
  const value = indexState?.value?.type === "index" ? indexState.value : null;
  const usdcUsdt = usdcState?.value?.type === "index" ? num(usdcState.value.index) : undefined;
  const sources = value?.sources ?? [];
  const infos = sources.map((s) => sourceInfo(s.topic, value!.quote));
  const quotes = usePrices(sources.map((s) => quoteTopic(s.topic)));
  const books = quotes.map((q) => (q?.value?.type === "book" ? (q.value as BookQuote) : null));
  const offers = books.map((b) => offer(b, depth, withFee, usdcUsdt));
  const m = matrix(offers);
  const best = bestPair(m);
  const gross = matrix(books.map((b) => offer(b, depth, false, usdcUsdt)));
  const decimals = decimalsForMagnitude(num(value?.index) ?? 1);
  const notional = books.find((b) => b)?.depth.notional;

  // Every pair's net, one point a second, from when the page opened.
  const pairs = usePairHistory(`${asset}|${depth}|${withFee}`, m);
  const [pi, pj] = picked ?? (best ? [best[0], best[1]] : [0, 1]);
  const pairKey = `${pi}>${pj}`;
  const pairSeries = pairs.history.get(pairKey);
  const positive = pairSeries ? pairSeries.v.filter((v) => v > 0).length / pairSeries.v.length : undefined;

  return (
    <main className={styles.main}>
      <section className={`${styles.panel} ${styles.controls}`} aria-label="Spread settings">
        <AssetPicker
          assets={assets}
          value={asset}
          onChange={(a) => {
            setPicked(null);
            setAsset(a);
          }}
        />
        <div className={styles.controlRow}>
          <span className={styles.controlLabel}>Price</span>
          <span className={styles.segmentedLarge} role="group" aria-label="Price at">
            <button type="button" aria-pressed={depth === "top"} onClick={() => setDepth("top")}>
              Top of book
            </button>
            <button type="button" aria-pressed={depth === "notional"} onClick={() => setDepth("notional")}>
              Fill ${notional ? fmt(num(notional), 0) : "10,000"}
            </button>
          </span>
          <label className={styles.check}>
            <input type="checkbox" checked={withFee} onChange={(e) => setWithFee(e.target.checked)} /> Taker fees both sides
          </label>
        </div>
      </section>

      <section className={`${styles.panel} ${styles.verdict}`} aria-live="polite" aria-label="Best pair">
        {best ? (
          <>
            <p className={styles.verdictLead}>
              {best[2] > 0 ? "Pays now: " : "Nothing pays now. Closest: "}
              buy on <VenueName info={infos[best[0]]!} />, sell on <VenueName info={infos[best[1]]!} />
            </p>
            <dl className={styles.facts}>
              <div>
                <dt>Net{withFee ? " after fees" : ""}</dt>
                <dd className={`mono ${best[2] > 0 ? "up" : ""}`}>{bpsFmt(best[2])}</dd>
              </div>
              <div>
                <dt>Before fees</dt>
                <dd className="mono">{gross[best[0]]![best[1]] === undefined ? "—" : bpsFmt(gross[best[0]]![best[1]]!)}</dd>
              </div>
              <div>
                <dt>Buy at</dt>
                <dd className="mono">{fmt(offers[best[0]]!.buy, decimals)} USDT</dd>
              </div>
              <div>
                <dt>Sell at</dt>
                <dd className="mono">{fmt(offers[best[1]]!.sell, decimals)} USDT</dd>
              </div>
            </dl>
          </>
        ) : (
          <p className={styles.verdictLead}>Waiting for books…</p>
        )}
      </section>

      <section className={styles.panel} aria-label="Spread matrix">
        <div className={styles.head}>
          <h2 className={styles.title}>
            Buy on the row, sell on the column <small>net bps{withFee ? " after both taker fees" : ""}; click a cell for its history</small>
          </h2>
          <span className={`${styles.scale} mono`} aria-hidden="true">
            <span style={{ background: spreadFill(-50) }}>loses</span>
            <span style={{ background: spreadFill(1) }}>pays</span>
            <span style={{ background: spreadFill(10) }}>+10</span>
          </span>
        </div>
        <div className={styles.tableWrap}>
          <table className={`${styles.table} ${styles.matrix}`}>
            <thead>
              <tr>
                <th scope="col">Buy ↓ / Sell →</th>
                {infos.map((info) => (
                  <th key={info.topic} scope="col">
                    <span className={info.converted ? `${styles.swatch} ${styles.swatchDashed}` : styles.swatch} style={{ color: info.color }} aria-hidden="true" />
                    {info.label}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {infos.map((rowInfo, i) => (
                <tr key={rowInfo.topic}>
                  <th scope="row">
                    <span className={rowInfo.converted ? `${styles.swatch} ${styles.swatchDashed}` : styles.swatch} style={{ color: rowInfo.color }} aria-hidden="true" />
                    {rowInfo.label}
                  </th>
                  {infos.map((colInfo, j) => {
                    const v = m[i]![j];
                    if (i === j) return <td key={colInfo.topic} className={styles.diagonal} aria-label="same venue" />;
                    const selected = i === pi && j === pj;
                    return (
                      <td key={colInfo.topic} style={{ background: spreadFill(v) }} className={selected ? styles.selectedCell : undefined}>
                        <button
                          type="button"
                          className={styles.cellButton}
                          onClick={() => setPicked([i, j])}
                          aria-pressed={selected}
                          aria-label={`Buy on ${rowInfo.label}, sell on ${colInfo.label}: ${v === undefined ? "no price" : bpsFmt(v)}`}
                        >
                          {v === undefined ? "—" : signed(v, 1)}
                        </button>
                      </td>
                    );
                  })}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <p className={styles.note}>
          Prices in USD and USDC are converted at the USDC/USDT index, so a pair across quotes also carries that rate.
          Moving funds between venues costs time and withdrawal fees not counted here.
        </p>
      </section>

      {infos[pi] && infos[pj] && (
        <section className={styles.panel} aria-label="Pair history">
          <div className={styles.head}>
            <h2 className={styles.title}>
              Buy {infos[pi]!.label} → sell {infos[pj]!.label}{" "}
              <small>
                net bps since this page opened{positive === undefined ? "" : `; paid ${fmt(positive * 100, 0)}% of the time`}
              </small>
            </h2>
          </div>
          <LinesChart
            lines={[
              { id: pairKey, label: `${infos[pi]!.label} → ${infos[pj]!.label}`, color: "#4c9aff", series: pairSeries },
              {
                id: `${pj}>${pi}`,
                label: `${infos[pj]!.label} → ${infos[pi]!.label}`,
                color: "#8d98a8",
                dashed: true,
                series: pairs.history.get(`${pj}>${pi}`),
              },
            ]}
            version={pairs.version}
            format={bpsFmt}
            baseline={0}
            height={220}
            label="Net spread of the pair and its reverse, bps"
          />
        </section>
      )}
    </main>
  );
}

function VenueName({ info }: { info: ReturnType<typeof sourceInfo> }) {
  return (
    <span className={styles.verdictVenue}>
      <span className={info.converted ? `${styles.swatch} ${styles.swatchDashed}` : styles.swatch} style={{ color: info.color }} aria-hidden="true" />
      {info.label}
    </span>
  );
}

/** Records every pair's net once a second; starts over when `identity` (asset, settings) changes. */
function usePairHistory(identity: string, m: (number | undefined)[][]): { history: History; version: number } {
  const ref = useRef<{ identity: string; history: History } | null>(null);
  if (!ref.current || ref.current.identity !== identity) ref.current = { identity, history: new History(1800) };
  const latest = useRef(m);
  latest.current = m;
  const [version, setVersion] = useState(0);
  useEffect(() => {
    const record = () => {
      const h = ref.current!.history;
      const values: Record<string, number | undefined> = {};
      latest.current.forEach((row, i) => row.forEach((v, j) => (values[`${i}>${j}`] = v)));
      h.record(Math.floor(Date.now() / 1000), values);
      setVersion(h.version);
    };
    record();
    const timer = setInterval(record, 1000);
    return () => clearInterval(timer);
  }, [identity]);
  return useMemo(() => ({ history: ref.current!.history, version }), [version, identity]);
}

