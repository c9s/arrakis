"use client";

import { fmt, pct, signed } from "@/lib/format";
import { useTopic } from "@/lib/marketdata/react";
import { num, type BookQuote, type IndexPrice } from "@/lib/pricing/protocol";
import { usePrice, usePricingConnection, usePrices } from "@/lib/pricing/react";

import { crossPairs, impliedUsdUsdt, parBps, parTone, pegTone } from "./fx";
import { HealthBadge } from "./HealthBadge";
import { LinesChart, type Line } from "./LinesChart";
import { sourceInfo, STATUS_LABELS } from "./pricing";
import styles from "./pricing.module.css";
import { mapSeries, ratioSeries, useRecorder } from "./useRecorder";

const CHART_MS = 1000;
/** What the service converts with (deploy/pricing.toml `[[fx]]` and `pegs`). */
const USDC_BOOK = "quote:binance:spot:USDCUSDT";
const TWD_BOOK = "max:spot:depth:USDTTWD";
const USDT_USD_BOOK = "bitfinex:spot:depth:USDTUSD";
const bpsFmt = (v: number) => `${signed(v, 2)} bps`;

/** `/pricing/fx`: the rates every price is converted with, and whether the pegs hold. */
export function FxPage() {
  const client = usePricingConnection();
  const usdcIndexState = usePrice("index:USDCUSDT");
  const usdcIndex = usdcIndexState?.value?.type === "index" ? usdcIndexState.value : null;
  const usdcBookState = usePrice(USDC_BOOK);
  const usdcBook = usdcBookState?.value?.type === "book" ? (usdcBookState.value as BookQuote) : null;
  const twd = useTopic(TWD_BOOK);
  // Bitfinex trades USDT against USD directly: dollars per USDT.
  const usdtUsd = useTopic(USDT_USD_BOOK)?.book?.mid();
  const usdtPerUsdDirect = usdtUsd ? 1 / usdtUsd : undefined;
  const crosses = crossPairs(client.topics ?? []);
  const crossStates = usePrices(crosses.flatMap((c) => [c.usd, c.usdt]));

  const usdcRate = num(usdcBook?.mid);
  const twdRate = twd?.book?.mid();
  const twdBid = twd?.book?.bestBid()?.p;
  const twdAsk = twd?.book?.bestAsk()?.p;
  const crossMids = crosses.map((_, i) => ({
    usd: num((crossStates[2 * i]?.value as BookQuote | undefined)?.mid),
    usdt: num((crossStates[2 * i + 1]?.value as BookQuote | undefined)?.mid),
  }));
  const usdImplied = impliedUsdUsdt(crossMids);
  // The peg says USD = USDC: so a dollar should buy as much USDT as a USDC does.
  const pegDev = usdImplied !== undefined && usdcRate ? (usdImplied / usdcRate - 1) * 10_000 : undefined;
  const directDev = usdtPerUsdDirect !== undefined && usdcRate ? (usdtPerUsdDirect / usdcRate - 1) * 10_000 : undefined;
  const recorded = useRecorder("fx", {
    peg: pegDev,
    direct: directDev,
    ...Object.fromEntries(crosses.map((c, i) => [c.label, crossMids[i]!.usd && crossMids[i]!.usdt && usdcRate ? (crossMids[i]!.usdt! / crossMids[i]!.usd! / usdcRate - 1) * 10_000 : undefined])),
  });

  return (
    <main className={styles.main}>
      <header className={styles.pageHead}>
        <h1>FX</h1>
        <p className="muted">
          Are the conversion rates and stablecoin pegs steady? Every price quoted in USD, USDC or TWD goes through these:
          a wrong rate moves every index and quote that uses it.
        </p>
      </header>

      <section className={styles.cards} aria-label="Rates">
        <RateCard
          title="USDC → USDT"
          rate={usdcRate}
          decimals={5}
          note="Binance USDC/USDT mid"
          facts={[
            ["vs par", usdcRate === undefined ? "—" : bpsFmt(parBps(usdcRate)!)],
            ["3-venue index", fmt(num(usdcIndex?.index), 5)],
            [
              "Spread",
              usdcBook && num(usdcBook.bid) && num(usdcBook.ask)
                ? `${fmt(((num(usdcBook.ask)! - num(usdcBook.bid)!) / usdcRate!) * 10_000, 2)} bps`
                : "—",
            ],
          ]}
          badge={<HealthBadge tone={parTone(parBps(usdcRate))} label={usdcRate === undefined ? "No rate" : parTone(parBps(usdcRate)) === "ok" ? "Near par" : "Off par"} />}
        />
        <RateCard
          title="USDT → TWD"
          rate={twdRate}
          decimals={3}
          note="MAX USDT/TWD mid"
          facts={[
            ["Bid / ask", twdBid === undefined ? "—" : `${fmt(twdBid, 3)} / ${fmt(twdAsk, 3)}`],
            ["Spread", twdBid && twdAsk && twdRate ? `${fmt(((twdAsk - twdBid) / twdRate) * 10_000, 1)} bps` : "—"],
            ["USDC → TWD", twdRate && usdcRate ? fmt(twdRate * usdcRate, 3) : "—"],
          ]}
          badge={
            <HealthBadge
              tone={twd?.status === "live" && twdRate !== undefined ? "ok" : "bad"}
              label={twd?.status === "live" && twdRate !== undefined ? "In sync" : twd?.status === "stale" ? "Out of sync" : "No book"}
            />
          }
        />
        <RateCard
          title="USD = USDC"
          rate={pegDev}
          format={(v) => bpsFmt(v)}
          note="peg, checked against USD/USDT pairs of the venues whose USD books feed the indexes"
          facts={[
            ["USDT per USD", fmt(usdImplied, 5)],
            [
              "Bitfinex USD (not used)",
              usdtPerUsdDirect === undefined ? "—" : `${fmt(usdtPerUsdDirect, 5)} · ${bpsFmt(directDev ?? 0)}`,
            ],
            ["USDT per USDC", fmt(usdcRate, 5)],
            ["Checked on", `${crossMids.filter((m) => m.usd && m.usdt).length} pairs`],
          ]}
          badge={<HealthBadge tone={pegTone(pegDev)} label={pegDev === undefined ? "Cannot check" : Math.abs(pegDev) <= 5 ? "Holds" : "Off peg"} />}
        />
      </section>

      <FxCharts crossLabels={crosses.map((c) => c.label)} recorded={recorded} />
      {usdcIndex && <UsdcSources value={usdcIndex} />}
      <ChainTable usdcRate={usdcRate} twdRate={twdRate} />
    </main>
  );
}

function RateCard({
  title,
  rate,
  decimals = 4,
  format,
  note,
  facts,
  badge,
}: {
  title: string;
  rate: number | undefined;
  decimals?: number;
  format?: (v: number) => string;
  note: string;
  facts: [string, string][];
  badge: React.ReactNode;
}) {
  return (
    <div className={`${styles.panel} ${styles.card}`}>
      <div className={styles.cardHead}>
        <h2 className={styles.cardTitle}>{title}</h2>
        {badge}
      </div>
      <div className={styles.price}>
        <span className="mono">{rate === undefined ? "—" : format ? format(rate) : fmt(rate, decimals)}</span>
      </div>
      <p className={styles.cardNote}>{note}</p>
      <dl className={styles.facts}>
        {facts.map(([k, v]) => (
          <div key={k}>
            <dt>{k}</dt>
            <dd className="mono">{v}</dd>
          </div>
        ))}
      </dl>
    </div>
  );
}

function FxCharts({ crossLabels, recorded }: { crossLabels: string[]; recorded: ReturnType<typeof useRecorder> }) {
  const state = usePrice("index:USDCUSDT", CHART_MS);
  const h = state?.history;
  if (!h) return null;
  // USDT/TWD as the service applied it: the TWD index over the USDT one.
  const twd = ratioSeries(h.get("fx:TWD"), h.get("index"));
  const usdcPar = mapSeries(h.get("index"), (v) => (v - 1) * 10_000);
  const palette = ["#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#eb6263"];
  const pegLines: Line[] = [
    { id: "peg", label: "Median of crosses", color: "#4c9aff", series: recorded.history.get("peg") },
    { id: "direct", label: "Bitfinex USDT/USD", color: "#9887ef", series: recorded.history.get("direct") },
    ...crossLabels.map((label, i) => ({
      id: label,
      label: label.replace(/^(\w)/, (c) => c.toUpperCase()),
      color: palette[i % palette.length]!,
      dashed: true,
      series: recorded.history.get(label),
    })),
  ];
  return (
    <div className={styles.chartGrid}>
      <section className={styles.panel} aria-label="USDT/TWD over time">
        <div className={styles.head}>
          <h2 className={styles.title}>
            USDT → TWD <small>as applied to every TWD price</small>
          </h2>
        </div>
        <LinesChart
          lines={[{ id: "twd", label: "USDT/TWD", color: "#00a888", series: twd }]}
          version={h.version}
          format={(v) => fmt(v, 3)}
          label="USDT/TWD rate over time"
          height={220}
        />
      </section>
      <section className={styles.panel} aria-label="USDC vs par">
        <div className={styles.head}>
          <h2 className={styles.title}>
            USDC/USDT vs par <small>bps; the 3-venue index</small>
          </h2>
        </div>
        <LinesChart
          lines={[{ id: "usdc", label: "USDC/USDT", color: "#4c9aff", series: usdcPar }]}
          version={h.version}
          format={bpsFmt}
          baseline={0}
          label="USDC/USDT in bps from par"
          height={220}
        />
      </section>
      <section className={`${styles.panel} ${styles.wide}`} aria-label="Peg check over time">
        <div className={styles.head}>
          <h2 className={styles.title}>
            USD = USDC peg check{" "}
            <small>
              bps a dollar buys more USDT than a USDC does, since this page opened; Bitfinex&apos;s own USDT/USD book for
              comparison (its USD books are left out of the indexes for this gap)
            </small>
          </h2>
        </div>
        <LinesChart lines={pegLines} version={recorded.version} format={bpsFmt} baseline={0} label="Peg deviation, bps" height={200} />
      </section>
    </div>
  );
}

function UsdcSources({ value }: { value: IndexPrice }) {
  const index = num(value.index);
  return (
    <section className={styles.panel} aria-label="USDC/USDT sources">
      <div className={styles.head}>
        <h2 className={styles.title}>
          USDC/USDT by venue <small>the index&apos;s sources</small>
        </h2>
      </div>
      <div className={styles.tableWrap}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th scope="col">Venue</th>
              <th scope="col">Mid</th>
              <th scope="col">vs par</th>
              <th scope="col">vs index</th>
              <th scope="col">Weight</th>
              <th scope="col">Status</th>
            </tr>
          </thead>
          <tbody>
            {value.sources.map((s) => {
              const info = sourceInfo(s.topic, value.quote);
              const p = num(s.price);
              return (
                <tr key={s.topic}>
                  <th scope="row">
                    <span className={styles.swatch} style={{ color: info.color }} aria-hidden="true" />
                    {info.label}
                  </th>
                  <td>{fmt(p, 5)}</td>
                  <td>{p === undefined ? "—" : bpsFmt(parBps(p)!)}</td>
                  <td>{p === undefined || !index ? "—" : bpsFmt((p / index - 1) * 10_000)}</td>
                  <td>{pct(num(s.weight), 1).replace("+", "")}</td>
                  <td>{STATUS_LABELS[s.status]}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}

/** How each quote currency reaches USDT (and TWD), as the service chains them. */
function ChainTable({ usdcRate, twdRate }: { usdcRate: number | undefined; twdRate: number | undefined }) {
  const rows: { from: string; path: string; rate: number | undefined }[] = [
    { from: "USDT", path: "—", rate: 1 },
    { from: "USDC", path: "Binance USDC/USDT mid", rate: usdcRate },
    { from: "USD", path: "peg USD = USDC → Binance USDC/USDT mid", rate: usdcRate },
    { from: "TWD", path: "MAX USDT/TWD mid, inverted", rate: twdRate ? 1 / twdRate : undefined },
  ];
  return (
    <section className={styles.panel} aria-label="Conversion chains">
      <div className={styles.head}>
        <h2 className={styles.title}>
          How each currency reaches USDT <small>rates from books (mid), pegs, chained at most 3 hops</small>
        </h2>
      </div>
      <div className={styles.tableWrap}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th scope="col">1 unit of</th>
              <th scope="col" className={styles.leftCell}>
                Path
              </th>
              <th scope="col">USDT</th>
              <th scope="col">TWD</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.from}>
                <th scope="row">{r.from}</th>
                <td className={styles.leftCell}>{r.path}</td>
                <td>{fmt(r.rate, r.from === "TWD" ? 6 : 5)}</td>
                <td>{r.rate !== undefined && twdRate ? fmt(r.rate * twdRate, 3) : "—"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}
