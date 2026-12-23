"use client";

import { useMemo } from "react";

import { compact, decimalsForMagnitude, fmt, signed } from "@/lib/format";
import { num, type BookQuote, type MarkPrice } from "@/lib/pricing/protocol";
import type { PriceTopic } from "@/lib/pricing/client";
import { usePrice, usePricingConnection, usePrices } from "@/lib/pricing/react";
import { symbolLabel } from "@/lib/symbols";

import { basisBps, contractQuoteTopic, markAsset, markCandidates, premiumBps } from "./derivatives";
import { LinesChart, type Line } from "./LinesChart";
import styles from "./pricing.module.css";
import { Sparkline } from "./Sparkline";
import { useQueryParam } from "./useQueryParam";

const CHART_MS = 1000;
const bpsFmt = (v: number) => `${signed(v, 1)} bps`;

/** `/pricing/derivatives`: every perpetual against its index, then one in detail. */
export function DerivativesPage() {
  const client = usePricingConnection();
  const markTopics = useMemo(() => (client.topics ?? []).filter((t) => t.startsWith("mark:")), [client.topics]);
  const marks = usePrices(markTopics);
  const [asset, setAsset] = useQueryParam("asset", "BTCUSDT");
  const selectedTopic = markTopics.find((t) => markAsset(t.slice("mark:".length)) === asset) ?? markTopics[0];

  if (client.topics === null) return <main className={styles.empty}><p>Connecting to the pricing service…</p></main>;
  if (!markTopics.length) return <main className={styles.main}><p className={styles.placeholder}>The pricing service publishes no marks.</p></main>;

  return (
    <main className={styles.main}>
      <header className={styles.pageHead}>
        <h1>Derivatives</h1>
        <p className="muted">
          How far are contracts from spot? Each perpetual&apos;s mark is the median of three prices: the index plus the
          averaged basis, the contract&apos;s mid and its last trade. Premium is the contract mid against the index now.
        </p>
      </header>
      <section className={styles.cards} aria-label="Perpetuals">
        {markTopics.map((topic, i) => (
          <MarkCard
            key={topic}
            state={marks[i]}
            name={topic.slice("mark:".length)}
            selected={topic === selectedTopic}
            onSelect={() => setAsset(markAsset(topic.slice("mark:".length)))}
          />
        ))}
      </section>
      {selectedTopic && <MarkDetail topic={selectedTopic} topics={client.topics} />}
    </main>
  );
}

function MarkCard({
  state,
  name,
  selected,
  onSelect,
}: {
  state: PriceTopic | undefined;
  name: string;
  selected: boolean;
  onSelect: () => void;
}) {
  const m = state?.value?.type === "mark" ? state.value : null;
  const mark = num(m?.mark);
  const premium = m ? premiumBps(m) : undefined;
  const basis = m ? basisBps(m) : undefined;
  return (
    <button
      type="button"
      onClick={onSelect}
      aria-pressed={selected}
      className={`${styles.panel} ${styles.card} ${styles.cardLink} ${styles.cardButton}`}
    >
      <div className={styles.cardHead}>
        <h2 className={styles.cardTitle}>{name}</h2>
        <span className={`${styles.polarity} mono ${premium === undefined ? "" : premium >= 0 ? styles.above : styles.below}`}>
          {premium === undefined ? "—" : premium >= 0 ? "premium" : "discount"}
        </span>
      </div>
      <div className={styles.price}>
        <span className="mono">{mark === undefined ? "—" : fmt(mark, decimalsForMagnitude(mark))}</span>
        <small>{m?.quote ?? ""} mark</small>
      </div>
      <Sparkline series={state?.history.get("premium_bps")} format={bpsFmt} label={`${name} premium in bps`} />
      <dl className={styles.facts}>
        <div>
          <dt>Premium now</dt>
          <dd className="mono">{premium === undefined ? "—" : bpsFmt(premium)}</dd>
        </div>
        <div>
          <dt title="Basis averaged over its half-life">Avg basis</dt>
          <dd className="mono">{basis === undefined ? "—" : bpsFmt(basis)}</dd>
        </div>
      </dl>
    </button>
  );
}

function MarkDetail({ topic, topics }: { topic: string; topics: string[] }) {
  const state = usePrice(topic);
  const m = state?.value?.type === "mark" ? state.value : null;
  const asset = markAsset(topic.slice("mark:".length));
  const bookTopic = contractQuoteTopic(topics, asset);
  const bookState = usePrice(bookTopic);
  const book = bookState?.value?.type === "book" ? (bookState.value as BookQuote) : null;
  if (!m) return <p className={styles.placeholder}>Waiting for {topic}…</p>;
  return (
    <>
      <div className={styles.chartGrid}>
        <MarkMethod m={m} />
        <ContractBook book={book} index={num(m.index)} />
      </div>
      <MarkCharts topic={topic} />
    </>
  );
}

/** The three candidates on one line, the median (the mark) marked, the index for reference. */
function MarkMethod({ m }: { m: MarkPrice }) {
  const { candidates, chosen } = markCandidates(m);
  const index = num(m.index);
  const mark = num(m.mark);
  const values = [...candidates.map((c) => c.value), index, mark].filter((v): v is number => v !== undefined);
  const decimals = decimalsForMagnitude(index ?? mark ?? 1);
  const lo = Math.min(...values);
  const hi = Math.max(...values);
  const pad = (hi - lo) * 0.15 || Math.abs(hi) * 0.0002 || 1;
  const x = (v: number) => ((v - (lo - pad)) / (hi - lo + 2 * pad)) * 100;
  return (
    <section className={styles.panel} aria-label="How the mark is set">
      <div className={styles.head}>
        <h2 className={styles.title}>
          {m.name} mark <small>median of three</small>
        </h2>
        <span className="mono">{mark === undefined ? "—" : fmt(mark, decimals)}</span>
      </div>
      <div className={styles.method}>
        <div className={styles.methodLine} role="img" aria-label="The candidates, the mark and the index on one price line">
          {index !== undefined && (
            <span className={styles.methodIndex} style={{ left: `${x(index)}%` }}>
              <span>index</span>
            </span>
          )}
          {candidates.map((c) =>
            c.value === undefined ? null : (
              <span
                key={c.key}
                className={c.key === chosen ? `${styles.methodDot} ${styles.methodChosen}` : styles.methodDot}
                style={{ left: `${x(c.value)}%` }}
                title={`${c.label}: ${fmt(c.value, decimals)}`}
              />
            ),
          )}
        </div>
        <table className={styles.table}>
          <tbody>
            {candidates.map((c) => (
              <tr key={c.key} className={c.key === chosen ? styles.bestRow : undefined}>
                <th scope="row">
                  {c.label}
                  {c.key === chosen && <span className={styles.bestTag}>Mark</span>}
                </th>
                <td>{c.value === undefined ? "—" : fmt(c.value, decimals)}</td>
                <td>{c.value === undefined || index === undefined ? "—" : `${signed((c.value / index - 1) * 10_000, 2)} bps`}</td>
              </tr>
            ))}
            <tr>
              <th scope="row" className="muted">
                Index
              </th>
              <td>{fmt(index, decimals)}</td>
              <td className="muted">0 bps</td>
            </tr>
          </tbody>
        </table>
      </div>
      <p className={styles.note}>
        The median keeps one odd price (a stale trade, a thin moment in the book) from moving the mark. No mark is set
        without an index.
      </p>
    </section>
  );
}

function ContractBook({ book, index }: { book: BookQuote | null; index: number | undefined }) {
  if (!book) return <section className={styles.panel}><p className={styles.placeholder}>Waiting for the contract book…</p></section>;
  const bid = num(book.bid);
  const ask = num(book.ask);
  const mid = num(book.mid);
  const decimals = decimalsForMagnitude(mid ?? 1);
  const spread = bid !== undefined && ask !== undefined && mid ? ((ask - bid) / mid) * 10_000 : undefined;
  const rows: [string, string][] = [
    ["Bid / ask", `${fmt(bid, decimals)} / ${fmt(ask, decimals)}`],
    ["Spread", spread === undefined ? "—" : `${fmt(spread, spread < 0.1 ? 3 : 2)} bps`],
    ["Mid vs index", index === undefined || mid === undefined ? "—" : `${signed((mid / index - 1) * 10_000, 2)} bps`],
    [
      `Sell / buy $${compact(num(book.depth.notional))} incl. fee`,
      `${fmt(num(book.depth.sell_after_fee), decimals)} / ${fmt(num(book.depth.buy_after_fee), decimals)}`,
    ],
    ["Liquidity ±1% (bid / ask)", `$${compact(num(book.liquidity.bid_in_currency))} / $${compact(num(book.liquidity.ask_in_currency))}`],
    ["Taker fee", `${fmt((num(book.fee) ?? 0) * 100, 3)}%`],
  ];
  return (
    <section className={styles.panel} aria-label="Contract book">
      <div className={styles.head}>
        <h2 className={styles.title}>
          Contract book <small>{book.topic.replace(":depth:", " ")}</small>
        </h2>
        {!book.synced && <span className={`${styles.badge} ${styles.toneBad}`}>✕ Out of sync</span>}
      </div>
      <dl className={styles.kv}>
        {rows.map(([k, v]) => (
          <div key={k}>
            <dt>{k}</dt>
            <dd className="mono">{v}</dd>
          </div>
        ))}
      </dl>
    </section>
  );
}

function MarkCharts({ topic }: { topic: string }) {
  const state = usePrice(topic, CHART_MS);
  const m = state?.value?.type === "mark" ? state.value : null;
  const history = state?.history;
  if (!m || !history) return null;
  const decimals = decimalsForMagnitude(num(m.index) ?? 1);
  const prices: Line[] = [
    { id: "mark", label: "Mark", color: "#4c9aff", series: history.get("mark") },
    { id: "index", label: "Index", color: "#8d98a8", dashed: true, series: history.get("index") },
    { id: "contract_mid", label: "Contract mid", color: "#e76624", series: history.get("contract_mid") },
    { id: "last_trade", label: "Last trade", color: "#00a888", series: history.get("last_trade") },
  ];
  const spread: Line[] = [
    { id: "premium", label: "Premium now", color: "#e76624", series: history.get("premium_bps") },
    { id: "basis", label: "Avg basis", color: "#4c9aff", series: history.get("basis_bps") },
  ];
  return (
    <div className={styles.chartGrid}>
      <section className={styles.panel} aria-label="Mark over time">
        <div className={styles.head}>
          <h2 className={styles.title}>
            {symbolLabel(markAsset(m.name))} prices <small>{m.quote}, one point a second</small>
          </h2>
        </div>
        <LinesChart lines={prices} version={history.version} format={(v) => fmt(v, decimals)} label="Mark, index, contract mid, last trade" />
      </section>
      <section className={styles.panel} aria-label="Premium and basis">
        <div className={styles.head}>
          <h2 className={styles.title}>
            Premium and averaged basis <small>bps of the index; above 0: contract over spot</small>
          </h2>
        </div>
        <LinesChart lines={spread} version={history.version} format={bpsFmt} baseline={0} label="Premium and averaged basis, bps" />
      </section>
    </div>
  );
}
