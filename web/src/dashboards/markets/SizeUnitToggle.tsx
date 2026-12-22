"use client";

import { setSizeUnit, useSizeUnit } from "@/lib/marketdata/settings";
import { splitSymbol } from "@/lib/symbols";

import styles from "./markets.module.css";

/**
 * The size column's header, as a button: base-asset size or quote-asset
 * amount (price × size). Switches every order book and trade list at once.
 * `compact` shows only the unit (`BTC` / `USDT`), for narrow columns.
 */
export function SizeUnitToggle({ symbol, compact = false }: { symbol: string; compact?: boolean }) {
  const unit = useSizeUnit();
  const [base, quote] = splitSymbol(symbol);
  const amount = unit === "amount";
  return (
    <button
      type="button"
      className={styles.unitToggle}
      aria-pressed={amount}
      title={amount ? `Show size in ${quote ? base : "the base asset"}` : `Show amount (price × size)${quote ? ` in ${quote}` : ""}`}
      onClick={() => setSizeUnit(amount ? "size" : "amount")}
    >
      {compact && quote
        ? amount
          ? quote
          : base
        : amount
          ? `Amount${quote ? ` ${quote}` : ""}`
          : `Size${quote ? ` ${base}` : ""}`}{" "}
      <span aria-hidden="true">⇄</span>
    </button>
  );
}
