/** Quote assets recognized at the end of a symbol, longest match wins. */
const QUOTES = ["USDT", "USDC", "FDUSD", "USD", "TWD", "EUR", "BTC", "ETH"];

/** `BTCUSDT` -> `["BTC", "USDT"]`; unknown quotes leave the symbol whole. */
export function splitSymbol(symbol: string): [string, string | undefined] {
  const quote = QUOTES.filter((q) => symbol.endsWith(q) && symbol.length > q.length).sort(
    (a, b) => b.length - a.length,
  )[0];
  return quote ? [symbol.slice(0, -quote.length), quote] : [symbol, undefined];
}

/** `BTC/USDT`. */
export function symbolLabel(symbol: string): string {
  const [base, quote] = splitSymbol(symbol);
  return quote ? `${base}/${quote}` : symbol;
}

/** Decimals for an amount in `quote` (price × size): cents, whole TWD, satoshi-ish for crypto quotes. */
export function amountDecimals(quote: string | undefined): number {
  if (quote === "TWD") return 0;
  if (quote === "BTC" || quote === "ETH") return 6;
  return 2;
}
