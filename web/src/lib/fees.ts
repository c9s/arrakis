/**
 * Taker fees at each venue's base tier (no volume discount, no fee-token
 * payment), as fractions: 0.001 is 0.1%. What an account without history
 * pays, so a fee-adjusted book shows what taking it really costs. Checked
 * 2026-12 against the exchanges' fee pages; the six that deploy/pricing.toml
 * also lists use its values.
 */
export const TAKER_FEES: Readonly<Record<string, number>> = {
  "binance:spot": 0.001,
  "binance:usdt_futures": 0.0005,
  "kraken:spot": 0.004,
  "max:spot": 0.0015,
  "backpack:spot": 0.001,
  "bitfinex:spot": 0.002,
  "coinbase:spot": 0.006,
  "bybit:spot": 0.001,
  "okx:spot": 0.001,
  "bitget:spot": 0.001,
  "gate:spot": 0.001,
  "cryptocom:spot": 0.005,
  "whitebit:spot": 0.001,
};

/** `venue`'s base-tier taker fee; undefined when not known. */
export function takerFee(venue: string): number | undefined {
  return TAKER_FEES[venue];
}
