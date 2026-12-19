// Display formatting. Values arrive as decimal strings; numbers here are
// only for showing them, never for anything that settles money.

const groupers = new Map<number, Intl.NumberFormat>();

function grouper(decimals: number): Intl.NumberFormat {
  let f = groupers.get(decimals);
  if (!f) {
    f = new Intl.NumberFormat("en-US", { minimumFractionDigits: decimals, maximumFractionDigits: decimals });
    groupers.set(decimals, f);
  }
  return f;
}

/** `1234.5` with 2 decimals → `1,234.50`. */
export function fmt(value: number | undefined, decimals: number): string {
  if (value === undefined || !Number.isFinite(value)) return "—";
  return grouper(decimals).format(value);
}

/** Decimals a decimal string really uses: `97412.35000000` → 2. */
export function usedDecimals(value: string): number {
  const dot = value.indexOf(".");
  if (dot < 0) return 0;
  let end = value.length;
  while (end > dot + 1 && value[end - 1] === "0") end--;
  return end - dot - 1;
}

/** Enough decimals to show every sample, capped. */
export function decimalsFor(samples: Iterable<string>, cap = 8): number {
  let decimals = 0;
  for (const s of samples) decimals = Math.max(decimals, usedDecimals(s));
  return Math.min(decimals, cap);
}

/** Price decimals that suit the magnitude, when there are no samples to go by. */
export function decimalsForMagnitude(value: number): number {
  const v = Math.abs(value);
  if (v >= 1000) return 2;
  if (v >= 1) return 4;
  if (v >= 0.01) return 6;
  return 8;
}

/** `+0.84%` / `−0.37%` (a real minus sign, so columns line up). */
export function pct(ratio: number | undefined, decimals = 2): string {
  if (ratio === undefined || !Number.isFinite(ratio)) return "—";
  const s = fmt(Math.abs(ratio * 100), decimals);
  return `${ratio > 0 ? "+" : ratio < 0 ? "−" : ""}${s}%`;
}

export function signed(value: number | undefined, decimals: number): string {
  if (value === undefined || !Number.isFinite(value)) return "—";
  const s = fmt(Math.abs(value), decimals);
  return `${value > 0 ? "+" : value < 0 ? "−" : ""}${s}`;
}

/** Compact quantities: 12,804 / 1.27M. */
export function compact(value: number | undefined): string {
  if (value === undefined || !Number.isFinite(value)) return "—";
  if (Math.abs(value) >= 1e6) return `${fmt(value / 1e6, 2)}M`;
  if (Math.abs(value) >= 1e4) return fmt(value, 0);
  return fmt(value, 2);
}

/** `HH:MM:SS` in UTC. */
export function utcTime(ms: number): string {
  return new Date(ms).toISOString().slice(11, 19);
}

/** `HH:MM` in UTC. */
export function utcMinute(ms: number): string {
  return new Date(ms).toISOString().slice(11, 16);
}

/** Age for "last update": `38 ms`, `4.2 s`, `3 min`. */
export function age(ms: number | undefined): string {
  if (ms === undefined) return "—";
  if (ms < 1000) return `${Math.max(0, Math.round(ms))} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)} s`;
  if (ms < 3_600_000) return `${Math.floor(ms / 60_000)} min`;
  return `${Math.floor(ms / 3_600_000)} h`;
}

/** A span such as `8h 20m` or `45m`. */
export function span(ms: number): string {
  const minutes = Math.round(ms / 60_000);
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  if (hours < 48) return minutes % 60 ? `${hours}h ${minutes % 60}m` : `${hours}h`;
  return `${Math.round(hours / 24)}d`;
}
