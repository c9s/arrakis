import type { Tone } from "./pricing";
import styles from "./pricing.module.css";

const ICONS: Record<Tone, string> = { ok: "✓", warn: "!", bad: "✕" };
const TONES: Record<Tone, string> = { ok: styles.toneOk!, warn: styles.toneWarn!, bad: styles.toneBad! };

/** A state with an icon and a label, never color alone. */
export function HealthBadge({ tone, label }: { tone: Tone; label: string }) {
  return (
    <span className={`${styles.badge} ${TONES[tone]}`}>
      <span aria-hidden="true">{ICONS[tone]}</span> {label}
    </span>
  );
}
