import { symbolLabel } from "@/lib/symbols";

import styles from "./pricing.module.css";

/** The indexes to pick from, as a row of buttons. */
export function AssetPicker({
  assets,
  value,
  onChange,
  label = "Asset",
}: {
  assets: string[];
  value: string;
  onChange: (asset: string) => void;
  label?: string;
}) {
  return (
    <div className={styles.controlRow}>
      <span className={styles.controlLabel}>{label}</span>
      <div className={styles.indexPicker} role="group" aria-label={label}>
        {assets.map((a) => (
          <button key={a} type="button" aria-pressed={a === value} onClick={() => onChange(a)}>
            {symbolLabel(a)}
          </button>
        ))}
      </div>
    </div>
  );
}
