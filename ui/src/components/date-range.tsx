import { FilterSelect } from "@/components/filter-select";

/** The time windows a list can be narrowed to, newest first. */
const PRESETS = [
  { key: "1h", label: "Past hour", hours: 1 },
  { key: "24h", label: "Past 24 hours", hours: 24 },
  { key: "7d", label: "Past 7 days", hours: 24 * 7 },
  { key: "30d", label: "Past 30 days", hours: 24 * 30 },
  { key: "all", label: "All time", hours: null },
] as const;

export type RangePreset = (typeof PRESETS)[number]["key"];

/** The time now, to the minute: the same value however often a page renders within it. */
export const thisMinute = () => Math.floor(Date.now() / 60_000) * 60_000;

/**
 * The start of a preset's window in microseconds, or `undefined` for all time.
 *
 * Counted back from the current minute, not the current millisecond. A page
 * puts this in a query key, and a start that differs on every render made
 * every render a new query: the list was fetched again, and emptied while it
 * was, each time anything else on the page updated.
 */
export function rangeStart(preset: RangePreset, now = thisMinute()): number | undefined {
  const hours = PRESETS.find((p) => p.key === preset)?.hours;
  return hours == null ? undefined : (now - hours * 3_600_000) * 1000;
}

/** A Range filter button over the presets; there is always a range, so no Any option. */
export function DateRangeSelect({
  value,
  onChange,
}: {
  value: RangePreset;
  onChange: (v: RangePreset) => void;
}) {
  return (
    <FilterSelect
      label="Range"
      aria-label="Date range"
      value={value}
      allowAny={false}
      onChange={(v) => onChange(v as RangePreset)}
      options={PRESETS.map((p) => ({ value: p.key, label: p.label }))}
    />
  );
}
