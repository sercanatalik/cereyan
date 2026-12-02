import { afterEach, expect, test, vi } from "vitest";
import { rangeStart } from "./date-range";

afterEach(() => vi.useRealTimers());

test("a range starts at the same instant for every render within a minute", () => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date("2026-12-02T10:15:07.123Z"));
  const first = rangeStart("24h");
  // Renders a moment and most of a minute later: the same key.
  vi.setSystemTime(new Date("2026-12-02T10:15:07.900Z"));
  expect(rangeStart("24h")).toBe(first);
  vi.setSystemTime(new Date("2026-12-02T10:15:59.999Z"));
  expect(rangeStart("24h")).toBe(first);
  // The next minute moves it by a minute.
  vi.setSystemTime(new Date("2026-12-02T10:16:00.000Z"));
  expect(rangeStart("24h")).toBe((first as number) + 60_000_000);
  expect(first).toBe(new Date("2026-12-01T10:15:00.000Z").getTime() * 1000);
  expect(rangeStart("all")).toBeUndefined();
});
