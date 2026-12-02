// The server's `GET /api/runs/summary`, computed from a test's runs: counts
// by state, a histogram, and the short lists a dashboard shows.

interface SummarisedRun {
  project?: string;
  state: { type: string; name?: string };
  start_time?: number | null;
  created_at?: number | null;
  end_time?: number | null;
}

export function summariseRuns<R extends SummarisedRun>(all: R[], query: URLSearchParams, now: number) {
  const project = query.get("project");
  const scoped = all.filter((r) => !project || r.project === project);
  const bins = Number(query.get("bins") ?? 24);
  const end = now;
  const start = Number(query.get("start_after") ?? end - 86_400_000_000);
  const counts: Record<string, number> = {};
  const histogram = Array.from({ length: bins }, (_, i) => ({
    from: start + ((end - start) * i) / bins,
    counts: {} as Record<string, number>,
  }));
  for (const r of scoped) {
    counts[r.state.type] = (counts[r.state.type] ?? 0) + 1;
    const began = r.start_time ?? r.created_at ?? start;
    const bin = Math.min(bins - 1, Math.max(0, Math.floor(((began - start) / (end - start)) * bins)));
    histogram[bin].counts[r.state.type] = (histogram[bin].counts[r.state.type] ?? 0) + 1;
  }
  const late = scoped.filter((r) => r.state.name === "Late");
  const of = (type: string) => scoped.filter((r) => r.state.type === type);
  const finished = (r: R) => r.end_time ?? 0;
  return {
    start,
    end,
    total: scoped.length,
    counts,
    late: late.length,
    histogram,
    attention: [...of("Paused"), ...of("Failed"), ...of("Crashed"), ...late].slice(0, 20),
    running: of("Running").slice(0, 10),
    completed: of("Completed")
      .sort((a, b) => finished(b) - finished(a))
      .slice(0, 10),
  };
}
