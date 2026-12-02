// A run's log as the pages hold it: the newest lines first, then only what is
// new when the run logs more, and earlier lines when someone asks for them.
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useCallback, useRef, useState } from "react";
import { api, type Log, unwrap } from "@/api/client";
import { useLiveEvent } from "@/lib/live";

/** Lines read at a time, from either end of a log. */
export const LOG_PAGE = 1000;

export interface LogLines {
  /** The lines held, oldest first. */
  lines: Log[];
  /** Lines that match in all, as the server counted them. */
  total: number;
  /** Whether lines before the first one held exist. */
  earlier: boolean;
}

interface LogsPage {
  items: Log[];
  next_cursor?: number | null;
  total?: number | null;
}

type LogsQuery = { limit: number; search: string; order?: "desc"; after?: number; before?: number };

async function page(runId: number, taskRunId: number | undefined, query: LogsQuery): Promise<LogsPage> {
  const path = taskRunId === undefined ? "/api/runs/{id}/logs" : "/api/task-runs/{id}/logs";
  const id = taskRunId ?? runId;
  return unwrap(
    await api.GET(path as any, { params: { path: { id }, query: { level: "", ...query } } } as any),
  ) as LogsPage;
}

export const logKey = (runId: number, taskRunId: number | undefined, search: string) =>
  ["logs", runId, taskRunId ?? null, "", search] as const;

/**
 * The lines of a run, or of one task run within it, matching `search`.
 *
 * It opens on the last `LOG_PAGE` lines. When the live stream says the run
 * logged more it asks for the lines after the last one held and appends them;
 * it used to read the whole log again from its first line, twenty requests at
 * most, and so never showed the end of a log longer than that. `loadEarlier`
 * reads the page before the first line held.
 */
export function useLogLines(runId: number, taskRunId: number | undefined, search = "") {
  const client = useQueryClient();
  const key = logKey(runId, taskRunId, search);
  const keyText = JSON.stringify(key);
  // One read of new lines at a time; an announcement during it asks for one more.
  const reading = useRef(false);
  const again = useRef(false);
  const [loadingEarlier, setLoadingEarlier] = useState(false);

  // biome-ignore lint/correctness/useExhaustiveDependencies: the key is compared by its text
  const readNew = useCallback(async () => {
    if (reading.current) {
      again.current = true;
      return;
    }
    reading.current = true;
    try {
      do {
        again.current = false;
        const held = client.getQueryData<LogLines>(key);
        // Nothing held yet: the first load, which reads the tail, will have it.
        if (!held) return;
        let after = held.lines.at(-1)?.id ?? 0;
        const added: Log[] = [];
        for (;;) {
          const next = await page(runId, taskRunId, { after, limit: LOG_PAGE, search });
          // Only what is past the last line held, whatever the server sent.
          const fresh = next.items.filter((line) => line.id > after);
          added.push(...fresh);
          if (!next.next_cursor || fresh.length === 0) break;
          after = next.next_cursor;
        }
        if (added.length) {
          client.setQueryData<LogLines>(key, (old) =>
            old ? { ...old, lines: [...old.lines, ...added], total: old.total + added.length } : old,
          );
        }
      } while (again.current);
    } finally {
      reading.current = false;
    }
  }, [client, keyText, runId, taskRunId, search]);

  useLiveEvent("log.appended", (data) => {
    if (data?.run_id === runId) void readNew();
  });

  const query = useQuery({
    queryKey: key,
    queryFn: async (): Promise<LogLines> => {
      const tail = await page(runId, taskRunId, { order: "desc", limit: LOG_PAGE, search });
      const lines = tail.items.slice().reverse();
      return { lines, total: tail.total ?? lines.length, earlier: !!tail.next_cursor };
    },
  });

  // biome-ignore lint/correctness/useExhaustiveDependencies: the key is compared by its text
  const loadEarlier = useCallback(async () => {
    const held = client.getQueryData<LogLines>(key);
    const first = held?.lines[0]?.id;
    if (!held || first === undefined || !held.earlier) return;
    setLoadingEarlier(true);
    try {
      const before = await page(runId, taskRunId, { order: "desc", before: first, limit: LOG_PAGE, search });
      const older = before.items.filter((line) => line.id < first).reverse();
      client.setQueryData<LogLines>(key, (old) =>
        old ? { ...old, lines: [...older, ...old.lines], earlier: !!before.next_cursor } : old,
      );
    } finally {
      setLoadingEarlier(false);
    }
  }, [client, keyText, runId, taskRunId, search]);

  return { ...query, lines: query.data?.lines ?? [], loadEarlier, loadingEarlier };
}

/**
 * How many lines a run has logged, without reading them: one request for a
 * single line, which carries the total, then the count each announcement
 * brings. The run page shows it on a tab; it used to download the log for it.
 */
export function useLogCount(runId: number) {
  const client = useQueryClient();
  const key = ["log-count", runId] as const;
  useLiveEvent("log.appended", (data) => {
    if (data?.run_id !== runId) return;
    client.setQueryData<number>(key, (old) =>
      old === undefined ? old : old + (typeof data.count === "number" ? data.count : 0),
    );
  });
  return useQuery({
    queryKey: key,
    queryFn: async () => {
      const tail = await page(runId, undefined, { order: "desc", limit: 1, search: "" });
      return tail.total ?? tail.items.length;
    },
  });
}
