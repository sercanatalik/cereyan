// Live updates over server-sent events: one connection, sequence tracking,
// query-cache patching for runs and task runs, invalidation for lists, and
// a resync when the server's ring buffer no longer covers our position.
import { type QueryClient, useQueryClient } from "@tanstack/react-query";
import { createContext, useContext, useEffect, useMemo, useRef, useState } from "react";
import type { Run, TaskRun } from "@/api/client";
import { basePath } from "./base";
import { invalidateSoon, isHidden, refreshNow } from "./refresh";

export { invalidateSoon, REFRESH_EVERY_MS, refreshNow } from "./refresh";

export type LiveStatus = "connecting" | "live" | "reconnecting";

export interface LiveEvent {
  kind: string;
  seq: number;
  data: any;
}

interface LiveContextValue {
  status: LiveStatus;
  lastSeq: number;
  subscribe: (listener: (event: LiveEvent) => void) => () => void;
}

const LiveContext = createContext<LiveContextValue>({
  status: "connecting",
  lastSeq: 0,
  subscribe: () => () => {},
});

const sameId = (a: { id: number }, b: { id: number }) => a.id === b.id;

/** A page of a list with the changed items swapped in; untouched when none of them is on it. */
function patchList(page: any, changed: Map<number, { id: number }>) {
  if (!page || !Array.isArray(page.items)) return page;
  let items: any[] | undefined;
  page.items.forEach((item: { id: number }, index: number) => {
    const next = changed.get(item.id);
    if (next === undefined) return;
    items ??= page.items.slice();
    (items as any[])[index] = next;
  });
  return items ? { ...page, items } : page;
}

/**
 * Apply the events that arrived together, in one pass over the cache: the
 * latest state of each run and task run, one update of each list they are
 * on, and one request to refresh each kind of list they make stale.
 */
export function applyEvents(client: QueryClient, events: LiveEvent[]) {
  const runs = new Map<number, Run>();
  const taskRuns = new Map<number, TaskRun>();
  const stale = new Map<string, readonly unknown[]>();
  const mark = (key: readonly unknown[]) => stale.set(JSON.stringify(key), key);
  let everything = false;
  for (const event of events) {
    switch (event.kind) {
      case "run.updated": {
        const run = event.data as Run & { deleted?: boolean };
        if (run.deleted) {
          runs.delete(run.id);
          client.removeQueries({ queryKey: ["run", run.id] });
        } else {
          runs.set(run.id, run);
        }
        mark(["counts"]);
        mark(["runs"]);
        mark(["flows"]);
        mark(["run-summary"]);
        break;
      }
      case "task_run.updated": {
        const taskRun = event.data as TaskRun;
        taskRuns.set(taskRun.id, taskRun);
        mark(["counts"]);
        break;
      }
      case "flow.registered":
        mark(["flows"]);
        mark(["flow-names"]);
        break;
      case "rule.updated":
        mark(["rules"]);
        mark(["firings"]);
        break;
      case "variable.updated":
        mark(["variables"]);
        break;
      case "schedule.updated":
      case "backfill.created":
      case "backfill.updated":
        mark(["flows"]);
        mark(["upcoming"]);
        break;
      // After a database reset nothing cached is still true.
      case "resync":
      case "database.reset":
        everything = true;
        break;
      default:
        break;
    }
  }
  if (runs.size) {
    for (const run of runs.values()) client.setQueryData(["run", run.id], run);
    // The rows a page already shows change at once; `["runs"]` is only marked
    // stale, so a list is not fetched again for a row it has just been given.
    client.setQueriesData({ queryKey: ["runs"] }, (old: any) => patchList(old, runs));
  }
  if (taskRuns.size) {
    const byRun = new Map<number, TaskRun[]>();
    for (const taskRun of taskRuns.values()) {
      client.setQueryData(["task-run", taskRun.id], taskRun);
      const list = byRun.get(taskRun.run_id);
      if (list) list.push(taskRun);
      else byRun.set(taskRun.run_id, [taskRun]);
    }
    client.setQueriesData({ queryKey: ["task-runs"] }, (old: any) => patchList(old, taskRuns));
    for (const [runId, changed] of byRun) {
      // One new list for a run however many of its task runs changed: a wide
      // run used to copy the list, and render the page, once per task state.
      client.setQueryData(["run-tasks", runId], (old: TaskRun[] | undefined) => {
        if (!old) return old;
        const next = old.slice();
        for (const taskRun of changed) {
          const index = next.findIndex((t) => sameId(t, taskRun));
          if (index < 0) next.push(taskRun);
          else next[index] = taskRun;
        }
        return next;
      });
      client.invalidateQueries({ queryKey: ["run-tasks", runId], refetchType: "none" });
    }
  }
  if (everything) {
    client.invalidateQueries({ refetchType: isHidden() ? "none" : "active" });
    return;
  }
  for (const key of stale.values()) {
    // Runs are patched in place above; their lists only learn they are stale.
    if (key[0] === "runs") client.invalidateQueries({ queryKey: key, refetchType: "none" });
    else invalidateSoon(client, key);
  }
}

/** Apply one event; see `applyEvents`. */
export function applyEvent(client: QueryClient, event: LiveEvent) {
  applyEvents(client, [event]);
}

export function LiveProvider({ children }: { children: React.ReactNode }) {
  const client = useQueryClient();
  const [status, setStatus] = useState<LiveStatus>("connecting");
  const lastSeq = useRef(0);
  const listeners = useRef(new Set<(event: LiveEvent) => void>());

  useEffect(() => {
    let source: EventSource | null = null;
    let closed = false;
    let retry = 500;
    let timer: ReturnType<typeof setTimeout> | undefined;

    // Messages wait here and are applied together: a run that changes a
    // thousand task runs in a second is a few dozen passes over the cache,
    // not a thousand.
    let queue: LiveEvent[] = [];
    let scheduled = false;
    const drain = () => {
      scheduled = false;
      if (closed || queue.length === 0) return;
      const events = queue;
      queue = [];
      applyEvents(client, events);
      for (const event of events) for (const listener of listeners.current) listener(event);
    };
    // Back in view: fetch what went stale while nothing was being fetched.
    const shown = () => {
      if (!isHidden()) refreshNow(client);
    };
    document.addEventListener("visibilitychange", shown);

    const connect = () => {
      if (closed || source) return;
      const since = lastSeq.current ? `?since=${lastSeq.current}` : "";
      source = new EventSource(`${basePath()}/api/stream${since}`);
      const handle = (kind: string) => (raw: MessageEvent) => {
        const seq = Number(raw.lastEventId || 0);
        if (seq) lastSeq.current = seq;
        let data: any = null;
        try {
          data = raw.data ? JSON.parse(raw.data) : null;
        } catch {
          data = null;
        }
        queue.push({ kind, seq, data });
        if (scheduled) return;
        scheduled = true;
        // Once per frame, or on a short timer where frames have stopped
        // because the tab is hidden.
        if (isHidden() || typeof requestAnimationFrame !== "function") setTimeout(drain, 50);
        else requestAnimationFrame(drain);
      };
      for (const kind of [
        "run.updated",
        "task_run.updated",
        "log.appended",
        "flow.registered",
        "event.created",
        "rule.updated",
        "variable.updated",
        "artifact.updated",
        "schedule.updated",
        "backfill.created",
        "backfill.updated",
        "resync",
      ]) {
        source.addEventListener(kind, handle(kind));
      }
      source.addEventListener("hello", (raw: MessageEvent) => {
        try {
          const hello = JSON.parse(raw.data);
          if (!lastSeq.current && typeof hello.latest === "number") lastSeq.current = hello.latest;
        } catch {}
        setStatus("live");
        retry = 500;
      });
      source.onopen = () => setStatus("live");
      source.onerror = () => {
        setStatus("reconnecting");
        source?.close();
        source = null;
        timer = setTimeout(connect, retry);
        retry = Math.min(retry * 2, 10_000);
      };
    };
    connect();
    // A page that is left may be kept by the browser to make Back instant, and
    // a stream left open on it holds one of the six connections a browser
    // allows a server: after a few reloads the next page's requests wait for
    // a connection. So the stream is closed when the page is left, and opened
    // again, from the last event seen, if the page comes back.
    const left = () => {
      if (timer) clearTimeout(timer);
      timer = undefined;
      source?.close();
      source = null;
    };
    const back = (event: PageTransitionEvent) => {
      if (!event.persisted) return;
      connect();
      refreshNow(client);
    };
    window.addEventListener("pagehide", left);
    window.addEventListener("pageshow", back);
    return () => {
      closed = true;
      if (timer) clearTimeout(timer);
      document.removeEventListener("visibilitychange", shown);
      window.removeEventListener("pagehide", left);
      window.removeEventListener("pageshow", back);
      source?.close();
    };
  }, [client]);

  const value = useMemo<LiveContextValue>(
    () => ({
      status,
      lastSeq: lastSeq.current,
      subscribe: (listener) => {
        listeners.current.add(listener);
        return () => listeners.current.delete(listener);
      },
    }),
    [status],
  );
  return <LiveContext.Provider value={value}>{children}</LiveContext.Provider>;
}

export function useLiveUpdates(): LiveContextValue {
  return useContext(LiveContext);
}

/** Subscribe to events of one kind; the callback receives the parsed data. */
export function useLiveEvent(kind: string, callback: (data: any) => void) {
  const { subscribe } = useLiveUpdates();
  const ref = useRef(callback);
  ref.current = callback;
  useEffect(() => subscribe((event) => event.kind === kind && ref.current(event.data)), [subscribe, kind]);
}
