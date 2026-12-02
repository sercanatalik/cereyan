import { QueryClient } from "@tanstack/react-query";
import { applyEvent } from "./live";

test("run.updated patches the run and list caches", () => {
  const client = new QueryClient();
  client.setQueryData(["run", 1], { id: 1, state: { type: "Running" } });
  client.setQueryData(["runs", "list"], {
    items: [{ id: 1, state: { type: "Running" } }, { id: 2 }],
    next_cursor: null,
  });
  applyEvent(client, { kind: "run.updated", seq: 5, data: { id: 1, state: { type: "Completed" } } });
  expect((client.getQueryData(["run", 1]) as any).state.type).toBe("Completed");
  expect((client.getQueryData(["runs", "list"]) as any).items[0].state.type).toBe("Completed");
});

test("task_run.updated appends to the run's task list", () => {
  const client = new QueryClient();
  client.setQueryData(["run-tasks", 7], [{ id: 1, run_id: 7 }]);
  applyEvent(client, {
    kind: "task_run.updated",
    seq: 6,
    data: { id: 2, run_id: 7, state: { type: "Pending" } },
  });
  expect((client.getQueryData(["run-tasks", 7]) as any[]).map((t) => t.id)).toEqual([1, 2]);
});

import { QueryObserver } from "@tanstack/react-query";
import { afterEach, beforeEach, vi } from "vitest";
import { applyEvents, invalidateSoon, REFRESH_EVERY_MS, refreshNow } from "./live";

/** A query that is on screen: it has an observer, so a refresh fetches it. */
function shown(client: QueryClient, queryKey: unknown[]) {
  const fetched = vi.fn(async () => ({ items: [] }));
  const stop = new QueryObserver(client, { queryKey, queryFn: fetched, staleTime: 60_000 }).subscribe(
    () => {},
  );
  return { fetched, stop };
}

function setHidden(hidden: boolean) {
  Object.defineProperty(document, "visibilityState", {
    configurable: true,
    get: () => (hidden ? "hidden" : "visible"),
  });
}

beforeEach(() => {
  vi.useFakeTimers();
  setHidden(false);
});
afterEach(() => {
  vi.useRealTimers();
  setHidden(false);
});

test("a burst is applied in one pass and leaves the latest state of each", () => {
  const client = new QueryClient();
  client.setQueryData(["run-tasks", 7], [{ id: 1, run_id: 7, state: { type: "Pending" } }]);
  client.setQueryData(["runs", "list"], { items: [{ id: 1 }, { id: 2 }, { id: 3 }], next_cursor: null });
  const lists: unknown[] = [];
  const stop = client.getQueryCache().subscribe((e) => {
    if (e.type === "updated" && e.action.type === "success" && e.query.queryKey[0] === "run-tasks") {
      lists.push(e.query.state.data);
    }
  });
  const task = (id: number, type: string, seq: number) => ({
    kind: "task_run.updated",
    seq,
    data: { id, run_id: 7, state: { type } },
  });
  applyEvents(client, [
    task(1, "Running", 1),
    task(2, "Pending", 2),
    task(1, "Completed", 3),
    task(2, "Running", 4),
    { kind: "run.updated", seq: 5, data: { id: 2, state: { type: "Running" } } },
    { kind: "run.updated", seq: 6, data: { id: 2, state: { type: "Completed" } } },
  ]);
  stop();
  // Four task events, one new list.
  expect(lists).toHaveLength(1);
  expect((client.getQueryData(["run-tasks", 7]) as any[]).map((t) => [t.id, t.state.type])).toEqual([
    [1, "Completed"],
    [2, "Running"],
  ]);
  expect((client.getQueryData(["runs", "list"]) as any).items[1].state.type).toBe("Completed");
  expect((client.getQueryData(["run", 2]) as any).state.type).toBe("Completed");
});

test("fifty run updates fetch the flows list once, a second later", async () => {
  const client = new QueryClient();
  const flows = shown(client, ["flows"]);
  await vi.advanceTimersByTimeAsync(0);
  flows.fetched.mockClear();
  for (let i = 0; i < 50; i++) {
    applyEvent(client, { kind: "run.updated", seq: i, data: { id: i, state: { type: "Running" } } });
  }
  expect(flows.fetched).not.toHaveBeenCalled();
  expect(client.getQueryState(["flows"])?.isInvalidated).toBe(true);
  await vi.advanceTimersByTimeAsync(REFRESH_EVERY_MS);
  expect(flows.fetched).toHaveBeenCalledTimes(1);
  // And a change after that is fetched in its turn.
  applyEvent(client, { kind: "run.updated", seq: 99, data: { id: 99, state: { type: "Running" } } });
  await vi.advanceTimersByTimeAsync(REFRESH_EVERY_MS);
  expect(flows.fetched).toHaveBeenCalledTimes(2);
  flows.stop();
});

test("a list of runs is patched, not fetched again, for a run it shows", async () => {
  const client = new QueryClient();
  const runs = shown(client, ["runs", "list"]);
  await vi.advanceTimersByTimeAsync(0);
  runs.fetched.mockClear();
  applyEvent(client, { kind: "run.updated", seq: 1, data: { id: 1, state: { type: "Running" } } });
  await vi.advanceTimersByTimeAsync(REFRESH_EVERY_MS * 3);
  expect(runs.fetched).not.toHaveBeenCalled();
  runs.stop();
});

test("a hidden tab fetches nothing until it is shown again", async () => {
  const client = new QueryClient();
  const flows = shown(client, ["flows"]);
  await vi.advanceTimersByTimeAsync(0);
  flows.fetched.mockClear();
  setHidden(true);
  for (let i = 0; i < 10; i++) invalidateSoon(client, ["flows"]);
  await vi.advanceTimersByTimeAsync(REFRESH_EVERY_MS * 5);
  expect(flows.fetched).not.toHaveBeenCalled();
  expect(client.getQueryState(["flows"])?.isInvalidated).toBe(true);
  // Shown again: what went stale meanwhile is fetched, once.
  setHidden(false);
  refreshNow(client);
  await vi.advanceTimersByTimeAsync(0);
  expect(flows.fetched).toHaveBeenCalledTimes(1);
  flows.stop();
});

import { QueryClientProvider } from "@tanstack/react-query";
import { render } from "@testing-library/react";
import { LiveProvider } from "./live";

describe("the stream and a page that is left", () => {
  class FakeSource {
    static opened: FakeSource[] = [];
    closed = false;
    onopen: (() => void) | null = null;
    onerror: (() => void) | null = null;
    constructor(public url: string) {
      FakeSource.opened.push(this);
    }
    addEventListener() {}
    close() {
      this.closed = true;
    }
  }
  beforeEach(() => {
    FakeSource.opened = [];
    vi.stubGlobal("EventSource", FakeSource);
  });
  afterEach(() => vi.unstubAllGlobals());

  const pageEvent = (type: string, persisted: boolean) =>
    Object.assign(new Event(type), { persisted }) as PageTransitionEvent;

  test("the stream is closed when the page is left and opened again when it comes back", () => {
    const view = render(
      <QueryClientProvider client={new QueryClient()}>
        <LiveProvider>
          <span />
        </LiveProvider>
      </QueryClientProvider>,
    );
    expect(FakeSource.opened).toHaveLength(1);
    // Left, perhaps kept for Back: the connection must not stay open with it.
    window.dispatchEvent(pageEvent("pagehide", true));
    expect(FakeSource.opened[0].closed).toBe(true);
    // Shown for the first time is not a return: nothing to reopen twice.
    window.dispatchEvent(pageEvent("pageshow", false));
    expect(FakeSource.opened).toHaveLength(1);
    // Back from the browser's cache: a new stream.
    window.dispatchEvent(pageEvent("pageshow", true));
    expect(FakeSource.opened).toHaveLength(2);
    expect(FakeSource.opened[1].closed).toBe(false);
    // And only one, however often the page says it is shown.
    window.dispatchEvent(pageEvent("pageshow", true));
    expect(FakeSource.opened).toHaveLength(2);
    view.unmount();
    expect(FakeSource.opened[1].closed).toBe(true);
  });
});
