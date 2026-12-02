// Refreshing what events made stale, at a bounded rate and only while the tab
// is shown. Apart from the stream itself, so a page can ask for a refresh
// without holding the connection.
import type { QueryClient } from "@tanstack/react-query";

/** How often, at most, a list that events made stale is fetched again. */
export const REFRESH_EVERY_MS = 1000;

export const isHidden = () => typeof document !== "undefined" && document.visibilityState === "hidden";

interface Refresher {
  /** Query keys made stale since the last refresh, by their text. */
  stale: Map<string, readonly unknown[]>;
  timer: ReturnType<typeof setTimeout> | undefined;
}
const refreshers = new WeakMap<QueryClient, Refresher>();

function refresher(client: QueryClient): Refresher {
  let r = refreshers.get(client);
  if (!r) {
    r = { stale: new Map(), timer: undefined };
    refreshers.set(client, r);
  }
  return r;
}

/**
 * Mark the queries under `key` stale now and fetch the ones on screen again
 * soon: once per `REFRESH_EVERY_MS` however many events asked, and not at all
 * while the tab is hidden. An event used to refetch its lists at once, so a
 * burst of fifty runs fetched the flows list fifty times, in every open tab.
 */
export function invalidateSoon(client: QueryClient, key: readonly unknown[]) {
  client.invalidateQueries({ queryKey: key, refetchType: "none" });
  const r = refresher(client);
  r.stale.set(JSON.stringify(key), key);
  if (r.timer === undefined && !isHidden()) {
    r.timer = setTimeout(() => refreshNow(client), REFRESH_EVERY_MS);
  }
}

/** Fetch again what `invalidateSoon` marked, unless the tab is hidden. */
export function refreshNow(client: QueryClient) {
  const r = refresher(client);
  if (r.timer !== undefined) clearTimeout(r.timer);
  r.timer = undefined;
  if (isHidden()) return;
  const keys = [...r.stale.values()];
  r.stale.clear();
  for (const queryKey of keys) {
    // A fetch already in flight is left to finish rather than started over.
    client.refetchQueries({ queryKey, type: "active" }, { cancelRefetch: false });
  }
}
