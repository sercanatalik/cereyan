// Every flow by name: what the sidebar, the scope picker and the command
// palette list. One small request, refreshed when a flow is registered, where
// each used to share the full flows list and refetch it on every run update.
import { useQuery } from "@tanstack/react-query";
import { api, unwrap } from "@/api/client";

export function useFlowNames(enabled = true) {
  return useQuery({
    queryKey: ["flow-names"],
    queryFn: async () => unwrap(await api.GET("/api/flows/names")),
    enabled,
    staleTime: 60_000,
  });
}
