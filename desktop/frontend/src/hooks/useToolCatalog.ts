import { useQuery } from "@tanstack/react-query";

import { bridge } from "../bridge/bridge";
import { parseToolCatalog } from "../bridge/schemas";
import { qk } from "../lib/queryKeys";

export function useToolCatalog(scope: string) {
  return useQuery({
    queryKey: qk.tools(scope),
    queryFn: async () => parseToolCatalog(await bridge.tools()),
    staleTime: 15_000,
  });
}
