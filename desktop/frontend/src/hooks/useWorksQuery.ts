import { useQuery } from "@tanstack/react-query";

import { bridge } from "../bridge/bridge";
import { DataContractError } from "../bridge/errors";
import { qk } from "../lib/queryKeys";

export type WorksFilter = "active" | "closed" | "all";

const ACTIVE_STATUSES = ["NEW", "PLANNING", "ACTIVE", "WAITING", "VERIFYING", "BLOCKED", "SUSPENDED"];
const CLOSED_STATUSES = "SUCCEEDED,FAILED,CANCELLED";

function statuses(filter: WorksFilter): string {
  if (filter === "active") {
    return ACTIVE_STATUSES.join(",");
  }
  if (filter === "closed") {
    return CLOSED_STATUSES;
  }
  return "";
}

export function useWorksQuery(scope: string, enabled: boolean, filter: WorksFilter) {
  return useQuery({
    queryKey: [...qk.works(scope), filter],
    queryFn: () => bridge.listWorks(statuses(filter), ""),
    enabled,
    staleTime: 5_000,
    refetchInterval: (query) => query.state.status === "success" ? 10_000 : false,
  });
}

export function useWorkViewQuery(scope: string, workID: string | null, offline: boolean) {
  return useQuery({
    queryKey: qk.work(scope, workID ?? ""),
    queryFn: async () => {
      const data = await bridge.workView(workID ?? "");
      if (data.work.id !== workID) throw new DataContractError("Mismatched Work ID");
      return data;
    },
    enabled: !!workID && !offline,
    refetchInterval: ({ state }) => state.status === "success" &&
      ACTIVE_STATUSES.includes(state.data?.work.status ?? "") ? 5_000 : false,
    staleTime: 5_000,
  });
}
