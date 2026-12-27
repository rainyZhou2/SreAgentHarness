import { useInfiniteQuery, useQueryClient, type InfiniteData } from "@tanstack/react-query";

import { bridge, type ParsedSessionList } from "../bridge/bridge";
import { DataContractError } from "../bridge/errors";
import type { SessionSummary } from "../bridge/types";
import { qk } from "../lib/queryKeys";

export interface SessionsFilter {
  status?: "active" | "archived";
  q?: string;
}

function combinePages({ pages, pageParams }: InfiniteData<ParsedSessionList, string>) {
  const sessions = new Map<string, SessionSummary>();
  let skipped = 0;
  for (const page of pages) {
    skipped += page.skipped;
    for (const session of page.sessions) {
      if (!sessions.has(session.id)) sessions.set(session.id, session);
    }
  }
  return { sessions: [...sessions.values()], skipped, trimmed: pageParams[0] !== "" };
}

export function useSessionsQuery(scope: string, enabled: boolean, filter: SessionsFilter = {}) {
  const status = filter.status ?? "active";
  const query = filter.q?.trim() ?? "";
  const client = useQueryClient();
  const queryKey = [...qk.sessions(scope), status, query];
  const result = useInfiniteQuery({
    queryKey,
    initialPageParam: "",
    queryFn: async ({ pageParam }) => {
      const page = await bridge.searchSessions(status, query, pageParam);
      if (page.nextCursor === pageParam) throw new DataContractError("session cursor did not advance");
      return page;
    },
    maxPages: 5,
    getNextPageParam: (last) => last.nextCursor,
    select: combinePages,
    enabled,
    staleTime: 10_000,
  });
  return { ...result, latest: () => client.resetQueries({ queryKey, exact: true }) };
}
