import { useQuery } from "@tanstack/react-query";

import { curationSuggestions, learnedPage, type LearnedStatus } from "../../bridge/memory";
import { useConnection } from "../connect/ConnectionContext";

export function learnedKey(scope: string) {
  return ["learned-memories", scope] as const;
}

export function useLearnedPage(status: LearnedStatus, search = "", cursor = "", poll = false) {
  const { scope, offline, whoami } = useConnection();
  return useQuery({
    queryKey: [...learnedKey(scope), status, search, cursor],
    queryFn: () => learnedPage(status, search, cursor),
    enabled: !!whoami && !offline,
    refetchInterval: poll ? 60_000 : false,
    retry: false,
  });
}

export function useCurationSuggestions(poll = false) {
  const { scope, offline, whoami } = useConnection();
  return useQuery({
    queryKey: [...learnedKey(scope), "curation"],
    queryFn: curationSuggestions,
    enabled: !!whoami && !offline,
    refetchInterval: poll ? 60_000 : false,
    retry: false,
  });
}

export function usePendingMemoryCount(poll = true) {
  const candidates = useLearnedPage("CANDIDATE", "", "", poll);
  const verified = useLearnedPage("VERIFIED", "", "", poll);
  const suggestions = useCurationSuggestions(poll);
  return (
    (candidates.data?.memories.length ?? 0) +
    (verified.data?.memories.length ?? 0) +
    (suggestions.data?.length ?? 0)
  );
}
