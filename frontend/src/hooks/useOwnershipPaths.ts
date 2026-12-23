import { useEffect, useState } from "react";
import { fetchOwnershipPaths, type OwnershipPaths } from "../lib/ownershipPaths";

type Stmt = Record<string, unknown>;

export interface OwnershipPathsState {
  paths: OwnershipPaths | null;
  /** The paths of the network as it now stands are being worked out. */
  updating: boolean;
  /** They could not be: `paths` is from before the network grew, or null. */
  failed: boolean;
}

/**
 * The paths beside FullCheck's graph.
 *
 * `answer` is what the lookup sent, and it stands until the network grows. Then
 * the server is asked once the run has finished, not once per layer. A saved
 * report passes `frozen` and shows only what was saved with it.
 */
export function useOwnershipPaths({
  answer,
  network,
  subjectIds,
  frozen,
}: {
  answer: OwnershipPaths | null;
  network: { all: Stmt[]; expanded: string[]; busy: boolean } | null;
  subjectIds: string[];
  frozen: boolean;
}): OwnershipPathsState {
  const [grown, setGrown] = useState<{ of: Stmt[]; paths: OwnershipPaths | null } | null>(null);
  const [last, setLast] = useState<OwnershipPaths | null>(null);
  const ask = !frozen && network !== null && subjectIds.length > 0 && (network.expanded.length > 0 || !answer);
  const all = network?.all ?? null;
  const busy = network?.busy ?? false;

  useEffect(() => {
    if (!ask || busy || !all || !network) return;
    const control = new AbortController();
    fetchOwnershipPaths(all, subjectIds, network.expanded, control.signal)
      .then((paths) => {
        setGrown({ of: all, paths });
        setLast(paths);
      })
      .catch(() => {
        if (!control.signal.aborted) setGrown({ of: all, paths: null });
      });
    return () => control.abort();
    // `subjectIds` and `expanded` are derived from the same statements.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [ask, busy, all]);

  if (!ask) return { paths: answer, updating: false, failed: false };
  const settled = grown !== null && grown.of === all && !busy;
  return {
    paths: (settled ? grown.paths : null) ?? last ?? answer,
    updating: !settled,
    failed: settled && grown.paths === null,
  };
}
