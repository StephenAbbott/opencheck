/**
 * FullCheckPanel — the FullCheck (enhanced due diligence) view.
 *
 * QuickCheck screens the subject; FullCheck maps the wider corporate network
 * connected to it. This panel fetches the subject's merged BODS (one /lookup,
 * replay-cached) and renders a single **unified** network graph — distinct from
 * QuickCheck's per-source panels — with the "Run FullCheck" control that eagerly
 * expands owners/controllers to a depth budget.
 *
 * **It renders bands, not cards** (Phase 128). The tabpanel above it owns the
 * `PanelCard`, exactly as QuickCheck's does, so the tab strip claims what is
 * beneath it. Before that this panel drew three detached objects on the grey
 * page — a blue blurb strip, a white graph card, a grey subsidiary card — and
 * the tab connected to none of them.
 *
 * The blurb strip is gone rather than restyled: it said in four lines what
 * `MODE_TABS[1].blurb` says in one, and the tabpanel now renders that blurb as
 * the card's first band, the same way every mode does. A panel that
 * reintroduces its own title is a card inside a card again.
 *
 * Phase 185 took the "Subsidiary network" band to its own tab. FullCheck
 * follows the chain upwards — who owns this company — and the band that
 * followed it downwards sat behind a strip at the bottom where the tab could
 * not claim it and no URL could reach it. One line here says where it went.
 */

import { isRegisterSubject } from "../../lib/registerSubject";
import { useCallback, useEffect, useMemo, useState } from "react";
import { lookup, type KnowabilityChain, type RiskSignal } from "../../lib/api";
import type { EdgeLite } from "../../lib/expand";
import { subjectLei } from "../../lib/expand";
import {
  computeIntegratedOwnership,
  groupSameOwner,
  ownershipByNode,
  subjectIdsFor,
  type IntegratedOwnershipPayload,
} from "../../lib/integratedOwnership";
import { todayIso } from "../../lib/relationshipStatus";
import { bothNames, nameReader } from "../../lib/latinNames";
import { reconcileBods } from "../../lib/reconcile";
import { IntegratedOwnershipList } from "./IntegratedOwnershipList";
import { sanctionsOwnershipBandNote } from "../../lib/sanctionsOwnership";
import { CHAIN_HEADING, CHAIN_NOTE, chainCodes } from "../../lib/knowabilityChain";
import { subsidiaryHref } from "../../lib/subsidiariesMode";
import BodsGraphExplorer from "../BodsGraphExplorer";
import { KnowabilityChainList } from "./KnowabilityChainList";
import PanelSection from "../ui/PanelSection";
import type { PanelError, PanelId } from "../../lib/panelErrors";
import { networkIntro } from "../../lib/fullCheckHeader";
import type { OwnershipPaths } from "../../lib/ownershipPaths";
import { useOwnershipPaths } from "../../hooks/useOwnershipPaths";
import { useIsPhone } from "../../lib/viewport";

type Stmt = Record<string, unknown>;

export default function FullCheckPanel({
  lei,
  legalName,
  legalNameLatin = null,
  signals = [],
  onOpenSubsidiaries,
  focusStatementId = null,
  savedStatements = null,
  knowabilityChain = null,
  integratedOwnership = null,
  ownershipPaths = null,
}: {
  lei: string;
  legalName: string | null;
  /** The legal name in Latin letters, when it is filed in another script. */
  legalNameLatin?: string | null;
  signals?: RiskSignal[];
  /** Phase 200: a person or entity statement to select once the network has
   *  loaded, from `?focus=` — how a board row on the History tab arrives
   *  here pointing at somebody. Passed straight through; the graph resolves
   *  it through the reconcile remap. */
  focusStatementId?: string | null;
  /** Switch to the Subsidiaries tab in place. The pointer is a real link to
   *  `?mode=subsidiaries` so it survives a right-click; the handler makes a
   *  plain click a tab switch rather than a reload. */
  onOpenSubsidiaries?: () => void;
  /** Kept on the signature so App's call site is unchanged; the band that
   *  used them moved to the Subsidiaries tab in Phase 185. */
  onPanelError?: (e: PanelError) => void;
  onPanelRecovered?: (panel: PanelId) => void;
  /** Phase 217: a saved report's statements. When given, nothing is fetched —
   *  the network is drawn from what was saved and cannot be expanded. */
  savedStatements?: Stmt[] | null;
  /** Phase 226: the run's `knowability_chain` event — the jurisdictions on
   *  the ownership path to the depth the lookup reached, with their dated
   *  statements, frozen with the run. The list below extends it as the
   *  network is expanded; on a saved report it is shown as saved. */
  knowabilityChain?: KnowabilityChain | null;
  /** Phase 339: the run's `integrated_ownership` event, frozen with it. A
   *  saved report shows it as saved; live, the band recomputes from the
   *  network as it is expanded. */
  integratedOwnership?: IntegratedOwnershipPayload | null;
  /** The path to the top as the run's `ownership_answer` carries it. Live, it
   *  is worked out again once FullCheck has grown the network; a saved report
   *  shows it as saved, and one saved before it existed has the graph alone. */
  ownershipPaths?: OwnershipPaths | null;
}) {
  const [statements, setStatements] = useState<Stmt[] | null>(null);
  // Phase 226: the jurisdictions on the upward path of the network as drawn.
  const [graphCodes, setGraphCodes] = useState<string[]>([]);
  const [expanding, setExpanding] = useState(false);
  // Phase 339: the network as drawn, for the integrated-ownership band.
  const [network, setNetwork] = useState<{
    all: Stmt[];
    remap: Record<string, string>;
    expanded: string[];
    busy: boolean;
  } | null>(null);
  const onNetworkChange = useCallback(
    (all: Stmt[], edges: EdgeLite[], busy: boolean, remap?: Record<string, string>, expanded?: string[]) => {
      setGraphCodes(chainCodes(all, edges, lei));
      setExpanding(busy);
      setNetwork({ all, remap: remap ?? {}, expanded: expanded ?? [], busy });
    },
    [lei],
  );
  // A saved report reads no clock: it shows the payload frozen with the run.
  // Live, the figure follows the network as FullCheck expands it.
  const subjectIds = useMemo(() => {
    const byLei = network ? subjectIdsFor(network.all, lei, subjectLei) : [];
    return byLei.length ? byLei : (integratedOwnership?.subject_ids ?? []);
  }, [network, lei, integratedOwnership]);
  const ownership = useMemo<IntegratedOwnershipPayload | null>(() => {
    if (savedStatements || !network || !subjectIds.length) return integratedOwnership;
    const live = computeIntegratedOwnership(network.all, subjectIds, todayIso(), network.remap);
    return groupSameOwner(live, network.all, network.remap, integratedOwnership);
  }, [savedStatements, integratedOwnership, network, subjectIds]);
  const [fetchedPaths, setFetchedPaths] = useState<OwnershipPaths | null>(null);
  const firstPaths = ownershipPaths ?? fetchedPaths;
  const pathState = useOwnershipPaths({
    answer: firstPaths,
    network,
    subjectIds,
    frozen: Boolean(savedStatements),
  });
  // One party per name, as the graph merges them, so a company two sources file
  // in another script has one Latin form in the table below too.
  const read = useMemo(() => nameReader(reconcileBods(network?.all ?? statements ?? []).statements), [network, statements]);
  const phone = useIsPhone();
  const ownershipRows = useMemo(() => ownershipByNode(ownership), [ownership]);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    setError(null);
    if (savedStatements) {
      setStatements(savedStatements);
      return;
    }
    setStatements(null);
    lookup(lei)
      .then((r) => {
        if (cancelled) return;
        setFetchedPaths(r.ownership_answer?.paths ?? null);
        setStatements(r.bods as Stmt[]);
      })
      .catch((e) => {
        if (!cancelled) setError((e as Error).message);
      });
    return () => {
      cancelled = true;
    };
  }, [lei, savedStatements]);

  return (
    <>
      <PanelSection
        title="Ownership network"
        // Only once there is a graph. "Everything here is in the table too"
        // printed beside "Couldn't load the network" describes something that
        // is not on the page.
        aside={
          statements && !phone
            ? "Drag to move, scroll to zoom — everything here is in the table too"
            : undefined
        }
      >
        {error && (
          <p
            role="alert"
            className="text-oo-small text-oo-warn-text bg-oo-warn-bg border border-oo-warn-border rounded-oo px-3 py-2"
          >
            Couldn&rsquo;t load the network: {error}
          </p>
        )}
        {!statements && !error && (
          <p role="status" className="text-oo-small text-oo-muted italic">
            Loading the network…
          </p>
        )}
        {statements && (
          <>
            {/* Phase 250: one text node. The name used to sit in its own
                styled <span>, and Chrome's accessibility tree split the
                sentence round it — a tree reader heard "connected to . Run
                FullCheck…". A sentence that must be heard whole is written
                whole. */}
            <p
              data-testid="fullcheck-intro"
              className="mb-3 text-oo-small text-oo-muted leading-[1.6] max-w-[82ch]"
            >
              {networkIntro(legalName ? bothNames(legalName, legalNameLatin) : lei, Boolean(savedStatements))}
            </p>
            <BodsGraphExplorer
              statements={statements}
              signals={signals}
              entityName={legalName ?? undefined}
              direction="owners"
              fullCheck
              readOnly={Boolean(savedStatements)}
              focusStatementId={focusStatementId}
              onNetworkChange={onNetworkChange}
              ownershipByNode={ownershipRows}
              pathState={savedStatements && !firstPaths ? null : pathState}
            />
          </>
        )}
      </PanelSection>

      {ownership && (
        <PanelSection
          title="Integrated ownership"
          aside="Multiplied along each path, added across paths — context, not a finding"
        >
          <IntegratedOwnershipList
            payload={ownership}
            expanding={expanding}
            readOnly={Boolean(savedStatements)}
            sanctionsNote={sanctionsOwnershipBandNote(signals)}
            read={read}
          />
        </PanelSection>
      )}

      {(knowabilityChain || graphCodes.length > 0) && (
        <PanelSection
          title={CHAIN_HEADING}
          aside={CHAIN_NOTE}
        >
          <KnowabilityChainList
            frozen={knowabilityChain}
            graphCodes={graphCodes}
            expanding={expanding}
            readOnly={Boolean(savedStatements)}
          />
        </PanelSection>
      )}

      {/* A company checked by its register number has no LEI, and the
          Subsidiaries tab reads lists keyed on one, so it is not offered. */}
      {!isRegisterSubject(lei) && (
      <PanelSection title="Subsidiaries">
        <p className="text-oo-small text-oo-muted leading-[1.6] max-w-[82ch]">
          FullCheck follows the chain upwards. What this company consolidates or lists as subsidiaries — GLEIF&rsquo;s
          Level 2 network and every other list OpenCheck holds — has its own tab:{" "}
          <a
            href={subsidiaryHref(lei)}
            onClick={(e) => {
              if (!onOpenSubsidiaries) return;
              e.preventDefault();
              onOpenSubsidiaries();
            }}
            className="text-oo-blue underline underline-offset-2 hover:no-underline"
          >
            open Subsidiaries
          </a>
          .
        </p>
      </PanelSection>
      )}
    </>
  );
}
