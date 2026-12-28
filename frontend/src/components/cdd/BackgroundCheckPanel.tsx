/**
 * BackgroundCheckPanel — the BackgroundCheck (people screening) view.
 *
 * SPIKE (feat/background-check). QuickCheck screens the subject entity;
 * FullCheck maps the corporate network; BackgroundCheck brings the
 * *people* connected to the entity to the fore — officers, PSCs and
 * beneficial owners from the assembled BODS bundle — and lets the user
 * run an on-demand, per-person screen across every source that holds
 * people (Companies House officers, OpenSanctions, EveryPolitician,
 * Wikidata, OpenAleph).
 *
 * Evidence discipline: person screening is name-based, so every result
 * is framed as a *potential match* with its similarity score and birth
 * year corroboration shown; risk chips only ever come from strong
 * matches (server-gated); no-hit sources are listed explicitly and a
 * clean screen is never presented as proof of absence.
 */

import { useEffect, useMemo, useState } from "react";
import { readableDate } from "../../lib/readableDate";
import { basisWords, bothNames } from "../../lib/latinNames";
import { companyStatusCounts, statusWords } from "../../lib/companyStatus";
import { personLinkSentences } from "../../lib/personLinks";
import { PERSON_VERB, sourceLabel } from "../../lib/vocab";
import { Button } from "../ui";
import { Explain } from "../ui/Explain";
import PanelSection from "../ui/PanelSection";
import {
  lookup,
  personAppointments,
  personCheck,
  personPositions,
  type PersonAppointmentsResponse,
  type PersonCheckResponse,
  type PersonMatch,
  type PersonPositionsResponse,
} from "../../lib/api";
import { estonianPersonHash } from "../../lib/estonianPerson";
import { EstonianPersonCompanies } from "./EstonianPersonCompanies";
import { NzPersonCompanies } from "./NzPersonCompanies";
import {
  extractConnectedPeople,
  extractPersonSubgraph,
  isCurrentConnection,
  isNoEndDateConnection,
  type ConnectedPerson,
  type Stmt,
} from "../../lib/backgroundCheck";
import { NO_END_DATE_LABEL, UNCONFIRMED_LABEL } from "../../lib/unconfirmedRole";
import { clusterConnectedPeople } from "../../lib/clusterPeople";
import { ClusterGroup } from "./ClusterGroup";
import { RiskChip } from "../risk/RiskChip";
import { IdentityTick } from "../ui/IdentityTick";
import {
  identityVerificationOverdueSentence,
  identityVerificationSentence,
} from "../../lib/identityVerification";

/** Cap for the "Check all" convenience action — keeps the fan-out to
 * upstream APIs (OpenSanctions free tier in particular) bounded. */
const CHECK_ALL_CAP = 8;

type CheckState =
  | { status: "idle" }
  | { status: "running" }
  | {
      status: "done";
      result: PersonCheckResponse;
      /** Wall-clock time the check completed — shown so a re-run's
       * freshness is explicit. */
      fetchedAt: string;
      /** Result region visibility — users can hide a completed check's
       * matches without discarding them. */
      open: boolean;
    }
  | { status: "error"; message: string };

export default function BackgroundCheckPanel({
  lei,
  legalName,
  onOpenReport,
}: {
  lei: string;
  legalName: string | null;
  /** Open the URL-addressable person report page (Phase E). */
  onOpenReport?: (name: string, birthYear?: number) => void;
}) {
  const [statements, setStatements] = useState<Stmt[] | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [checks, setChecks] = useState<Record<string, CheckState>>({});
  const [checkingAll, setCheckingAll] = useState(false);
  const [checkAllProgress, setCheckAllProgress] = useState<
    { done: number; total: number } | null
  >(null);
  const [showFormer, setShowFormer] = useState(false);

  useEffect(() => {
    let cancelled = false;
    setStatements(null);
    setLoadError(null);
    setChecks({});
    lookup(lei)
      .then((r) => {
        if (!cancelled) setStatements(r.bods as Stmt[]);
      })
      .catch((e) => {
        if (!cancelled) setLoadError((e as Error).message);
      });
    return () => {
      cancelled = true;
    };
  }, [lei]);

  const people = useMemo(
    () => (statements ? extractConnectedPeople(statements) : []),
    [statements]
  );
  // Current connections front and centre; people whose every role has ended
  // are "former" connections, tucked behind a toggle so the list stays current.
  const currentPeople = useMemo(
    () => people.filter(isCurrentConnection),
    [people]
  );
  const noEndDatePeople = useMemo(
    () => people.filter(isNoEndDateConnection),
    [people]
  );
  const formerPeople = useMemo(
    () => people.filter((p) => !isCurrentConnection(p) && !isNoEndDateConnection(p)),
    [people]
  );
  const hasUnconfirmed = formerPeople.some((p) => p.roles.some((r) => r.unconfirmed));
  const { clusters, singletons } = useMemo(
    () => clusterConnectedPeople(currentPeople),
    [currentPeople]
  );
  const personByKey = useMemo(
    () =>
      Object.fromEntries(people.map((p) => [p.key, p])) as Record<
        string,
        ConnectedPerson
      >,
    [people]
  );
  const nameByKey = useMemo(
    () =>
      Object.fromEntries(people.map((p) => [p.key, p.name])) as Record<
        string,
        string
      >,
    [people]
  );

  const runCheck = async (person: ConnectedPerson) => {
    setChecks((c) => ({ ...c, [person.key]: { status: "running" } }));
    try {
      const result = await personCheck(person.name, person.birthYear);
      setChecks((c) => ({
        ...c,
        [person.key]: {
          status: "done",
          result,
          fetchedAt: new Date().toISOString(),
          open: true,
        },
      }));
    } catch (e) {
      setChecks((c) => ({
        ...c,
        [person.key]: { status: "error", message: (e as Error).message },
      }));
    }
  };

  const toggleOpen = (key: string) => {
    setChecks((c) => {
      const state = c[key];
      if (state?.status !== "done") return c;
      return { ...c, [key]: { ...state, open: !state.open } };
    });
  };

  // "Check all" covers everyone listed in the open: a person who may still
  // serve is worth screening.
  const checkable = [...currentPeople, ...noEndDatePeople];

  const runAll = async () => {
    setCheckingAll(true);
    try {
      const targets = checkable
        .filter((p) => checks[p.key]?.status !== "done")
        .slice(0, CHECK_ALL_CAP);
      setCheckAllProgress({ done: 0, total: targets.length });
      // Sequential on purpose — a courteous request rate to upstreams.
      for (let i = 0; i < targets.length; i++) {
        // eslint-disable-next-line no-await-in-loop
        await runCheck(targets[i]);
        setCheckAllProgress({ done: i + 1, total: targets.length });
      }
    } finally {
      setCheckingAll(false);
      setCheckAllProgress(null);
    }
  };

  return (
    <>
      {/* The mode blurb is the tabpanel's first band now, like every other
          mode. What stays here is the caveat, which is *not* on `MODE_TABS`
          and is not decoration: name-based screening produces potential
          matches, and a reader who takes them for identities has been misled
          by the interface rather than by the data. It sits directly above the
          list it qualifies. */}
      <PanelSection>
        <p className="text-oo-small text-oo-muted leading-[1.6] max-w-[82ch]">
          Person screening is <span className="font-medium text-oo-ink">name-based</span>:
          results are potential matches with their evidence shown, never
          confirmed identities — and a clean screen is not proof of absence. The
          percentage on each result is name similarity between the person
          searched for and that record, not a confidence that they are the same
          person.
        </p>
      </PanelSection>

      <PanelSection
        title="Connected people"
        aside={
          people.length > 0
            ? `${currentPeople.length} current ${
                currentPeople.length === 1 ? "connection" : "connections"
              }${noEndDatePeople.length > 0 ? `, ${noEndDatePeople.length} with no end date` : ""}`
            : undefined
        }
      >
      {/* Where the list came from. The people are not searched for — they are
          the officers, PSCs and beneficial owners the sources already
          returned, and a reader who thinks otherwise will read an empty list
          as "no people" rather than as "nothing published". */}
      <p className="text-oo-small text-oo-muted leading-[1.6] mb-4 max-w-[82ch]">
        The people connected to{" "}
        <span className="font-medium text-oo-ink">{legalName ?? lei}</span> in
        the data already gathered — officers, persons with significant control
        and beneficial owners. Run a check to screen one against every source
        that holds people, for PEP, sanctions and offshore-leaks signals.
      </p>
      {loadError && (
        <p className="text-oo-small text-oo-warn-text mb-4" role="alert">
          Could not load the entity bundle: {loadError}
        </p>
      )}
      {!statements && !loadError && (
        <p className="text-oo-small text-oo-muted italic">
          Loading connected people…
        </p>
      )}

      {statements && people.length === 0 && (
        <div>
          <p className="text-oo-body text-oo-ink font-medium mb-1">
            No named people found for this entity
          </p>
          <p className="text-oo-small text-oo-muted leading-[1.6] max-w-[82ch]">
            None of the sources that responded published named officers,
            persons with significant control or beneficial owners for this
            entity (protected or anonymous persons are excluded). That is a
            data-availability statement, not a due-diligence conclusion.
          </p>
        </div>
      )}

      {people.length > 0 && (
        <>
          <div className="mb-4 flex items-center justify-end gap-3 flex-wrap">
            <span className="flex items-center gap-2">
              {checkAllProgress && (
                <span
                  className="text-[11px] text-violet-800"
                  role="status"
                  aria-live="polite"
                >
                  {checkAllProgress.done} of {checkAllProgress.total} checked…
                </span>
              )}
              <Button variant="secondary" size="sm" onClick={runAll} disabled={checkingAll || checkable.length === 0}>
                {checkingAll
                  ? "Checking…"
                  : `Check ${checkable.length > CHECK_ALL_CAP ? `first ${CHECK_ALL_CAP}` : "all"}`}
              </Button>
            </span>
          </div>
          <ul className="space-y-4 list-none p-0 m-0">
            {clusters.map((cluster) => (
              <li key={cluster.keys.join("|")}>
                <ClusterGroup cluster={cluster} nameByKey={nameByKey}>
                  {cluster.keys.map((key) => {
                    const person = personByKey[key];
                    return (
                      <PersonCard
                        key={key}
                        person={person}
                        state={checks[key] ?? { status: "idle" }}
                        onCheck={() => runCheck(person)}
                        onToggle={() => toggleOpen(key)}
                        onOpenReport={
                          onOpenReport
                            ? () => onOpenReport(person.name, person.birthYear)
                            : undefined
                        }
                        onDownloadBods={
                          statements
                            ? () => downloadPersonBods(statements, person)
                            : undefined
                        }
                      />
                    );
                  })}
                </ClusterGroup>
              </li>
            ))}
            {singletons.map((key) => {
              const person = personByKey[key];
              return (
                <li key={key}>
                  <PersonCard
                    person={person}
                    state={checks[key] ?? { status: "idle" }}
                    onCheck={() => runCheck(person)}
                    onToggle={() => toggleOpen(key)}
                    onOpenReport={
                      onOpenReport
                        ? () => onOpenReport(person.name, person.birthYear)
                        : undefined
                    }
                    onDownloadBods={
                      statements
                        ? () => downloadPersonBods(statements, person)
                        : undefined
                    }
                  />
                </li>
              );
            })}
          </ul>

          {noEndDatePeople.length > 0 && (
            <div className={currentPeople.length > 0 ? "mt-6" : ""}>
              <h3 className="text-oo-small font-medium text-oo-ink">
                No end date on Wikidata ({noEndDatePeople.length})
              </h3>
              <p className="text-oo-small text-oo-muted leading-[1.6] mt-1 mb-3 max-w-[82ch]">
                Wikidata gives these roles without an end date, and OpenCheck did not find these
                people among the current officers on a company register. They may still serve, or
                may have left.
              </p>
              <ul className="space-y-4 list-none p-0 m-0">
                {noEndDatePeople.map((person) => (
                  <li key={person.key}>
                    <PersonCard
                      person={person}
                      state={checks[person.key] ?? { status: "idle" }}
                      onCheck={() => runCheck(person)}
                      onToggle={() => toggleOpen(person.key)}
                      onOpenReport={
                        onOpenReport
                          ? () => onOpenReport(person.name, person.birthYear)
                          : undefined
                      }
                      onDownloadBods={
                        statements
                          ? () => downloadPersonBods(statements, person)
                          : undefined
                      }
                    />
                  </li>
                ))}
              </ul>
            </div>
          )}

          {formerPeople.length > 0 && (
            <div className="mt-5">
              <button
                type="button"
                onClick={() => setShowFormer((v) => !v)}
                aria-expanded={showFormer}
                className="text-oo-meta text-oo-muted underline hover:no-underline"
              >
                {showFormer ? "Hide" : "Show"} {formerPeople.length} former{" "}
                {formerPeople.length === 1 ? "connection" : "connections"} (roles
                that have ended{hasUnconfirmed ? " or that the register does not confirm" : ""})
              </button>
              {showFormer && (
                <ul className="mt-3 space-y-4 list-none p-0 m-0 opacity-80">
                  {formerPeople.map((person) => (
                    <li key={person.key}>
                      <PersonCard
                        person={person}
                        state={checks[person.key] ?? { status: "idle" }}
                        onCheck={() => runCheck(person)}
                        onToggle={() => toggleOpen(person.key)}
                        onOpenReport={
                          onOpenReport
                            ? () => onOpenReport(person.name, person.birthYear)
                            : undefined
                        }
                        onDownloadBods={
                          statements
                            ? () => downloadPersonBods(statements, person)
                            : undefined
                        }
                      />
                    </li>
                  ))}
                </ul>
              )}
            </div>
          )}
        </>
      )}
      </PanelSection>
    </>
  );
}

/** Download the person's BODS subgraph as a flat statement JSON array. */
function downloadPersonBods(statements: Stmt[], person: ConnectedPerson) {
  const subgraph = extractPersonSubgraph(statements, person.statementIds);
  const blob = new Blob([JSON.stringify(subgraph, null, 2)], {
    type: "application/json",
  });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  const slug = person.name.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");
  a.download = `opencheck-person-${slug || "person"}-bods.json`;
  a.click();
  URL.revokeObjectURL(url);
}

function PersonCard({
  person,
  state,
  onCheck,
  onToggle,
  onOpenReport,
  onDownloadBods,
}: {
  person: ConnectedPerson;
  state: CheckState;
  onCheck: () => void;
  onToggle: () => void;
  onOpenReport?: () => void;
  onDownloadBods?: () => void;
}) {
  const resultId = `bgc-result-${person.key.replace(/[^a-z0-9]/gi, "-")}`;
  return (
    <div className="rounded-oo border border-violet-200 bg-white overflow-hidden">
      <div className="px-4 py-3 flex items-start justify-between gap-3 flex-wrap">
        <div>
          <p className="font-head font-bold text-oo-lead text-oo-ink">
            <span title={basisWords(person.latin?.basis) || undefined}>{bothNames(person.name, person.latin?.name)}</span>
            {person.identityVerification && (
              <span className="ml-1.5 inline-flex align-middle">
                <IdentityTick size={14} />
              </span>
            )}
            {person.birthYear && (
              <span className="ml-2 font-sans font-normal text-oo-meta text-oo-muted">
                b. {readableDate(person.birthDate)}
              </span>
            )}
          </p>
          {/* Phase 203 — the tick's meaning, visible, in the register's terms. */}
          {person.identityVerification && (
            <p className="text-oo-meta text-oo-ok-text mt-0.5">
              {identityVerificationSentence(person.identityVerification)}
            </p>
          )}
          {/* The early-filing ticket (16 Dec 2026) — context, in muted ink:
              what the register shows, not a finding about the person. */}
          {person.identityVerificationOverdue && (
            <p className="text-oo-meta text-oo-muted mt-0.5">
              {identityVerificationOverdueSentence(person.identityVerificationOverdue)}
            </p>
          )}
          {person.nationalities.length > 0 && (
            <p className="text-oo-meta text-oo-muted mt-0.5">
              {person.nationalities.join(", ")}
            </p>
          )}
          <ul className="mt-1.5 space-y-0.5 list-none p-0 m-0">
            {person.roles.map((role, i) => (
              <li key={i} className="text-oo-meta text-oo-ink leading-[1.5]">
                <span className="font-medium">{role.label}</span>
                {role.subjectName && (
                  <span className="text-oo-muted"> — {role.subjectName}</span>
                )}
                {(role.startDate || role.endDate) && (
                  <span className="text-oo-muted text-[11px]">
                    {" "}
                    ({role.startDate ? readableDate(role.startDate) : "…"}
                    {role.endDate ? ` → ${readableDate(role.endDate)}` : ""})
                  </span>
                )}
                {role.unconfirmed && (
                  <span className="text-oo-muted text-oo-meta"> ({UNCONFIRMED_LABEL})</span>
                )}
                {role.noEndDate && (
                  <span className="text-oo-muted text-oo-meta"> ({NO_END_DATE_LABEL})</span>
                )}
              </li>
            ))}
          </ul>
          {person.sources.length > 0 && (
            <p className="text-[10px] text-oo-muted mt-1.5">
              Recorded by: {person.sources.join(" · ")}
            </p>
          )}
          {estonianPersonHash(person.identifiers) && (
            <EstonianPersonCompanies
              personHash={estonianPersonHash(person.identifiers) as string}
              name={person.name}
            />
          )}
          {person.nzRoleHolder && (
            <NzPersonCompanies
              companyNumber={person.nzRoleHolder.companyNumber}
              filedName={person.nzRoleHolder.name}
              name={person.name}
            />
          )}
          {(onOpenReport || onDownloadBods) && (
            <p className="text-[11px] mt-1.5 flex flex-wrap gap-x-3 gap-y-1">
              {onOpenReport && (
                <button
                  type="button"
                  onClick={onOpenReport}
                  className="text-violet-800 underline hover:no-underline"
                >
                  Open person report page →
                </button>
              )}
              {onDownloadBods && (
                <>
                  <button
                    type="button"
                    onClick={onDownloadBods}
                    className="text-oo-muted underline hover:no-underline"
                  >
                    Download BODS (person subgraph)
                  </button>
                  {/* A whole paragraph, including the cross-reference to the
                      licence bundle, used to be reachable only by hovering —
                      and a native tooltip wraps unpredictably at this length
                      even for the mouse user who found it. */}
                  <Explain label="What the person subgraph download contains">
                    This person's records, their relationships, and the companies
                    those point at, as a flat BODS (Beneficial Ownership Data
                    Standard) v0.4 array. Every record keeps its source block. For
                    the full licence bundle, use the entity's Download data section.
                  </Explain>
                </>
              )}
            </p>
          )}
        </div>
        <span className="shrink-0 flex items-center gap-2">
          {state.status === "done" && (
            <Button
              variant="secondary"
              size="sm"
              onClick={onToggle}
              aria-expanded={state.open}
              aria-controls={resultId}
            >
              {state.open ? "Hide" : "Show"}
            </Button>
          )}
          {/* Phase 241: the design system's person action, not a bespoke
              12px violet button repeated once per person. */}
          <Button
            variant="person"
            size="sm"
            onClick={onCheck}
            disabled={state.status === "running"}
          >
            {state.status === "running"
              ? "Checking…"
              : state.status === "done"
                ? "Re-run check"
                : PERSON_VERB}
          </Button>
        </span>
      </div>
      <div id={resultId}>
        {state.status === "error" && (
          <p className="px-4 pb-3 text-oo-meta text-red-700" role="alert">
            Check failed: {state.message}
          </p>
        )}
        {state.status === "done" && state.open && (
          <CheckResult result={state.result} fetchedAt={state.fetchedAt} />
        )}
      </div>
    </div>
  );
}

function PersonLinkList({ heading, sentences }: { heading: string; sentences: string[] }) {
  if (sentences.length === 0) return null;
  return (
    <div>
      <p className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-oo-muted mb-1.5">
        {heading}
      </p>
      <ul className="space-y-1 list-none p-0 m-0">
        {sentences.map((sentence, i) => (
          <li
            key={i}
            className="text-[11px] text-oo-ink leading-[1.6] rounded-oo border border-oo-rule bg-white px-3 py-1.5"
          >
            {sentence}
          </li>
        ))}
      </ul>
    </div>
  );
}

export function CheckResult({
  result,
  fetchedAt,
}: {
  result: PersonCheckResponse;
  fetchedAt: string;
}) {
  const [showWeak, setShowWeak] = useState(false);
  const strong = result.matches.filter((m) => m.strong);
  const nameOnly = result.matches.filter(
    (m) => m.match_level === "same_name" || m.match_level === "similar_name",
  );
  const weak = result.matches.filter((m) => m.match_level === "weak");
  const failed = result.sources.filter((s) => s.error);
  const checkedOk = result.sources.filter((s) => !s.error);
  const links = personLinkSentences(result.cross_source_links);

  return (
    <div className="border-t border-violet-100 bg-violet-50/30 px-4 py-3 space-y-3">
      {result.risk_signals.length > 0 ? (
        <div>
          <p className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-oo-muted mb-1.5">
            Risk signals (never from weaker matches)
          </p>
          <div className="flex flex-wrap gap-1.5">
            {result.risk_signals.map((s, i) => (
              <RiskChip key={i} signal={s} compact />
            ))}
          </div>
        </div>
      ) : (
        <p className="text-oo-meta text-oo-ink leading-[1.6]">
          <span className="font-medium">
            No risk signals from strong or same-name matches
          </span>{" "}
          across {checkedOk.length} checked source
          {checkedOk.length === 1 ? "" : "s"}
          {failed.length > 0 &&
            ` (${failed.length} source${failed.length === 1 ? "" : "s"} failed — see below)`}
          . Absence from these sources is not proof of absence.
        </p>
      )}

      <PersonLinkList heading="Same person across sources" sentences={links.same} />
      <PersonLinkList heading="Possibly the same person" sentences={links.possible} />

      {strong.length > 0 && (
        <div>
          <p className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-oo-muted mb-1.5">
            Strong matches
          </p>
          <ul className="space-y-2 list-none p-0 m-0">
            {strong.map((m, i) => (
              <MatchRow key={i} match={m} />
            ))}
          </ul>
        </div>
      )}

      {nameOnly.length > 0 && (
        <div>
          <p className="text-oo-meta font-semibold tracking-oo-eyebrow uppercase text-oo-muted mb-1">
            Name matches only
          </p>
          <p className="text-oo-meta text-oo-muted mb-1.5">
            Only the name agrees, with no birth year to confirm it. These records
            may describe different people.
          </p>
          <ul className="space-y-2 list-none p-0 m-0">
            {nameOnly.map((m, i) => (
              <MatchRow key={i} match={m} />
            ))}
          </ul>
        </div>
      )}

      {weak.length > 0 && (
        <div>
          <button
            type="button"
            onClick={() => setShowWeak((v) => !v)}
            aria-expanded={showWeak}
            className="text-[11px] text-oo-muted underline hover:no-underline"
          >
            {showWeak ? "Hide" : "Show"} {weak.length} weaker match
            {weak.length === 1 ? "" : "es"} (a less similar name or a different birth
            year — likely different people)
          </button>
          {showWeak && (
            <ul className="mt-2 space-y-2 list-none p-0 m-0">
              {weak.map((m, i) => (
                <MatchRow key={i} match={m} />
              ))}
            </ul>
          )}
        </div>
      )}

      {failed.length > 0 && (
        <div role="alert">
          <p className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-amber-700 mb-1">
            Sources that could not be checked
          </p>
          <ul className="space-y-0.5 list-none p-0 m-0">
            {failed.map((s) => (
              <li key={s.source_id} className="text-[11px] text-amber-800">
                {s.name}: {s.error} — this person was{" "}
                <span className="font-medium">not screened</span> against this
                source.
              </li>
            ))}
          </ul>
        </div>
      )}

      <p className="text-[10px] text-oo-muted">
        Checked at{" "}
        <time dateTime={fetchedAt}>
          {new Date(fetchedAt).toLocaleTimeString()}
        </time>{" "}
        — results reflect the sources at that moment; re-run to refresh.
      </p>

      {result.caveats.length > 0 && (
        <ul className="list-none p-0 m-0 space-y-0.5">
          {result.caveats.map((c, i) => (
            <li key={i} className="text-[10px] text-oo-muted leading-[1.5]">
              {c}
            </li>
          ))}
        </ul>
      )}

      <details>
        <summary className="text-[10px] text-oo-muted cursor-pointer">
          Checked {checkedOk.length} source{checkedOk.length === 1 ? "" : "s"} —
          attribution &amp; licences
        </summary>
        <ul className="mt-1.5 space-y-1 list-none p-0 m-0">
          {result.sources.map((s) => (
            <li key={s.source_id} className="text-[10px] text-oo-muted leading-[1.5]">
              <a
                href={s.homepage}
                target="_blank"
                rel="noreferrer"
                className="font-medium text-oo-ink underline hover:no-underline"
              >
                {s.name}
              </a>{" "}
              · {s.hit_count} hit{s.hit_count === 1 ? "" : "s"}
              {!s.live && " · offline/stub mode"} · {s.attribution}
            </li>
          ))}
        </ul>
      </details>
    </div>
  );
}

const MATCH_LEVEL_LABEL: Record<PersonMatch["match_level"], string> = {
  strong: "name and birth year agree",
  same_name: "same name",
  similar_name: "similar name",
  weak: "weaker match",
};

type FetchState<T> =
  | { status: "idle" }
  | { status: "loading" }
  | { status: "done"; data: T }
  | { status: "error"; message: string };

type ApptState = FetchState<PersonAppointmentsResponse>;
type PositionsState = FetchState<PersonPositionsResponse>;

function MatchRow({ match }: { match: PersonMatch }) {
  const pct = Math.round(match.name_score * 100);
  const [appts, setAppts] = useState<ApptState>({ status: "idle" });
  const [apptsOpen, setApptsOpen] = useState(false);
  const [positions, setPositions] = useState<PositionsState>({ status: "idle" });
  const [positionsOpen, setPositionsOpen] = useState(false);
  // Companies House officer hits carry the register's stable officer id
  // as hit_id — the identifier-backed appointments view hangs off it.
  const isChOfficer = match.hit.source_id === "companies_house" && !match.hit.is_stub;
  // EveryPolitician hits carry the OpenSanctions PEP entity id as hit_id
  // — the positions-held history hangs off it (Phase D: EP first-class).
  const isEpRecord =
    match.hit.source_id === "everypolitician" && !match.hit.is_stub;
  const apptsId = `appts-${match.hit.source_id}-${match.hit.hit_id.replace(/[^a-zA-Z0-9]/g, "-")}`;
  const positionsId = `positions-${match.hit.hit_id.replace(/[^a-zA-Z0-9]/g, "-")}`;

  const loadAppointments = async () => {
    if (apptsOpen) {
      setApptsOpen(false);
      return;
    }
    setApptsOpen(true);
    if (appts.status === "done") return;
    setAppts({ status: "loading" });
    try {
      const data = await personAppointments(match.hit.hit_id);
      setAppts({ status: "done", data });
    } catch (e) {
      setAppts({ status: "error", message: (e as Error).message });
    }
  };

  const loadPositions = async () => {
    if (positionsOpen) {
      setPositionsOpen(false);
      return;
    }
    setPositionsOpen(true);
    if (positions.status === "done") return;
    setPositions({ status: "loading" });
    try {
      const data = await personPositions(match.hit.hit_id);
      setPositions({ status: "done", data });
    } catch (e) {
      setPositions({ status: "error", message: (e as Error).message });
    }
  };

  return (
    <li className="rounded-oo border border-oo-rule bg-white px-3 py-2">
      <div className="flex items-center justify-between gap-2 flex-wrap">
        <span className="text-oo-meta font-medium text-oo-ink">
          {match.hit.name}
          {match.hit.is_stub && (
            <span className="ml-1.5 text-oo-meta text-oo-muted">
              (placeholder data)
            </span>
          )}
        </span>
        <span
          className={`text-[10px] font-mono px-1.5 py-0.5 rounded ${
            match.strong
              ? "bg-violet-100 text-violet-800"
              : "bg-slate-100 text-slate-600"
          }`}
        >
          {MATCH_LEVEL_LABEL[match.match_level]} · {pct}%
          <span className="sr-only"> — name similarity</span>
          {match.birth_year_compatible === false && " · birth year differs"}
        </span>
      </div>
      <p className="text-[11px] text-oo-muted mt-0.5">
        {match.hit.summary || "No summary from source."}{" "}
        <span>via {sourceLabel(match.hit.source_id)}</span>
        {match.hit.identifiers.wikidata_qid && (
          <>
            {" "}
            ·{" "}
            <a
              href={`https://www.wikidata.org/wiki/${match.hit.identifiers.wikidata_qid}`}
              target="_blank"
              rel="noreferrer"
              className="underline hover:no-underline"
            >
              Wikidata QID {match.hit.identifiers.wikidata_qid}
            </a>
          </>
        )}
      </p>
      {isChOfficer && (
        <div className="mt-1.5">
          <button
            type="button"
            onClick={loadAppointments}
            aria-expanded={apptsOpen}
            aria-controls={apptsId}
            className="text-[11px] text-violet-800 underline hover:no-underline"
          >
            {apptsOpen ? "Hide appointments" : "View appointments across companies"}
          </button>
          <div id={apptsId}>
            {apptsOpen && appts.status === "loading" && (
              <p className="text-[11px] text-oo-muted italic mt-1">
                Loading appointments…
              </p>
            )}
            {apptsOpen && appts.status === "error" && (
              <p className="text-[11px] text-red-700 mt-1" role="alert">
                Could not load appointments: {appts.message}
              </p>
            )}
            {apptsOpen && appts.status === "done" && (
              <AppointmentsList data={appts.data} />
            )}
          </div>
        </div>
      )}
      {isEpRecord && (
        <div className="mt-1.5">
          <button
            type="button"
            onClick={loadPositions}
            aria-expanded={positionsOpen}
            aria-controls={positionsId}
            className="text-[11px] text-violet-800 underline hover:no-underline"
          >
            {positionsOpen ? "Hide positions held" : "View positions held"}
          </button>
          <div id={positionsId}>
            {positionsOpen && positions.status === "loading" && (
              <p className="text-[11px] text-oo-muted italic mt-1">
                Loading positions…
              </p>
            )}
            {positionsOpen && positions.status === "error" && (
              <p className="text-[11px] text-red-700 mt-1" role="alert">
                Could not load positions: {positions.message}
              </p>
            )}
            {positionsOpen && positions.status === "done" && (
              <PositionsList data={positions.data} />
            )}
          </div>
        </div>
      )}
    </li>
  );
}

function PositionsList({ data }: { data: PersonPositionsResponse }) {
  if (data.is_stub) {
    return (
      <p className="text-[11px] text-oo-muted mt-1">
        Live OpenSanctions access is not configured — positions unavailable in
        offline mode.
      </p>
    );
  }
  return (
    <div className="mt-1.5 rounded-oo border border-violet-100 bg-violet-50/40 px-3 py-2">
      <p className="text-[11px] text-oo-ink mb-1.5">
        <span className="font-medium">{data.name ?? "This record"}</span>
        {data.countries.length > 0 && (
          <span className="text-oo-muted"> · {data.countries.join(", ")}</span>
        )}{" "}
        — {data.positions.length} recorded position
        {data.positions.length === 1 ? "" : "s"}
        {data.wikidata_qid && (
          <span className="text-oo-muted">
            {" "}
            · keyed to Wikidata{" "}
            <a
              href={`https://www.wikidata.org/wiki/${data.wikidata_qid}`}
              target="_blank"
              rel="noreferrer"
              className="font-mono underline hover:no-underline"
            >
              {data.wikidata_qid}
            </a>
          </span>
        )}
      </p>
      {data.positions.length > 0 ? (
        <ul className="space-y-1 list-none p-0 m-0">
          {data.positions.map((p, i) => (
            <li key={i} className="text-[11px] leading-[1.5] text-oo-ink">
              <span className="font-medium">{p.label}</span>
              {p.country && (
                <span className="font-mono text-oo-muted"> {p.country}</span>
              )}
              {(p.start_date || p.end_date) && (
                <span className="text-oo-muted font-mono text-[10px]">
                  {" "}
                  ({p.start_date ? readableDate(p.start_date) : "…"}
                  {p.current ? " → present" : p.end_date ? ` → ${readableDate(p.end_date)}` : ""})
                </span>
              )}
              {p.current && (
                <span className="ml-1 text-[10px] text-violet-700 font-medium">
                  current
                </span>
              )}
            </li>
          ))}
        </ul>
      ) : (
        <p className="text-[11px] text-oo-muted">
          No dated positions on this record.
        </p>
      )}
      <p className="text-[10px] text-oo-muted mt-1.5">{data.caveat}</p>
      <p className="text-[10px] text-oo-muted mt-0.5">
        {data.attribution} {data.maintenance_note}{" "}
        <a
          href={data.source_url}
          target="_blank"
          rel="noreferrer"
          className="underline hover:no-underline"
        >
          View record on OpenSanctions →
        </a>
      </p>
    </div>
  );
}

function AppointmentsList({ data }: { data: PersonAppointmentsResponse }) {
  if (data.is_stub) {
    return (
      <p className="text-[11px] text-oo-muted mt-1">
        Live Companies House access is not configured — appointments
        unavailable in offline mode.
      </p>
    );
  }
  return (
    <div className="mt-1.5 rounded-oo border border-violet-100 bg-violet-50/40 px-3 py-2">
      <p className="text-[11px] text-oo-ink mb-1.5">
        <span className="font-medium">{data.name ?? "This officer"}</span>
        {data.birth_date && (
          <span className="text-oo-muted"> (b. {readableDate(data.birth_date)})</span>
        )}{" "}
        — {data.total_results ?? data.appointments.length} appointment
        {(data.total_results ?? data.appointments.length) === 1 ? "" : "s"} under
        this officer record, {data.active_count} active. The register asserts
        these belong to one officer identifier — this is stronger evidence than
        a name match.
      </p>
      {companyStatusCounts(data.appointments) && (
        <p className="text-oo-meta text-oo-muted mb-1.5">
          {companyStatusCounts(data.appointments)}
        </p>
      )}
      <ul className="space-y-1 list-none p-0 m-0">
        {data.appointments.map((a, i) => (
          <li key={i} className="text-[11px] leading-[1.5] text-oo-ink">
            <span className="font-medium">{a.company_name}</span>
            {a.company_number && (
              <span className="font-mono text-oo-muted"> {a.company_number}</span>
            )}
            {a.role && <span> — {a.role}</span>}
            {a.appointed_on && (
              <span className="text-oo-muted text-[10px]">
                {" "}
                ({readableDate(a.appointed_on)}
                {a.resigned_on ? ` → ${readableDate(a.resigned_on)}` : " → present"})
              </span>
            )}
            {a.resigned_on ? (
              <span className="ml-1 text-[10px] text-oo-muted">resigned</span>
            ) : (
              a.company_status === "active" && (
                <span className="ml-1 text-[10px] text-emerald-700">active</span>
              )
            )}
            {a.company_status && a.company_status !== "active" && (
              <span className="ml-1 text-oo-meta text-oo-muted">
                · company {statusWords(a.company_status)}
              </span>
            )}
          </li>
        ))}
      </ul>
      <p className="text-[10px] text-oo-muted mt-1.5">{data.caveat}</p>
      <p className="text-[10px] text-oo-muted mt-0.5">{data.attribution}</p>
    </div>
  );
}
