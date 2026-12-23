/**
 * The path to the top, beside FullCheck's graph (Stephen, 23 Dec 2026).
 *
 * The graph draws every party a run found, and on a phone its labels are a few
 * pixels high. This is one route as ordinary text: the last known owner first,
 * the company checked last, and between them what each holds in the next and
 * who says so. One path is open; the others are named beneath it.
 *
 * A step is a button only while the graph is on the page (`onStep`), because
 * pressing it finds that circle.
 */

import { useId, useRef, useState } from "react";
import {
  endText,
  linkStyle,
  morePathsLabel,
  type OwnershipPath,
  type OwnershipPaths,
  type PathEnd,
  type PathLink,
  type PathParty,
} from "../../lib/ownershipPaths";
import type { OwnershipPathsState } from "../../hooks/useOwnershipPaths";
import { BoxButton, Button, Chip, Icon, SectionHeading, SectionLabel } from "../ui";

/** Names one step shows before "Show the other N". */
const STEP_SHOWN = 5;

const BOX: Record<PathParty["kind"], string> = {
  subject: "rounded-oo border-oo-navy bg-oo-navy text-white",
  person: "rounded-[24px] border-oo-graph-roleText bg-oo-graph-roleTint text-oo-ink",
  state: "rounded-oo border-oo-graph-ownershipText bg-oo-graph-ownershipTint text-oo-ink",
  entity: "rounded-oo border-oo-graph-ownershipText bg-oo-graph-ownershipTint text-oo-ink",
};

const LINE: Record<string, string> = {
  solid: "border-solid",
  dotted: "border-dotted",
  dashed: "border-dashed",
  longdash: "border-dashed",
};

function End({ end, canRun }: { end: PathEnd; canRun: boolean }) {
  const text = endText(end, canRun);
  const reached = end.kind === "person" || end.kind === "state";
  return (
    <div className="mb-2">
      <Chip tone={reached ? "neutral" : "warn"}>{end.label}</Chip>
      {text && <p className="mt-1 text-oo-meta text-oo-muted">{text}</p>}
    </div>
  );
}

function Party({
  party,
  selected,
  onPress,
}: {
  party: PathParty;
  selected: boolean;
  onPress?: () => void;
}) {
  const detail = [party.kind === "subject" ? "The company you checked" : null, party.detail]
    .filter(Boolean)
    .join(", ");
  const box = `block px-3.5 py-2 text-left ${BOX[party.kind]} ${
    selected ? "ring-2 ring-oo-blue ring-offset-2" : ""
  }`;
  const words = (
    <>
      <span className="block break-words text-oo-body font-semibold leading-snug">{party.name}</span>
      {(party.figure || detail) && (
        <span className={`block text-oo-meta ${party.kind === "subject" ? "text-white" : "text-oo-muted"}`}>
          {[party.figure, detail].filter(Boolean).join(" · ")}
        </span>
      )}
      {party.nominee && <span className="block text-oo-meta text-oo-muted">{party.nominee}</span>}
    </>
  );
  if (!onPress) return <div className={`border ${box}`}>{words}</div>;
  return (
    <BoxButton aria-pressed={selected} onClick={onPress} className={box}>
      {words}
    </BoxButton>
  );
}

function Link({ link }: { link: PathLink }) {
  const style = linkStyle(link.kind);
  return (
    <div className="flex gap-3 pl-5">
      <span aria-hidden="true" className="flex shrink-0 flex-col items-center" style={{ color: style.color }}>
        <span className={`w-0 flex-1 border-l-[3px] border-current ${LINE[style.dash]}`} />
        <span className="border-x-[6px] border-t-[7px] border-x-transparent border-t-current" />
      </span>
      <div className="min-w-0 py-2 text-oo-meta">
        <p className="font-semibold" style={{ color: style.textColor }}>
          {link.text}
        </p>
        <p className="text-oo-muted">{link.source}</p>
        {link.also && <p className="text-oo-muted">{link.also}</p>}
        {link.note && <p className="text-oo-muted">{link.note}</p>}
      </div>
    </div>
  );
}

function Step({
  parties,
  more,
  nodes,
  selectedNode,
  onStep,
}: {
  parties: PathParty[];
  more: number;
  nodes: ReadonlyMap<string, string>;
  selectedNode: string | null;
  onStep?: (node: string) => void;
}) {
  const [all, setAll] = useState(false);
  const shown = all ? parties : parties.slice(0, STEP_SHOWN);
  const hidden = parties.length - shown.length;
  return (
    <>
      <div className="flex flex-col gap-1.5">
        {shown.map((p) => {
          const node = nodes.get(p.id);
          return (
            <Party
              key={p.id}
              party={p}
              selected={Boolean(node) && node === selectedNode}
              onPress={node && onStep ? () => onStep(node) : undefined}
            />
          );
        })}
      </div>
      {hidden > 0 && (
        <Button variant="ghost" size="sm" onClick={() => setAll(true)}>
          Show the other {hidden}
        </Button>
      )}
      {more > 0 && hidden === 0 && (
        <p className="mt-1 text-oo-meta text-oo-muted">{more} more on this step, in the network.</p>
      )}
    </>
  );
}

function OpenPath({
  path,
  canRun,
  nodes,
  selectedNode,
  onStep,
}: {
  path: OwnershipPath;
  canRun: boolean;
  nodes: ReadonlyMap<string, string>;
  selectedNode: string | null;
  onStep?: (node: string) => void;
}) {
  return (
    <>
      <End end={path.end} canRun={canRun} />
      <ol aria-label={`The path from ${path.top} down to the company you checked`}>
        {path.levels.map((level, n) => (
          <li key={n}>
            <Step
              parties={level.parties}
              more={level.more}
              nodes={nodes}
              selectedNode={selectedNode}
              onStep={onStep}
            />
            {level.link && <Link link={level.link} />}
          </li>
        ))}
      </ol>
      {path.notes.map((note) => (
        <p key={note} className="mt-2 text-oo-meta text-oo-muted">
          {note}
        </p>
      ))}
    </>
  );
}

export default function PathToTop({
  state,
  open,
  onOpen,
  canRun,
  nodes,
  selectedNode,
  onStep,
}: {
  state: OwnershipPathsState;
  /** Which of `state.paths.paths` is open. */
  open: number;
  onOpen: (index: number) => void;
  /** False on a saved report, which cannot be run further. */
  canRun: boolean;
  /** Party id → graph node, for the open path. */
  nodes: ReadonlyMap<string, string>;
  selectedNode: string | null;
  /** Find a step's circle. Omitted while the graph is not on the page. */
  onStep?: (node: string) => void;
}) {
  const headingId = useId();
  const openRef = useRef<HTMLDivElement>(null);
  const data: OwnershipPaths | null = state.paths;
  const path = data?.paths[open] ?? null;
  const others = data?.paths.map((p, n) => ({ p, n })).filter(({ n }) => n !== open) ?? [];

  /** The row that was pressed goes, so focus follows to the path it opened. */
  function choose(n: number) {
    onOpen(n);
    openRef.current?.focus();
    openRef.current?.scrollIntoView?.({ block: "nearest" });
  }

  return (
    <section aria-labelledby={headingId} data-testid="path-to-top">
      <SectionHeading as="h3" id={headingId}>
        Path to the top
      </SectionHeading>
      <p role="status" className="mb-3 text-oo-small text-oo-muted">
        {state.updating
          ? "Working out the path…"
          : state.failed && !data
            ? "The path could not be worked out. The network has everything that was found."
            : data?.heading}
      </p>
      {state.failed && data && (
        <p className="mb-3 text-oo-meta text-oo-warn-text">
          The path could not be worked out for the larger network. This is the one from before it grew.
        </p>
      )}
      <div
        ref={openRef}
        tabIndex={-1}
        className={`rounded-oo focus:outline-none ${state.updating ? "opacity-60" : ""}`}
      >
        {path && (
          <OpenPath
            key={open}
            path={path}
            canRun={canRun}
            nodes={nodes}
            selectedNode={selectedNode}
            onStep={onStep}
          />
        )}
        {data?.end && <End end={data.end} canRun={canRun} />}
      </div>
      {others.length > 0 && data && (
        <div className="mt-4">
          <SectionLabel as="h4" className="mb-2">
            {morePathsLabel(others.length + data.more_paths)}
          </SectionLabel>
          <ul className="flex flex-col gap-2">
            {others.map(({ p, n }) => (
              <li key={n}>
                <BoxButton
                  onClick={() => choose(n)}
                  className="flex items-center gap-2 rounded-oo border-oo-rule bg-white px-3.5 py-2"
                >
                  <span className="min-w-0 flex-1">
                    <span className="block break-words text-oo-body font-semibold leading-snug text-oo-ink">{p.top}</span>
                    <span className="block text-oo-meta text-oo-muted">
                      <span className="font-semibold" style={{ color: linkStyle(p.kind).textColor }}>
                        {p.short}
                      </span>
                      , {p.source}
                    </span>
                  </span>
                  <Icon name="chevronDown" size={18} />
                </BoxButton>
              </li>
            ))}
          </ul>
          {data.more_paths > 0 && (
            <p className="mt-2 text-oo-meta text-oo-muted">
              {data.more_paths} of them {data.more_paths === 1 ? "is" : "are"} in the network only.
            </p>
          )}
        </div>
      )}
      {data?.note && <p className="mt-2 text-oo-meta text-oo-muted">{data.note}</p>}
    </section>
  );
}
