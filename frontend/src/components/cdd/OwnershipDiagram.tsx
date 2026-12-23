import type { RiskSignal } from "../../lib/api";
import {
  BOX_HEIGHT,
  diagramSentences,
  layoutDiagram,
  sanctionedIds,
  type AnswerDiagram,
} from "../../lib/ownershipAnswer";
import { Button, Icon } from "../ui";
import PanelSection from "../ui/PanelSection";
import { SanctionedTag } from "./OwnershipAnswerTop";

/**
 * The ownership diagram on QuickCheck (the ownership-answer ticket): the
 * owners the sentence at the top names, and the companies between them and
 * the company checked, from the same payload, so the two cannot disagree.
 * The simple version of what FullCheck draws in full.
 *
 * Boxes are HTML over an SVG whose width stretches, so names wrap and lines
 * keep their thickness at any width. The drawing is hidden from assistive
 * technology, which reads the same holdings as sentences.
 */
export function OwnershipDiagram({
  diagram,
  signals,
  onOpenNetwork,
}: {
  diagram: AnswerDiagram;
  signals: RiskSignal[];
  onOpenNetwork: () => void;
}) {
  const { nodes, edges, height } = layoutDiagram(diagram);
  const flagged = sanctionedIds(signals);
  const subjectSanctioned = signals.some((s) => s.code === "SANCTIONED");
  const sanctioned = new Set(
    nodes
      .filter((n) => (n.kind === "subject" ? subjectSanctioned : n.ids.some((id) => flagged.has(id))))
      .map((n) => n.id),
  );
  const legend = [
    edges.some((e) => e.minimum !== null) ? "Line width follows the size of the holding." : null,
    nodes.some((n) => n.kind === "person") ? "Rounded boxes are people." : null,
    sanctioned.size > 0 ? "Tags show who is on a sanctions list." : null,
  ].filter(Boolean);

  return (
    <PanelSection id="ownership-diagram">
      <div className="flex flex-col gap-4 lg:flex-row lg:items-center lg:gap-8">
        <div className="flex flex-col items-start gap-3 lg:w-[300px] lg:shrink-0">
          <div>
            <h2 className="font-head text-oo-head font-bold text-oo-ink">Ownership diagram</h2>
            <p className="text-oo-small text-oo-muted">The owners in the answer above, one step at a time.</p>
          </div>
          {legend.length > 0 && <p className="text-oo-meta text-oo-muted">{legend.join(" ")}</p>}
          <Button variant="secondary" size="sm" onClick={onOpenNetwork}>
            <Icon name="fullcheck" size={16} />
            Open the full network in FullCheck
          </Button>
        </div>

        <ul className="sr-only">
          {diagramSentences(diagram).map((line) => (
            <li key={line}>{line}</li>
          ))}
        </ul>
        <div aria-hidden="true" className="relative w-full min-w-0 max-w-[640px] shrink-0 lg:mx-auto lg:flex-1 lg:shrink" style={{ height }} data-testid="ownership-diagram-drawing">
          <svg
            viewBox={`0 0 100 ${height}`}
            preserveAspectRatio="none"
            className="absolute inset-0 h-full w-full text-oo-graph-ownershipText"
          >
            {edges.map((e) => (
              <polyline
                key={`${e.owner}:${e.owned}`}
                points={`${e.x1},${e.y1 - 2} ${e.x1},${e.mid} ${e.x2},${e.mid} ${e.x2},${e.y2 + 2}`}
                fill="none"
                stroke="currentColor"
                strokeWidth={e.stroke}
                vectorEffect="non-scaling-stroke"
              />
            ))}
          </svg>
          {edges.map((e) =>
            e.text ? (
              <span
                key={`${e.owner}:${e.owned}`}
                className="absolute -translate-x-1/2 -translate-y-1/2 whitespace-nowrap bg-white px-1 text-oo-meta font-semibold tabular-nums text-oo-ink"
                style={{ left: `${e.labelX}%`, top: e.labelY }}
              >
                {e.text}
              </span>
            ) : null,
          )}
          {nodes.map((n) => (
            <div
              key={n.id}
              className={`absolute flex -translate-x-1/2 flex-col items-center justify-center border px-2 text-center ${sanctioned.has(n.id) ? "pt-2" : ""} ${
                n.kind === "subject"
                  ? "rounded-oo border-oo-navy bg-oo-navy text-white"
                  : n.kind === "person"
                    ? "rounded-[32px] border-oo-graph-roleText bg-oo-graph-roleTint text-oo-ink"
                    : "rounded-oo border-oo-graph-ownershipText bg-oo-graph-ownershipTint text-oo-ink"
              }`}
              style={{ left: `${n.x}%`, top: n.y, width: `${n.w}%`, height: BOX_HEIGHT }}
            >
              {sanctioned.has(n.id) && <SanctionedTag className="absolute -top-2.5" />}
              <span className="line-clamp-2 max-w-full break-words text-oo-meta font-semibold leading-tight">{n.name}</span>
              {(n.text || n.country) && (
                <span className={`max-w-full truncate text-oo-meta leading-tight ${n.kind === "subject" ? "text-white" : "text-oo-muted"}`}>
                  {n.text ?? n.country?.replace(/^the /, "")}
                </span>
              )}
            </div>
          ))}
        </div>
      </div>
    </PanelSection>
  );
}
