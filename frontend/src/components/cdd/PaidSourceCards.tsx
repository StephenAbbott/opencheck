/**
 * Cards for a provider's paid sources that have no answer on the page yet
 * (Step 6 of the "OpenCheck Out" ticket; values in `lib/paidSources.ts`).
 *
 * An on-demand source was not asked: its card offers Fetch. A pending source
 * took an order that is not ready: its card says when the page will ask
 * again, and offers Check again. Neither is a failure, so neither uses the
 * "Did not answer" warning colours. Never shown on opencheck.world.
 */
import { Button } from "../ui/Button";
import {
  onDemandLine,
  pendingLine,
  type OnDemandSource,
  type PendingSource,
} from "../../lib/paidSources";

function Card({
  sourceId,
  name,
  chip,
  line,
  action,
  busy,
  onAction,
}: {
  sourceId: string;
  name: string;
  chip: string;
  line: string;
  action: string;
  busy: boolean;
  onAction?: () => void;
}) {
  return (
    <article
      id={`oc-source-${sourceId}`}
      className="rounded-oo border border-oo-rule bg-white scroll-mt-24"
    >
      <header className="px-5 py-3 border-b border-oo-rule flex flex-wrap items-center gap-2.5">
        <h3 className="font-head font-bold text-oo-lead text-oo-ink">{name}</h3>
        <span className="rounded-full border border-oo-rule px-2.5 py-0.5 text-oo-meta font-medium text-oo-muted">
          {chip}
        </span>
      </header>
      <div className="px-5 py-3 flex flex-wrap items-center justify-between gap-3">
        <p className="text-oo-small text-oo-muted">{line}</p>
        {onAction && (
          <Button size="sm" className="shrink-0" onClick={onAction} disabled={busy}>
            {busy ? <span role="status">Asking…</span> : action}
          </Button>
        )}
      </div>
    </article>
  );
}

export function PaidSourceCards({
  onDemand,
  pending,
  sourceNames,
  busy,
  onAsk,
}: {
  onDemand: readonly OnDemandSource[];
  pending: Readonly<Record<string, PendingSource>>;
  sourceNames: Record<string, string>;
  busy: ReadonlySet<string>;
  /** Asks the source through /lookup-source. Absent on a saved report, which
   *  is a record of one run and asks nothing. */
  onAsk?: (sourceId: string) => void;
}) {
  const pendingIds = Object.keys(pending).sort();
  if (onDemand.length === 0 && pendingIds.length === 0) return null;
  return (
    <>
      {pendingIds.map((id) => (
        <Card
          key={id}
          sourceId={id}
          name={sourceNames[id] ?? id}
          chip="Ordered"
          line={pendingLine(pending[id])}
          action="Check again"
          busy={busy.has(id)}
          onAction={onAsk ? () => onAsk(id) : undefined}
        />
      ))}
      {onDemand
        .filter((s) => !(s.source_id in pending))
        .map((s) => (
          <Card
            key={s.source_id}
            sourceId={s.source_id}
            name={s.source_name || sourceNames[s.source_id] || s.source_id}
            chip="Fetched on request"
            line={onDemandLine(s.source_name || s.source_id)}
            action={`Fetch from ${s.source_name || s.source_id}`}
            busy={busy.has(s.source_id)}
            onAction={onAsk ? () => onAsk(s.source_id) : undefined}
          />
        ))}
    </>
  );
}
