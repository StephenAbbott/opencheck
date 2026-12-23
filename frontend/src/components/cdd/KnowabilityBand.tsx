import type { KnowabilityChain, KnowabilityStatement } from "../../lib/api";
import { COUNTRY_LINK, knowabilityView } from "../../lib/knowability";
import { CHAIN_POINTER_LINK, chainPointer } from "../../lib/knowabilityChain";
import { Button } from "../ui/Button";
import { Chip, SectionLabel } from "../ui";
import { Explain } from "../ui/Explain";

/**
 * "What can be known": what the country's beneficial ownership register
 * publishes, and to whom. It stands beside the ownership answer at the top of
 * every report (Stephen, 23 Dec 2026): the answer is a strong claim, and a
 * reader must see at the same glance how much of the record is closed.
 *
 * Who can see the register is always in view; the server's full sentence, the
 * facts behind it and their sources are one press away, verbatim. On a phone
 * the date checked and the pointer to the other countries on the path move in
 * there too, so the mode tabs stay near the first screen. A fact about the
 * register, never a finding about the company.
 */
export function KnowabilityBand({
  statement,
  chain = null,
  onOpenNetwork,
  className = "",
}: {
  statement: KnowabilityStatement;
  /** The run's `knowability_chain`: when it reaches owners in other
   *  countries, one line points to FullCheck's panel, which has them all. */
  chain?: KnowabilityChain | null;
  /** Absent on the FullCheck tab: a link to the page the reader is on. */
  onOpenNetwork?: () => void;
  className?: string;
}) {
  const view = knowabilityView(statement);
  const pointer = onOpenNetwork ? chainPointer(chain) : null;
  const pointerLine = pointer && onOpenNetwork && (
    <>
      <span>{pointer}</span>
      <Button variant="ghost" size="sm" className="-ml-3" onClick={onOpenNetwork}>
        {CHAIN_POINTER_LINK}
      </Button>
    </>
  );
  return (
    <div
      className={`flex w-full min-w-0 flex-wrap items-center gap-x-2 gap-y-1 ${className}`.trim()}
      data-testid="knowability-band"
    >
      <SectionLabel as="h3">{view.heading}</SectionLabel>
      <span className="text-oo-meta text-oo-muted">{view.subheading}</span>
      <Chip tone={view.badge.tone} size="sm" className="hidden sm:inline-flex">
        {view.badge.label}
      </Chip>
      <Explain label={`What can be known about ${view.subheading}: the statement and the register facts behind it`}>
        <span className="block text-oo-small">{view.sentence}</span>
        {view.rows.length > 0 && (
          // Stacked label over value: the column is a third of the page at lg.
          <dl className="mt-1.5 flex flex-col gap-1.5">
            {view.rows.map((row) => (
              <div key={row.label} className="min-w-0">
                <dt className="font-semibold text-oo-muted">{row.label}</dt>
                <dd className="break-words">{row.value}</dd>
              </div>
            ))}
          </dl>
        )}
        {view.sources.length > 0 && (
          <span className="mt-1.5 block">
            <span className="font-semibold text-oo-muted">Sources</span>{" "}
            {view.sources.map((src, i) => (
              <span key={src.url}>
                {i > 0 && " · "}
                <a
                  href={src.url}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="underline underline-offset-2 hover:no-underline break-all"
                >
                  {src.title}
                </a>
              </span>
            ))}
          </span>
        )}
        <span className="mt-1.5 block text-oo-muted sm:hidden">{view.badge.label}.</span>
        {view.asOfLine && (
          <span className="mt-1.5 block text-oo-muted">
            {view.asOfLine}. The facts are maintained by hand in OpenCheck&apos;s jurisdiction table and describe the
            register, not this company.
          </span>
        )}
        {pointerLine && <span className="mt-1.5 block sm:hidden">{pointerLine}</span>}
      </Explain>
      {(view.accessLine || view.countryHref) && (
        <p className="w-full text-oo-meta text-oo-ink">
          {view.accessLine}{" "}
          {view.countryHref && (
            <a
              href={view.countryHref}
              className="whitespace-nowrap font-semibold text-oo-blue underline underline-offset-2 hover:no-underline"
            >
              {COUNTRY_LINK}
              <span className="sr-only">: {view.subheading}</span>
            </a>
          )}
        </p>
      )}
      {pointerLine && (
        <div
          className="hidden w-full flex-wrap items-center gap-x-2 text-oo-meta text-oo-muted sm:flex"
          data-testid="knowability-chain-pointer"
        >
          {pointerLine}
        </div>
      )}
    </div>
  );
}
