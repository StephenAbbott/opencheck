import { Icon } from "../ui";

/** The source a name in the owners table led to. `visit` counts the presses,
 *  so a second press on the same name opens its card again. */
export interface ArrivedSource {
  id: string;
  visit: number;
}

/** On the card a source's name led to: the way back to the owners table. */
export function BackToComparison({ onBack }: { onBack: () => void }) {
  return (
    <a
      href="#ownership-answer"
      onClick={(e) => {
        e.preventDefault();
        onBack();
      }}
      className="mb-1.5 inline-flex items-center gap-1 text-oo-small font-semibold text-oo-blue underline underline-offset-2 hover:no-underline"
    >
      <Icon name="chevronDown" size={13} className="rotate-180" />
      Back to the owners
    </a>
  );
}
