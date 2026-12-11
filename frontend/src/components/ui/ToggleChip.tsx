/**
 * ToggleChip — a `Chip` that opens what it summarises (the GLEIF data
 * quality checks ticket, Dec 2026).
 *
 * The tone is `Chip`'s, chosen by what the chip asserts; the button only adds
 * the disclosure: `aria-expanded`, `aria-controls` and a chevron that turns.
 * Built for Option C of the GLEIF card design — one summary chip that opens
 * to the sentences behind it, taking a single line when closed.
 */

import { chipClasses, type ChipTone } from "./Chip";
import { Icon } from "./Icon";

export function ToggleChip({
  tone = "neutral",
  expanded,
  controls,
  onToggle,
  children,
}: {
  tone?: ChipTone;
  expanded: boolean;
  controls: string;
  onToggle: () => void;
  children: React.ReactNode;
}) {
  return (
    <button
      type="button"
      aria-expanded={expanded}
      aria-controls={controls}
      onClick={onToggle}
      className={chipClasses(
        tone,
        "sm",
        "cursor-pointer hover:brightness-95 focus-visible:outline focus-visible:outline-2 focus-visible:outline-oo-blue",
      )}
    >
      <span>{children}</span>
      <Icon
        name={expanded ? "chevronDown" : "chevronRight"}
        size={12}
        strokeWidth={2.5}
      />
    </button>
  );
}
