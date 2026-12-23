/**
 * BoxButton — a whole box that is one control.
 *
 * `Button` is for a verb on one line. This is for a card whose contents (a
 * name over a detail) are what is pressed: a step of the path to the top, a
 * path to open. The caller owns the colours; the target size, the focus ring
 * and the hover edge are the same everywhere.
 */
export function BoxButton({
  className = "",
  children,
  ...rest
}: React.ButtonHTMLAttributes<HTMLButtonElement>) {
  return (
    <button
      type="button"
      className={`min-h-[44px] w-full border text-left hover:border-oo-blue focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-oo-blue focus-visible:ring-offset-2 ${className}`.trim()}
      {...rest}
    >
      {children}
    </button>
  );
}
