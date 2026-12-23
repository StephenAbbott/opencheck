/**
 * Icon — one stroke-based set, drawn once.
 *
 * `components/icons/index.tsx` is imported by exactly one file (App.tsx),
 * so the other twelve components each pasted their own SVG: the chevron
 * appears five times, the network glyph twice, the external-link arrow and
 * the warning triangle several times each, and the rest of the vocabulary
 * is text glyphs (⬇ ↓ → ⚠️ ↗ ‹ › ▸ ▾) which do not scale or recolour.
 *
 * Every path here is stroke-only on a 24 grid and inherits `currentColor`,
 * so a caller sets colour and size on the parent and never touches the SVG.
 * The three mode glyphs are the ones already shipped on the v1 mode cards,
 * copied coordinate-for-coordinate so the tabs, the badges and the logo do
 * not drift apart.
 */

export const ICON_PATHS = {
  // Modes
  quickcheck: ["M13 3 4 14h7l-1 7 9-11h-7z"],
  fullcheck: ["M8 7.5 10.7 15.6M16 7.5 13.3 15.6M8.5 6h7"],
  backgroundcheck: ["M5 20c.8-3.5 3.6-5.5 7-5.5s6.2 2 7 5.5"],
  esg: [
    "M11 20A7 7 0 0 1 9.8 6.1C15.5 5 17 4.5 19 2c1 2 2 4.2 2 8 0 5.5-4.8 10-10 10Z",
    "M2 21c0-3 1.9-5.4 5.1-6C9.5 14.5 12 13 13 12",
  ],
  // Subsidiaries (Phase 185): one parent over three children on a bus — the
  // conventional picture of a group. Deliberately not `network` (which has a
  // middle node and belongs to /features) and not `fullcheck` flipped, which
  // read as the same glyph at 17px.
  subsidiaries: ["M12 7.3v4", "M5 11.3h14", "M5 11.3v4.4", "M12 11.3v4.4", "M19 11.3v4.4"],
  // Structure
  chevronDown: ["m6 9 6 6 6-6"],
  chevronRight: ["m9 6 6 6-6 6"],
  arrowRight: ["M5 12h14", "m12 5 7 7-7 7"],
  close: ["M18 6 6 18M6 6l12 12"],
  menu: ["M4 7h16M4 12h16M4 17h16"],
  plus: ["M12 5v14M5 12h14"],
  minus: ["M5 12h14"],
  // Meaning
  check: ["M20 6 9 17l-5-5"],
  warning: [
    "M12 9v4",
    "M12 17h.01",
    "M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0Z",
  ],
  search: ["m20 20-3.5-3.5"],
  download: ["M12 3v12", "m7 12 5 5 5-5", "M4 20h16"],
  share: [
    "M6.5 9.5 9.5 6.5",
    "M7.5 4.5l2-2a2.5 2.5 0 0 1 3.5 3.5l-2 2",
    "M8.5 11.5l-2 2a2.5 2.5 0 0 1-3.5-3.5l2-2",
  ],
  // The share sheet: Share and export, alone on a phone.
  shareUp: ["M12 15V3.5", "m7.5 8 4.5-4.5L16.5 8", "M5 12v8h14v-8"],
  external: ["M14 4h6v6", "M20 4 10 14", "M18 14v5a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V7a1 1 0 0 1 1-1h5"],
  history: ["M3 12a9 9 0 1 0 3-6.7L3 8", "M3 4v4h4", "M12 8v4l3 2"],
  // Two /features glyphs (Phase 175). `batch` is a list with a tick — a list,
  // screened; `network` is a four-node layered tree, deliberately NOT the
  // logo's three-node triangle, which belongs to `fullcheck`.
  batch: ["M3 6h12", "M3 11h12", "M3 16h7", "m14.5 16.5 2.2 2.2L21 14"],
  network: ["M12 6.5v3", "M10.2 13.8 6.6 16.9", "M13.8 13.8 17.4 16.9"],
  // Phase 215: the watchlist is a bell — told when something changes —
  // deliberately not a clock, which is `history` (what already changed) and
  // not an eye, which would promise the continuous monitoring the feature
  // does not do.
  watchlist: ["M6 17v-6a6 6 0 0 1 12 0v6l1.5 1.5h-15z", "M10 20.5a2 2 0 0 0 4 0"],
  // Phase 336: institutional shareholders (Form 13F) — a pillared building,
  // the institution that reports, deliberately not a person or a network:
  // a 13F filer is an investment manager, never an owner in the graph.
  institutional: ["M3.5 8.5 12 4l8.5 4.5z", "M5.5 11v6.5", "M10 11v6.5", "M14 11v6.5", "M18.5 11v6.5", "M3.5 20h17"],
  // Downloadable reports (the /features entry): a page with a folded corner
  // and a download arrow on it — a document you take away, not `download`
  // alone, which is the bare arrow used on buttons.
  // Four more /features glyphs. `changes` is a day in a calendar, not the
  // clock (`history`) or the bell (`watchlist`); `assistant` a speech bubble
  // with a question in it; `contracts` a page with lines and a seal; `scales`
  // a balance, for a test that weighs holdings.
  changes: ["M4 6.5h16V20H4z", "M4 10.5h16", "M8 3.5v4", "M16 3.5v4", "m9 15 2 2 4-4"],
  assistant: ["M4 5h16v11h-8l-4.5 4v-4H4z", "M10 9a2 2 0 1 1 2.6 1.9c-.4.2-.6.5-.6.9", "M12 13.6h.01"],
  contracts: ["M12 20H5V4h12v6", "M8 8h6M8 12h3", "m14.7 18-.7 3.5 2-1 2 1-.7-3.5"],
  scales: ["M12 4v16M8 20h8M5 7h14", "M5 7l-2.5 6h5z", "M19 7l-2.5 6h5z"],
  report: [
    "M14 3H6.5A1.5 1.5 0 0 0 5 4.5v15A1.5 1.5 0 0 0 6.5 21h11a1.5 1.5 0 0 0 1.5-1.5V8z",
    "M14 3v5h5",
    "M12 11v6",
    "m9.5 14.5 2.5 2.5 2.5-2.5",
  ],
} as const;

/** Icons that need a circle or two the path list cannot express. */
const ICON_SHAPES: Partial<Record<IconName, { cx: number; cy: number; r: number }[]>> = {
  fullcheck: [
    { cx: 6, cy: 6, r: 2.3 },
    { cx: 18, cy: 6, r: 2.3 },
    { cx: 12, cy: 18, r: 2.3 },
  ],
  backgroundcheck: [{ cx: 12, cy: 8, r: 3.5 }],
  subsidiaries: [
    { cx: 12, cy: 5, r: 2.3 },
    { cx: 5, cy: 18, r: 2.3 },
    { cx: 12, cy: 18, r: 2.3 },
    { cx: 19, cy: 18, r: 2.3 },
  ],
  contracts: [{ cx: 16, cy: 15.5, r: 2.8 }],
  search: [{ cx: 11, cy: 11, r: 7 }],
  network: [
    { cx: 12, cy: 4, r: 2.5 },
    { cx: 12, cy: 12, r: 2.5 },
    { cx: 5, cy: 19, r: 2.5 },
    { cx: 19, cy: 19, r: 2.5 },
  ],
};

export type IconName = keyof typeof ICON_PATHS;

export const ICON_NAMES = Object.keys(ICON_PATHS) as IconName[];

export function Icon({
  name,
  size = 16,
  className = "",
  strokeWidth = 1.75,
  title,
}: {
  name: IconName;
  size?: number;
  className?: string;
  strokeWidth?: number;
  /**
   * Only pass this when the icon is the *only* content of its control.
   * An icon beside a text label must stay `aria-hidden`, or assistive
   * technology reads the label twice.
   */
  title?: string;
}) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth={strokeWidth}
      strokeLinecap="round"
      strokeLinejoin="round"
      className={className}
      role={title ? "img" : undefined}
      aria-hidden={title ? undefined : true}
      aria-label={title}
    >
      {(ICON_SHAPES[name] ?? []).map((c, i) => (
        <circle key={`c${i}`} cx={c.cx} cy={c.cy} r={c.r} />
      ))}
      {ICON_PATHS[name].map((d, i) => (
        <path key={`p${i}`} d={d} />
      ))}
    </svg>
  );
}
