/**
 * What the /features page says, in `lib/` so the logic-only suite can pin it.
 *
 * The page exists because the answer to "what can OpenCheck do" was spread
 * across `/changelog`, three Medium posts and a `docs/` file — every one of
 * them a record of *how* something was built rather than an invitation to use
 * it. This list is the invitation.
 *
 * Three rules, all enforced by `features.test.ts`:
 *
 * - **Two sentences, no more.** A features page that runs to paragraphs is a
 *   changelog with pictures. The limit is the point.
 * - **One call to action each.** Every feature ends in something the reader
 *   can open, and the href is a real URL the app already understands
 *   (`/?lei=…&mode=…`, `/batch`) rather than a click handler — so the links
 *   survive a right-click, a share and any future change to App's state
 *   machine.
 * - **The copy asserts nothing the product does not.** The same discipline as
 *   `findings.py`: absence is stated in the same voice as presence, and no
 *   sentence here promises certainty the risk layer refuses to.
 *
 * `accent` / `glyph` are the badge colours, and they are the SAME values as
 * the 640px wordmark badges in `outputs/mode-badges/` — the two must not
 * drift, which is why they are written here as literals with the token name
 * beside them rather than looked up. See CLAUDE.md, "Brand: Check-mode
 * badges".
 *
 * That makes this the badge tier's token file, and it is allowlisted for raw
 * hex in `scripts/lint-design-system.mjs` for the same reason
 * `lib/graphStyle.ts` is: the value is handed to an inline style as a string,
 * not applied as a class, so there is no class name to write instead.
 */

import type { IconName } from "../components/ui/Icon";

/** What tier of thing this is. Shown as the eyebrow above the name. */
export type FeatureKind = "Check mode" | "Workflow" | "Capability";

export interface Feature {
  /** The anchor, so `/features#time-machine` is a linkable address. */
  id: string;
  name: string;
  kind: FeatureKind;
  /** A name in `components/ui/Icon.tsx` — never a second copy of the path. */
  icon: IconName;
  /** Badge ring colour. */
  accent: string;
  /** Badge glyph colour: a lighter step of `accent`. */
  glyph: string;
  /** At most two sentences. */
  description: string;
  image: { src: string; alt: string; width: number; height: number };
  cta: { label: string; href: string };
}

export const FEATURES: Feature[] = [
  {
    id: "quickcheck",
    name: "QuickCheck",
    kind: "Check mode",
    icon: "quickcheck",
    accent: "#22c55e", // oo.node.green
    glyph: "#86efac",
    description:
      "Screens a company on its own — sanctions, control and structure — with every source that can answer streaming its result onto the page as it arrives. Every finding names the source it came from, and a source that could not be reached is reported as a gap rather than a clean screen.",
    image: {
      src: "/features/quickcheck.png",
      alt: "A QuickCheck report: the subject company with its LEI and register status, a verdict sentence, three risk chips, and source cards filling in one by one as each source answers.",
      width: 1648,
      height: 645,
    },
    cta: { label: "Run a QuickCheck on BP p.l.c.", href: "/?lei=213800LH1BZH3DI6G760" },
  },
  {
    id: "fullcheck",
    name: "FullCheck",
    kind: "Check mode",
    icon: "fullcheck",
    accent: "#3b82f6", // oo.node.blue
    glyph: "#93c5fd",
    description:
      "Follows the ownership chain outwards layer by layer, then screens everything it reaches. Related-party risk is drawn onto the network itself, so a sanctioned owner two levels up appears on the diagram rather than in a footnote.",
    image: {
      src: "/features/fullcheck.png",
      alt: "An ownership and control network: a chain of companies above the subject, a controlling entity and a director beside it, with a sanctions badge on the ultimate parent and a PEP badge on the director.",
      width: 1648,
      height: 846,
    },
    cta: {
      label: "Open a FullCheck on Taqa Bratani",
      href: "/?lei=213800E11LI1SCETU492&mode=full",
    },
  },
  {
    id: "backgroundcheck",
    name: "BackgroundCheck",
    kind: "Check mode",
    icon: "backgroundcheck",
    accent: "#7c3aed", // oo.node.purple
    glyph: "#c4b5fd",
    description:
      "Screens the people rather than the company: the officers, directors and beneficial owners named in the records, each checked against sanctions, PEP and offshore-leaks sources. Every result is a potential match with its similarity score — never a confirmed identity.",
    image: {
      src: "/features/backgroundcheck.png",
      alt: "Three people named in a company's records, each with a match-confidence chip: one possible match, one checked with no match, and one that could not be screened because a source was unavailable.",
      width: 1648,
      height: 629,
    },
    cta: {
      label: "Screen the people behind Ørsted A/S",
      href: "/?lei=W9NG6WMZIYEU8VEDOG48&mode=background",
    },
  },
  {
    id: "subsidiaries",
    name: "Subsidiaries",
    kind: "Check mode",
    icon: "subsidiaries",
    // oo.graph.control — the colour the graph draws control edges in. The
    // tab lists what a company controls, as FullCheck (ownership blue)
    // follows who owns it. See MODE_ACCENT in lib/checkMode.ts.
    accent: "#e65100",
    glyph: "#fdba74",
    description:
      "Brings together what a company consolidates or lists as subsidiaries, from every source that publishes a list — GLEIF's consolidation network, the OECD-UNSD register of the largest groups, what companies declare to EITI and Global Energy Monitor's asset ownership. The lists disagree because none of them measures the same thing, and the tab says so, then links every subsidiary that has an LEI to a report of its own.",
    image: {
      src: "/features/subsidiaries.png",
      alt: "The Subsidiaries tab for one company: a sentence counting how many sources list its subsidiaries and how few names they share, four list pills, and rows from three of those lists — some linked to their own report, one marked as a name match, one with no LEI published.",
      width: 1648,
      height: 960,
    },
    cta: {
      label: "See Shell plc's subsidiaries",
      href: "/?lei=21380068P1DRHMJ8KU70&mode=subsidiaries",
    },
  },
  {
    id: "batch-screening",
    name: "Batch screening",
    kind: "Workflow",
    icon: "batch",
    // Invented, on the grounds Phase 122 invented oo.node.teal: oo.blue
    // #3d30d4 is too dark to read as a ring on the #0d1b3e badge, and the
    // lighter indigos collide with BackgroundCheck's violet.
    accent: "#22d3ee",
    glyph: "#a5f3fc",
    description:
      "Paste up to twenty LEIs and screen them all in one pass, then download the result as a CSV. Companies that could not be fully checked sort to the top and are never rendered as clean.",
    image: {
      src: "/features/batch.png",
      alt: "The batch screening page: a paste box holding four LEIs with a count and a time estimate beneath it, and a results table whose top row is tinted amber because that company could not be fully checked.",
      width: 1648,
      height: 566,
    },
    cta: { label: "Screen a list", href: "/batch" },
  },
  {
    id: "watchlist",
    name: "Watchlist",
    kind: "Workflow",
    icon: "watchlist",
    // The second invented value, on batch screening's grounds: the shipped
    // palette had nothing left that was unclaimed, legible as a ring on the
    // badge navy, and unlike the History amber it sits beside. A fuchsia
    // reads as a notification without reading as a finding.
    accent: "#e879f9",
    glyph: "#fae8ff",
    description:
      "Watch a company and be told when something about it changes, through an Atom feed with no account behind it. Nothing is polled: a watched company is re-checked only when GLEIF's daily delta, OpenSanctions' entity delta or the daily diff of a register OpenCheck indexes (the Estonian e-Business Register first) names it, and each entry says which fired, what the re-run found, which sources were actually reached, and whether it matters — a materiality tier of note only, recheck the source, or escalate, so a reader can filter to what counts while what to do stays theirs, and a watch can record what you expected (jurisdiction, ultimate parent, why it is watched, the saved report you onboarded from) so an entry can say when a change contradicts it, while each watch says when OpenCheck last fully looked and each entry can carry a decision — reviewed with no action, re-checked, or escalated — with a saved report pinned as the evidence, so the list keeps a review record that can be handed over.",
    image: {
      src: "/features/watchlist.png",
      alt: "The watchlist page: two watched companies with their register status and signals, a copyable feed address, and a change log whose top entry says GLEIF published a change to the record, names the field that changed, and counts the sources checked as a result.",
      width: 1648,
      height: 882,
    },
    cta: { label: "Open your watchlist", href: "/watchlist" },
  },
  {
    id: "daily-changes",
    name: "Daily changes",
    kind: "Workflow",
    icon: "changes",
    accent: "#fcd34d", // oo.warn.border
    glyph: "#fffbeb", // oo.warn.bg
    description:
      "Lists what GLEIF and OpenSanctions changed each day about companies with a Legal Entity Identifier, with ownership and sanctions changes first. No check is run on any of them, so you choose which to open, and GLEIF's changes can be downloaded each day as a BODS file.",
    image: {
      src: "/features/daily-changes.png",
      alt: "The Daily changes page for 21 December 2026: a list of ownership and sanctions changes, with a German company whose direct parent changed and a Swiss company that merged, each with a button to run a check, beside a box to download the day as a BODS file, CSV or JSON.",
      width: 1648,
      height: 954,
    },
    cta: { label: "See the latest changes", href: "/changes" },
  },
  {
    id: "ai-assistants",
    name: "Ask from your AI assistant",
    kind: "Workflow",
    icon: "assistant",
    accent: "#cfd6f5", // oo.softBorder
    glyph: "#ffffff", // white
    description:
      "Connect Claude, or another assistant that supports the Model Context Protocol (MCP), and ask who owns a company, whether anyone around it is sanctioned or what a country's registers publish. Answers come from the same checks as this site, with each source named, and the ownership structure can come back as a drawn map with the table behind it.",
    image: {
      src: "/features/ai-assistants.png",
      alt: "A question to an AI assistant, who owns Jaguar Land Rover Limited, answered with a map drawn by OpenCheck: Jaguar Land Rover Holdings Limited owns 75 to 100 per cent according to UK Companies House, while GLEIF's two parents are marked as consolidating its accounts.",
      width: 1648,
      height: 907,
    },
    cta: { label: "Connect your assistant", href: "/api#mcp" },
  },
  {
    // The anchor stays `time-machine` though the feature is now called
    // History: `/features#time-machine` is in talks and links, and
    // `docs/time-machine.md` still holds the design. Renaming the address to
    // match the label would break the one thing an anchor exists for.
    id: "time-machine",
    name: "History",
    kind: "Capability",
    icon: "history",
    accent: "#b45309", // oo.graph.same
    glyph: "#fcd34d", // oo.warn.border
    description:
      "Merges how a company's ownership, control and identity have changed onto one axis, drawn from every source OpenCheck reads that keeps a change log — GLEIF, Companies House and the registers of New Zealand, Estonia, Denmark, New York, Connecticut, Japan, Israel, France and Latvia (additions only, as its open data publishes no removals) — with the routine administrative filings folded away. Each dated row names the register that recorded it, links back to that record, and says whether the date is when the change took effect or when the register noticed.",
    image: {
      src: "/features/history.png",
      alt: "The History tab for a company: a sentence counting the registers that publish a change log, then a timeline of dated changes, newest first, each carrying the register that recorded it and whether its date is the effective one or the recorded one.",
      width: 1648,
      height: 1029,
    },
    cta: {
      label: "Open the History tab for GSK",
      href: "/?lei=5493000HZTVUYLO1D793&mode=history",
    },
  },
  {
    id: "climate-esg",
    name: "Climate & ESG",
    // A tab like History, and labelled like it: it answers a different
    // question from the ownership checks rather than being a deeper one.
    kind: "Capability",
    icon: "esg",
    accent: "#0d9488", // oo.node.teal — the tab's own MODE_ACCENT
    glyph: "#99f6e4", // oo.esg.border
    description:
      "Shows what open data publishes about a company's climate and extractives footprint, from emissions estimates and energy projects to payments to governments, national oil company finances, production locations and links to public country-by-country tax reports. It is context rather than an ownership or sanctions check, so each figure names the source that published it, estimates are called estimates, and figures from different sources are never added together.",
    image: {
      src: "/features/climate-esg.png",
      alt: "The Climate & ESG tab for Equinor: five tiles, each naming its source, for estimated emissions, payments to governments, national oil company transfers, declared subsidiaries and ESG data points, above a table of energy projects by type and two cards for production locations and a country-by-country tax report.",
      width: 1648,
      height: 1112,
    },
    cta: {
      label: "Open the Climate & ESG tab for Equinor",
      href: "/?lei=OW6OFBNCKXC4US5C7523&mode=esg",
    },
  },
  {
    id: "public-contracts",
    name: "Public contracts and grants",
    kind: "Capability",
    icon: "contracts",
    accent: "#a7f3d0", // oo.ok.border
    glyph: "#ecfdf5", // oo.ok.bg
    description:
      "Lists the public contracts a company has won, from procurement registers such as the EU's TED, the UK's Find a Tender and those of Québec, Australia, Chile and Ukraine, and the federal grants and contributions it has received in Canada. Each entry gives the public body, the date and the published value where there is one, with a link to the notice where the register has one, and totals from different registers are never added together.",
    image: {
      src: "/features/public-contracts.png",
      alt: "Two cards for CAE Inc.: Québec public contracts, with thirteen awards from nine public bodies and two of them listed with buyer, value and date, and Canadian federal grants and contributions, with five agreements and two of them listed.",
      width: 1648,
      height: 771,
    },
    cta: { label: "See public contracts and grants for CAE", href: "/?lei=549300FFM2BEH2GF1E44" },
  },
  {
    id: "sanctions-ownership-test",
    name: "Sanctions 50% test",
    kind: "Capability",
    icon: "scales",
    // The one feature that reports a finding, so it wears the risk tier.
    accent: "#fb7185", // oo.risk.border
    glyph: "#ffe4e6", // oo.risk.bg
    description:
      "Works out from the shareholdings each source states, layer by layer, whether sanctioned owners hold enough of a company to meet the OFAC, EU, UK or Canadian ownership test, each by its own rule. It is arithmetic on public records rather than a legal determination, so every result shows the holders, the source and what was not computed.",
    image: {
      src: "/features/sanctions-ownership-test.png",
      alt: "The sanctions ownership test for Persia International Bank PLC: a table with one row each for OFAC, the EU, the UK and Canada, giving each regime's own test, the holding of more than 50% up to 75% stated by UK Companies House, and the result that the test is met.",
      width: 1648,
      height: 686,
    },
    cta: { label: "See a worked example", href: "/?lei=213800HTIY6D1KMBG757" },
  },
  {
    id: "network-visualisations",
    name: "Network visualisations",
    kind: "Capability",
    icon: "network",
    accent: "#93c5fd", // oo.mark.line — the logo's own network-edge colour
    glyph: "#ffffff",
    description:
      "Every source's data is drawn as one BODS ownership graph, using Open Ownership's Beneficial Ownership Visualisation System for the people, companies, trusts and interests between them. Each graph carries the same statements as a list underneath, so the picture is never the only way to get the information.",
    image: {
      src: "/features/network.png",
      alt: "An ownership graph beside its text equivalent: a state body controlling the subject, two subsidiaries below it and a director beside it, with the same five relationships listed as an indented tree.",
      width: 1648,
      height: 686,
    },
    cta: {
      label: "Explore a network",
      href: "/?lei=213800LH1BZH3DI6G760&mode=full",
    },
  },
  {
    id: "institutional-shareholders",
    name: "Institutional shareholders",
    kind: "Capability",
    icon: "institutional",
    // The graph's "unknown" grey (Phase 336): the one capability that is
    // deliberately not in the graph wears its neutral value, never an
    // ownership colour.
    accent: "#888888", // oo.graph.unknown
    glyph: "#e5e5e5", // oo.rule
    description:
      "For a company with US-listed shares, QuickCheck lists the investment managers that reported the largest positions on SEC Form 13F, with a percentage of shares outstanding where one can honestly be computed. A manager reports what it has discretion over for funds and clients, so these positions stay out of the ownership graph, are never added together and feed no risk signal.",
    image: {
      src: "/features/institutional-shareholders.png",
      alt: "The Institutional shareholders section for Moody's: a sentence saying Form 13F is not a record of beneficial ownership, then Berkshire Hathaway's reported position with its shares, value and percentage, the basis of that percentage, and a control to show the next nineteen managers.",
      width: 1648,
      height: 650,
    },
    cta: {
      label: "See the institutional shareholders of Moody's",
      href: "/?lei=549300GCEDD8YCF5WU84",
    },
  },
  {
    id: "downloadable-reports",
    name: "Downloadable reports",
    kind: "Workflow",
    icon: "report",
    // The logo's "Check" wordmark blue: the report is the check written down.
    // A shipped token no other feature wears, and distinct from FullCheck's
    // lighter node blue beside it in the rail.
    accent: "#2563eb", // oo.mark.checkBlue
    glyph: "#bfdbfe", // oo.graph.ownershipTintBorder
    description:
      "Every check can be downloaded from its Export menu as an accessible, tagged PDF or as Markdown, with the verdict, each risk signal and its evidence, what every source found, the ownership diagrams and each source's licence, and a report saved first carries its link and a SHA-256 so anyone can confirm it is the record you saw. Where two registers' records of the company disagree on its status or jurisdiction, a one-page discrepancy note per register sets out both values, their sources and dates and where to send it, describing the difference without saying which record is right and without claiming to be a beneficial ownership discrepancy report.",
    image: {
      src: "/features/downloadable-reports.png",
      alt: "The Export menu open, with Report as PDF, Report as Markdown and Discrepancy note under Report, beside the first page of a PDF report and a one-page discrepancy note laid out as subject, the disputed field with each register's value and dates, where to send it and blank lines for who reported it. No company or value is shown.",
      width: 1648,
      height: 890,
    },
    cta: {
      label: "Open a check on BP to download its report",
      href: "/?lei=213800LH1BZH3DI6G760",
    },
  },
];

/**
 * The page's opening sentence, with the source count filled in from `/sources`.
 *
 * The count is **never** written into the copy. `lib/features.ts` shipped in
 * Phase 175 saying "40 open sources" and was wrong two days later, when the
 * `eiti_assessment` adapter took the registry to 41 — the exact drift
 * `opencheck-source-count-refs` exists to prevent, reproduced in a brand new
 * file. So there is one place the number can appear, it is a function of the
 * live registry, and `features.test.ts` fails the build if a digit-and-sources
 * pair reappears in any description.
 *
 * `null` is "the count has not arrived yet", not zero: the sentence loses the
 * figure rather than rendering "0 open sources" or holding the page back.
 */
/**
 * The feature a `/features#…` address names, or `null` (Phase 345).
 *
 * The page scrolls to it once its sections are drawn, because the browser's
 * own fragment scroll can run before React has rendered them: the homepage's
 * "How the watchlist works" link landed at the top of /features while a
 * reload of the same address landed on the section. Only a known feature id
 * is honoured, so a stray or crafted fragment does nothing.
 */
export function featureIdFromHash(hash: string): string | null {
  const raw = hash.startsWith("#") ? hash.slice(1) : hash;
  if (!raw) return null;
  let id: string;
  try {
    id = decodeURIComponent(raw);
  } catch {
    return null;
  }
  return FEATURES.some((f) => f.id === id) ? id : null;
}

export function ledeSentence(sourceCount: number | null): string {
  const scope =
    sourceCount === null ? "every open source that can answer" : `${sourceCount} open sources`;
  return (
    `OpenCheck shows who owns and controls a company, from ${scope}, ` +
    "brought together through its Legal Entity Identifier (LEI) and published " +
    "in the Beneficial Ownership Data Standard (BODS). These " +
    "are the ways to ask it a question — each free, each naming the sources " +
    "behind its answer."
  );
}

/**
 * Sentence count, for the two-sentence rule.
 *
 * Deliberately crude — it counts full stops that end a sentence. The copy in
 * `FEATURES` contains no abbreviations, decimals or ellipses, and the test
 * that uses this also asserts that, so a future edit that introduces one
 * fails loudly here rather than silently making the rule unenforceable.
 */
export function sentenceCount(text: string): number {
  return text.split(/[.!?](?:\s|$)/).filter((s) => s.trim().length > 0).length;
}

/** The feature an anchor names, or `undefined` — used by the index rail. */
export function featureById(id: string): Feature | undefined {
  return FEATURES.find((f) => f.id === id);
}
