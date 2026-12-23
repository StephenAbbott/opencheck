/**
 * What the watchlist says (Phase 215). The backend's diff vocabulary is a
 * closed list (`opencheck/watchlist.py::CHANGE_KINDS`); `describeChange` must
 * word every kind, and the two honesty rules — absence is a finding only when
 * the source answered; say what fired and when each source was reached — are
 * pinned as sentences.
 */

import { describe, expect, it, vi } from "vitest";

import {
  checkedSentence,
  describeChange,
  describeChildren,
  describeEvents,
  eventDay,
  fieldWords,
  gleifLogLines,
  logLineWords,
  bandWords,
  entryHeadline,
  ownershipChangeSentence,
  uncomparedLines,
  type Change,
  pscChangeLines,
  registerChangeLines,
  registerTierLine,
  registerTriggerLines,
  tierChip,
  feedStatusLine,
  tierSentence,
  tokenFromLocation,
  triggerSentence,
  type WatchEntry,
} from "./watchlist";

// Mirror of CHANGE_KINDS in backend/opencheck/watchlist.py.
const KINDS = [
  "gleif_field",
  "legal_name",
  "jurisdiction",
  "register_status",
  "founding_date",
  "legal_form",
  "dissolution_date",
  "identifier",
  "signal_new",
  "signal_retired",
  "signal_unchecked",
  "context_new",
  "context_retired",
  "context_unchecked",
  "coverage_changed",
  "coverage_unchecked",
  "verdict",
  "ownership_changed",
  "ownership_unchecked",
];

function entry(over: Partial<WatchEntry> = {}): WatchEntry {
  return {
    id: 1,
    lei: "213800LH1BZH3DI6G760",
    legal_name: "Vosper Ltd",
    created_at: "2026-09-16T10:00:00Z",
    tier: "gleif",
    trigger: { tier: "gleif", publish: "2026-09-16 00:00:00", fields: ["registration_status"] },
    changes: [],
    checked: [],
    degraded: [],
    ...over,
  };
}

describe("describeChange", () => {
  it("words every kind the backend can emit", () => {
    for (const kind of KINDS) {
      const s = describeChange({
        kind,
        field: "registration_status",
        scheme: "GB-COH",
        code: "SANCTIONED",
        sources: ["opensanctions"],
        degraded: ["opensanctions"],
        missing: ["kvk"],
        old: { liveness: "live", answered: 10, applicable: 10 },
        new: { liveness: "terminal", answered: 9, applicable: 10 },
      });
      expect(s, kind).not.toBe(`${kind.replace(/_/g, " ")}.`);
      expect(s.length, kind).toBeGreaterThan(10);
    }
  });

  it("never words an unchecked signal as the signal going away", () => {
    const s = describeChange({ kind: "signal_unchecked", code: "SANCTIONED", sources: ["opensanctions"], degraded: ["opensanctions"] });
    expect(s).toMatch(/Could not re-check/);
    expect(s).toMatch(/Not a clean result/);
    expect(s).not.toMatch(/no longer/);
    const r = describeChange({ kind: "signal_retired", code: "SANCTIONED", sources: ["opensanctions"] });
    expect(r).toMatch(/no longer reported/);
    expect(r).toMatch(/answered/);
  });

  it("says a coverage fall from degraded sources is about the check, not the company", () => {
    const s = describeChange({
      kind: "coverage_unchecked",
      old: { answered: 10, applicable: 10 },
      new: { answered: 9, applicable: 10 },
      missing: ["kvk"],
    });
    expect(s).toBe("Coverage fell to 9 of 10 because kvk could not be reached — a fact about the check, not the company.");
  });

  it("uses the source label it is given", () => {
    const s = describeChange({ kind: "signal_new", code: "PEP", sources: ["opensanctions"] }, () => "OpenSanctions");
    expect(s).toBe("New risk signal PEP (OpenSanctions).");
  });

  it("names GLEIF fields in words", () => {
    expect(describeChange({ kind: "gleif_field", field: "registration_status", old: "ISSUED", new: "LAPSED" })).toBe(
      "GLEIF LEI registration status: ISSUED → LAPSED.",
    );
    expect(describeChange({ kind: "register_status", old: { liveness: "live" }, new: { liveness: "terminal", source_id: "companies_house" } }, (id) => id)).toBe(
      "Register status: live → terminal (companies_house).",
    );
  });

  it("names the Phase 300 fields and joins list values", () => {
    expect(fieldWords("registered_as")).toBe("register number");
    expect(fieldWords("hq_address_country")).toBe("headquarters country");
    expect(fieldWords("conformity_flag")).toBe("policy conformity flag");
    expect(
      describeChange({ kind: "gleif_field", field: "successors", old: null, new: ["2138000000000000T178 — Mirror Top plc", "Other Ltd"] }),
    ).toBe("GLEIF successor entities: — → 2138000000000000T178 — Mirror Top plc; Other Ltd.");
    expect(describeChange({ kind: "gleif_field", field: "successors", old: [], new: null })).toBe("GLEIF successor entities: — → —.");
  });
});

describe("triggerSentence and headline", () => {
  it("opens a GLEIF entry with the delta that fired and the fields", () => {
    expect(triggerSentence(entry())).toBe(
      "GLEIF published a change to this record in its delta of 16 Sept 2026, 00:00 UTC (LEI registration status).",
    );
  });

  it("opens an OpenSanctions entry with the op, the entity and how it matched", () => {
    const e = entry({
      tier: "opensanctions",
      trigger: { tier: "opensanctions", op: "ADD", caption: "Vosper Limited", matched_on: "name", datasets: ["eu_fsf"] },
    });
    expect(triggerSentence(e)).toBe("OpenSanctions added Vosper Limited, matching this company by name — eu_fsf.");
  });

  it("adds the list's own change when a Sanction in the delta says so", () => {
    const e = entry({
      tier: "opensanctions",
      trigger: {
        tier: "opensanctions",
        op: "MOD",
        caption: "Vosper Limited",
        matched_on: "lei",
        datasets: ["us_ofac_sdn"],
        source_changed: [{ datasets: ["us_ofac_sdn"], modified_at: "2026-12-16" }],
      },
    });
    expect(triggerSentence(e)).toBe(
      "OpenSanctions changed Vosper Limited, matching this company by LEI — us_ofac_sdn. " +
        "The list itself changed its entry: us_ofac_sdn on 16 Dec 2026.",
    );
  });

  it("headlines the worst change first", () => {
    expect(entryHeadline(entry())).toBe("Vosper Ltd: re-run found no difference");
    expect(entryHeadline(entry({ changes: [{ kind: "gleif_field" }, { kind: "signal_new" }] }))).toBe("Vosper Ltd: new risk signal");
    expect(entryHeadline(entry({ changes: [{ kind: "gleif_field" }, { kind: "register_status" }] }))).toBe(
      "Vosper Ltd: register status changed",
    );
    expect(entryHeadline(entry({ legal_name: null, changes: [{ kind: "verdict" }, { kind: "legal_form" }] }))).toBe(
      "213800LH1BZH3DI6G760: 2 changes",
    );
  });

  it("headlines a legal entity event above everything else", () => {
    const changes = [{ kind: "register_status" }, { kind: "gleif_field", field: "corporate_events" }] as WatchEntry["changes"];
    expect(entryHeadline(entry({ changes }))).toBe("Vosper Ltd: legal entity event recorded");
  });

  it("opens a resync entry with the rebuild, not a delta", () => {
    const e = entry({ trigger: { tier: "gleif", publish: "2026-10-08 00:00:00", fields: ["corporate_events"], resync: true } });
    expect(triggerSentence(e)).toBe(
      "OpenCheck's GLEIF mirror was rebuilt from the Golden Copy of 8 Oct 2026, 00:00 UTC and now reads legal entity events; GLEIF's record changed after this company was first watched (legal entity events).",
    );
  });
});

// Phase 305: the same table as EVENT_DAY_CASES in backend/tests/test_gleif_events.py.
describe("eventDay", () => {
  const cases: [string | null, string][] = [
    ["2024-10-24T22:00:00Z", "2024-10-25"],
    ["2026-10-05T23:00:00Z", "2026-10-06"],
    ["2026-10-06T00:00:00Z", "2026-10-06"],
    ["2023-06-30T18:30:00Z", "2023-07-01"],
    ["2023-06-30T16:00:00Z", "2023-07-01"],
    ["2024-01-31T10:59:19Z", "2024-01-31"],
    ["2024-01-31T11:59:59Z", "2024-01-31"],
    ["2024-01-31T12:00:00Z", "2024-02-01"],
    ["2024-12-31T23:00:00Z", "2025-01-01"],
    ["2024-02-28T22:00:00Z", "2024-02-29"],
    ["2026-10-05T23:00:00+00:00", "2026-10-06"],
    ["2026-10-05T23:00:00+02:00", "2026-10-05"],
    ["2026-10-06T01:00:00-05:00", "2026-10-06"],
    ["2026-10-06", "2026-10-06"],
    ["2026-13-01T00:00:00Z", ""],
    ["9999-12-31T23:00:00Z", ""],
    ["9999-12-31T23:59:59+00:00", ""],
    ["9999-12-31T00:00:00Z", "9999-12-31"],
    ["not a date", ""],
    ["", ""],
    [null, ""],
  ];
  it.each(cases)("%s → %s", (input, expected) => {
    expect(eventDay(input)).toBe(expected);
  });
});

describe("describeEvents", () => {
  const liq = { type: "LIQUIDATION", status: "IN_PROGRESS", effective: "2026-10-05T23:00:00Z", recorded: "2026-10-06T08:00:00Z" };
  const done = { ...liq, status: "COMPLETED" };
  const ma = { type: "MERGERS_AND_ACQUISITIONS", status: "COMPLETED", effective: "2026-10-01T00:00:00Z", recorded: "2026-10-01T00:00:00Z" };

  it("words the feed's sentences, word for word", () => {
    expect(describeEvents(null, [liq])).toBe("GLEIF recorded a legal entity event: liquidation (in progress), effective 6 Oct 2026.");
    expect(describeEvents([liq], [done])).toBe(
      "GLEIF recorded a legal entity event: liquidation: in progress → completed, effective 6 Oct 2026.",
    );
    expect(describeEvents([], [liq, ma])).toBe(
      "GLEIF recorded legal entity events: liquidation (in progress), effective 6 Oct 2026; merger or acquisition (completed), effective 1 Oct 2026.",
    );
    expect(describeEvents([liq], null)).toBe("GLEIF no longer lists: liquidation (in progress), effective 6 Oct 2026.");
  });

  it("is what describeChange says for a corporate_events change", () => {
    expect(describeChange({ kind: "gleif_field", field: "corporate_events", old: null, new: [liq] })).toBe(
      "GLEIF recorded a legal entity event: liquidation (in progress), effective 6 Oct 2026.",
    );
    expect(fieldWords("corporate_events")).toBe("legal entity events");
  });
});

describe("checkedSentence", () => {
  it("counts the sources actually reached and the dates they were", () => {
    expect(
      checkedSentence([
        { source_id: "gleif", liveness: "live", retrieved_at: "2026-09-16T10:00:00Z" },
        { source_id: "companies_house", liveness: "cached", retrieved_at: "2026-09-15T09:00:00Z" },
        { source_id: "kvk", liveness: "stub", retrieved_at: null },
      ]),
    ).toBe("2 sources checked as a result on 15 Sept 2026 and 16 Sept 2026.");
    expect(checkedSentence([])).toBeNull();
  });
});

describe("tierSentence", () => {
  it("states the mirror's size and the last delta, and that registers are never polled", () => {
    const s = tierSentence({
      gleif: { available: true, watermark: "2026-09-16 00:00:00", refresh_enabled: true, last_applied_at: null, last_delta: "IntraDay", rows_applied: { entities: 3903 }, record_count: 3424074 },
      opensanctions: { available: true, last_version: "20260916065435-fec", last_checked_at: null },
      worker: { enabled: true, interval_s: 300 },
    });
    expect(s).toContain("3,424,074 LEI records as of 16 Sept 2026, 00:00 UTC");
    expect(s).toContain("changed 3,903 of them");
    expect(s).toContain("last version 20260916065435-fec");
    expect(s).toContain("never polled");
    expect(tierSentence(null)).toBe("");
  });

  it("says when a tier cannot fire on this instance", () => {
    const s = tierSentence({
      gleif: { available: false, watermark: null, refresh_enabled: false, last_applied_at: null, last_delta: null, rows_applied: {}, record_count: null },
      opensanctions: { available: false, last_version: null, last_checked_at: null },
      worker: { enabled: false, interval_s: 0 },
    });
    expect(s).toContain("no mirror on this instance");
    expect(s).toContain("sanctions tier is off");
  });

  it("names an OpenSanctions backlog and a gap (Phase 260)", () => {
    const base = {
      gleif: { available: false, watermark: null, refresh_enabled: false, last_applied_at: null, last_delta: null, rows_applied: {}, record_count: null },
      worker: { enabled: true, interval_s: 300 },
    };
    const s = tierSentence({
      ...base,
      opensanctions: {
        available: true, last_version: "v12", last_checked_at: null, backlog: 8,
        gaps: [{ reason: "aged_out", after: "v0", before: "v1", detected_at: "2026-09-28T10:00:00Z" }],
      },
    });
    expect(s).toContain("8 OpenSanctions versions are still to be read, oldest first.");
    expect(s).toContain("On 28 Sept 2026 some OpenSanctions versions could not be read");
    const quiet = tierSentence({ ...base, opensanctions: { available: true, last_version: "v12", last_checked_at: null, backlog: 0, gaps: [] } });
    expect(quiet).not.toContain("still to be read");
    expect(quiet).not.toContain("could not be read");
    const one = tierSentence({ ...base, opensanctions: { available: true, last_version: "v12", last_checked_at: null, backlog: 1 } });
    expect(one).toContain("1 OpenSanctions version is still to be read");
  });
});

describe("feedStatusLine", () => {
  const NOW = new Date("2026-12-22T18:00:00Z");
  const all = {
    gleif: { available: true, watermark: "2026-12-22 16:00:00", refresh_enabled: true, last_applied_at: null, last_delta: "IntraDay", rows_applied: {}, record_count: 3537029 },
    opensanctions: { available: true, last_version: "20261222065435-fec", last_checked_at: "2026-12-22T17:00:00Z", backlog: 0, gaps: [] },
    register: { available: true, index_cut: "2026-12-21", last_cut: "2026-12-21", waiting: false, gaps: [] },
    register_il: { available: true, index_cut: "2026-12-21", last_cut: "2026-12-21", waiting: false, gaps: [] },
    register_fr: { available: true, last_day: "2026-12-22", last_checked_at: "2026-12-22T15:00:00Z", last_error: null },
    register_jp: { available: true, last_day: "2026-12-22", last_checked_at: "2026-12-22T15:00:00Z", last_error: null, gaps: [] },
    worker: { enabled: true, interval_s: 300 },
  };

  it("says all of them in one line", () => {
    expect(feedStatusLine(all, NOW)).toBe("All 6 change feeds are up to date.");
    expect(feedStatusLine(null, NOW)).toBe("");
  });

  it("names each feed that is not, and why, in words", () => {
    expect(
      feedStatusLine(
        {
          ...all,
          gleif: { ...all.gleif, watermark: "2026-12-18 08:00:00" },
          opensanctions: { ...all.opensanctions, backlog: 2 },
          register_fr: { ...all.register_fr, last_error: "HTTP 503" },
        },
        NOW,
      ),
    ).toBe(
      "3 of 6 change feeds are up to date: GLEIF is held as of 18 Dec 2026; OpenSanctions has 2 versions still to be read; France did not answer when last read.",
    );
  });

  it("never counts a feed not read since the server started, or a disconnected stream", () => {
    const s = feedStatusLine(
      {
        ...all,
        register_jp: { ...all.register_jp, last_checked_at: null },
        psc: { available: true, connected: false, last_published_at: null, gap: false, matched: 0, queued: 0, last_match_at: null, gaps: [] },
      },
      NOW,
    );
    expect(s).toBe(
      "5 of 7 change feeds are up to date: Japan has not been read since this server started; Companies House is not connected just now.",
    );
  });

  it("says when a main feed or the worker is off", () => {
    expect(
      feedStatusLine(
        { gleif: all.gleif, opensanctions: { available: false, last_version: null, last_checked_at: null }, worker: { enabled: false, interval_s: 0 } },
        NOW,
      ),
    ).toBe("The one change feed is up to date. OpenSanctions is off on this instance. Automatic re-checks are off on this instance.");
  });
});

describe("catch-up entries (Phase 260)", () => {
  const entry = (trigger: Record<string, unknown>) => ({
    id: 3, lei: "213800LH1BZH3DI6G760", legal_name: "Vosper Ltd", created_at: "2026-09-28T00:00:00Z",
    tier: "catch_up" as const, trigger, changes: [], checked: [], degraded: [],
  });

  it("says why every company was re-checked, in either case", () => {
    expect(triggerSentence(entry({ reason: "aged_out", after: "v0", before: "v9" }))).toBe(
      "OpenSanctions versions published after v0 were no longer listed when the watcher came to read them, so every watched company was re-checked.",
    );
    expect(triggerSentence(entry({ reason: "delta_missing", after: "v4", before: "v4" }))).toContain(
      "listed version v4 but its delta file could not be downloaded",
    );
  });

  it("has its own chip, never the sanctions tone", () => {
    expect(tierChip("catch_up")).toEqual({ label: "Catch-up re-check", tone: "context" });
    expect(tierChip("opensanctions").tone).toBe("risk");
    expect(tierChip("manual").label).toBe("By hand");
    expect(tierChip("gleif").label).toBe("GLEIF delta");
  });
});

describe("register tier entries (Israel)", () => {
  const entry = (trigger: Record<string, unknown>) =>
    ({
      id: 5, lei: "549300ILEXAMPLE000001", legal_name: "PAYPAL ISRAEL LTD", created_at: "2026-11-12T12:00:00Z",
      tier: "register" as const, trigger: { register: "ica_israel", ...trigger }, changes: [], checked: [], degraded: [],
    }) as WatchEntry;

  it("names the Corporations Authority and the corporate number", () => {
    expect(triggerSentence(entry({ code: "516478872", cuts: ["2026-11-12"] }))).toBe(
      "The Israel Corporations Authority recorded a change to this company in its open data of 12 Nov 2026 (corporate number 516478872).",
    );
    expect(entryHeadline(entry({}))).toBe("PAYPAL ISRAEL LTD: Israeli register record changed");
  });

  it("words a filing as a filing — shares with no parties — and a field as before and after", () => {
    expect(
      registerTriggerLines({
        register: "ica_israel",
        changes: {
          filings: [
            { code: 3, day: "2026-11-09", group: "shares", label: "Share transfer" },
            { code: 146, day: "2026-11-10", group: "status", label: "Fast-track voluntary winding-up" },
          ],
          status: ["פעילה", "בפירוק מרצון"],
        },
      }),
    ).toEqual([
      "Share transfer recorded by the Corporations Authority on 9 Nov 2026; parties not published.",
      "Fast-track voluntary winding-up recorded by the Corporations Authority on 10 Nov 2026.",
      "Status: פעילה → בפירוק מרצון.",
    ]);
  });

  it("says a gap in the Israeli days as Israel's", () => {
    const gap = {
      id: 6, lei: "549300ILEXAMPLE000001", legal_name: null, created_at: "2026-11-12T12:00:00Z",
      tier: "catch_up" as const, trigger: { reason: "register_gap", register: "ica_israel", after: "2026-11-10", before: "2026-11-12" },
      changes: [], checked: [], degraded: [],
    } as unknown as WatchEntry;
    expect(triggerSentence(gap)).toContain("The Israel Corporations Authority's changes between 10 Nov 2026 and 12 Nov 2026");
  });
});

describe("register tier entries (Estonia)", () => {
  const entry = (trigger: Record<string, unknown>, changes: WatchEntry["changes"] = []) =>
    ({
      id: 4, lei: "5493005044RTLQ5RZU70", legal_name: "Eesti Energia AS", created_at: "2026-10-17T12:00:00Z",
      tier: "register" as const, trigger, changes, checked: [], degraded: [],
    }) as WatchEntry;

  it("says which days of the register's open data and which company", () => {
    expect(triggerSentence(entry({ code: "10421629", cuts: ["2026-10-17"] }))).toBe(
      "The Estonian e-Business Register recorded a change to this company in its open data of 17 Oct 2026 (registry code 10421629).",
    );
    expect(triggerSentence(entry({ cuts: ["2026-10-16", "2026-10-17"] }))).toContain(
      "its open data of 16 Oct 2026 and 17 Oct 2026.",
    );
  });

  it("words the counts as the feed does, never a person", () => {
    expect(
      registerChangeLines({
        removed: true, officers: [2, 2], beneficial_owners: [0, 1], supervisory_board: [3, 0],
        name: ["A OÜ", "B OÜ"], legal_form: ["OÜ", "AS"], status: ["R", "Q"],
      }),
    ).toEqual([
      "The company is no longer in the register's open data — deleted companies are not published.",
      "Persons on the registry card: changed (2 entries before and after).",
      "Beneficial owners: none → 1 entry.",
      "Supervisory board: 3 → none entries.",
      "Name: A OÜ → B OÜ.",
      "Status: Entered in the register → Q.",
      "Legal form: OÜ → AS.",
    ]);
    expect(registerChangeLines(undefined)).toEqual([]);
  });

  it("is news without a snapshot difference, and has its own chip", () => {
    expect(entryHeadline(entry({}))).toBe("Eesti Energia AS: Estonian register record changed");
    expect(tierChip("register")).toEqual({ label: "Register change", tone: "accent" });
  });

  it("explains a register gap as a catch-up", () => {
    const gap = { ...entry({ reason: "register_gap", after: "2026-10-11", before: "2026-10-13" }), tier: "catch_up" as const };
    expect(triggerSentence(gap)).toBe(
      "The Estonian e-Business Register's changes between 11 Oct 2026 and 13 Oct 2026 could not be read, so every watched Estonian company was re-checked.",
    );
  });

  it("names the tier in the honesty line only where the index is held", () => {
    const base = {
      gleif: { available: false, watermark: null, refresh_enabled: false, last_applied_at: null, last_delta: null, rows_applied: {}, record_count: null },
      opensanctions: { available: false, last_version: null, last_checked_at: null },
      worker: { enabled: true, interval_s: 300 },
    };
    const s = tierSentence({
      ...base,
      register: { available: true, index_cut: "2026-10-17", last_cut: "2026-10-17", waiting: false, gaps: [] },
    });
    expect(s).toContain("this instance holds 17 Oct 2026");
    expect(s).toContain("No other national register is polled");
    expect(tierSentence(base)).toContain("National registers are never polled");
  });
});

describe("the token", () => {
  it("prefers the URL's token over the stored one", () => {
    expect(tokenFromLocation("?token=abc", "stored")).toBe("abc");
    expect(tokenFromLocation("?lei=x", "stored")).toBe("stored");
    expect(tokenFromLocation("", null)).toBeNull();
  });
});

describe("feedHelp (Phase 234)", () => {
  it("says an unopened list is deleted, and that the feed reader counts", async () => {
    const { feedHelp } = await import("./watchlist");
    expect(feedHelp()).toContain("90 days is deleted");
    expect(feedHelp()).toContain("feed reader");
  });
});

describe("describeChildren (Phase 302)", () => {
  const names = { A: "Alpha Ltd", B: "Beta GmbH" };

  it("words the feed's sentences, word for word", () => {
    expect(describeChildren([], ["A"], names)).toBe("GLEIF lists a new direct subsidiary: Alpha Ltd (A).");
    expect(describeChildren(["A"], ["B", "C"], names)).toBe(
      "GLEIF lists 2 new direct subsidiaries: Beta GmbH (B); C. GLEIF no longer lists a direct subsidiary: Alpha Ltd (A).",
    );
    expect(describeChildren(["A"], ["A"], names)).toBe("GLEIF direct subsidiaries changed.");
  });

  it("is what describeChange says, and headlines a subsidiaries-only entry", () => {
    expect(describeChange({ kind: "gleif_field", field: "direct_children", old: [], new: ["A"], names })).toBe(
      "GLEIF lists a new direct subsidiary: Alpha Ltd (A).",
    );
    expect(fieldWords("direct_children")).toBe("direct subsidiaries");
    const changes = [{ kind: "gleif_field", field: "direct_children" }] as WatchEntry["changes"];
    expect(entryHeadline(entry({ changes }))).toBe("Vosper Ltd: direct subsidiaries changed");
    const mixed = [...changes, { kind: "gleif_field", field: "legal_name" }] as WatchEntry["changes"];
    expect(entryHeadline(entry({ changes: mixed }))).toBe("Vosper Ltd: GLEIF record changed");
  });
});

describe("gleifLogLines (Phase 303)", () => {
  const item = (date: string, label: string, old: string | null, nw: string | null, type = "UPDATE") => ({
    date, record: "LEI", label, type, old, new: nw,
  });

  it("words the feed's lines, word for word", () => {
    expect(logLineWords(item("2026-09-16", "registration status", "ISSUED", "LAPSED"))).toBe(
      "16 Sept 2026: registration status ISSUED → LAPSED",
    );
    expect(logLineWords(item("2026-09-30", "legal entity event type", null, "LIQUIDATION", "INITIAL"))).toBe(
      "30 Sept 2026: legal entity event type set to LIQUIDATION",
    );
    expect(logLineWords(item("2026-09-30", "other name", "X", null, "DELETE"))).toBe("30 Sept 2026: other name removed (was X)");
  });

  it("leads with the span, caps at ten lines and counts the rest", () => {
    const items = Array.from({ length: 13 }, (_, i) => item(`2026-09-${String(14 - i).padStart(2, "0")}`, "legal name", "A", "B"));
    const out = gleifLogLines({ available: true, since: "2026-09-01T00:00:00Z", items, more: 1 });
    expect(out?.lead).toBe("GLEIF's own modification log since 1 Sept 2026:");
    expect(out?.items.length).toBe(11);
    expect(out?.items[10]).toBe("and 4 more.");
  });

  it("says when GLEIF had nothing, or could not be read, and nothing when no log was fetched", () => {
    expect(gleifLogLines({ available: true, since: "2026-09-01T00:00:00Z", items: [], more: 0 })?.lead).toBe(
      "GLEIF's own modification log has no change to this record since 1 Sept 2026 other than renewal dates.",
    );
    expect(
      gleifLogLines({ available: false, reason: "GLEIF's API was rate-limited", since: "2026-09-01T00:00:00Z", items: [], more: 0 })?.lead,
    ).toBe("GLEIF's own modification log could not be read since 1 Sept 2026: GLEIF's API was rate-limited.");
    expect(gleifLogLines(null)).toBeNull();
    expect(gleifLogLines({ available: true, since: null, items: [], more: 0 }, "GLEIF's log")?.lead).toBe(
      "GLEIF's log has no change to this record other than renewal dates.",
    );
  });
});

describe("materiality (pKYC stage A)", () => {
  it("renders what the entry carries, with the tone the tier asserts", async () => {
    const { materialityChip, isMaterial, filterEntries, hiddenByFilterSentence, MATERIALITY_LABELS } = await import("./watchlist");
    expect(materialityChip("escalate")).toEqual({ label: "Escalate", tone: "risk" });
    expect(materialityChip("recheck")).toEqual({ label: "Recheck the source", tone: "warn" });
    expect(materialityChip("note")).toEqual({ label: "Note only", tone: "neutral" });
    expect(materialityChip(undefined)).toBeNull();
    // note is never red; escalate is never neutral
    expect(materialityChip("note")?.tone).not.toBe("risk");
    expect(materialityChip("escalate")?.tone).not.toBe("neutral");
    expect(Object.keys(MATERIALITY_LABELS)).toEqual(["note", "recheck", "escalate"]);
    expect([isMaterial("note"), isMaterial("recheck"), isMaterial("escalate"), isMaterial(undefined)]).toEqual([
      false, true, true, false,
    ]);
    const entries = [
      { id: 1, materiality: "note" },
      { id: 2, materiality: "recheck" },
      { id: 3 },
    ] as unknown as import("./watchlist").WatchEntry[];
    expect(filterEntries(entries, "all")).toHaveLength(3);
    expect(filterEntries(entries, "material").map((e) => e.id)).toEqual([2]);
    expect(hiddenByFilterSentence(3, 1)).toBe("2 note-only entries are hidden; nothing shown here is recorded for the history alone.");
    expect(hiddenByFilterSentence(2, 1)).toBe("1 note-only entry is hidden; nothing shown here is recorded for the history alone.");
    expect(hiddenByFilterSentence(2, 2)).toBeNull();
  });

  it("reads the filter from the URL first, then storage, and never throws without storage", async () => {
    const { filterFromLocation, storeFilter, FILTER_KEY } = await import("./watchlist");
    // The lib suite runs in node: no window at all, which is also what a
    // blocked-storage browser looks like to these helpers.
    expect(filterFromLocation("?show=material")).toBe("material");
    expect(filterFromLocation("?show=all")).toBe("all");
    expect(filterFromLocation("")).toBe("all");
    expect(() => storeFilter("material")).not.toThrow();
    const store = new Map<string, string>();
    vi.stubGlobal("window", {
      localStorage: {
        getItem: (k: string) => store.get(k) ?? null,
        setItem: (k: string, v: string) => void store.set(k, v),
        removeItem: (k: string) => void store.delete(k),
      },
    });
    try {
      storeFilter("material");
      expect(store.get(FILTER_KEY)).toBe("material");
      expect(filterFromLocation("")).toBe("material");
      storeFilter("all");
      expect(store.has(FILTER_KEY)).toBe(false);
      expect(filterFromLocation("")).toBe("all");
    } finally {
      vi.unstubAllGlobals();
    }
  });

  // ---- pKYC stage B: what the watcher expected ----------------------------

  it("words a contradicted expectation in warn and a met one in ok, and nothing without one", async () => {
    const { expectationSentence, entryContradicted, EXPECTATION_WORDS } = await import("./watchlist");
    const miss = { kind: "gleif_field", field: "ultimate_parent_lei", expectation: { field: "ultimate_parent_lei", expected: "X", met: false } };
    const hit = { kind: "jurisdiction", expectation: { field: "jurisdiction", expected: "GB", met: true } };
    expect(expectationSentence(miss as never)).toEqual({ text: "Your watch expected X.", tone: "warn" });
    expect(expectationSentence(hit as never)).toEqual({ text: "As your watch expected.", tone: "ok" });
    expect(expectationSentence({ kind: "legal_name" })).toBeNull();
    // The words are the backend's (pinned by tests/test_watchlist_context.py).
    expect(EXPECTATION_WORDS.contradicted).toContain("{expected}");
    const entry = { changes: [hit, miss] } as unknown as import("./watchlist").WatchEntry;
    expect(entryContradicted(entry)).toBe(true);
    expect(entryContradicted({ changes: [hit] } as unknown as import("./watchlist").WatchEntry)).toBe(false);
  });

  it("words a baseline disagreement, reads a saved report id from a link, and knows an empty context", async () => {
    const { disagreementSentence, reportIdFromInput, hasContext } = await import("./watchlist");
    expect(disagreementSentence({ field: "jurisdiction", expected: "GB", actual: "GR" })).toBe(
      "Baseline jurisdiction is GR; your watch expected GB.",
    );
    expect(disagreementSentence({ field: "ultimate_parent_lei", expected: "X", actual: "Y" }, "Top Co")).toBe(
      "Baseline ultimate parent is Y (Top Co); your watch expected X.",
    );
    const id = "AbCdEfGhIjKlMnOpQrStUv";
    expect(reportIdFromInput(`https://opencheck.world/report/${id}`)).toBe(id);
    expect(reportIdFromInput(`https://api.opencheck.world/share/saved/${id}/`)).toBe(id);
    expect(reportIdFromInput(` ${id} `)).toBe(id);
    expect(reportIdFromInput("https://example.com/x")).toBeNull();
    expect(reportIdFromInput("")).toBeNull();
    expect(hasContext(undefined)).toBe(false);
    expect(hasContext({ expected_jurisdiction: null, expected_parent_lei: null, rationale: null, onboarding_report_id: null, set_at: null })).toBe(false);
    expect(hasContext({ expected_jurisdiction: "GB", expected_parent_lei: null, rationale: null, onboarding_report_id: null, set_at: "t" })).toBe(true);
  });

  // ---- pKYC stage C: when OpenCheck last looked -----------------------------

  it("shows a Review due chip in warn only when the review is due, and words the review tier", async () => {
    const { reviewChip, tierChip, entryHeadline, triggerSentence, REVIEW_WORDS } = await import("./watchlist");
    const base = { last_run_at: null, last_run_days: 3, never_rerun: false, due_days: 90, sources_total: 2, sources_from_older_copy: [], sources_not_reached: [], sentence: "x" };
    expect(reviewChip(undefined)).toBeNull();
    expect(reviewChip({ ...base, due: false })).toBeNull();
    expect(reviewChip({ ...base, due: true })).toEqual({ label: REVIEW_WORDS.due_chip, tone: "warn" });
    expect(tierChip("review")).toEqual({ label: "Review", tone: "neutral" });
    const entry = {
      id: 9, lei: "", legal_name: null, created_at: "2026-10-18T00:00:00Z", tier: "review",
      trigger: { reason: "list_expiring", stale_days: 90, grace_days: 30, delete_after: "2026-11-17T00:00:00Z" },
      changes: [], checked: [], degraded: [], materiality: "note", materiality_rules: 1,
    } as unknown as import("./watchlist").WatchEntry;
    expect(entryHeadline(entry)).toBe("This list: nobody has opened it for a while — it will be deleted unless opened");
    expect(triggerSentence(entry)).toBe(
      "Nobody has opened or polled this watchlist for 90 days. It will be deleted, with its watches and this log, after 17 Nov 2026 unless it is opened or its feed is read before then. Opening it keeps it.",
    );
  });

  // ---- pKYC stage D: the review record ---------------------------------------

  it("words a decision, picks its tone, and never calls it a finding", async () => {
    const { decisionChip, decisionSentence, DECISION_STATUSES, DECISION_LABELS, EVIDENCE_WORDS } = await import("./watchlist");
    expect(DECISION_STATUSES).toEqual(["reviewed_no_action", "rechecked", "escalated"]);
    expect(decisionChip(null)).toBeNull();
    const d = {
      id: 1, entry_id: 4, lei: "X", status: "reviewed_no_action", note: null, saved_report_id: null,
      evidence_kind: null, decided_at: "2026-10-18T12:00:00+00:00", report: null,
    } as const;
    expect(decisionChip(d)).toEqual({ label: DECISION_LABELS.reviewed_no_action, tone: "ok" });
    expect(decisionChip({ ...d, status: "rechecked" })?.tone).toBe("context");
    expect(decisionChip({ ...d, status: "escalated" })?.tone).toBe("warn");
    for (const s of DECISION_STATUSES) expect(decisionChip({ ...d, status: s })?.tone).not.toBe("risk");
    expect(decisionSentence(d)).toBe("Decision: reviewed, no action — 18 Oct 2026.");
    expect(
      decisionSentence({
        ...d, status: "escalated", note: "Sent to compliance.", saved_report_id: "r1", evidence_kind: "entry_run",
        report: { report_id: "r1", report_path: "/report/r1", available: false },
      }),
    ).toBe(
      `Decision: escalated — 18 Oct 2026; note: Sent to compliance.; evidence: saved report r1 (${EVIDENCE_WORDS.entry_run}) — ${EVIDENCE_WORDS.expired}.`,
    );
  });

  it("filters to material entries without a decision, words the evidence option by whether the run is held, and sums a watch's history", async () => {
    const { filterEntries, hiddenByFilterSentence, isUndecidedMaterial, evidenceOption, reviewHistoryLine, undecidedSentence, filterFromLocation, FILTER_LABELS } =
      await import("./watchlist");
    const decided = { id: 1, status: "escalated", decided_at: "2026-10-18T12:00:00+00:00" };
    const entries = [
      { id: 1, materiality: "recheck", decision: null },
      { id: 2, materiality: "escalate", decision: decided },
      { id: 3, materiality: "note", decision: null },
    ] as unknown as import("./watchlist").WatchEntry[];
    expect(entries.map(isUndecidedMaterial)).toEqual([true, false, false]);
    expect(filterEntries(entries, "needs_review").map((e) => e.id)).toEqual([1]);
    expect(hiddenByFilterSentence(3, 1, "needs_review")).toBe("2 entries are hidden: note-only, or already decided on.");
    expect(hiddenByFilterSentence(3, 2, "material")).toContain("note-only");
    expect(filterFromLocation("?show=needs_review")).toBe("needs_review");
    expect(FILTER_LABELS.needs_review).toBe("Needs review");
    expect(evidenceOption({ run_held: true } as never).kind).toBe("entry_run");
    expect(evidenceOption({ run_held: false } as never).kind).toBe("recheck");
    expect(evidenceOption({} as never).kind).toBe("recheck");
    expect(reviewHistoryLine(undefined)).toBeNull();
    expect(reviewHistoryLine([])).toBeNull();
    expect(
      reviewHistoryLine([
        { entry_id: 1, status: "reviewed_no_action", decided_at: "2026-10-01T00:00:00Z", saved_report_id: null, evidence_kind: null },
        { entry_id: 2, status: "escalated", decided_at: "2026-10-18T12:00:00Z", saved_report_id: "r", evidence_kind: "recheck" },
      ]),
    ).toBe("2 decisions recorded; latest escalated on 18 Oct 2026.");
    expect(undecidedSentence(0)).toBeNull();
    expect(undecidedSentence(1)).toBe("1 material entry has no decision recorded.");
    expect(undecidedSentence(3)).toBe("3 material entries have no decision recorded.");
  });
});

describe("ownership_changed (pKYC stage E, Route 2)", () => {
  const change = (over: Partial<Change>): Change =>
    ({ kind: "ownership_changed", change: "added", party: "person", interests: ["shareholding"], bo: false, source_id: "companies_house", ...over }) as Change;

  it("words bands as the feed does", () => {
    expect(bandWords([25, 50, false, false])).toBe("25–50%");
    expect(bandWords([25, 50, true, false])).toBe("over 25% to 50%");
    expect(bandWords([0, 25, false, true])).toBe("0% to under 25%");
    expect(bandWords([33.333, 33.333, false, false])).toBe("exactly 33.333%");
    expect(bandWords([50, null, true, false])).toBe("more than 50%");
    expect(bandWords([null, 25, false, true])).toBe("under 25%");
    expect(bandWords(null)).toBe("an unstated share");
  });

  it("words each change without a name", () => {
    expect(ownershipChangeSentence(change({ change: "ended", bands_before: [[25, 50, false, false]], bands_after: null }), "UK Companies House")).toBe(
      "A person's shareholding of 25–50% ended (UK Companies House).",
    );
    expect(
      ownershipChangeSentence(change({ party: "entity", interests: ["shareholding", "votingRights"], bands_after: [[75, 100, false, false]] }), "UK Companies House"),
    ).toBe("A company's shareholding and voting rights of 75–100% added (UK Companies House).");
    expect(
      ownershipChangeSentence(change({ change: "changed", bo: true, bands_before: [[25, 50, false, false]], bands_after: [[50, 75, false, false]] }), "e-Business Register"),
    ).toBe("A registered beneficial owner's shareholding changed from 25–50% to 50–75% (e-Business Register).");
    expect(ownershipChangeSentence(change({ party: "entity", interests: ["appointmentOfBoard"], bands_after: [] }), "UK Companies House")).toBe(
      "A company's right to appoint the board added (UK Companies House).",
    );
    expect(ownershipChangeSentence({ kind: "ownership_unchecked", source_id: "opensanctions", parties: 2 } as Change, "OpenSanctions")).toBe(
      "2 parties' holdings could not be re-checked — OpenSanctions did not answer.",
    );
    expect(describeChange(change({ bands_after: [[25, 50, true, false]] }), (id) => id)).toBe(
      "A person's shareholding of over 25% to 50% added (companies_house).",
    );
  });

  it("lists the parties that could not be compared, once per source, and headlines the change", () => {
    const changes = [change({ uncompared: 3 }), change({ change: "ended", uncompared: 3 }), change({ source_id: "ariregister", uncompared: 1 })];
    expect(uncomparedLines(changes, (id) => id)).toEqual([
      "1 party could not be compared (ariregister publishes no person key).",
      "3 parties could not be compared (companies_house publishes no person key).",
    ]);
    expect(uncomparedLines([change({})])).toEqual([]);
    const e = { id: 1, lei: "X", legal_name: "Vosper Ltd", created_at: "", tier: "gleif" as const, trigger: {}, changes, checked: [], degraded: [] } as WatchEntry;
    expect(entryHeadline(e)).toBe("Vosper Ltd: ownership changed");
  });
});

describe("PSC tier entries (Companies House stream, pKYC stage E)", () => {
  const entry = (trigger: Record<string, unknown>, changes: WatchEntry["changes"] = []) =>
    ({
      id: 5, lei: "213800AEMQXSVBTVVU37", legal_name: "EASY POWER", created_at: "2026-10-19T12:00:00Z",
      tier: "psc" as const, trigger, changes, checked: [], degraded: [],
    }) as WatchEntry;

  it("says how many filings, when and on which company number — never who", () => {
    expect(
      triggerSentence(entry({ company_number: "02999029", events: 2, last_at: "2026-10-19T09:15:00" })),
    ).toBe(
      "Companies House recorded 2 changes to this company's people with significant control on 19 Oct 2026 (company number 02999029).",
    );
    expect(triggerSentence(entry({ events: 1 }))).toBe(
      "Companies House recorded 1 change to this company's people with significant control.",
    );
  });

  it("words the counts by kind and outcome as the feed does", () => {
    expect(
      pscChangeLines({
        kinds: {
          individual: { added: 1, changed: 2, ceased: 1, deleted: 1 },
          corporate: { added: 1 },
          legal_person: { ceased: 2 },
          withheld: { changed: 1 },
          statement: { added: 1 },
          unknown: { deleted: 3 },
        },
      }),
    ).toEqual([
      "5 persons: 1 added, 2 changed, 1 ceased, 1 removed.",
      "1 corporate entity: 1 added.",
      "2 legal persons: 2 ceased.",
      "1 person whose details are withheld: 1 changed.",
      "1 PSC statement: 1 added.",
      "3 PSC items: 3 removed.",
    ]);
    expect(pscChangeLines(undefined)).toEqual([]);
  });

  it("is news without a snapshot difference, and has its own chip", () => {
    expect(entryHeadline(entry({}))).toBe("EASY POWER: Companies House PSC register changed");
    expect(tierChip("psc")).toEqual({ label: "PSC filing", tone: "accent" });
  });

  it("explains a stream gap as a catch-up of every watched UK company", () => {
    const gap = { ...entry({ reason: "register_gap", register: "companies_house", before: "2026-10-19T09:00:00Z" }), tier: "catch_up" as const };
    expect(triggerSentence(gap)).toBe(
      "The Companies House PSC stream was rejoined live at 19 Oct 2026, 09:00 UTC, so filings before that were not seen; every watched UK company was re-checked.",
    );
  });

  it("says on the watch row what follows its register, or why nothing does (Q5)", () => {
    expect(registerTierLine({ followed: true, register: "companies_house", reason: null, words: "Companies House PSC stream, live" })).toBe(
      "Register changes: followed (Companies House PSC stream, live).",
    );
    expect(
      registerTierLine({ followed: false, register: null, reason: "no_register_number", words: "GLEIF files no register number for this company" }),
    ).toBe("Register changes: not followed — GLEIF files no register number for this company.");
    expect(registerTierLine(undefined)).toBeNull();
  });

  it("names the stream in the tier line and keeps the never-polled sentence", () => {
    const s = tierSentence({
      gleif: { available: false, watermark: null, refresh_enabled: false, last_applied_at: null, last_delta: null, rows_applied: {}, record_count: null },
      opensanctions: { available: false, last_version: null, last_checked_at: null },
      psc: { available: true, connected: false, last_published_at: "2026-10-19T09:14:59", gap: false, matched: 1, queued: 1, last_match_at: null,
        gaps: [{ since: "2026-10-19T08:00:00Z", detected_at: "2026-10-19T08:00:01Z" }] },
      worker: { enabled: true, interval_s: 300 },
    });
    expect(s).toContain("Companies House: the register's own PSC stream is read as it publishes (not connected just now), last at 19 Oct 2026, 09:14 UTC");
    expect(s).toContain("counts only, never a name");
    expect(s).toContain("On 19 Oct 2026 the stream was rejoined live");
    expect(s).toContain("No other national register is polled");
  });
});

describe("register tier entries (BODACC)", () => {
  const entry = (trigger: Record<string, unknown>) =>
    ({
      id: 7, lei: "969500EXAMPLE0000001", legal_name: "EMEIS", created_at: "2026-11-12T12:00:00Z",
      tier: "register" as const, trigger: { register: "bodacc", ...trigger }, changes: [], checked: [], degraded: [],
    }) as WatchEntry;

  it("names BODACC, the day and the SIREN", () => {
    const sentence = triggerSentence(entry({ code: "401251566", cuts: ["2026-11-10"], changes: { notices: [{}] } }));
    expect(sentence).toContain("BODACC, France's official bulletin, published 1 notice about this company on 10 Nov 2026");
    expect(sentence).toContain("401251566");
    expect(entryHeadline(entry({}))).toBe("EMEIS: notice published in BODACC");
  });

  it("words each notice with its judgment date and a company buyer", () => {
    expect(
      registerTriggerLines({
        register: "bodacc",
        changes: {
          notices: [
            { id: "A1", label: "Judicial liquidation opened", published: "2026-11-10", effective: "2026-11-05" },
            { id: "A2", label: "Business sold", published: "2026-11-10", effective: null, counterparty: "ROGANDCO (SIREN 552100554)" },
          ],
        },
      } as WatchEntry["trigger"]),
    ).toEqual([
      "Judicial liquidation opened (judgment of 5 Nov 2026; published in BODACC 10 Nov 2026).",
      "Business sold (published in BODACC 10 Nov 2026) — buyer: ROGANDCO (SIREN 552100554).",
    ]);
  });
});

describe("register tier entries (Japan)", () => {
  const entry = (trigger: Record<string, unknown>) =>
    ({
      id: 8, lei: "353800EXAMPLE0000001", legal_name: "アンリツ株式会社", created_at: "2026-12-02T12:00:00Z",
      tier: "register" as const, trigger: { register: "nta_japan", ...trigger }, changes: [], checked: [], degraded: [],
    }) as WatchEntry;

  it("names the National Tax Agency, the day and the corporate number", () => {
    const sentence = triggerSentence(entry({ code: "6020001008662", cuts: ["2026-11-30"], changes: { processes: [{}] } }));
    expect(sentence).toContain("National Tax Agency");
    expect(sentence).toContain("6020001008662");
    expect(entryHeadline(entry({}))).toBe("アンリツ株式会社: Japanese register record changed");
  });

  it("words each change as the History tab does, with its date and successor", () => {
    expect(
      registerTriggerLines({
        register: "nta_japan",
        changes: {
          processes: [
            { process: "11", label: "Name changed (商号又は名称の変更)", value: "新名株式会社", day: "2026-11-28", basis: "registered" },
            { process: "21", label: "Registration record closed", value: null, day: "2026-11-20", basis: "registered", successor: "8080001019620" },
            { process: "99", label: "Corporate number withdrawn (削除)", value: null, day: "2026-12-01", basis: "recorded" },
          ],
        },
      } as WatchEntry["trigger"]),
    ).toEqual([
      "Name changed (商号又は名称の変更): 新名株式会社, as registered on 28 Nov 2026.",
      "Registration record closed, as registered on 20 Nov 2026; successor corporate number 8080001019620.",
      "Corporate number withdrawn (削除), recorded by the National Tax Agency on 1 Dec 2026.",
    ]);
  });
});
