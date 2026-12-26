"""The verdict — at most two deterministic sentences stating what was found.

Phase 122. The results page opens with the subject and then a single
sentence saying what the check turned up, before any evidence, any source
card, and before the AI summary. This module writes that sentence.

**It is a template, not a model call.** Everything it needs already exists
as structured data by the time the pipeline yields ``risk_signals``: the
code, the kind and the evidence of every signal. Rendering it here rather
than in the frontend means the page, the PDF, the share card and the API
cannot disagree about what the check said — and it costs nothing, works
offline, and renders identically on every load. The AI summary
(``narrative/``) is unchanged and still sits further down the page; it
explains, this states.

Two rules constrain every clause below, and they are the whole point:

1. **It says what the records contain, never what to conclude.** "Sanctions
   findings on the company itself" is a fact about the data. "High risk" is
   a judgement, and the judgement is the analyst's.
2. **It never implies completeness.** A verdict that quietly read as "all
   clear" because three screens timed out would be the exact failure the
   degraded notice exists to prevent, so ``build_verdict`` takes the degraded
   list and says so whenever anything failed to run, beside a finding too:
   "The records show X" is true whatever else failed, but a reader who is
   given only the sentence (an agent, a share card) takes X for all there is
   (Rio Tinto, 22 Dec 2026).
"""

from __future__ import annotations

import re

from typing import Any

from . import pep_wording, trade_risk
from .risk import INCLUDING_ENDED

# Signal codes, grouped by the clause they contribute to. Kept as literal
# strings rather than imported from ``risk`` so that adding a code there
# without deciding how it should read here is a visible omission (the code
# simply does not appear in the sentence) rather than a crash or a
# half-sentence.

_SUBJECT_SANCTIONS = ("SANCTIONED", "SANCTIONS_CONTROLLED", "SANCTIONED_SECURITY")
_RELATED_SANCTIONS = (
    "RELATED_SANCTIONED",
    "RELATED_SANCTIONS_CONTROLLED",
    "RELATED_SANCTIONS_LINKED",
)
_SANCTIONS_LINKED = ("SANCTIONS_LINKED",)
#: Phase 342 — the computed 50% rule. The risk code only; the context
#: variant (``_POSSIBLE``) never reaches the sentence. Read straight after the
#: company's own listings: it is arithmetic on its owners' listings, stated as
#: what the records show, never as "the company is sanctioned".
_SANCTIONS_OWNERSHIP = ("SANCTIONS_OWNERSHIP_TEST",)
#: Counter-sanctions are a designation by the *target* of mainstream sanctions
#: (Phase 105: ``sanction.counter``, slate chip, severity 2). They are kept
#: out of every sanctions clause on purpose: "records linking it to sanctioned
#: parties" was, until Phase 153, the headline Shell plc carried on the
#: strength of a name-only match against Russia's list of US citizens — the
#: exact misreading the counter-sanctions split exists to prevent. They get a
#: clause of their own, read last, that names what the record is.
_COUNTER_SANCTIONS = ("COUNTER_SANCTIONED", "RELATED_COUNTER_SANCTIONED")
_SUBJECT_EXPORT = ("EXPORT_CONTROLLED", "EXPORT_CONTROL_LINKED")
_RELATED_EXPORT = ("RELATED_EXPORT_CONTROLLED", "RELATED_EXPORT_CONTROL_LINKED")
#: OpenSanctions' ``export.risk`` ("Trade risk") is not an export-control
#: listing, so it is never read as one: until 23 Dec 2026 it shared the two
#: clauses above, and Volkswagen, Glencore and SEB opened "export-control
#: findings on the company itself" over a campaign group's register of
#: companies said to do business with Iran. Lists like that one are context
#: since 24 Dec 2026 and never read here; a government's list, or a tag whose
#: list the record does not show, has clauses of its own, which
#: name the list and its publisher (``_trade_risk_source``) and are read after
#: every listing and PEP clause, so it never crowds a firmer finding out.
_SUBJECT_TRADE_RISK = ("EXPORT_RISK",)
_RELATED_TRADE_RISK = ("RELATED_EXPORT_RISK",)
#: OpenSanctions' ``debarment`` topic covers exclusion lists of several kinds,
#: so the clause is worded from the kinds behind it (``_debarment_words``).
#: Until 23 Dec 2026 every one read "procurement debarment findings", Glencore's
#: over an investor's coal exclusion, which is now context and never read here.
_DEBARMENT = ("DEBARMENT", "RELATED_DEBARMENT")
_DEBARMENT_WORDS = {
    "public_contracts": "procurement debarment",
    "development_bank": "development bank debarment",
    "health_programme": "health programme exclusion",
}
#: A crime topic on the company's own OpenSanctions record, matched on its
#: LEI. The regulatory action and warning codes are context and never reach
#: the sentence. Stated as what the record is tagged, never as a conviction.
_CRIME_RECORD = ("CRIME_RECORD",)
_PEP = ("PEP", "RELATED_PEP")
#: The PEP clause when every signal behind it is about a relative or close
#: associate (``pep_wording``): nobody the records name is a PEP then.
_PEP_ASSOCIATE_CLAUSE = (
    "a relative or close associate of a politically exposed person among the parties named",
    "a possible relative or close associate of a politically exposed person among the "
    "parties named",
)
_JURISDICTION = ("FATF_BLACK_LIST", "FATF_GREY_LIST", "EU_HIGH_RISK_THIRD_COUNTRY")
#: Phase 319 — Annex I of the EU tax list. A clause of its own, never folded
#: into the watch-list clause above: that one stands for the AML lists, and a
#: tax-governance listing carries no AML obligation. Read after the AML
#: clause and after state ownership, so it only reaches the two-clause
#: sentence when little else did.
_TAX_LIST = ("EU_TAX_NON_COOPERATIVE",)
_LEAKS = ("OFFSHORE_LEAKS",)
_OPACITY = ("OPAQUE_OWNERSHIP", "NOMINEE", "TRUST_OR_ARRANGEMENT", "POSSIBLE_OBFUSCATION")
_STATE = ("STATE_CONTROLLED",)

#: Risk-kind codes whose whole contribution is the structure clause. They are
#: real signals, so the sentence must never say "no risk signals surfaced"
#: when one has fired — but they describe the shape of the company rather
#: than an adverse finding, so they get no risk clause of their own.
_STRUCTURE_CODES = frozenset({"COMPLEX_OWNERSHIP_LAYERS", "GLEIF_REPORTING_EXCEPTION"})

#: Risk clauses, in the order they are read. A sentence takes at most the
#: first two: three findings in one line stops being a sentence and starts
#: being a list, and the Risk signals section carries the full set.
#:
#: The third element is the clause's *possible* form (Phase 247), used when
#: every signal behind it is medium confidence or lower. Only the clauses
#: built on name matches have one (Stephen, 25 Sept 2026): a PEP, a related
#: party's listing, an offshore-leaks node, a debarment or counter-sanctions
#: record reached by name. There the confidence is about *identity* — is this
#: the same person — and "The records show a politically exposed person"
#: over nothing but "Possible name match only" chips asserted the identity
#: every chip declined to. State ownership, a watch-list jurisdiction and the
#: shape of the ownership are read off the company's own records; their
#: confidence is about something else, and they keep one wording.
_RISK_CLAUSES: tuple[tuple[tuple[str, ...], str, str | None], ...] = (
    (
        _SUBJECT_SANCTIONS,
        "sanctions findings on the company itself",
        "possible sanctions findings on the company itself",
    ),
    (
        _SANCTIONS_OWNERSHIP,
        "designated parties holding enough of it to meet a sanctions ownership test",
        None,
    ),
    (
        _SUBJECT_EXPORT,
        "export-control findings on the company itself",
        "possible export-control findings on the company itself",
    ),
    (
        _CRIME_RECORD,
        "a record on the company itself tagged with a crime topic",
        None,
    ),
    (
        _DEBARMENT,
        "{} findings",
        "possible {} findings",
    ),
    (
        _RELATED_SANCTIONS,
        "sanctions findings on parties connected to it",
        "possible sanctions findings on parties connected to it",
    ),
    (
        _RELATED_EXPORT,
        "export-control findings on parties connected to it",
        "possible export-control findings on parties connected to it",
    ),
    (_SANCTIONS_LINKED, "records linking it to sanctioned parties", None),
    (
        _PEP,
        "a politically exposed person among the parties named",
        "a possible politically exposed person among the parties named",
    ),
    (
        _SUBJECT_TRADE_RISK,
        "a trade-risk listing on the company itself",
        "a possible trade-risk listing on the company itself",
    ),
    (
        _RELATED_TRADE_RISK,
        "trade-risk listings on parties connected to it",
        "possible trade-risk listings on parties connected to it",
    ),
    (_JURISDICTION, "a jurisdiction on an international watch list", None),
    (
        _LEAKS,
        "an appearance in offshore-leaks data",
        "a possible appearance in offshore-leaks data",
    ),
    (_OPACITY, "ownership recorded in a form that obscures who benefits", None),
    (_STATE, "control of the company by a state or state body", None),
    (_TAX_LIST, "a jurisdiction on the EU's tax non-cooperation list", None),
    (
        _COUNTER_SANCTIONS,
        "a counter-sanctions designation by a non-mainstream authority",
        "a possible counter-sanctions designation by a non-mainstream authority",
    ),
)

#: Clauses about the company itself. Its listings are read by LEI, where a
#: medium confidence is about the listing and not about identity, so these are
#: "possible" only when every signal behind them is a name match and nothing
#: more: a company looked up by register number, screened by name (Phase 290).
_SUBJECT_LISTINGS = (_SUBJECT_SANCTIONS, _SUBJECT_EXPORT, _SUBJECT_TRADE_RISK)

#: Confidences that make a name-match clause "possible".
_TENTATIVE = frozenset({"medium", "low"})

_MAX_RISK_CLAUSES = 2
#: Lists named in one trade-risk clause; the signals carry the rest.
_MAX_TRADE_RISK_LISTS = 2


def _codes(signals: list[dict[str, Any]], kind: str | None = None) -> set[str]:
    return {
        str(s.get("code"))
        for s in signals
        if s.get("code") and (kind is None or (s.get("kind") or "risk") == kind)
    }


def _all_tentative(signals: list[dict[str, Any]], codes: tuple[str, ...]) -> bool:
    """True when every risk signal behind a clause is medium or lower; for a
    clause about the company itself, when every one is a name match only."""
    behind = [
        s for s in signals
        if s.get("code") in codes and (s.get("kind") or "risk") == "risk"
    ]
    if codes in _SUBJECT_LISTINGS:
        return bool(behind) and all(
            (s.get("evidence") or {}).get("name_match_only") for s in behind
        )
    return bool(behind) and all(
        str(s.get("confidence") or "").lower() in _TENTATIVE for s in behind
    )


def _includes_ended(signal: dict[str, Any]) -> bool:
    """Did an ended relationship contribute to this signal? The signal says so
    itself (``risk._ended_evidence``); nothing is re-derived here."""
    return (signal.get("evidence") or {}).get("includes_ended_relationships") is True


def _all_include_ended(signals: list[dict[str, Any]], codes: tuple[str, ...]) -> bool:
    """True when every risk signal behind a clause counted an ended
    relationship. One that rests on current records alone supports the clause
    by itself, so the clause then needs no qualifier."""
    behind = [
        s for s in signals
        if s.get("code") in codes and (s.get("kind") or "risk") == "risk"
    ]
    return bool(behind) and all(_includes_ended(s) for s in behind)


def _pep_clause(
    signals: list[dict[str, Any]], phrase: str, possible: str | None
) -> tuple[str, str | None, list[dict[str, Any]]]:
    """The PEP clause's two wordings and the signals its confidence is read
    from. A PEP outranks an associate, and an associate's firm match never
    makes a possible PEP certain."""
    peps = [
        s for s in signals
        if s.get("code") in _PEP
        and (s.get("kind") or "risk") == "risk"
        and not pep_wording.about_associate(s)
    ]
    if peps:
        return phrase, possible, peps
    return (*_PEP_ASSOCIATE_CLAUSE, signals)


def _debarment_words(signals: list[dict[str, Any]]) -> str:
    """What the debarment clause calls its findings: the one kind behind them,
    else "exclusion-list", which is true of every kind."""
    kinds = {
        kind
        for s in signals
        if s.get("code") in _DEBARMENT and (s.get("kind") or "risk") == "risk"
        for kind in (s.get("evidence") or {}).get("debarment_kinds") or [None]
    }
    only = next(iter(kinds)) if len(kinds) == 1 else None
    return _DEBARMENT_WORDS.get(only or "", "exclusion-list")


def _trade_risk_source(signals: list[dict[str, Any]], codes: tuple[str, ...]) -> str | None:
    """The lists behind a trade-risk clause, with their publishers, or None
    when no signal names one (an OpenAleph match, a report saved before the
    lists were recorded). "including" when some signals name none, so the
    clause never says every listing is on the lists it names."""
    behind = [
        s for s in signals
        if s.get("code") in codes and (s.get("kind") or "risk") == "risk"
    ]
    found: dict[str, str] = {}
    unnamed = False
    for s in behind:
        lists = (s.get("evidence") or {}).get("trade_risk_lists") or []
        unnamed = unnamed or not lists
        for item in lists:
            found[str(item["dataset"])] = trade_risk.list_phrase(item)
    if not found:
        return None
    phrases = [found[k] for k in sorted(found)]
    text = "; ".join(phrases[:_MAX_TRADE_RISK_LISTS])
    more = len(phrases) - _MAX_TRADE_RISK_LISTS
    if more > 0:
        text += f"; and {more} more"
    return f"including the {text}" if unnamed else text


def _intermediate_layers(signals: list[dict[str, Any]]) -> tuple[int, bool] | None:
    """Intermediate corporate layers above the subject, from
    COMPLEX_OWNERSHIP_LAYERS' own evidence — the deepest if several — and
    whether that count includes ended relationships. Between two chains of the
    same depth, one that is as deep on current records alone wins, as it does
    inside the rule (``risk._layers_signal``).

    Read rather than recomputed: the rule already walked the graph, and a
    second implementation here would be free to disagree with the chip.

    Phase 272: the sentence now speaks of *intermediate* layers, as the chip
    does and as AMLA's final draft RTS does ("the number of intermediate
    layers between the customer and the beneficial owner"), so it no longer
    counts the subject. ``evidence.intermediate_layers`` is preferred;
    a signal from before Phase 272 (a saved report, a replayed run) carries
    only ``layers``, which includes the subject, so ``layers - 1`` is the
    same number.
    """
    best: tuple[int, bool] | None = None
    for s in signals:
        if s.get("code") != "COMPLEX_OWNERSHIP_LAYERS":
            continue
        ev = s.get("evidence") or {}
        n = ev.get("intermediate_layers")
        if not isinstance(n, int):
            layers = ev.get("layers")
            n = layers - 1 if isinstance(layers, int) else None
        if not isinstance(n, int) or n < 1:
            continue
        ended = _includes_ended(s)
        if best is None or n > best[0] or (n == best[0] and best[1] and not ended):
            best = (n, ended)
    return best


def _structure_sentence(signals: list[dict[str, Any]]) -> str | None:
    """The shape of the company, as a sentence of its own. Never a finding.

    Phase 245: this used to be a phrase hung off the risk clauses with
    "over" ("…, over no parent filed with GLEIF, under a permitted
    exception"), which made one sentence pivot twice. It is now a second
    sentence, so the finding is read first and the shape second.
    """
    all_codes = _codes(signals)

    layers = _intermediate_layers(signals)
    if layers:
        intermediate, ended = layers
        noun = "layer" if intermediate == 1 else "layers"
        qualifier = f", {INCLUDING_ENDED}" if ended else ""
        return (
            f"Its ownership chain has {intermediate} intermediate corporate "
            f"{noun}{qualifier}."
        )

    if "GLEIF_REPORTING_EXCEPTION" in all_codes:
        # A permitted reporting exception, not a failure to disclose.
        return _gleif_exception_sentence(signals)

    return None


_GLEIF_LEVELS = ("direct", "ultimate")


def _gleif_excepted_levels(
    signals: list[dict[str, Any]], code: str
) -> set[str] | None:
    """The parent levels ("direct", "ultimate") the ``code`` signals'
    ``evidence.exceptions[]`` cover, or None when no signal names a level
    (a hand-built signal, or a shape this module does not know)."""
    levels: set[str] = set()
    named = False
    for s in signals:
        if s.get("code") != code:
            continue
        for e in (s.get("evidence") or {}).get("exceptions") or []:
            if not isinstance(e, dict):
                continue
            rel = str(e.get("relationship") or "").lower()
            if rel in _GLEIF_LEVELS:
                levels.add(rel)
                named = True
    return levels if named else None


def _gleif_exception_sentence(signals: list[dict[str, Any]]) -> str:
    """Say which parent GLEIF has no record of — never more than that.

    The production check of 23 Nov 2026: EIDE SEAFOOD AS files a ``NO_LEI``
    exception for its *direct* parent and names an *ultimate* parent (EIDE
    FJORDBRUK HOLDING AS), and the verdict said "No parent is filed with
    GLEIF". Each level of GLEIF Level 2 carries either a relationship or an
    exception, so a level no exception covers — permitted here, or the
    withheld kind behind ``OPAQUE_OWNERSHIP`` — has a parent on file.
    """
    exempt = _gleif_excepted_levels(signals, "GLEIF_REPORTING_EXCEPTION")
    if exempt is None or exempt >= set(_GLEIF_LEVELS):
        return "No parent is filed with GLEIF, which the LEI reporting rules permit."
    level = "direct" if "direct" in exempt else "ultimate"
    other = "ultimate" if level == "direct" else "direct"
    sentence = f"GLEIF files no {level} parent, which the LEI reporting rules permit"
    withheld = _gleif_excepted_levels(signals, "OPAQUE_OWNERSHIP") or set()
    if other not in withheld:
        sentence += f"; it files an {other} parent" if other == "ultimate" else f"; it files a {other} parent"
    return sentence + "."


#: Related-party codes whose low, name-only matches are leads, not findings
#: (the findings-regression ticket, 17 Nov 2026 — Stephen chose "treat them
#: as leads"). The batched OpenSanctions /match returns near-miss candidates
#: the name score lets through at 0.88: Eli Lilly's "Anat Hakim" against
#: "Hakim Azat", Maersk's "Vincent Clerc" against "Vincent Clech" and
#: "Cédric Vincent". Each was capped at low as a name-only match and still
#: made the verdict assert a sanctions or PEP finding. They stay on the card.
_RELATED_LEAD_CODES = frozenset({
    "RELATED_PEP",
    "RELATED_SANCTIONED",
    "RELATED_SANCTIONS_CONTROLLED",
    "RELATED_SANCTIONS_LINKED",
    # The Glyn / Gwyn ticket (23 Nov 2026): the same related-party screen
    # raises these, from the same name match, at the same confidence.
    "RELATED_DEBARMENT",
    "RELATED_EXPORT_CONTROLLED",
    "RELATED_EXPORT_CONTROL_LINKED",
    "RELATED_EXPORT_RISK",
    "RELATED_COUNTER_SANCTIONED",
})

#: The word each lead family is named by, in the order the sentence names them.
_LEAD_FAMILY = (
    ("OFFSHORE_LEAKS", "offshore-leaks"),
    ("RELATED_PEP", "PEP"),
    ("RELATED_SANCTIONED", "sanctions"),
    ("RELATED_SANCTIONS_CONTROLLED", "sanctions"),
    ("RELATED_SANCTIONS_LINKED", "sanctions"),
    ("RELATED_EXPORT_CONTROLLED", "export-control"),
    ("RELATED_EXPORT_CONTROL_LINKED", "export-control"),
    ("RELATED_EXPORT_RISK", "trade-risk"),
    ("RELATED_DEBARMENT", "debarment"),
    ("RELATED_COUNTER_SANCTIONED", "counter-sanctions"),
)


def is_name_only_lead(signal: dict[str, Any]) -> bool:
    """A low-confidence, name-only match on a related PERSON: a lead to
    review, never a finding in the verdict.

    Phase 293 (Stephen, 6 Oct 2026) made this rule for offshore leaks. Phase
    282 caps a person match that nothing corroborates at ``low`` — ICIJ
    person nodes carry no birth date, so the jurisdiction is the only
    corroborator, and without it a match rests on spelling alone. A.P.
    Møller - Mærsk read "The records show a possible appearance in
    offshore-leaks data" on the strength of former chair Michael Pram
    Rasmussen against "MICHAEL RASMUSSEN"; the same shape is DMGT's
    adjudicated true match NICHOLAS PAUL RATCLIFFE → "NICHOLAS RATCLIFFE",
    so the match is kept rather than dropped — only its weight in the
    sentence changes.

    The findings-regression ticket (17 Nov 2026) applied the same rule to
    the related-party PEP and sanctions screens (``_RELATED_LEAD_CODES``): a
    ``low`` signal whose evidence says ``name_match_only`` and that no
    identifier joined. A medium or high match, a match on the company's own
    name and an identifier match keep driving the verdict. So does a company
    matched on its name alone, which is ``medium`` (24 Dec 2026), unless it is
    named only as an officer (``low``).
    """
    if (signal.get("kind") or "risk") != "risk":
        return False
    if str(signal.get("confidence") or "").lower() != "low":
        return False
    evidence = signal.get("evidence") or {}
    if evidence.get("subject"):
        return False
    code = signal.get("code")
    if code == "OFFSHORE_LEAKS":
        if evidence.get("kind") != "person":
            return False
        gate = evidence.get("jurisdiction_gate") or {}
        return gate.get("status") != "corroborated"
    if code in _RELATED_LEAD_CODES:
        return bool(evidence.get("name_match_only")) and not evidence.get(
            "identifier_match"
        )
    return False


def lead_party_keys(signals: list[dict[str, Any]]) -> list[str]:
    """Which related party each name-only lead is about, in input order: the
    key the verdict counts leads by ("on 3 related parties"), and so the key
    every surface counts them by (``opencheck.signal_tally``;
    ``lib/signalTally.ts`` mirrors it).

    Two leads are about one party when they share a statement of it, or the
    upstream record they matched: Shell's Roxburgh is filed by two sources
    under two spellings, and is one person. A record that matches two people
    (``record_also_matches``) joins nobody. With neither, the name screened is
    the key."""
    root: dict[str, str] = {}

    def find(x: str) -> str:
        while root.setdefault(x, x) != x:
            x = root[x]
        return x

    firsts: list[str] = []
    for i, signal in enumerate(signals):
        ev = signal.get("evidence") or {}
        ids = [ev.get("subject_statement_id"), *(ev.get("subject_statement_ids") or ())]
        keys = [f"statement:{x}" for x in ids if x]
        if not keys:
            keys = [f"name:{ev['search_name']}" if ev.get("search_name") else f"#{i}"]
        if ev.get("upstream_record_id") and not ev.get("record_also_matches"):
            keys.append(f"record:{ev['upstream_record_id']}")
        for k in keys[1:]:
            root[find(k)] = find(keys[0])
        firsts.append(keys[0])
    return [find(k) for k in firsts]


def _lead_sentence(leads: list[dict[str, Any]]) -> str | None:
    """"A possible name-only offshore-leaks match on one related party is
    listed for review." — said only where the verdict would otherwise claim
    nothing surfaced. Counted by party: one person against two records is
    one lead. Several families are named together ("PEP and sanctions")."""
    if not leads:
        return None
    parties = set(lead_party_keys(leads))
    codes = {s.get("code") for s in leads}
    families: list[str] = []
    for code, word in _LEAD_FAMILY:
        if code in codes and word not in families:
            families.append(word)
    family = " and ".join(families)
    if len(parties) == 1:
        return (
            f"A possible name-only {family} match on one related party "
            "is listed for review."
        )
    return (
        f"Possible name-only {family} matches on {len(parties)} related "
        "parties are listed for review."
    )


#: Bumped whenever the wording of ``build_verdict`` changes without the
#: facts behind it changing. The watchlist stores it beside each snapshot's
#: verdict and only reports a verdict change between snapshots written by the
#: same template — otherwise a deploy would make every watched company report
#: "verdict changed" on its next re-run. 1 = Phases 122–244 (one sentence),
#: 2 = Phase 245 (risk sentence, then structure sentence), 3 = Phase 247
#: ("possible" when every name-match signal behind a clause is medium or low),
#: 4 = Phase 272 ("has N intermediate corporate layers" instead of "is N+1
#: layers deep" — the same chain, counted without the subject), 5 = Phase
#: 293 (a low name-only offshore-leaks person match is a lead to review, not
#: a finding in the sentence), 6 = the Estonian REST deleted-companies ticket
#: (a register that records the company as ended opens the verdict: "Deleted
#: on 10 January 2017, according to the Estonian e-Business Register …"),
#: 8 = the findings-regression ticket (low name-only PEP and sanctions
#: matches on a related person are leads too, and the lead sentence names
#: the family), 9 = the "No parent is filed" ticket (23 Nov 2026: a GLEIF
#: reporting exception for one parent level says which level, and that GLEIF
#: files the other), 10 = the Glyn / Gwyn ticket (low name-only related-party
#: debarment, export-control and counter-sanctions matches are leads too),
#: 11 = the ended-owner ticket (22 Dec 2026: the layer count, and a clause
#: whose every signal counted an ended relationship, say "including ended
#: relationships", as the signal's own summary does),
#: 12 = the incomplete-screen ticket (22 Dec 2026: a verdict that states a
#: finding also says when a check did not run or answered only in part),
#: 13 = the trade-risk ticket (23 Dec 2026: OpenSanctions' trade-risk tag has
#: its own clause, naming the list and its publisher, and is never called an
#: export-control finding),
#: 14 = the Ahrens / Åhrén ticket (23 Dec 2026: a person match whose name
#: differs from the record's is a lead whatever birth year or nationality they
#: share, and so are two people matched to one record),
#: 15 = the company-name ticket (24 Dec 2026: a company matched on its name
#: alone, with no identifier or country in common, is at most medium, so a
#: clause that rests on such matches says "possible"; the clauses about the
#: company itself have that form too),
#: 16 = the Glencore ticket (23 Dec 2026: the debarment clause names the kind
#: of exclusion, and an investor's exclusion is context, so it is not read),
#: 17 = campaign lists are context (24 Dec 2026: a trade-risk tag from a
#: campaign or research group's list is not read),
#: 18 = the PEP-wording ticket (24 Dec 2026: a PEP's relative or close
#: associate is called that, never a PEP),
#: 19 = the state-shareholder ticket (24 Dec 2026: the state clause names
#: control, since only STATE_CONTROLLED reaches it; a minority or unstated
#: state holding is context and never enters the sentence).
VERDICT_TEMPLATE = 19


def _human_day(iso: str | None) -> str | None:
    from .findings import human_date  # local: findings imports widely

    return human_date(iso) if iso else None


def _ended_word(raw: str) -> str:
    """The register's own word for an ended company: "Deleted" (Estonia),
    "Amalgamated" (Corporations Canada: the company continues inside the
    amalgamated corporation, which "dissolved" misstates), else
    "Dissolved". ``raw`` is lower-cased; an ``inactive - `` prefix is read
    through. Mirrored by ``statusWord`` in ``frontend/src/lib/subjectProfile.ts``."""
    text = re.sub(r"^inactive\s*-\s*", "", raw.strip())
    if text.startswith("deleted"):
        return "Deleted"
    if text.startswith("amalgamated"):
        return "Amalgamated"
    return "Dissolved"


def status_sentence(register_status: dict[str, Any] | None) -> str | None:
    """The opening sentence for a company a register records as ended, or
    ``None`` (Stephen, 17 Oct 2026: a deleted company says so in the
    verdict). It states the register's record, never a conclusion: the
    register's own word where it says "deleted" (Estonia), "dissolved"
    otherwise — the status chip's word — dated where the record dates it.
    Only ``terminal`` speaks: a liquidation under way, a declared GLEIF
    status and a live company say nothing here (the chip carries them)."""
    if not register_status or register_status.get("liveness") != "terminal":
        return None
    from .bods.statements import SOURCE_NAMES

    source_id = str(register_status.get("source_id") or "")
    source = SOURCE_NAMES.get(source_id) or "its register"
    raw = str(register_status.get("raw") or "").strip().lower()
    word = _ended_word(raw)
    day = _human_day(register_status.get("since"))
    return f"{word}" + (f" on {day}" if day else "") + f", according to {source}."


def build_verdict(
    signals: list[dict[str, Any]],
    degraded: list[dict[str, Any]] | None = None,
    *,
    legal_name: str | None = None,
    register_status: dict[str, Any] | None = None,
) -> str | None:
    """What was found, then the company's shape, in two short sentences, then
    one more when a check did not fully run.

    Phase 293: where the first sentence would say nothing surfaced but a low
    name-only offshore-leaks person match is on the card, one more short
    sentence names it as a lead to review (``is_name_only_lead``).

    ``signals`` is the merged signal list exactly as it crosses the wire
    (dicts from ``RiskSignal.to_dict``), ``degraded`` the ``DegradedSource``
    dicts from the same event. Returns ``None`` when there is nothing
    truthful to say — the caller renders no sentence rather than a hollow
    one.

    Risk first, structure second (Phase 245). The first sentence says what
    the records show — or that nothing surfaced, qualified by any check that
    did not run; the second, when there is one, says how the company is put
    together. A verdict that states a finding carries the same qualification
    as a last sentence of its own. Neither pivots on a preposition: "X, over Y, under Z" read as
    one clause qualifying the next, which is not what it meant.

    The subject is deliberately unnamed in most sentences ("the company
    itself"): the name is the ``h1`` directly above it, and repeating it
    reads as filler.

    ``register_status`` is the subject profile's (``subject_profile``):
    when a register records the company as ended, that sentence comes first
    (``status_sentence``) — a deleted company read as "no risk signals
    surfaced" alone would read as a live one.
    """
    ended = status_sentence(register_status)
    found = _build_verdict(signals or [], degraded or [])
    return _join(ended, found)


def _build_verdict(signals: list[dict[str, Any]], degraded: list[dict[str, Any]]) -> str | None:

    # Phase 293: low name-only person matches (offshore leaks; since the
    # findings-regression ticket also PEP and sanctions) are leads, read
    # out of the sentence and named after it only where it would otherwise
    # say nothing surfaced (``is_name_only_lead``).
    leads = [s for s in signals if is_name_only_lead(s)]
    if leads:
        signals = [s for s in signals if not is_name_only_lead(s)]
    lead = _lead_sentence(leads)

    risk_codes = _codes(signals, kind="risk")

    clauses: list[str] = []
    named_source: str | None = None
    for codes, phrase, possible in _RISK_CLAUSES:
        if risk_codes.intersection(codes):
            behind = signals
            if codes == _PEP:
                phrase, possible, behind = _pep_clause(signals, phrase, possible)
            clause = possible if possible and _all_tentative(behind, codes) else phrase
            if codes == _DEBARMENT:
                clause = clause.format(_debarment_words(signals))
            if _all_include_ended(behind, codes):
                clause += f" ({INCLUDING_ENDED})"
            if codes in (_SUBJECT_TRADE_RISK, _RELATED_TRADE_RISK):
                source = _trade_risk_source(signals, codes)
                if source:
                    clause += " (the same list)" if source == named_source else f" ({source})"
                    named_source = source
            clauses.append(clause)
        if len(clauses) == _MAX_RISK_CLAUSES:
            break

    structure = _structure_sentence(signals)

    if clauses:
        head = clauses[0] if len(clauses) == 1 else f"{clauses[0]} and {clauses[1]}"
        # The gap is said beside a finding too: an incomplete screen may have
        # missed a second one.
        return _join(f"The records show {head}.", structure, _gap_sentence(degraded))

    matched = {c for codes, _, _ in _RISK_CLAUSES for c in codes}
    unhandled = risk_codes - matched - _STRUCTURE_CODES

    if unhandled and not structure:
        # A code was added to risk.py without deciding how it should read
        # here. Saying "no risk signals surfaced" would be false, so the
        # sentence says nothing of the finding; the chips below still carry it.
        return _gap_sentence(degraded)

    if structure and risk_codes:
        # The only risk-kind signals are structural (a deep chain): they are
        # real signals, so "no risk signals surfaced" would be false. The
        # structure sentence is the whole finding.
        first = None
    elif degraded:
        first = f"No risk signals surfaced, but {_incomplete_phrase(degraded)}."
    else:
        first = "No risk signals surfaced across the sources that answered."

    if first is None:
        return _join(structure, lead, _gap_sentence(degraded))
    return _join(first, lead, structure)


def _gap_sentence(degraded: list[dict[str, Any]]) -> str | None:
    """``_incomplete_phrase`` as a sentence of its own, or None."""
    if not degraded:
        return None
    gap = _incomplete_phrase(degraded)
    return f"{gap[0].upper()}{gap[1:]}."


def _join(*sentences: str | None) -> str | None:
    kept = [s for s in sentences if s]
    return " ".join(kept) if kept else None


#: Adapters record this when the SOURCE itself did not answer, as opposed to a
#: derived screen that could not run (see ``opencheck.degradation``).
_SOURCE_FETCH = "source_fetch"
#: Phase 241: a source that returned a record and failed while it was read.
_SOURCE_READ = "source_read"
#: Phase 279: ``risk.DEGRADED_TRUNCATED`` — a screen's related-party limit.
_TRUNCATED = "truncated"


def _incomplete_phrase(degraded: list[dict[str, Any]]) -> str:
    """Say which kind of gap this was — they are not the same claim.

    A screen that did not run undermines a clean result: an empty sanctions or
    PEP screen that never executed is indistinguishable from a clean one, which
    is what "not a clean screen" warns about. A *source* that did not answer is
    a coverage gap, not a screening gap — the Lithuanian register being
    unreachable says nothing about whether anyone was screened. Phrasing both
    the same way over-claims on one and under-explains the other.
    """
    all_screens = [
        d for d in degraded if d.get("check") not in (_SOURCE_FETCH, _SOURCE_READ)
    ]
    # Phase 279: a screen that ran but read only the highest-ranked related
    # parties is a third claim again — it did run, so "did not run" would be
    # false, and "not a clean screen" holds only for the parties left out.
    capped = [d for d in all_screens if d.get("reason") == _TRUNCATED]
    screens = [d for d in all_screens if d.get("reason") != _TRUNCATED]
    sources = [d for d in degraded if d.get("check") == _SOURCE_FETCH]
    partial = [d for d in degraded if d.get("check") == _SOURCE_READ]

    parts: list[str] = []
    if screens:
        n = len({d.get("source_id") for d in screens if d.get("source_id")}) or len(screens)
        noun = "one check" if n == 1 else f"{n} checks"
        parts.append(f"{noun} did not run — an empty result there is not a clean screen")
    if capped:
        n = len({d.get("check") for d in capped if d.get("check")}) or len(capped)
        noun = "one check" if n == 1 else f"{n} checks"
        parts.append(f"{noun} answered only in part — not every related party was screened")
    if sources:
        n = len({d.get("source_id") for d in sources if d.get("source_id")}) or len(sources)
        noun = "one source" if n == 1 else f"{n} sources"
        verb = "did not answer" if n == 1 else "did not answer"
        parts.append(f"{noun} {verb}, so its records were not consulted")
    if partial:
        n = len({d.get("source_id") for d in partial if d.get("source_id")}) or len(partial)
        noun = "one source" if n == 1 else f"{n} sources"
        parts.append(f"{noun} answered only in part")
    return ", and ".join(parts)
