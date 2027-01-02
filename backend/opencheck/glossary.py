"""The OpenCheck glossary: each definition written once, here.

Why (the glossary ticket, 16 Dec 2026): the terms a reader or an agent most
often misreads are OpenCheck's own (a context signal, a degraded source, a
possible name match, integrated ownership), and their definitions had been
typed in six places: the MCP server instructions, three skills, the data
dictionary, ``okf/glossary.md``, ``/llms.txt`` and frontend copy. They had
already drifted: the results-reading skill called ownership layers, a trust
and state control "context" while the engine emits all three as ``risk``.

The rules:

* **A definition is written here, or read here from the code that already
  holds it.** Integrated ownership is ``integrated_ownership.METHOD_DESCRIPTION``,
  the disclosure values are ``disclosure.VALUE_WORDS``; neither is retyped.
  A definition is never copied *out* of this module by hand.
* **The copies are generated.** ``scripts/generate_okf.py`` writes
  ``okf/glossary.md`` and ``frontend/src/lib/glossary.json`` (the
  ``/glossary`` page) and its ``--check`` fails on drift. ``site_markdown``
  renders ``/glossary.md``, ``data_dictionary`` reads the two signal kinds,
  the MCP instructions and ``/llms.txt`` are built from :func:`rule`.
* **What cannot be generated is pinned.** ``tests/test_glossary.py`` checks
  that the signal table names every code the backend can emit with the kind
  the engine gives it, that each label is the results page's own
  (``RiskChip.tsx``), and that each reading rule appears word for word in the
  results-reading skill.
* **No term claims a review.** Stephen reviews each definition; until a
  review is recorded the OKF concept carries no ``verified`` (see
  ``docs/dev-notes/okf.md``, "The v0.2 fields").

A term's ``id`` is its anchor on the page (``/glossary#integrated-ownership``)
and must not change once published: people and agents link to it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from . import disclosure, integrated_ownership

REPO_URL = "https://github.com/StephenAbbott/opencheck"
SITE_PATH = "/glossary"
SITE_URL = "https://opencheck.world/glossary"


@dataclass(frozen=True)
class Authority:
    """Where a definition's authority lies: OpenCheck's code, or a body's page."""

    id: str
    title: str
    url: str
    author: str


def _code(id_: str, title: str, path: str) -> Authority:
    return Authority(id_, title, f"{REPO_URL}/blob/main/{path}", "team:opencheck")


#: Every authority a term or signal may cite. The ids are the footnote labels
#: in ``okf/glossary.md`` and the ``sources[].id`` of that concept.
AUTHORITIES: tuple[Authority, ...] = (
    _code("risk-signals", "OpenCheck risk signals: the codes and their rules", "docs/risk-signals.md"),
    _code("signal-tally", "How OpenCheck counts signals (opencheck.signal_tally)", "backend/opencheck/signal_tally.py"),
    _code("degradation", "Sources that did not answer (opencheck.degradation)", "backend/opencheck/degradation.py"),
    _code("coverage", "Which sources applied to a lookup (opencheck.coverage)", "backend/opencheck/coverage.py"),
    _code("disclosure", "What each source says about owners (docs/disclosure-status.md)", "docs/disclosure-status.md"),
    Authority("knowability", "What can be known, by country", "https://opencheck.world/knowability", "team:opencheck"),
    _code(
        "integrated-ownership",
        "Integrated ownership along the path (opencheck.integrated_ownership)",
        "backend/opencheck/integrated_ownership.py",
    ),
    _code("consistency", "Records compared (opencheck.consistency)", "backend/opencheck/consistency.py"),
    _code("discrepancy-note", "The discrepancy note (opencheck.discrepancy_note)", "backend/opencheck/discrepancy_note.py"),
    _code("dates", "Dates in OpenCheck (docs/dates.md)", "docs/dates.md"),
    _code("data-dictionary", "The OpenCheck output data dictionary", "docs/data-dictionary.md"),
    _code("check-modes", "The check modes (frontend/src/lib/checkMode.ts)", "frontend/src/lib/checkMode.ts"),
    _code("saved-reports", "Saved reports (opencheck.saved_reports)", "backend/opencheck/saved_reports.py"),
    _code("nominees", "Nominee arrangements a register states (opencheck.bods.nominees)", "backend/opencheck/bods/nominees.py"),
    Authority(
        "bods",
        "Beneficial Ownership Data Standard v0.4",
        "https://standard.openownership.org/en/0.4.0/",
        "team:open-ownership",
    ),
    Authority(
        "bovs",
        "Beneficial Ownership Visualisation System",
        "https://www.openownership.org/en/publications/beneficial-ownership-visualisation-system/",
        "team:open-ownership",
    ),
    Authority(
        "fatf-glossary",
        "FATF Glossary",
        "https://www.fatf-gafi.org/en/pages/fatf-glossary.html",
        "team:fatf",
    ),
    Authority(
        "gleif-lei",
        "GLEIF: Introducing the Legal Entity Identifier",
        "https://www.gleif.org/en/about-lei/introducing-the-legal-entity-identifier-lei",
        "team:gleif",
    ),
    Authority(
        "gleif-level-2",
        "GLEIF Level 2 data: who owns whom",
        "https://www.gleif.org/en/lei-data/access-and-use-lei-data/level-2-data-who-owns-whom",
        "team:gleif",
    ),
    Authority(
        "gleif-ra-list",
        "GLEIF Registration Authorities List",
        "https://www.gleif.org/en/about-lei/code-lists/gleif-registration-authorities-list",
        "team:gleif",
    ),
    Authority(
        "uk-psc",
        "UK guidance: people with significant control",
        "https://www.gov.uk/guidance/people-with-significant-control-pscs",
        "team:uk-companies-house",
    ),
    Authority(
        "uk-roe",
        "UK guidance: register an overseas entity",
        "https://www.gov.uk/guidance/register-an-overseas-entity",
        "team:uk-companies-house",
    ),
    Authority(
        "eu-amld6",
        "Directive (EU) 2024/1640 (the sixth Anti-Money Laundering Directive)",
        "https://eur-lex.europa.eu/eli/dir/2024/1640/oj",
        "team:european-union",
    ),
)

_AUTHORITY_BY_ID = {a.id: a for a in AUTHORITIES}


@dataclass(frozen=True)
class Group:
    id: str
    title: str
    lead: str


#: The page's sections, in reading order: OpenCheck's own vocabulary first.
GROUPS: tuple[Group, ...] = (
    Group(
        "reading-a-result",
        "Reading a result",
        "OpenCheck's own words for what a check found, and for what it could not find.",
    ),
    Group(
        "dates-and-records",
        "Dates and records",
        "How a statement is dated and identified in the BODS v0.4 data OpenCheck writes.",
    ),
    Group(
        "beneficial-ownership",
        "Beneficial ownership terms",
        "The general vocabulary of beneficial ownership registers and due diligence.",
    ),
    Group(
        "identifiers-and-standards",
        "Identifiers and standards",
        "The identifier OpenCheck anchors on and the standards it writes.",
    ),
)

#: The signal table's own section, after the term groups.
SIGNALS_GROUP = Group(
    "signal-codes",
    "Signal codes",
    "Every code a check can return, with the label the results page gives it and its kind. "
    "The full rule behind each code is in the risk signals reference.",
)


@dataclass(frozen=True)
class Term:
    id: str
    term: str
    definition: str
    group: str
    authority: str
    see_also: tuple[str, ...] = ()
    #: The one-sentence reading rule an agent is given. Used word for word by
    #: the MCP instructions and ``/llms.txt``; pinned in the skill.
    rule: str | None = None
    #: Field or code names the term goes by in the output.
    names: tuple[str, ...] = ()


KIND_RISK = (
    "An adverse finding about the company or a party related to it, counted in "
    '"N risk signals".'
)
KIND_CONTEXT = (
    "A structural observation worth showing, never counted as a finding."
)


def _disclosure_values() -> str:
    return ", ".join(disclosure.VALUE_WORDS[v] for v in disclosure.VALUES)


TERMS: tuple[Term, ...] = (
    # ---- Reading a result -------------------------------------------------
    Term(
        "risk-signal",
        "Risk signal",
        "A signal with `kind: risk`. " + KIND_RISK + " Each one states its code, a "
        "confidence (high, medium or low), a one-sentence summary and the evidence "
        "behind it. It is a factor to weigh, not a suspicion, and does not by "
        "itself establish one. OpenCheck does not score or rank companies.",
        "reading-a-result",
        "risk-signals",
        see_also=("context-signal", "signal-count", "signal-codes"),
        rule="A risk signal is a factor to weigh, not a suspicion of wrongdoing.",
        names=("risk_signals[]", "kind: risk"),
    ),
    Term(
        "context-signal",
        "Context signal",
        "A signal with `kind: context`. " + KIND_CONTEXT + " Examples: an owner "
        "registered outside the EU and EEA, a permitted GLEIF reporting exception, "
        "the records-compared note.",
        "reading-a-result",
        "risk-signals",
        see_also=("risk-signal", "signal-codes"),
        rule="Every signal carries kind: risk or context; context is never a finding.",
        names=("kind: context",),
    ),
    Term(
        "signal-count",
        "Signal count",
        "How many signals a check found, counted one way on every surface: risk "
        "findings are the distinct codes of risk signals that are not name-only "
        "leads; possible name matches are counted by party and listed for "
        "review; context is the distinct codes of context signals.",
        "reading-a-result",
        "signal-tally",
        see_also=("possible-name-match",),
        names=("counts.risk_signals", "counts.context_signals"),
    ),
    Term(
        "possible-name-match",
        "Possible name match",
        "A match between a related party, or the company itself, and a sanctions, "
        "PEP, debarment or leaks record where nothing but the name agrees: no "
        "identifier, birth date, nationality or country in common. However close "
        "the names are, it is a lead to review. It is never in the headline, never "
        "counted as a risk finding and never asserted as the same person or company.",
        "reading-a-result",
        "signal-tally",
        see_also=("signal-count", "related-party"),
        rule='A "possible name match" is evidence to weigh, not an identity.',
    ),
    Term(
        "degraded-source",
        "Degraded source",
        "A source or screen that did not fully run: it failed, timed out, was rate "
        "limited or answered only in part. Each entry names the source, the check "
        "it was running and the reason. A check with any degraded source is "
        "incomplete for what that source would have covered.",
        "reading-a-result",
        "degradation",
        see_also=("coverage",),
        rule=(
            "degraded_sources names sources that did not answer: a screen with any "
            "is incomplete, never clean."
        ),
        names=("degraded_sources[]",),
    ),
    Term(
        "coverage",
        "Coverage",
        "Which of the sources that apply to a company answered. A source is counted "
        "as with data (it returned a record), no record (it answered that it holds "
        "nothing on the company) or did not answer (it failed). No record is an "
        "answer; did not answer is not.",
        "reading-a-result",
        "coverage",
        see_also=("degraded-source", "knowability"),
        names=("coverage",),
    ),
    Term(
        "disclosure-status",
        "Disclosure status",
        "What each source says about the company's owners, in a fixed set of "
        f"values: {_disclosure_values()}. It describes and never judges: exempt (a "
        "listed company) and not public (a closed register) are different from none.",
        "reading-a-result",
        "disclosure",
        see_also=("knowability", "coverage"),
        names=("disclosure_status",),
    ),
    Term(
        "knowability",
        "Knowability",
        "What a country's registers publish about owners, who may see it, and which "
        "OpenCheck sources read it, stated as dated facts. It separates a register "
        "that does not publish owners from one OpenCheck does not read, so that "
        "\"no owner found\" is not mistaken for a finding.",
        "reading-a-result",
        "knowability",
        see_also=("disclosure-status", "legitimate-interest"),
        names=("opencheck_knowability",),
    ),
    Term(
        "integrated-ownership",
        "Integrated ownership",
        integrated_ownership.METHOD_DESCRIPTION,
        "reading-a-result",
        "integrated-ownership",
        see_also=("accounting-consolidation", "ended-relationship"),
        rule=(
            "Integrated ownership figures are per source and are never added "
            "across sources."
        ),
        names=("integrated_ownership",),
    ),
    Term(
        "accounting-consolidation",
        "Accounting consolidation",
        "The relationship GLEIF Level 2 records: which parent consolidates a "
        "company in its financial statements. It is not a shareholding and carries "
        "no percentage, so OpenCheck says \"consolidated by\", never \"owned by\", "
        "and leaves these links out of ownership figures.",
        "reading-a-result",
        "gleif-level-2",
        see_also=("integrated-ownership", "gleif"),
        rule="GLEIF Level 2 is accounting consolidation, not ownership.",
    ),
    Term(
        "records-compared",
        "Records compared",
        "The one note OpenCheck makes when two or more sources describe the same "
        "company: the fields on which independent sources agree, and each "
        "disagreement with both values. A context signal, never a finding.",
        "reading-a-result",
        "consistency",
        see_also=("discrepancy-note", "context-signal"),
        names=("RECORD_CONSISTENCY",),
    ),
    Term(
        "discrepancy-note",
        "Discrepancy note",
        "A drafted note that hands a disagreement between two sources back to the "
        "register that holds the record, naming both values and where each was "
        "read. OpenCheck drafts it; the reader decides whether to send it.",
        "reading-a-result",
        "discrepancy-note",
        see_also=("records-compared",),
        names=("opencheck_discrepancy_note",),
    ),
    Term(
        "subject",
        "Subject",
        "The company a check is about. Owners and controllers sit above it on the "
        "ownership path; subsidiaries sit below it and are reported separately.",
        "reading-a-result",
        "data-dictionary",
        see_also=("related-party", "declaration-subject"),
    ),
    Term(
        "related-party",
        "Related party",
        "A person or entity the sources connect to the subject as an owner, "
        "controller or officer. A former related party held a role or stake that "
        "has ended.",
        "reading-a-result",
        "data-dictionary",
        see_also=("subject", "ended-relationship"),
    ),
    Term(
        "check-mode",
        "Check mode",
        "The view of a report. QuickCheck: identity, owners, controllers and risk "
        "signals. FullCheck: the ownership network, grown one layer at a time. "
        "BackgroundCheck: the people around the company, screened. Subsidiaries, "
        "History and Climate & ESG are topic tabs on the same report.",
        "reading-a-result",
        "check-modes",
    ),
    Term(
        "saved-report",
        "Saved report",
        "OpenCheck's own stored copy of one check, at a link, with a SHA-256 the "
        "reader can verify. It replays what the sources said on the day it ran.",
        "reading-a-result",
        "saved-reports",
        names=("opencheck_save_report",),
    ),
    # ---- Dates and records ------------------------------------------------
    Term(
        "statement-date",
        "Statement date",
        "The date a statement's content was true according to its source: the "
        "source's own date for the claim where it gives one, else the date of the "
        "source's file or extract. It is the source's clock, not OpenCheck's.",
        "dates-and-records",
        "dates",
        see_also=("retrieved-at",),
        names=("statementDate",),
    ),
    Term(
        "retrieved-at",
        "Retrieved at",
        "When OpenCheck read the record from the source: the live request, or the "
        "download or build time of a bulk file. It is OpenCheck's clock and says "
        "nothing about when the claim became true.",
        "dates-and-records",
        "dates",
        see_also=("statement-date",),
        names=("source.retrievedAt",),
    ),
    Term(
        "ended-relationship",
        "Ended relationship",
        "An ownership or control relationship whose every interest has an end date "
        "that has passed. It is kept and marked closed, never dropped, and it is "
        "left out of current ownership figures.",
        "dates-and-records",
        "dates",
        see_also=("undated-relationship",),
    ),
    Term(
        "undated-relationship",
        "Undated relationship",
        "An ownership or control relationship that no source dates: it is not "
        "closed and none of its interests has a start or end date. It is kept and "
        "labelled \"no date given\".",
        "dates-and-records",
        "dates",
        see_also=("ended-relationship",),
    ),
    Term(
        "declaration-subject",
        "Declaration subject",
        "In BODS v0.4, the record id of the subject of a beneficial ownership "
        "network, carried by every statement about that network. In OpenCheck each "
        "source's statements name that source's own record of the subject.",
        "dates-and-records",
        "bods",
        see_also=("statement-id-and-record-id", "subject"),
        names=("declarationSubject",),
    ),
    Term(
        "statement-id-and-record-id",
        "Statement id and record id",
        "A record id names the thing a statement is about (a company, a person, a "
        "relationship) and stays the same over time. A statement id names one "
        "version of what is said about it and changes when the content changes.",
        "dates-and-records",
        "bods",
        see_also=("declaration-subject",),
        names=("statementId", "recordId"),
    ),
    # ---- Beneficial ownership terms ---------------------------------------
    Term(
        "beneficial-owner",
        "Beneficial owner (BO)",
        "The natural person or persons who ultimately own or control a legal entity "
        "or arrangement, directly or through other entities. Each country's law sets "
        "its own test, often a holding of more than 25%.",
        "beneficial-ownership",
        "fatf-glossary",
        see_also=("ubo", "psc"),
    ),
    Term(
        "ubo",
        "Ultimate beneficial owner (UBO)",
        "Another name for a beneficial owner. \"Ultimate\" stresses that the owner "
        "is the natural person at the end of the chain, not a company along it. "
        "OpenCheck says beneficial owner.",
        "beneficial-ownership",
        "fatf-glossary",
        see_also=("beneficial-owner",),
    ),
    Term(
        "psc",
        "Person with significant control (PSC)",
        "The United Kingdom's term for a beneficial owner of a company, filed at "
        "Companies House: a person who holds more than 25% of the shares or voting "
        "rights, can appoint or remove a majority of the board, or otherwise has "
        "significant influence or control.",
        "beneficial-ownership",
        "uk-psc",
        see_also=("rle", "beneficial-owner"),
    ),
    Term(
        "rle",
        "Relevant legal entity (RLE)",
        "A company entered on a UK PSC register in place of a person: it meets a "
        "PSC condition and is itself subject to disclosure rules, so its own "
        "controllers can be found on its own record.",
        "beneficial-ownership",
        "uk-psc",
        see_also=("psc",),
    ),
    Term(
        "roe",
        "Register of Overseas Entities (ROE)",
        "The UK register, held at Companies House since August 2022, on which an "
        "overseas entity that owns UK land must declare its beneficial owners.",
        "beneficial-ownership",
        "uk-roe",
        see_also=("psc", "nominee"),
    ),
    Term(
        "nominee",
        "Nominee arrangement",
        "An arrangement in which one party (the nominee) holds an interest on "
        "behalf of another (the nominator). OpenCheck reports one only where a "
        "register states it or a filing says so, as the NOMINEE signal.",
        "beneficial-ownership",
        "nominees",
        see_also=("signal-codes",),
    ),
    Term(
        "pep",
        "Politically exposed person (PEP)",
        "A person who holds or has held a prominent public function, and under most "
        "rules their family members and close associates. Being a PEP is not an "
        "accusation; it calls for closer due diligence.",
        "beneficial-ownership",
        "fatf-glossary",
        see_also=("signal-codes",),
    ),
    Term(
        "legitimate-interest",
        "Legitimate interest access",
        "The basis on which people other than authorities and obliged entities may "
        "see a beneficial ownership register in the European Union, since the "
        "Court of Justice ended general public access in November 2022.",
        "beneficial-ownership",
        "eu-amld6",
        see_also=("knowability",),
    ),
    # ---- Identifiers and standards ----------------------------------------
    Term(
        "lei",
        "Legal Entity Identifier (LEI)",
        "A 20-character identifier for a legal entity, defined by ISO 17442. "
        "OpenCheck anchors a check on it: the LEI record names the company's "
        "register and number, which lead to the other sources.",
        "identifiers-and-standards",
        "gleif-lei",
        see_also=("gleif", "ra-code", "register-anchored-lookup"),
    ),
    Term(
        "gleif",
        "GLEIF",
        "The Global Legal Entity Identifier Foundation, which oversees the LEI "
        "system and publishes every LEI record as open data, including Level 2 "
        "parent relationships.",
        "identifiers-and-standards",
        "gleif-lei",
        see_also=("lei", "accounting-consolidation"),
    ),
    Term(
        "ra-code",
        "Registration Authority code (RA code)",
        "GLEIF's code for the register a company is registered at, for example "
        "RA000585 for UK Companies House. OpenCheck uses it to choose which "
        "national source to read.",
        "identifiers-and-standards",
        "gleif-ra-list",
        see_also=("lei",),
    ),
    Term(
        "register-anchored-lookup",
        "Register-anchored lookup",
        "A check that starts from a company's register number where it has no LEI. "
        "Sources that are keyed on the LEI are not read, and the report says so.",
        "identifiers-and-standards",
        "data-dictionary",
        see_also=("lei",),
        names=("opencheck_register_lookup",),
    ),
    Term(
        "bods",
        "Beneficial Ownership Data Standard (BODS)",
        "Open Ownership's open standard for publishing who owns and controls "
        "companies as linked statements. OpenCheck maps every source to BODS v0.4.",
        "identifiers-and-standards",
        "bods",
        see_also=("bods-statements", "interest-type"),
    ),
    Term(
        "bods-statements",
        "Entity, person and relationship statements",
        "The three BODS record types. An entity statement describes a company, "
        "arrangement or state body; a person statement a natural person; a "
        "relationship statement the interests one party holds in another.",
        "identifiers-and-standards",
        "bods",
        see_also=("bods", "interest-type", "statement-id-and-record-id"),
    ),
    Term(
        "interest-type",
        "Interest type",
        "The kind of ownership or control a relationship statement records, from "
        "BODS' codelist: for example `shareholding`, `votingRights`, "
        "`appointmentOfBoard` or `seniorManagingOfficial`.",
        "identifiers-and-standards",
        "bods",
        see_also=("bods-statements",),
    ),
    Term(
        "bovs",
        "Beneficial Ownership Visualisation System (BOVS)",
        "Open Ownership's conventions for drawing ownership structures: the icons "
        "and line styles OpenCheck's ownership diagram follows.",
        "identifiers-and-standards",
        "bovs",
        see_also=("bods",),
    ),
)

_TERM_BY_ID = {t.id: t for t in TERMS}


@dataclass(frozen=True)
class Signal:
    code: str
    #: The chip's label on the results page (``RiskChip.RISK_PRESENTATION``);
    #: pinned to it by ``tests/test_glossary.py``.
    label: str
    kind: str
    meaning: str
    retired: bool = False


RISK = "risk"
CONTEXT = "context"

#: One row per code the backend can emit (pinned to the engine's own list),
#: grouped the way ``docs/risk-signals.md`` groups them.
SIGNALS: tuple[Signal, ...] = (
    Signal("PEP", "PEP", RISK, "The subject's own record is a politically exposed person's, or a relative's or "
           "close associate's."),
    Signal("SANCTIONED", "Sanctioned", RISK, "The subject's own record is on a sanctions list."),
    Signal(
        "COUNTER_SANCTIONED",
        "Counter-sanctioned",
        RISK,
        "The record is listed under a counter-sanctions regime: designations a country "
        "imposes in answer to sanctions on it.",
    ),
    Signal(
        "SANCTIONED_SECURITY",
        "Sanctioned securities",
        RISK,
        "Securities the company issued are subject to sanctions or an investment ban.",
    ),
    Signal(
        "SANCTIONS_CONTROLLED",
        "Sanction ownership or control",
        RISK,
        "OpenSanctions records the company as owned or controlled, directly or indirectly, "
        "by a designated party. No percentage threshold is applied.",
    ),
    Signal(
        "SANCTIONS_OWNERSHIP_TEST",
        "Sanctions 50% test met",
        RISK,
        "Designated parties hold enough of the company, on the lowest reading of the stated "
        "shareholdings, to meet a sanctions ownership test (OFAC, EU, UK or Canada). "
        "It does not say the company is sanctioned.",
    ),
    Signal(
        "SANCTIONS_OWNERSHIP_TEST_POSSIBLE",
        "Sanctions 50% test: may meet",
        CONTEXT,
        "The same computation where a test may be met: only the high ends of the stated "
        "bands reach the threshold, or a name-only match would tip it. For the EU and the "
        "UK, and in part Canada, it also covers a designated party that may control the "
        "company through voting rights or power to appoint the board.",
    ),
    Signal(
        "SANCTIONS_LINKED",
        "Sanctions-linked",
        RISK,
        "The record is one step from a designated party (an owner, director, associate or "
        "family member) and is not itself designated.",
    ),
    Signal(
        "DEBARMENT",
        "Debarred",
        RISK,
        "The record is on an exclusion list. The signal says what it is excluded from: public "
        "contracts, contracts funded by a development bank, a US health programme, or the list "
        "by name.",
    ),
    Signal(
        "INVESTOR_EXCLUSION",
        "Investor exclusion",
        CONTEXT,
        "Norway's sovereign wealth fund will not invest in the company, because of what it "
        "makes or how it has acted. It is not a bar on public contracts.",
    ),
    Signal(
        "CRIME_RECORD",
        "Crime record",
        RISK,
        "The company's own OpenSanctions record, matched on its LEI, carries a crime topic. "
        "The tag does not say how a case ended.",
    ),
    Signal(
        "REGULATORY_ACTION",
        "Regulatory action",
        CONTEXT,
        "The company's own record carries a supervisor's enforcement action, which the "
        "record does not grade.",
    ),
    Signal(
        "REGULATORY_WARNING",
        "Regulator warning",
        CONTEXT,
        "The company's own record carries a supervisor's warning or notice.",
    ),
    Signal(
        "EXPORT_CONTROLLED",
        "Export controlled",
        RISK,
        "The record is itself subject to export-control restrictions.",
    ),
    Signal(
        "EXPORT_CONTROL_LINKED",
        "Export control-linked",
        RISK,
        "The record is adjacent to an export-controlled party and is not itself restricted.",
    ),
    Signal(
        "EXPORT_RISK",
        "Trade risk",
        RISK,
        "OpenSanctions tags the record for trade risk, and the tag comes from a government's list or "
        "from one the record does not show. The signal names the list and its publisher when it can. "
        "It is not an export-control listing.",
    ),
    Signal(
        "TRADE_RISK_REPORTED",
        "Reported trade risk",
        CONTEXT,
        "OpenSanctions tags the record for trade risk because a campaign or research group lists it, "
        "as in the Iran UANI Business Registry. The signal names the list and its publisher. It is "
        "not a government or export-control listing.",
    ),
    Signal(
        "OFFSHORE_LEAKS",
        "Offshore leaks",
        RISK,
        "A name on the ownership path matches a record in the ICIJ Offshore Leaks database.",
    ),
    Signal(
        "OPAQUE_OWNERSHIP",
        "Opaque ownership",
        RISK,
        "A source states that an owner exists whose identity is withheld or could not be "
        "obtained.",
    ),
    Signal(
        "GLEIF_REPORTING_EXCEPTION",
        "GLEIF parent exception",
        CONTEXT,
        "The company gave GLEIF a permitted reason for reporting no consolidating parent, "
        "such as control by natural persons.",
    ),
    Signal(
        "IDENTITY_VERIFICATION_OVERDUE",
        "Identity verification overdue",
        CONTEXT,
        "Companies House shows an officer or individual person with significant control of "
        "the company with no identity verification statement after the register's own due "
        "date. Common, so never a finding on its own.",
    ),
    Signal(
        "REGISTERED_OFFICE_DEFAULT_ADDRESS",
        "Registered office at default address",
        CONTEXT,
        "The company's registered office is Companies House's own default address. The registrar "
        "moves a company there when satisfied that the address it gave was not appropriate. Not "
        "proof of wrongdoing, but the company may be struck off if it gives no new address.",
    ),
    Signal(
        "SHARED_ADDRESS",
        "Shared registered address",
        CONTEXT,
        "At least 100 live companies on the same register have the company's registered address, "
        "counted monthly from the register's bulk file. Often a formation agent, fund "
        "administrator, serviced office or group head office, so never a finding on its own.",
    ),
    Signal(
        "RECORD_CONSISTENCY",
        "Records compared",
        CONTEXT,
        "Where two or more sources describe the company: what they agree on and each "
        "disagreement, with both values.",
    ),
    Signal(
        "STATE_CONTROLLED",
        "State-controlled",
        RISK,
        "A state or state body holds 50% or more of the company's shares or votes, directly or "
        "through companies it controls, or a source states that it has a right to control the "
        "company. A smaller holding is a state shareholder, never state control.",
    ),
    Signal(
        "STATE_SHAREHOLDER",
        "State shareholder",
        CONTEXT,
        "A state or state body holds shares in the company, directly or further up the path, "
        "and no source shows it holding 50% or a right to control the company. The summary "
        "gives the share. A smaller holding can still carry influence the sources do not state.",
    ),
    Signal(
        "STATE_OWNERSHIP_UNSTATED",
        "State ownership, share not stated",
        CONTEXT,
        "A source names a state or state body above the company without saying how much it "
        "holds or whether it controls the company.",
    ),
    Signal(
        "TRUST_OR_ARRANGEMENT",
        "Trust / arrangement",
        RISK,
        "The company, or an entity above it on the ownership path, is a trust or similar "
        "legal arrangement. A foundation is not counted as one.",
    ),
    Signal(
        "NON_EU_JURISDICTION",
        "Outside EU/EEA",
        CONTEXT,
        "An entity above the company on the ownership path is registered outside the EU "
        "and EEA.",
    ),
    Signal("NOMINEE", "Nominee", RISK, "A register or filing states a nominee shareholder or director arrangement."),
    Signal(
        "COMPLEX_OWNERSHIP_LAYERS",
        "Layered ownership",
        RISK,
        "Two or more intermediate corporate layers sit between the company and the top of "
        "its ownership path.",
    ),
    Signal(
        "POSSIBLE_OBFUSCATION",
        "Opacity with layering (advisory)",
        RISK,
        "A withheld or unidentified owner together with layered ownership. Advisory, low "
        "confidence.",
    ),
    Signal(
        "COMPLEX_CORPORATE_STRUCTURE",
        "Complex structure (withdrawn draft rule)",
        RISK,
        "Retired and never emitted. It appears only in reports saved before the draft rule "
        "it mirrored was withdrawn.",
        retired=True,
    ),
    Signal(
        "FATF_BLACK_LIST",
        "FATF black list",
        RISK,
        "The company or an owner is registered in a FATF high-risk jurisdiction subject to "
        "a call for action.",
    ),
    Signal(
        "FATF_GREY_LIST",
        "FATF grey list",
        RISK,
        "The company or an owner is registered in a jurisdiction under increased FATF "
        "monitoring.",
    ),
    Signal(
        "EU_HIGH_RISK_THIRD_COUNTRY",
        "EU high-risk country",
        RISK,
        "The company or an owner is registered in a country on the EU's list of high-risk "
        "third countries.",
    ),
    Signal(
        "EU_TAX_NON_COOPERATIVE",
        "EU tax list",
        RISK,
        "The company or an owner is registered in a jurisdiction on Annex I of the EU list "
        "of non-cooperative jurisdictions for tax purposes.",
    ),
    Signal(
        "SUBSIDIARY_LISTED_JURISDICTION",
        "Subsidiaries in listed jurisdictions",
        CONTEXT,
        "Subsidiaries of the company are registered in a jurisdiction on one of the lists "
        "above.",
    ),
    Signal(
        "RELATED_PEP",
        "Related PEP",
        RISK,
        "A related person matches the record of a politically exposed person, or of a "
        "PEP's relative or close associate.",
    ),
    Signal(
        "RELATED_PEP_SUBJECT_ROLE",
        "PEP by virtue of this role",
        CONTEXT,
        "A related person is listed as politically exposed only because of a role at this "
        "company.",
    ),
    Signal(
        "RELATED_PEP_NOT_CURRENT",
        "PEP, not a current officer",
        CONTEXT,
        "A person who matches the record of a politically exposed person, or of a PEP's "
        "relative or close associate, is listed with a role at "
        "the company that its register has ended, or does not name them in.",
    ),
    Signal(
        "JOINT_BO_WITH_PEP",
        "Joint beneficial owner with a PEP",
        CONTEXT,
        "A person recorded as a beneficial owner of the same entity as someone who matches a "
        "PEP record.",
    ),
    Signal("RELATED_SANCTIONED", "Related sanctioned", RISK, "A related party matches a record on a sanctions list."),
    Signal(
        "RELATED_COUNTER_SANCTIONED",
        "Related counter-sanctioned",
        RISK,
        "A related party matches a record listed under a counter-sanctions regime.",
    ),
    Signal(
        "RELATED_SANCTIONS_CONTROLLED",
        "Related sanction ownership or control",
        RISK,
        "A related party matches a record owned or controlled by a designated party.",
    ),
    Signal(
        "RELATED_SANCTIONS_LINKED",
        "Related sanctions-linked",
        RISK,
        "A related party matches a record one step from a designated party.",
    ),
    Signal(
        "RELATED_DEBARMENT",
        "Related debarred",
        RISK,
        "A related party matches a record on an exclusion list, and the signal says what it is "
        "excluded from.",
    ),
    Signal(
        "RELATED_INVESTOR_EXCLUSION",
        "Related investor exclusion",
        CONTEXT,
        "A related party matches a record that Norway's sovereign wealth fund will not invest in.",
    ),
    Signal(
        "RELATED_EXPORT_CONTROLLED",
        "Related export controlled",
        RISK,
        "A related party matches a record subject to export-control restrictions.",
    ),
    Signal(
        "RELATED_EXPORT_CONTROL_LINKED",
        "Related export control-linked",
        RISK,
        "A related party matches a record adjacent to an export-controlled party.",
    ),
    Signal(
        "RELATED_EXPORT_RISK",
        "Related trade risk",
        RISK,
        "A related party matches a record tagged for trade risk. It is not an export-control listing.",
    ),
    Signal(
        "RELATED_TRADE_RISK_REPORTED",
        "Related reported trade risk",
        CONTEXT,
        "A related party matches a record that a campaign or research group lists for trade risk.",
    ),
)

#: The reference every signal row cites.
SIGNALS_AUTHORITY = "risk-signals"

#: Terms whose ``see_also`` may name the signal table.
_EXTRA_ANCHORS = frozenset({SIGNALS_GROUP.id})

TITLE = "OpenCheck glossary"
DESCRIPTION = (
    "What OpenCheck's words mean: risk and context signals, degraded sources, "
    "possible name matches, integrated ownership, disclosure status and every "
    "signal code, with the general terms of beneficial ownership."
)
LEAD = (
    "Each definition is written once, in OpenCheck's code, and this page is "
    "generated from it. Link to a term by its anchor."
)


def term(term_id: str) -> Term:
    return _TERM_BY_ID[term_id]


def authority(authority_id: str) -> Authority:
    return _AUTHORITY_BY_ID[authority_id]


def rule(term_id: str) -> str:
    """The one-sentence reading rule of a term, word for word."""
    text = _TERM_BY_ID[term_id].rule
    if not text:
        raise KeyError(f"{term_id} has no reading rule")
    return text


#: The rules an agent is given before it reads a result, in the order the MCP
#: instructions state them.
READING_RULES: tuple[str, ...] = (
    "degraded-source",
    "risk-signal",
    "context-signal",
    "possible-name-match",
    "integrated-ownership",
)


def reading_rules() -> tuple[str, ...]:
    return tuple(rule(i) for i in READING_RULES)


def terms_in(group_id: str) -> tuple[Term, ...]:
    return tuple(t for t in TERMS if t.group == group_id)


def used_authorities() -> tuple[Authority, ...]:
    """Every authority a term or the signal table cites, in declaration order."""
    used = {t.authority for t in TERMS} | {SIGNALS_AUTHORITY}
    return tuple(a for a in AUTHORITIES if a.id in used)


def problems() -> list[str]:
    """What is wrong with the tables above; empty when they are sound."""
    out: list[str] = []
    ids = [t.id for t in TERMS]
    anchors = set(ids) | {g.id for g in GROUPS} | _EXTRA_ANCHORS
    if len(ids) != len(set(ids)):
        out.append("duplicate term id")
    if len(anchors) != len(ids) + len(GROUPS) + len(_EXTRA_ANCHORS):
        out.append("a term id collides with a section id")
    group_ids = {g.id for g in GROUPS}
    for t in TERMS:
        if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", t.id):
            out.append(f"{t.id}: not a slug")
        if t.group not in group_ids:
            out.append(f"{t.id}: unknown group {t.group}")
        if t.authority not in _AUTHORITY_BY_ID:
            out.append(f"{t.id}: unknown authority {t.authority}")
        for ref in t.see_also:
            if ref not in anchors:
                out.append(f"{t.id}: see_also names {ref}, which is not a term")
            if ref == t.id:
                out.append(f"{t.id}: see_also names itself")
        if "\n" in t.definition:
            out.append(f"{t.id}: a definition is one line")
    codes = [s.code for s in SIGNALS]
    if len(codes) != len(set(codes)):
        out.append("duplicate signal code")
    for s in SIGNALS:
        if s.kind not in (RISK, CONTEXT):
            out.append(f"{s.code}: unknown kind {s.kind}")
    for rid in READING_RULES:
        if not _TERM_BY_ID.get(rid) or not _TERM_BY_ID[rid].rule:
            out.append(f"{rid}: named in READING_RULES without a rule")
    return out


# ---------------------------------------------------------------------------
# Renderings
# ---------------------------------------------------------------------------


def _label(anchor: str) -> str:
    if anchor == SIGNALS_GROUP.id:
        return SIGNALS_GROUP.title
    return _TERM_BY_ID[anchor].term


def render_markdown(*, cite: bool = False, heading_level: int = 2, base: str = "") -> str:
    """The glossary's body as Markdown: one section per group, then the codes.

    ``cite`` adds an OKF footnote (``[^id]``) after each definition, keyed to
    :func:`used_authorities`. ``base`` prefixes the see-also anchors, so the
    site's page links to ``/glossary#term`` and a stand-alone file to ``#term``.
    """
    h = "#" * heading_level
    lines: list[str] = []

    def note(authority_id: str) -> str:
        return f"[^{authority_id}]" if cite else ""

    for g in GROUPS:
        lines += [f"{h} {g.title}", "", g.lead, ""]
        for t in terms_in(g.id):
            names = (" (" + ", ".join(f"`{n}`" for n in t.names) + ")") if t.names else ""
            lines.append(f'<a id="{t.id}"></a>**{t.term}**{names}')
            lines.append("")
            lines.append(f"{t.definition}{note(t.authority)}")
            if t.see_also:
                refs = ", ".join(f"[{_label(a)}]({base}#{a})" for a in t.see_also)
                lines += ["", f"See also: {refs}."]
            lines.append("")
    lines += [
        f'{h} {SIGNALS_GROUP.title}<a id="{SIGNALS_GROUP.id}"></a>',
        "",
        SIGNALS_GROUP.lead + note(SIGNALS_AUTHORITY),
        "",
        "| Code | Label | Kind | Meaning |",
        "|---|---|---|---|",
    ]
    for s in SIGNALS:
        lines.append(f"| `{s.code}` | {s.label} | {s.kind} | {s.meaning} |")
    lines.append("")
    return "\n".join(lines)


def render_plain_markdown(*, heading_level: int = 2, base: str = "") -> str:
    """As :func:`render_markdown`, with no raw HTML anchors: for a renderer
    that drops HTML (``site_markdown`` renders with ``html: False``)."""
    text = render_markdown(heading_level=heading_level, base=base)
    return re.sub(r'<a id="[^"]+"></a>', "", text)


def as_json() -> dict[str, Any]:
    """The glossary as data, for the ``/glossary`` page of the site."""
    return {
        "title": TITLE,
        "description": DESCRIPTION,
        "lead": LEAD,
        "groups": [
            {
                "id": g.id,
                "title": g.title,
                "lead": g.lead,
                "terms": [
                    {
                        "id": t.id,
                        "term": t.term,
                        "definition": t.definition,
                        "names": list(t.names),
                        "seeAlso": [{"id": a, "label": _label(a)} for a in t.see_also],
                        "authority": {
                            "title": authority(t.authority).title,
                            "url": authority(t.authority).url,
                        },
                    }
                    for t in terms_in(g.id)
                ],
            }
            for g in GROUPS
        ],
        "signals": {
            "id": SIGNALS_GROUP.id,
            "title": SIGNALS_GROUP.title,
            "lead": SIGNALS_GROUP.lead,
            "authority": {
                "title": authority(SIGNALS_AUTHORITY).title,
                "url": authority(SIGNALS_AUTHORITY).url,
            },
            "codes": [
                {
                    "code": s.code,
                    "label": s.label,
                    "kind": s.kind,
                    "meaning": s.meaning,
                    "retired": s.retired,
                }
                for s in SIGNALS
            ],
        },
    }
