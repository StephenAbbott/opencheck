"""Plain-English findings for source hits.

A ``finding`` is one sentence saying what a source actually said about the
subject — "2 people with significant control on file, including Jane SMITH
with 50% to 75% of shares." It is deliberately distinct from
``SourceHit.summary``, which is an *identifier fragment* ("GB-COH 00102498",
"OC gb/00102498 · Active") consumed by search-result rows, the share card and
``og_image.py``. Never repurpose ``summary`` — a dozen call sites depend on
its current shape.

Every template in this module is built from :func:`clauses_to_sentence`, so a
field the source did not publish simply shortens the sentence instead of
emitting ``None`` or a dangling "at %".

The ten rules
-------------

1. **One sentence.** Target 90 characters, hard cap 140
   (:data:`MAX_FINDING_CHARS`). :func:`clauses_to_sentence` enforces the cap by
   dropping trailing clauses, so put the most important clause first.
2. **Never name the source.** The row already says GLEIF, and the card already
   says OpenSanctions. Naming a *collection*, *dataset* or *register office*
   the source itself names is fine; naming the adapter is not.
3. **Lead with what changes a decision** — who controls it, what it is listed
   on, whether it is still trading — not with identifiers.
4. **Every value comes from a field the adapter already parsed.** No
   inference, no arithmetic the source did not do. Counting the rows a source
   returned is reporting; ranking them, converting codes to country names, or
   summing shares is not.
5. **Numbers exactly as filed.** 40.4% stays 40.4%. A percentage below 50 must
   NEVER be described with a word implying control ("majority", "controls") —
   see :func:`holding_clause`, which is the only place a stake is worded.
6. **State absence in the same voice as presence.** "No person with
   significant control named; the filing states that no registrable person
   exists" — not silence, and not a warning.
7. **Assert nothing about risk or corroboration.** That is the signals layer's
   job. Say "recorded under the topic "sanctions listing"", never "sanctioned"
   as a judgement; say "mentions, not identity matches", never "confirmed".
8. **Degrade, never emit a slot marker.** A missing field drops its clause.
   No "None", no empty brackets, no trailing "at %".
9. **House style.** "beneficial ownership" is two words, never hyphenated.
   Dates read as "3 June 2026" (:func:`human_date`). Plurals are handled
   ("1 subsidiary" / "2 subsidiaries") — see :func:`plural`.
10. **One fixture test per template** asserting the exact string, plus a
    null-fixture test asserting the degraded form. See
    ``tests/test_findings.py``.
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any

from .default_address import at_default_address as _at_default_address
from .topics import topic_label
from .ui_dates import MONTHS, ui_dates_in, ui_month

#: Hard cap from rule 1. ``clauses_to_sentence`` drops trailing clauses until
#: the sentence fits; a lead clause that is on its own longer than this is
#: returned anyway, because truncating mid-word would break rule 8.
MAX_FINDING_CHARS = 140

#: Advisory target from rule 1 — templates aim here, tests pin the hard cap.
TARGET_FINDING_CHARS = 90

_ISO_DATE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")


# ---------------------------------------------------------------------------
# Shared sentence machinery
# ---------------------------------------------------------------------------


def clauses_to_sentence(parts: list[str | None], *, sep: str = ", ") -> str | None:
    """Join non-empty *parts* into one capitalised, full-stopped sentence.

    Falsy clauses (``None``, ``""``, whitespace) are dropped, which is how a
    template degrades: a source that published no incorporation date simply
    gets a shorter sentence rather than "incorporated on None".

    Returns ``None`` when nothing survives, so the caller can leave
    ``SourceHit.finding`` unset and the row renders its ``summary`` as before.

    The hard cap of rule 1 is enforced here rather than in each template:
    trailing clauses are dropped until the sentence fits :data:`MAX_FINDING_CHARS`.
    That is why every template orders its clauses most-important-first.
    """
    # A date a template passes through as the source wrote it ("on the
    # register since 2014-05-20") reads in the house form here, once, for
    # every template (the 30 Nov 2026 ISO-dates ticket).
    kept = [ui_dates_in(str(p).strip()) for p in parts if p and str(p).strip()]
    while kept:
        text = sep.join(kept)
        sentence = text[0].upper() + text[1:]
        if not sentence.endswith((".", "!", "?")):
            sentence += "."
        if len(sentence) <= MAX_FINDING_CHARS or len(kept) == 1:
            return sentence
        kept.pop()
    return None


def human_date(value: str | None) -> str | None:
    """Render an ISO date as house style: ``2026-09-03`` → ``3 Sept 2026``
    (``ui_dates.MONTHS``, the one month style).

    Accepts a bare date or a full timestamp (Wikidata's SPARQL returns
    ``1909-04-14T00:00:00Z``). Anything unparseable returns ``None`` so the
    clause drops out rather than surfacing a raw timestamp.
    """
    if not value:
        return None
    match = _ISO_DATE.match(str(value).strip())
    if not match:
        return None
    year, month, day = (int(g) for g in match.groups())
    if not 1 <= month <= 12:
        return None
    return f"{day} {MONTHS[month - 1]} {year}"


def plural(count: int, singular: str, plural_form: str | None = None) -> str:
    """``plural(1, "subsidiary", "subsidiaries")`` → ``"1 subsidiary"`` (rule 9)."""
    if count == 1:
        return f"{count} {singular}"
    return f"{count} {plural_form or singular + 's'}"


def percent(value: float | int | str | None) -> str | None:
    """Format a share exactly as filed — ``40.4`` → ``"40.4%"``, ``50.0`` → ``"50%"``.

    Rule 5: no rounding to a "nicer" number, no promotion of 49.9 to "about
    half". ``None`` for anything non-numeric so the clause drops.
    """
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return f"{number:g}%"


def holding_clause(
    name: str | None,
    share_percent: float | int | str | None,
    voting_percent: float | int | str | None = None,
) -> str | None:
    """Word one party's stake — the ONLY place a percentage is described.

    Rule 5 lives here: a stake below 50 is never given a word implying control.
    "Rosneftegaz JSC holds 40.4%" is a minority holding stated as filed;
    only at 50 or above does the sentence say "a majority stake". A holder
    with no published percentage is reported as an owner, not as a controller.
    ``voting_percent`` is a proportion of the votes, and is always called that:
    it is never a stake.
    """
    if not name:
        return None
    holder = str(name).strip()
    if not holder:
        return None
    share = percent(share_percent)
    votes = percent(voting_percent)
    if votes is not None:
        return (
            f"{holder} holds {votes} of the votes"
            if share is None
            else f"{holder} holds {share} of the shares and {votes} of the votes"
        )
    if share is None:
        return f"{holder} is recorded as an owner"
    try:
        value = float(share_percent)  # type: ignore[arg-type]
    except (TypeError, ValueError):  # pragma: no cover — percent() already gated
        return f"{holder} is recorded as an owner"
    if value >= 50:
        return f"{holder} holds a majority stake of {share}"
    return f"{holder} holds {share}"


def _article(word: str) -> str:
    """"a" / "an" for a following *word*. Vowel-letter rule; good enough for
    the entity-type vocabularies these templates draw on."""
    return "an" if word[:1].lower() in "aeiou" else "a"


def _join_names(names: list[str], limit: int = 2) -> str:
    """``["A", "B"]`` → ``"A and B"``; more than *limit* names are counted, not
    listed, so one long list cannot blow the character cap."""
    kept = [n for n in names if n]
    if not kept:
        return ""
    if len(kept) == 1:
        return kept[0]
    if len(kept) <= limit:
        return " and ".join(kept)
    return f"{kept[0]} and {len(kept) - 1} others"


# ---------------------------------------------------------------------------
# GLEIF — the live Level 1 + Level 2 bundle (this is the source every lookup
# shows; ``bods_gleif`` below is the curated Parquet extract)
# ---------------------------------------------------------------------------

# GLEIF Level 2 is an ACCOUNTING CONSOLIDATION relationship, not a
# shareholding. Its endpoints are the direct and ultimate *accounting
# consolidating parent* — IS_DIRECTLY_CONSOLIDATED_BY / IS_ULTIMATELY_
# CONSOLIDATED_BY — meaning "this entity's figures are consolidated into that
# entity's group accounts". GLEIF publishes no percentage anywhere in Level 2,
# and a consolidating parent is not necessarily a shareholder at all. So every
# GLEIF sentence says "consolidated by" and never "owned by", "holds", or a
# figure with a % on it. ``test_findings.py`` fails the build if one ever does.
#
# The reasons an entity may file no parent are equally specific: a *reporting
# exception* is a permitted filing defined by the LEI ROC policy, not a refusal
# to disclose, and the phrasing below says so.
_GLEIF_EXCEPTION_PHRASES: dict[str, str] = {
    "NATURAL_PERSONS": "control rests with natural persons",
    "NO_KNOWN_PERSON": "no controlling person is known",
    "NO_LEI": "the parent has no LEI",
    "NON_CONSOLIDATING": "the parent prepares no consolidated accounts",
    # NON_PUBLIC absorbed the five reasons below in Reporting Exceptions
    # Format 2.1 (2022-03-01); records still carrying the old codes read the
    # same way, because they mean the same thing.
    "NON_PUBLIC": "the relationship is not public",
    "BINDING_LEGAL_COMMITMENTS": "the relationship is not public",
    "LEGAL_OBSTACLES": "the relationship is not public",
    "DISCLOSURE_DETRIMENTAL": "the relationship is not public",
    "DETRIMENT_NOT_EXCLUDED": "the relationship is not public",
    "CONSENT_NOT_OBTAINED": "the relationship is not public",
}


def _gleif_parent_name(parent: dict[str, Any] | None) -> str | None:
    """``direct_parent.attributes.entity.legalName.name`` — the parent's own
    Level 1 record, which is what the parent endpoints return."""
    if not parent:
        return None
    attrs = parent.get("attributes") or parent
    entity = attrs.get("entity") or {}
    name = (entity.get("legalName") or {}).get("name")
    return str(name).strip() or None if name else None


def _gleif_parent_lei(parent: dict[str, Any] | None) -> str:
    """``attributes.lei``, falling back to the record ``id`` as the mapper does."""
    if not parent:
        return ""
    attrs = parent.get("attributes") or parent
    return str(attrs.get("lei") or parent.get("id") or "").strip().upper()


def _gleif_exception_reason(exception: dict[str, Any] | None) -> str:
    """The exception's reason code, under either spelling.

    **The live API uses ``reason``**; Open Ownership's SQLite dump uses
    ``exceptionReason`` (the same split `mapper.py` documents at its own
    reader). Verified live 2026-08-22 against BP, Rosneft and SEB, whose
    payloads read
    ``{"validFrom": null, "validTo": null, "lei": …, "category":
    "DIRECT_ACCOUNTING_CONSOLIDATION_PARENT", "reason": "NO_KNOWN_PERSON",
    "reference": null}`` under ``attributes``. ``category`` is GLEIF's own
    field and says ``ACCOUNTING_CONSOLIDATION`` in as many words — which is
    the whole argument for the vocabulary above.
    """
    if not exception:
        return ""
    attrs = exception.get("attributes") or exception
    return str(attrs.get("exceptionReason") or attrs.get("reason") or "").strip().upper()


def _gleif_child_clause(children: int, *, direct: bool = True) -> str | None:
    """Subsidiaries as GLEIF holds them: entities that *report* this one as
    their consolidating parent — a reporting relationship, not an owned asset.

    ``direct`` is only true where the data says so. The live bundle's count
    comes from GLEIF's ``/direct-children`` endpoint, so it is direct by
    construction; the Parquet extract's children are whatever the relationship
    table holds, which includes ultimate links, so that path drops the word
    unless every child interest is filed as direct.
    """
    if not children:
        return None
    if direct:
        noun = plural(children, "direct subsidiary", "direct subsidiaries")
    else:
        noun = plural(children, "subsidiary", "subsidiaries")
    return f"{noun} {'reports' if children == 1 else 'report'} to it"


def _gleif_exception_clause(reason: str, *, ultimate: bool = False, both: bool = False) -> str:
    """Word a reporting exception as the permitted filing it is."""
    level = (
        "no consolidating parent is reported at either level"
        if both
        else "no ultimate consolidating parent is reported"
        if ultimate
        else "no consolidating parent is reported"
    )
    phrase = _GLEIF_EXCEPTION_PHRASES.get(reason)
    if not phrase:
        # An exception code we do not have wording for is still a permitted
        # filing — report that much rather than guessing at its meaning.
        return f"{level}; a permitted exception is filed instead"
    return f"{level}: {phrase}, a permitted exception"


def finding_gleif(bundle: dict[str, Any]) -> str | None:
    """Who consolidates this entity's accounts, per GLEIF Level 2.

    Reads ``GleifAdapter.fetch`` output: ``direct_parent`` / ``ultimate_parent``
    (each the parent's full Level 1 record, so the parent's legal name is
    available), ``direct_parent_exception`` / ``ultimate_parent_exception``
    (reporting-exception reason codes), and ``direct_children_total``.

    See the vocabulary note above ``_GLEIF_EXCEPTION_PHRASES``: consolidation
    is not ownership, so nothing here says owned, holds, or a percentage.
    """
    if not bundle or bundle.get("is_stub") or not bundle.get("record"):
        return None

    direct = bundle.get("direct_parent")
    ultimate = bundle.get("ultimate_parent")
    direct_name = _gleif_parent_name(direct)
    ultimate_name = _gleif_parent_name(ultimate)
    direct_reason = _gleif_exception_reason(bundle.get("direct_parent_exception"))
    ultimate_reason = _gleif_exception_reason(bundle.get("ultimate_parent_exception"))

    lead: str | None
    second: str | None = None

    record = bundle.get("record") or {}
    entity = ((record.get("attributes") or record).get("entity")) or {}
    is_branch = str(entity.get("category") or "").upper() == "BRANCH"

    if is_branch and not (direct or ultimate or direct_reason or ultimate_reason):
        # A branch files its head office (IS_INTERNATIONAL_BRANCH_OF), never a
        # consolidating parent or an exception in its place: "no parent on
        # file" would read as something withheld (the head-office ticket).
        head = bundle.get("head_office")
        head_name = _gleif_parent_name(head) if head else None
        if head:
            lead = (
                f"international branch of {head_name}"
                if head_name
                else "an international branch; its head office is reported"
            )
        elif bundle.get("head_office_read") is False:
            lead = "an international branch; its head office was not read"
        else:
            lead = "an international branch; no head office is on file"
        second = "a branch reports its head office, not a consolidating parent"
    elif direct and ultimate and _gleif_parent_lei(direct) == _gleif_parent_lei(ultimate):
        # One entity filed at both levels — say it once, and say it is both.
        lead = (
            f"consolidated by {direct_name}, its direct and ultimate parent"
            if direct_name
            else "consolidated by one entity reported as both direct and ultimate parent"
        )
    elif direct and ultimate:
        lead = f"consolidated by {direct_name}" if direct_name else "a direct parent is reported"
        second = (
            f"ultimately by {ultimate_name}"
            if ultimate_name
            else "a separate ultimate parent is reported"
        )
    elif direct:
        lead = f"consolidated by {direct_name}" if direct_name else "a direct parent is reported"
        if ultimate_reason:
            second = _gleif_exception_clause(ultimate_reason, ultimate=True)
    elif ultimate:
        lead = (
            f"ultimately consolidated by {ultimate_name}"
            if ultimate_name
            else "an ultimate parent is reported"
        )
        if direct_reason:
            second = _gleif_exception_clause(direct_reason)
    elif direct_reason and ultimate_reason == direct_reason:
        lead = _gleif_exception_clause(direct_reason, both=True)
    elif direct_reason and ultimate_reason:
        lead = _gleif_exception_clause(direct_reason)
        # The lead has already said "a permitted exception"; repeating the
        # whole frame for the ultimate level pushes the sentence past the cap
        # and the tail clause is then dropped entirely — losing the fact.
        ultimate_phrase = _GLEIF_EXCEPTION_PHRASES.get(ultimate_reason)
        second = f"ultimately, {ultimate_phrase}" if ultimate_phrase else None
    elif direct_reason:
        lead = _gleif_exception_clause(direct_reason)
    elif ultimate_reason:
        lead = _gleif_exception_clause(ultimate_reason, ultimate=True)
    else:
        # GLEIF expects either a parent or an exception; neither on file is a
        # fact about the filing, stated as such rather than left blank.
        lead = "no consolidating parent and no reporting exception are on file"

    children = int(bundle.get("direct_children_total") or 0)
    child_clause = _gleif_child_clause(children)

    return clauses_to_sentence([lead, second, child_clause], sep="; ")


# ---------------------------------------------------------------------------
# bods_gleif — Open Ownership's BODS v0.4 extract of the GLEIF bulk data
# ---------------------------------------------------------------------------


def finding_bods_gleif(payload: dict[str, Any], statement_id: str) -> str | None:
    """The same Level 2 facts as :func:`finding_gleif`, from the Parquet extract.

    This path serves only the curated bulk-BODS examples; every live lookup
    goes through :func:`finding_gleif`. The vocabulary is deliberately
    identical — "consolidating parent", never ownership — so the two paths
    cannot describe the same relationship with two different verbs.

    Deviation from the suggested shape: this extract carries **no percentages
    and no parent names**. Open Ownership's Parquet relationship table holds
    statement ids plus ``directOrIndirect`` and nothing else, so the sentence
    counts and qualifies the parent links rather than naming a parent. Where
    the live bundle can say "consolidated by X", this can only say how many
    consolidating parents were reported.
    """
    statements = payload.get("bods_statements") or []
    entity: dict[str, Any] = {}
    parents: list[dict[str, Any]] = []
    children: list[dict[str, Any]] = []
    for stmt in statements:
        kind = stmt.get("statementType")
        details = stmt.get("recordDetails") or {}
        if kind == "entityStatement" and not entity:
            entity = details
        elif kind == "relationshipStatement":
            subject = (details.get("subject") or {}).get("describedByEntityStatement")
            party = (details.get("interestedParty") or {}).get("describedByEntityStatement")
            if subject == statement_id:
                parents.append(details)
            elif party == statement_id:
                children.append(details)

    def _directness(rels: list[dict[str, Any]]) -> set[str]:
        return {
            str(interest.get("directOrIndirect") or "").lower()
            for rel in rels
            for interest in (rel.get("interests") or [])
        } - {""}

    directness = _directness(parents)

    if not parents:
        # GLEIF's own term for this is a reporting exception, but the
        # exception reason is not in the extract — so state the absence
        # plainly (rule 6) rather than naming a reason we do not hold.
        parent_clause: str | None = "no consolidating parent is reported"
    elif directness == {"direct"}:
        parent_clause = f"reports {plural(len(parents), 'direct consolidating parent')}"
    elif directness == {"indirect"}:
        parent_clause = f"reports {plural(len(parents), 'indirect consolidating parent')}"
    elif directness:
        parent_clause = (
            f"reports {plural(len(parents), 'consolidating parent')}, direct and indirect"
        )
    else:
        parent_clause = f"reports {plural(len(parents), 'consolidating parent')}"

    child_clause = _gleif_child_clause(
        len(children), direct=_directness(children) == {"direct"}
    )

    dissolved = human_date(entity.get("dissolutionDate"))
    if dissolved:
        status_clause: str | None = f"dissolved {dissolved}"
    else:
        # v0.4 ``jurisdiction``; the v0.3 key is what the adapter wrote
        # before Phase 239 and a replayed payload may still carry it.
        jurisdiction = (
            entity.get("jurisdiction") or entity.get("incorporatedInJurisdiction") or {}
        ).get("name")
        status_clause = f"incorporated in {jurisdiction}" if jurisdiction else None

    return clauses_to_sentence([parent_clause, child_clause, status_clause], sep="; ")


# ---------------------------------------------------------------------------
# opensanctions
# ---------------------------------------------------------------------------


def _opensanctions_lists(topic: str, item: dict[str, Any]) -> list[str]:
    """The published lists behind *topic*, where the signals already know them."""
    # Imported here: ``debarment`` takes ``human_date`` from this module.
    from . import debarment, trade_risk

    if topic == "export.risk":
        return [i["title"] for i in trade_risk.lists_for(item.get("datasets"))]
    if topic == "debarment":
        return debarment.list_titles(item)
    return []


def finding_opensanctions(item: dict[str, Any]) -> str | None:
    """Which topics this record is recorded under, from which lists, and how
    many datasets it was built from.

    ``datasets`` is every file the record was merged from, company registers,
    GLEIF and securities reference files included, so its length is never a
    number of listings: Volkswagen's three are one campaign group's list, an
    energy tracker and the Russian company register (the trade-risk listings
    ticket, 26 Dec 2026). A list is named only for a topic whose lists
    OpenCheck has checked (``trade_risk``, ``debarment``), beside that topic.

    Rule 7 is why this names the source's own topics instead of calling anyone
    sanctioned: the topic is what OpenSanctions recorded, the judgement is the
    signals layer's. The topics are rendered through ``opencheck.topics`` —
    English, and still nouns.
    """
    datasets = [d for d in (item.get("datasets") or []) if d]
    props = item.get("properties") or {}
    topics = [str(t) for t in (item.get("topics") or props.get("topics") or []) if t]
    schema = str(item.get("schema") or "").strip()

    # OpenSanctions' own vocabulary, in English. The clause keeps the
    # source-attribution framing rule 7 asks for — it says what OpenSanctions
    # *recorded the record under*, not what the company is — while the labels
    # themselves are noun phrases naming the topic ("sanctions listing"),
    # never adjectives applied to the subject ("sanctioned"). Printing the raw
    # slug quoted upstream less faithfully, not more: `corp.disqual` is a key
    # in a taxonomy, and it reached readers on a live Rosneft lookup.
    # Quoted, because that is what makes the frame unambiguous: the words
    # inside the marks are OpenSanctions' name for a category, not OpenCheck
    # describing the company. It also fixes the reading — "recorded under the
    # topic sanctions listing" and "recorded under the topic "sanctions
    # listing"" are the same claim, and only one of them parses.
    def topic_clause(*, name_lists: bool) -> str | None:
        labels = []
        for topic in dict.fromkeys(topics):
            label = f'"{topic_label(topic)}"'
            lists = _opensanctions_lists(topic, item) if name_lists else []
            labels.append(f"{label} ({_join_names(lists)})" if lists else label)
        if not labels:
            return None
        noun = "topic" if len(labels) == 1 else "topics"
        return f"recorded under the {noun} {_join_names(labels)}"

    # ``corp.clone`` marks a firm impersonating a real one, and the record
    # carries the real firm's name — which is why a name screen of the real
    # firm finds it. Said first, so the 140-character cap drops the topic
    # list before it drops this: a reader of the real firm's lookup must not
    # take the record (and its "regulatory warning") for the firm itself.
    clone = (
        "a firm reported as copying a real firm's name; the record is the "
        "copy, not that firm"
        if "corp.clone" in topics
        else None
    )

    # The topics lead and the dataset count closes, so the cap drops the count
    # first. List names too long for the row give way to the bare topics.
    def sentence(*, name_lists: bool) -> str | None:
        said = topic_clause(name_lists=name_lists)
        if datasets:
            built = f"built from {plural(len(datasets), 'dataset')}"
            record = f"in a record {built}" if said else f"record {built}"
            return clauses_to_sentence([clone, said, record])
        held = f"held as {_article(schema)} {schema} record" if schema else None
        return clauses_to_sentence([clone, held, said])

    named = sentence(name_lists=True)
    if named and len(named) <= MAX_FINDING_CHARS:
        return named
    return sentence(name_lists=False)


# ---------------------------------------------------------------------------
# companies_house (covers PSC — persons with significant control)
# ---------------------------------------------------------------------------

# Companies House PSC statement codes → plain English. The register's own
# spelling of the first code carries an upstream typo ("signficant"); both
# spellings are mapped so a silent upstream fix cannot blank the clause.
_PSC_STATEMENT_PHRASES: dict[str, str] = {
    "no-individual-or-entity-with-signficant-control":
        "the filing states that no registrable person exists",
    "no-individual-or-entity-with-significant-control":
        "the filing states that no registrable person exists",
    "psc-exists-but-not-identified":
        "the filing states that a controller exists but has not been identified",
    "psc-details-not-confirmed":
        "the filing records a controller whose details are unconfirmed",
    "steps-to-find-psc-not-yet-completed":
        "the filing records that the search for a controller is not complete",
    "psc-contacted-but-no-response":
        "the filing records a controller contacted without a response",
    "restrictions-notice-issued-to-psc":
        "a restrictions notice is recorded against the controller",
    "psc-has-failed-to-confirm-changed-details":
        "the filing records changed details the controller has not confirmed",
}

_PSC_BAND = re.compile(
    r"^(ownership-of-shares|voting-rights|right-to-share-surplus-assets)"
    r"-(\d+)-to-(\d+)-percent"
)
_PSC_BAND_NOUNS = {
    "ownership-of-shares": "of shares",
    "voting-rights": "of voting rights",
    "right-to-share-surplus-assets": "of surplus assets",
}
_PSC_NATURE_PHRASES = {
    "right-to-appoint-and-remove-directors": "the right to appoint and remove directors",
    "right-to-appoint-and-remove-members": "the right to appoint and remove members",
    "significant-influence-or-control": "significant influence or control",
}


def psc_nature_phrase(codes: list[str] | None) -> str | None:
    """Render the first Companies House nature-of-control code as prose.

    Rule 5 in band form: a 25-to-50 band reads "25% to 50% of shares" and
    never acquires a control word on the way out. Bands are stated exactly as
    the register banded them — they are not converted to a midpoint.
    """
    for raw in codes or []:
        code = str(raw or "").strip().lower()
        if not code:
            continue
        match = _PSC_BAND.match(code)
        if match:
            noun = _PSC_BAND_NOUNS[match.group(1)]
            return f"{match.group(2)}% to {match.group(3)}% {noun}"
        for prefix, phrase in _PSC_NATURE_PHRASES.items():
            if code.startswith(prefix):
                return phrase
    return None


def finding_companies_house(bundle: dict[str, Any]) -> str | None:
    """Who is on the beneficial ownership filing, or what the filing says instead."""
    pscs = [p for p in ((bundle.get("pscs") or {}).get("items") or []) if p]
    active = [p for p in pscs if not p.get("ceased_on")]
    statements = (bundle.get("psc_statements") or {}).get("items") or []
    # Serving officers only, which is what the PSC clause above already
    # counts (``ceased_on``) and what the network graph draws. Counting the
    # whole officer list put a 160-year-old bank's every former director into
    # a sentence beside its current people with significant control, so the
    # two numbers on one card were measuring different things — and, until
    # the fetch was paginated, the resigned ones were only the first page of
    # them, making the count a page size rather than a fact (Phase 192).
    officers = [
        o
        for o in ((bundle.get("officers") or {}).get("items") or [])
        if o and not o.get("resigned_on")
    ]

    if active:
        lead: str | None = plural(
            len(active),
            "person with significant control",
            "people with significant control",
        ) + " on file"
        first = active[0]
        name = str(first.get("name") or "").strip()
        band = psc_nature_phrase(first.get("natures_of_control"))
        if name and band:
            detail: str | None = f"including {name} with {band}"
        elif name:
            detail = f"including {name}"
        else:
            detail = None
        # "…on file, including X" — an apposition, not a second statement.
        sep = ", "
    else:
        lead = "no person with significant control named"
        detail = next(
            (
                _PSC_STATEMENT_PHRASES[str(s.get("statement") or "")]
                for s in statements
                if str(s.get("statement") or "") in _PSC_STATEMENT_PHRASES
            ),
            None,
        ) or _ch_exemption_phrase(bundle)
        # "…named; the filing states…" — the absence and what stands in its
        # place are two statements, so they take a semicolon (rule 6).
        sep = "; "

    officer_clause = f"{plural(len(officers), 'officer')} listed" if officers else None

    if not _at_default_address(bundle.get("profile")):
        return clauses_to_sentence([lead, detail, officer_clause], sep=sep)
    # The default-address ticket: said beside who is on file, and the name
    # gives way to it when the row has no room for both.
    office = "office at Companies House's default address"
    sentence = clauses_to_sentence([lead, detail, office, officer_clause], sep=sep)
    if sentence and "default address" in sentence:
        return sentence
    return clauses_to_sentence([lead, office, officer_clause], sep=sep)


#: A current PSC exemption (``/company/{n}/exemptions``) in the sentence's
#: words — short, because the 140-character cap drops what follows. The full
#: sentence, Companies House's own, is on the disclosure chip.
_CH_EXEMPTION_PHRASES: dict[str, str] = {
    "psc-exempt-as-trading-on-uk-regulated-market": (
        "exempt from the PSC register, with shares on a UK regulated market"
    ),
    "psc-exempt-as-trading-on-eu-regulated-market": (
        "exempt from the PSC register, with shares on an EU regulated market"
    ),
    "psc-exempt-as-trading-on-regulated-market": (
        "exempt from the PSC register, with shares on a regulated market outside the UK"
    ),
    "psc-exempt-as-shares-admitted-on-market": (
        "exempt from the PSC register, with shares on a market the PSC Regulations list"
    ),
    "disclosure-transparency-rules-chapter-five-applies": (
        "a DTR5 issuer, which may be exempt from the PSC register"
    ),
}


def _ch_exemption_phrase(bundle: dict[str, Any]) -> str | None:
    """The first current exemption, worded; a full exemption before DTR5's
    "may be exempt"."""
    from .bods.lifecycle import today_iso
    from .sources.companies_house import current_exemptions

    kinds = [k for k, _ in current_exemptions(bundle.get("exemptions"), today_iso())]
    dtr5 = "disclosure-transparency-rules-chapter-five-applies"
    for kind in [*(k for k in kinds if k != dtr5), *(k for k in kinds if k == dtr5)]:
        if kind in _CH_EXEMPTION_PHRASES:
            return _CH_EXEMPTION_PHRASES[kind]
    return None


# ---------------------------------------------------------------------------
# opencorporates
# ---------------------------------------------------------------------------


def finding_opencorporates(bundle: dict[str, Any]) -> str | None:
    """Whether the company is still trading, since when, and who is on the board.

    Deviation from the suggested shape: the payload carries only a
    ``jurisdiction_code`` (``gb``, ``us_de``), not a jurisdiction *name*.
    Expanding "gb" to "England and Wales" would be both inference and wrong
    (Scotland and Northern Ireland share the code), so the sentence leaves
    jurisdiction to ``summary`` and leads with trading status instead.
    """
    if bundle.get("name_mismatch"):
        held = str(bundle.get("registered_name") or "").strip()
        return (
            "OpenCorporates holds this company number for a differently named "
            "company"
            + (f" ({held})" if held else "")
            + "; the number GLEIF links to this LEI may be wrong, so its record "
            "is not shown."
        )
    company = bundle.get("company") or {}
    # Serving officers only. OpenCorporates publishes an ``end_date`` on a
    # departed officer exactly as Companies House publishes ``resigned_on``,
    # and this clause counted both until Phase 195 — the same defect Phase 192
    # fixed on the Companies House card, latent here only because the fetch
    # was returning nothing to count. Each item nests the record under
    # ``officer``; the mapper reads the same shape.
    officers = [
        inner
        for item in (bundle.get("officers") or [])
        if isinstance(item, dict)
        for inner in [item.get("officer") if isinstance(item.get("officer"), dict) else item]
        if not inner.get("end_date")
    ]

    dissolved = human_date(company.get("dissolution_date"))
    incorporated = human_date(company.get("incorporation_date"))
    status = str(company.get("current_status") or company.get("company_status") or "").strip()

    if dissolved:
        lead: str | None = f"dissolved {dissolved}"
    elif status and incorporated:
        # OpenCorporates publishes no date for the status, so the status is
        # not dated by the incorporation: "Reminder letter sent since 18
        # November 2021" put the Cyprus register's 2026 letter on the day the
        # company was formed (the Cyprus reminder-letter ticket, 14 Dec 2026).
        lead = f"{status.lower()}, incorporated {incorporated}"
    elif status:
        lead = status.lower()
    elif incorporated:
        lead = f"incorporated {incorporated}"
    else:
        lead = None

    company_type = str(company.get("company_type") or "").strip()
    type_clause = f"registered as {_article(company_type)} {company_type}" if company_type else None

    officer_clause = f"{plural(len(officers), 'officer')} on file" if officers else None

    return clauses_to_sentence([lead, officer_clause, type_clause])


# ---------------------------------------------------------------------------
# openaleph
# ---------------------------------------------------------------------------


def finding_openaleph(
    item: dict[str, Any], mentions: dict[str, Any] | None = None
) -> str | None:
    """What the archive holds, and how loudly the name echoes through it.

    ``mentions`` is the ``/entities/{id}/mentions`` payload the lookup
    pipeline attaches after the hit is built (``raw.openaleph_mentions``); it
    is name-derived, which is why the sentence says so out loud rather than
    letting a reader take a document count for an identity match (rule 7).
    """
    mention_clause: str | None = None
    total = int((mentions or {}).get("total") or 0)
    if total:
        collections = [c for c in ((mentions or {}).get("collections") or []) if c]
        across = f" across {plural(len(collections), 'collection')}" if collections else ""
        mention_clause = (
            f"{plural(total, 'document')} {'mentions' if total == 1 else 'mention'} this name{across} "
            "— mentions, not identity matches"
        )

    # The collection label and the FtM schema are both already in ``summary``,
    # so the finding names the archive once and spends its characters on the
    # mention count instead.
    collection = item.get("collection") or {}
    label = str(collection.get("label") or collection.get("foreign_id") or "").strip()
    held_clause = f"indexed in {label}" if label else None

    return clauses_to_sentence([mention_clause, held_clause], sep="; ")


# ---------------------------------------------------------------------------
# ted_eu (Tenders Electronic Daily — the EU procurement notice feed)
# ---------------------------------------------------------------------------


def finding_ted_eu(bundle: dict[str, Any]) -> str | None:
    """How often this party turns up in EU procurement, and how recently.

    Deviation: the suggested "since 2019" clause is not derivable. The
    ``notices`` list is one page of ``total_notice_count``, so the earliest
    date in hand is not the earliest date filed — asserting it would be
    arithmetic the source did not do (rule 4). Only the most recent notice
    on the page is dated, and it is labelled as such.
    """
    total = int(bundle.get("total_notice_count") or 0)
    wins = int(bundle.get("confirmed_wins") or 0)
    notices = bundle.get("notices") or []

    if total:
        lead: str | None = f"named in {plural(total, 'EU procurement notice')}"
    else:
        lead = "no EU procurement notice matched this party"

    win_clause = f"{wins} confirmed as contracts won" if wins else None

    latest = human_date(
        next((n.get("publication_date") for n in notices if n.get("publication_date")), None)
    )
    date_clause = f"most recently {latest}" if latest else None

    return clauses_to_sentence([lead, win_clause, date_clause])


# ---------------------------------------------------------------------------
# chilecompra (Mercado Público — Chilean public procurement, Phase 280)
# ---------------------------------------------------------------------------


def finding_chilecompra(bundle: dict[str, Any]) -> str | None:
    """How much this company sold to the Chilean state, over which window.

    Amounts are the files' own peso totals, summed and printed in full —
    rule 5, no rounding to a nicer number. Tender amounts are in each
    tender's currency and are not summed, so tenders are counted only. The
    window leads because every figure is scoped to it.

    A company with no row is not a hit at all (the TED precedent: absence of
    procurement is not a finding), so there is no not-found sentence here.
    """
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return None
    supplier = bundle.get("supplier")
    if not isinstance(supplier, dict):
        return None
    orders = int(supplier.get("orders") or 0)
    value = int(supplier.get("order_value_clp") or 0)
    bid = int(supplier.get("tenders_bid") or 0)
    won = int(supplier.get("tenders_won") or 0)
    buyers = int(supplier.get("buyers") or 0)

    window = str(bundle.get("window") or "").strip()
    lead = f"Chilean public procurement, {window}" if window else "Chilean public procurement"
    def counted(n: int, one: str, many: str) -> str:
        return f"{n:,} {one if n == 1 else many}"

    order_clause = (
        f"{counted(orders, 'purchase order', 'purchase orders')} worth CLP {value:,}"
        if orders
        else None
    )
    tender_clause = f"{won:,} of {counted(bid, 'tender', 'tenders')} bid won" if bid else None
    buyer_clause = (
        f"from {counted(buyers, 'public body', 'public bodies')}" if buyers else None
    )
    clauses: list[str | None] = [c for c in (order_clause, tender_clause, buyer_clause) if c]
    if not clauses:
        return None
    clauses[0] = f"{lead}: {clauses[0]}"
    return clauses_to_sentence(clauses)


# ---------------------------------------------------------------------------
# find_tender_uk (Find a Tender — UK public procurement notices)
# ---------------------------------------------------------------------------


def _month_year(day: str | None) -> str | None:
    try:
        d = datetime.strptime(str(day or "")[:10], "%Y-%m-%d")
    except ValueError:
        return None
    return ui_month(d.year, d.month)


def finding_find_tender_uk(bundle: dict[str, Any]) -> str | None:
    """How many UK public contracts this company was awarded, from how many
    buyers, and over which period.

    Values are never summed: a framework's value is every supplier's ceiling,
    and one notice can carry several lots — so the sentence counts awards and
    buyers only. A company with no award is not a hit (the TED rule), so
    there is no not-found sentence.
    """
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return None
    supplier = bundle.get("supplier")
    if not isinstance(supplier, dict):
        return None
    awards = int(supplier.get("awards") or 0)
    if not awards:
        return None
    buyers = int(supplier.get("buyers") or 0)
    first, last = _month_year(supplier.get("first_date")), _month_year(supplier.get("last_date"))
    lead = f"{awards:,} UK public contract award{'s' if awards != 1 else ''}"
    if buyers:
        lead += f" from {buyers:,} buyer{'s' if buyers != 1 else ''}"
    clauses: list[str | None] = [lead]
    if first and last:
        clauses.append(f"{first} to {last}" if first != last else first)
    pre_act = int(bundle.get("pre_act_awards") or 0)
    if pre_act == awards:
        clauses.append("all before the Procurement Act, when few notices named suppliers' numbers")
    return clauses_to_sentence(clauses)


# ---------------------------------------------------------------------------
# austender (AusTender — Australian Government contract notices)
# ---------------------------------------------------------------------------


def finding_austender(bundle: dict[str, Any]) -> str | None:
    """How many Commonwealth contracts this company was awarded, from whom.

    The value is the published contract values summed by OpenCheck and
    printed in full (rule 5). It is said as a sum of published values, never
    as what was paid: an amended contract's value is its latest, and a
    cancelled amendment can overwrite it. Contracts are activity, never
    ownership or risk. A company with no notices has no card.
    """
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return None
    supplier = bundle.get("supplier")
    if not isinstance(supplier, dict):
        return None
    n = int(supplier.get("contracts") or 0)
    if not n:
        return None
    value = int(supplier.get("value_aud") or 0)
    agencies = int(supplier.get("buyers") or 0)
    first = str(supplier.get("first_date") or "")[:4]
    last = str(supplier.get("last_date") or "")[:4]
    span = f" {first}–{last}" if first and last and first != last else (f" {last}" if last else "")
    lead = (
        f"Australian Government contracts{span}: "
        f"{n:,} {'notice' if n == 1 else 'notices'}, published values totalling AUD {value:,}"
    )
    agency_clause = f"from {agencies:,} {'agency' if agencies == 1 else 'agencies'}" if agencies else None
    # How the ABN was reached (ACN-implied or filed) is said on the card's
    # footnote: a third clause would always fall past the sentence's cap.
    return clauses_to_sentence([lead, agency_clause])


# ---------------------------------------------------------------------------
# mtender_moldova (MTender — Moldovan public procurement awards)
# ---------------------------------------------------------------------------


def _md_month(day: str) -> str:
    """``2026-03-03`` → ``March 2026``; anything else unchanged."""
    import calendar

    try:
        year, month = day[:4], int(day[5:7])
        return f"{calendar.month_name[month]} {year}"
    except (ValueError, IndexError):
        return day


def finding_prozorro_ukraine(bundle: dict[str, Any]) -> str | None:
    """How many Ukrainian public contracts this company signed.

    Active and terminated contracts are counted (pending and cancelled ones
    are not), and the terminated ones are said as "since ended": Prozorro
    gives a contract that status when it ends, carried out or ended early,
    so "terminated" would read as a contract broken off. The count comes
    second, ahead of the value, so the 140-character cap drops the buyers
    first (Epicentr K lost it there, 24 Nov 2026). The value is UAH contract values
    summed by OpenCheck and printed in full (rule 5). The period is the
    contracts' own signing dates; the harvest reads contracts changed since
    it began, which the card's footnote states. Contracts are activity,
    never ownership or risk. A company with none has no card.
    """
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return None
    supplier = bundle.get("supplier")
    if not isinstance(supplier, dict):
        return None
    n = int(supplier.get("contracts") or 0)
    if not n:
        return None
    value = int(supplier.get("value_uah") or 0)
    buyers = int(supplier.get("buyers") or 0)
    terminated = int(supplier.get("terminated") or 0)
    first = str(supplier.get("first_date") or "")
    last = str(supplier.get("last_date") or "")
    if first and last and first[:7] != last[:7]:
        span = f" {_md_month(first)} to {_md_month(last)}"
    elif last:
        span = f" in {_md_month(last)}"
    else:
        span = ""
    lead = f"Signed {n:,} Ukrainian public {'contract' if n == 1 else 'contracts'}{span}"
    ended_clause = f"{terminated:,} since ended" if terminated else None
    value_clause = f"UAH values totalling {value:,}"
    buyer_clause = f"with {buyers:,} {'buyer' if buyers == 1 else 'buyers'}" if buyers else None
    return clauses_to_sentence([lead, ended_clause, value_clause, buyer_clause])


def finding_mtender_moldova(bundle: dict[str, Any]) -> str | None:
    """How many Moldovan public procurements this company was awarded.

    MTender publishes awards, not contracts, so the sentence says *awarded*.
    The value is MDL award values summed by OpenCheck and printed in full
    (rule 5). The period is the awards' own, because the file the index is
    built from reaches back about a year and stops where the registry's copy
    stops. Awards are activity, never ownership or risk. A company with none
    has no card.
    """
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return None
    supplier = bundle.get("supplier")
    if not isinstance(supplier, dict):
        return None
    n = int(supplier.get("awards") or 0)
    if not n:
        return None
    value = int(supplier.get("value_mdl") or 0)
    buyers = int(supplier.get("buyers") or 0)
    first = str(supplier.get("first_date") or "")
    last = str(supplier.get("last_date") or "")
    if first and last and first[:7] != last[:7]:
        span = f" {_md_month(first)} to {_md_month(last)}"
    elif last:
        span = f" in {_md_month(last)}"
    else:
        span = ""
    lead = (
        f"Awarded {n:,} Moldovan public {'procurement' if n == 1 else 'procurements'}{span}, "
        f"MDL values totalling {value:,}"
    )
    buyer_clause = f"from {buyers:,} {'buyer' if buyers == 1 else 'buyers'}" if buyers else None
    return clauses_to_sentence([lead, buyer_clause])


# ---------------------------------------------------------------------------
# kimdis_greece (ΚΗΜΔΗΣ — Greek public contracts)
# ---------------------------------------------------------------------------


def finding_kimdis_greece(bundle: dict[str, Any]) -> str | None:
    """How many Greek public contracts this company signed, with whom.

    The value is the contracts' values without VAT, summed by OpenCheck over
    each contract's latest version and printed in full (rule 5) — a sum of
    published values, never what was paid. When the read stopped at its call
    cap the sentence says from when it counts. Contracts are activity, never
    ownership or risk. A company with no contracts has no card.
    """
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return None
    supplier = bundle.get("supplier")
    if not isinstance(supplier, dict):
        return None
    n = int(supplier.get("contracts") or 0)
    if not n:
        return None
    value = int(supplier.get("value_eur") or 0)
    authorities = int(supplier.get("buyers") or 0)
    first = str(supplier.get("first_date") or "")[:4]
    last = str(supplier.get("last_date") or "")[:4]
    span = f" {first}–{last}" if first and last and first != last else (f" {last}" if last else "")
    lead = (
        f"Greek public contracts{span}: "
        f"{n:,} {'contract' if n == 1 else 'contracts'}, values without VAT totalling EUR {value:,}"
    )
    authority_clause = (
        f"from {authorities:,} {'authority' if authorities == 1 else 'authorities'}"
        if authorities else None
    )
    since = str(bundle.get("read_from") or "")
    read_clause = (
        f"contracts posted since {since} read" if bundle.get("truncated") and since else None
    )
    return clauses_to_sentence([lead, read_clause, authority_clause])


# ---------------------------------------------------------------------------
# compras_gov_br (Compras.gov.br — Brazilian public procurement awards)
# ---------------------------------------------------------------------------


def finding_compras_gov_br(bundle: dict[str, Any]) -> str | None:
    """How many Brazilian public awards this company won, from how many buyers.

    The value is the published award values summed by OpenCheck and printed
    in full (rule 5). It is said as a sum of award values, never as what was
    paid: the publication has no contract stage. Federal, state and municipal
    bodies all buy through the system, so the buyer is never "the federal
    government". Awards are activity, never ownership or risk. A company with
    no awards has no card.
    """
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return None
    supplier = bundle.get("supplier")
    if not isinstance(supplier, dict):
        return None
    n = int(supplier.get("awards") or 0)
    if not n:
        return None
    value = int(supplier.get("value_brl") or 0)
    buyers = int(supplier.get("buyers") or 0)
    first = str(supplier.get("first_date") or "")[:4]
    last = str(supplier.get("last_date") or "")[:4]
    span = f" {first}–{last}" if first and last and first != last else (f" {last}" if last else "")
    lead = (
        f"Brazilian public procurement awards{span}: "
        f"{n:,} {'award' if n == 1 else 'awards'}, published values totalling BRL {value:,}"
    )
    buyer_clause = f"from {buyers:,} public {'body' if buyers == 1 else 'bodies'}" if buyers else None
    return clauses_to_sentence([lead, buyer_clause])


# ---------------------------------------------------------------------------
# bg_ppa (CAIS EOP — Bulgarian public contracts)
# ---------------------------------------------------------------------------


def finding_bg_ppa(bundle: dict[str, Any]) -> str | None:
    """How many Bulgarian public contracts this company signed, with how many buyers.

    Values are the published contract values summed by OpenCheck, printed in
    full and per currency (BGN until 2025, EUR from 2026): two currencies are
    never added together, and a framework agreement's value (the agreement's,
    shared by its parties) is never in the sum. Contracts are activity, never ownership or risk. A
    company with no contracts has no card.
    """
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return None
    supplier = bundle.get("supplier")
    if not isinstance(supplier, dict):
        return None
    n = int(supplier.get("contracts") or 0)
    if not n:
        return None
    first = str(supplier.get("first_date") or "")[:4]
    last = str(supplier.get("last_date") or "")[:4]
    span = f" {first}–{last}" if first and last and first != last else (f" {last}" if last else "")
    buyers = int(supplier.get("buyers") or 0)
    lead = f"Bulgarian public contracts{span}: {n:,} {'contract' if n == 1 else 'contracts'}"
    if buyers:
        lead += f" with {buyers:,} public {'body' if buyers == 1 else 'bodies'}"
    totals = [
        f"{cur} {int(supplier.get(key) or 0):,}"
        for cur, key in (("BGN", "value_bgn"), ("EUR", "value_eur"))
        if supplier.get(key)
    ]
    # Short enough to fit the 140-character cap with two nine-digit sums
    # (Sopharma Trading's did not, and the cap dropped every clause but the
    # lead); the card says framework agreements are left out.
    value_clause = f"published values {' and '.join(totals)}" if totals else None
    return clauses_to_sentence([lead, value_clause])


# ---------------------------------------------------------------------------
# seao_quebec (SEAO — Québec public contracts)
# ---------------------------------------------------------------------------


def finding_seao_quebec(bundle: dict[str, Any]) -> str | None:
    """How many Québec public contracts this company won, from how many buyers.

    The value is the published award values summed by OpenCheck and printed
    in full (rule 5), said as a sum of award values, never as what was paid.
    Buyers are departments, agencies, the education and health networks and
    municipalities, so they are "Québec public bodies", never "the
    government". Awards are activity, never ownership or risk. A company with
    no awards has no card.
    """
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return None
    supplier = bundle.get("supplier")
    if not isinstance(supplier, dict):
        return None
    n = int(supplier.get("awards") or 0)
    if not n:
        return None
    value = int(supplier.get("value_cad") or 0)
    buyers = int(supplier.get("buyers") or 0)
    first = str(supplier.get("first_date") or "")[:4]
    last = str(supplier.get("last_date") or "")[:4]
    span = f" {first}–{last}" if first and last and first != last else (f" {last}" if last else "")
    lead = (
        f"Québec public contracts{span}: "
        f"{n:,} {'award' if n == 1 else 'awards'}, published values totalling CAD {value:,}"
    )
    buyer_clause = (
        f"from {buyers:,} public {'body' if buyers == 1 else 'bodies'}" if buyers else None
    )
    return clauses_to_sentence([lead, _federal_bridge_clause(bundle), buyer_clause])


def _federal_bridge_clause(bundle: dict[str, Any]) -> str | None:
    """For a federal corporation reached through the REQ bridge: the NEQ is
    OpenCheck's match, said on the card (the federal companies ticket).
    Second in the sentence, so the 140-character cap never drops it."""
    bridge = bundle.get("federal_bridge")
    if not isinstance(bridge, dict):
        return None
    from .sources.req_quebec_bridge import TIER_DATE

    on = "name and date" if bridge.get("tier") == TIER_DATE else "name and postcode"
    return f"NEQ matched by OpenCheck on {on}"


# ---------------------------------------------------------------------------
# dgcp_dominican (DGCP — Dominican Republic public procurement)
# ---------------------------------------------------------------------------


def finding_dgcp_dominican(bundle: dict[str, Any]) -> str | None:
    """How many Dominican public contracts this company won, and its standing
    in the supplier register when that is not "active".

    The value is the contract values summed by OpenCheck in Dominican pesos
    over contracts not cancelled, printed in full (rule 5) — a sum of
    published values, never what was paid. The register's standing is said in
    its own word beside the English (a suspension is not a debarment); the
    risk layer decides what a debarment means. A supplier with no contracts
    and an active registration has no card.
    """
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return None
    supplier = bundle.get("supplier")
    if not isinstance(supplier, dict):
        return None
    from .bods.mappers.dominican_republic import dgcp_status_words

    totals = bundle.get("totals") or {}
    n = int(totals.get("contracts") or 0)
    status = str(supplier.get("status") or "").strip()
    standing = (
        f"supplier registration {dgcp_status_words(status)}"
        if status and status.lower() != "activo" else None
    )
    if not n:
        return clauses_to_sentence([
            "No Dominican public contracts published", standing,
        ]) if standing else None
    value = int(totals.get("value_dop") or 0)
    buyers = int(totals.get("buyers") or 0)
    first = str(totals.get("first_date") or "")[:4]
    last = str(totals.get("last_date") or "")[:4]
    span = f" {first}–{last}" if first and last and first != last else (f" {last}" if last else "")
    lead = (
        f"Dominican public contracts{span}: "
        f"{n:,} {'contract' if n == 1 else 'contracts'}, values not cancelled totalling DOP {value:,}"
    )
    buyer_clause = (
        f"from {buyers:,} buying {'unit' if buyers == 1 else 'units'}" if buyers else None
    )
    return clauses_to_sentence([lead, standing, buyer_clause])


# ---------------------------------------------------------------------------
# wikidata
# ---------------------------------------------------------------------------


#: Wikidata ``instance of`` labels that read as a description in English. The
#: first instance label used to be printed as "described as a <label>", and on
#: Shell plc the first label was "concern" — Wikidata's class for a business
#: group (Q167037, *Konzern*), which in a sentence reads as an emotional state.
#: A class label is a key in a taxonomy, not a description (the Phase 133
#: argument about FollowTheMoney slugs, again); it is printed as a description
#: only when it ends in a word a reader would use for a company, and otherwise
#: quoted as Wikidata's own term. Word-final match, so "public company",
#: "multinational corporation" and "state-owned enterprise" all pass.
_WIKIDATA_READABLE_CLASS_ENDINGS: tuple[str, ...] = (
    "company", "corporation", "enterprise", "business", "firm", "bank",
    "partnership", "cooperative", "co-operative", "foundation", "trust",
    "fund", "insurer", "organisation", "organization", "institution",
    "agency", "authority", "association", "charity", "conglomerate",
    "manufacturer", "retailer", "airline", "university", "subsidiary",
    "holding", "group",
)


#: A class that names the subject's legal form is the one a due-diligence
#: reader needs first: Shell is "a public company" before it is "an oil company".
_WIKIDATA_LEGAL_FORM_PREFIXES: tuple[str, ...] = (
    "public", "private", "limited", "unlimited", "joint-stock", "joint stock",
    "listed", "state-owned", "government-owned", "publicly traded",
)


def _wikidata_type_clause(instances: list[dict[str, Any]]) -> str | None:
    """"described as a public company", or Wikidata's own word in quotes.

    SPARQL returns ``instance_of`` in no set order, so the label is chosen by
    a fixed rule rather than taken first: Shell's row read "described as a
    public company" on one run and "an oil company" on the next, with no
    change on Wikidata (the type-clause ticket, 14 Dec 2026). A readable
    class that names a legal form comes first, then any other readable class,
    each alphabetically; with no readable class, the first label
    alphabetically is quoted.
    """
    labels = [str((i or {}).get("label") or "").strip() for i in instances]
    labels = sorted(
        {lbl for lbl in labels if lbl and not lbl.startswith("Q")}, key=str.casefold
    )
    if not labels:
        return None
    readable = [
        lbl for lbl in labels if lbl.lower().split()[-1] in _WIKIDATA_READABLE_CLASS_ENDINGS
    ]
    legal_form = [
        lbl
        for lbl in readable
        if any(lbl.lower().startswith(f"{p} ") for p in _WIKIDATA_LEGAL_FORM_PREFIXES)
    ]
    chosen = legal_form or readable
    if chosen:
        return f"described as {_article(chosen[0])} {chosen[0]}"
    return f"classed on Wikidata as “{labels[0]}”"


def _wikidata_lead_owner(owners: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The holder a Wikidata row sentence leads with: the largest current one.

    SPARQL returns rows in no set order, and the order changed between WDQS
    v1 and v2, so ``owners[0]`` once made Equinor's row read "Government
    Pension Fund Norway holds 3.45%" beside the state's 67% (the Wikidata
    lead-holder ticket, 14 Dec 2026). A holding whose end date has passed is
    never the lead, since the sentence says "holds". Holders with a share come
    before holders without one, the larger share first, then by name. A
    holder's share of the votes counts as its share here: the sentence says
    which it is.
    """
    today = datetime.now().date().isoformat()

    def current(owner: dict[str, Any]) -> bool:
        end = str(owner.get("end_date") or "").strip()[:10]
        return not end or end > today

    def share(owner: dict[str, Any]) -> float | None:
        values = []
        for key in ("share_percent", "voting_percent"):
            try:
                value = float(owner.get(key))  # type: ignore[arg-type]
            except (TypeError, ValueError):
                continue
            if value == value:  # NaN is no share
                values.append(value)
        return max(values, default=None)

    candidates = [
        o
        for o in owners
        if isinstance(o, dict)
        and current(o)
        and str(o.get("name") or "").strip()
        and not o.get("unnamed_as")  # a kind of holder, not a holder
    ]
    if not candidates:
        return None

    def key(owner: dict[str, Any]) -> tuple[int, float, str]:
        value = share(owner)
        name = str(owner.get("name") or "").casefold()
        return (0 if value is not None else 1, -(value or 0.0), name)

    return min(candidates, key=key)


def finding_wikidata(summary: dict[str, Any]) -> str | None:
    """What Wikidata says this subject is, and who is above it.

    Deviation: only three identifier schemes are parsed out of the SPARQL
    result (LEI, OpenCorporates, ISIN), so "7 identifiers published" cannot
    occur — the count is of the cross-identifiers the adapter actually
    captured, and it is last because identifiers do not change a decision
    (rule 3).

    Wikidata's own note on ``share_percent`` is that it is indicative — it
    conflates capital, voting and time — which is why the stake is worded by
    :func:`holding_clause` and never by a control word below 50%.
    """
    if not summary:
        return None

    if summary.get("is_person"):
        positions = summary.get("positions") or []
        position = str((positions[0] if positions else {}).get("label") or "").strip()
        started = human_date((positions[0] if positions else {}).get("start"))
        if position and started:
            lead: str | None = f"recorded as {position} since {started}"
        elif position:
            lead = f"recorded as {position}"
        else:
            lead = None
        citizenships = [str(c.get("label") or "") for c in (summary.get("citizenships") or [])]
        joined = _join_names(citizenships)
        return clauses_to_sentence([lead, f"citizen of {joined}" if joined else None], sep="; ")

    owner = _wikidata_lead_owner(summary.get("controlling_owners") or [])
    parents = [str(p.get("label") or "") for p in (summary.get("parent_orgs") or [])]
    if owner:
        lead = holding_clause(
            owner.get("name"), owner.get("share_percent"), owner.get("voting_percent")
        )
    elif parents:
        lead = f"part of {_join_names(parents)}"
    else:
        lead = None

    type_clause = _wikidata_type_clause(summary.get("instance_of") or [])

    identifiers = summary.get("identifiers") or {}
    id_clause = (
        f"{plural(len(identifiers), 'cross-identifier')} published" if identifiers else None
    )

    return clauses_to_sentence([lead, type_clause, id_clause], sep="; ")


# ---------------------------------------------------------------------------
# everypolitician
# ---------------------------------------------------------------------------


def finding_everypolitician(
    hit_summary: str, related_party: str, *, former: bool = False
) -> str | None:
    """What an EveryPolitician record on the report is, said plainly.

    Unlike every other template here, this describes a **name match on a
    related party**, not a fact about the subject. EveryPolitician holds
    politicians, and the subject of an OpenCheck lookup is a company; the row
    exists because a person named in the company's records shares a name with
    a record in the PEP dataset.

    The sentence therefore says what it is and what it is not, in the wording
    the risk layer already uses for the same finding: a name match is not an
    identity match, and being a PEP is not a finding of wrongdoing. Rule 2
    (assert nothing about risk) is not breached — a PEP listing is what the
    source published, and the sentence draws no conclusion from it.
    """
    party = (related_party or "").strip()
    detail = (hit_summary or "").strip()
    # Phase 220: a party whose every link in the company's records has ended
    # is still screened — and named as former, not as a party on file today.
    named = "a former party named" if former else "a party named"
    # The caveat rides in the lead clause, not as a trailing one: clauses are
    # dropped from the end to meet the length cap, and "not confirmed to be
    # the same person" is the one clause that must never be the one that goes.
    lead = (
        f"Possible name match only for {party}, {named} in this "
        "company's records — not confirmed to be the same person"
        if party
        else f"Possible name match only for {named} in this company's "
        "records — not confirmed to be the same person"
    )
    return clauses_to_sentence(
        [lead, f"listed as {detail}" if detail else None],
        sep="; ",
    )


# ---------------------------------------------------------------------------
# gemi_greece
# ---------------------------------------------------------------------------


def finding_gemi_greece(bundle: dict[str, Any]) -> str | None:
    """What ΓΕΜΗ holds: status, since when, and who is on file.

    The owner/officer split follows ``persons[].category`` — ``Εταίροι`` are
    partners with real holdings, ``Διοικητικό συμβούλιο`` are board members.

    An **ΑΕ publishes no partners at all**: its share register is not part of
    ΓΕΜΗ publicity. This sentence therefore never says owners are missing,
    absent or withheld for a Greek company — it reports what is on file and
    stops. Saying "no owners found" would read as a transparency failure where
    the register is simply doing what Greek law provides.
    """
    from .sources.gemi_greece import (  # local import avoids circular
        CATEGORY_BOARD,
        CATEGORY_PARTNERS,
        english_label,
        parse_percentage,
        status_is_active,
    )

    company = bundle.get("company")
    if not isinstance(company, dict):
        return None

    people = [p for p in (company.get("persons") or []) if isinstance(p, dict)]
    partners = [p for p in people if str(p.get("category") or "").strip() == CATEGORY_PARTNERS]
    board = [p for p in people if str(p.get("category") or "").strip() == CATEGORY_BOARD]

    status_label = english_label("companyStatuses", company.get("status"))
    active = status_is_active(company.get("status"))
    since = human_date(company.get("incorporationDate"))
    if active and since:
        lead: str | None = f"Active since {since}"
    elif status_label and since:
        lead = f"{status_label}, registered {since}"
    elif status_label:
        lead = status_label
    elif since:
        lead = f"Registered {since}"
    else:
        lead = None

    # The largest declared holding is the most informative single fact about
    # a partnership, so it leads the ownership clause where one exists.
    partner_clause: str | None = None
    if partners:
        best = max(
            partners,
            key=lambda p: parse_percentage(p.get("percentage")) or 0.0,
        )
        partner_clause = holding_clause(
            str(best.get("personName") or best.get("businessName") or "").strip() or None,
            parse_percentage(best.get("percentage")),
        )
        if partner_clause and len(partners) > 1:
            partner_clause = (
                f"{plural(len(partners), 'partner')} on file, "
                f"the largest {partner_clause}"
            )
        elif not partner_clause:
            partner_clause = f"{plural(len(partners), 'partner')} on file"

    board_clause = f"{plural(len(board), 'board member')} listed" if board else None

    return clauses_to_sentence([lead, partner_clause, board_clause])


# ---------------------------------------------------------------------------
# climatetrace — GEM ownership tracker + Climate TRACE emissions
# ---------------------------------------------------------------------------


def finding_climatetrace(bundle: dict[str, Any]) -> str | None:
    """Energy-asset footprint and corporate status per the ownership tracker.

    Reads the fetch bundle: ``entity_status`` (dissolved/amalgamated/joint
    venture — the August 2026 lifecycle fields), ``projects`` (the GEOT
    ownership-closure totals) and ``emissions`` (the satellite-derived
    aggregate). A dissolved or amalgamated status leads — it changes a
    decision more than any asset count (rule 3). The status is worded
    "recorded as": it is the tracker's record, not a registry filing.
    """
    if not bundle or bundle.get("is_stub"):
        return None

    entity_status = bundle.get("entity_status") or {}
    status = entity_status.get("status")
    status_clause: str | None = None
    if status == "amalgamated":
        successor = entity_status.get("merged_into_name")
        status_clause = (
            f"recorded as amalgamated into {successor}"
            if successor
            else "recorded as amalgamated into another entity"
        )
    elif status == "dissolved":
        status_clause = "recorded as dissolved"

    jv_clause = "identified as a joint venture" if entity_status.get("jv") else None

    projects = bundle.get("projects")
    projects_clause: str | None = None
    if isinstance(projects, dict):
        live, operating, _controlled = (projects.get("total") or [0, 0, 0])[:3]
        if live:
            projects_clause = f"{plural(int(live), 'live energy project')} on file"
            if operating:
                projects_clause += f" ({int(operating)} operating)"
        else:
            projects_clause = "no live energy projects on file"

    emissions = bundle.get("emissions") or {}
    emissions_clause: str | None = None
    try:
        total_co2e = float(emissions.get("total_co2e_tonnes") or 0)
    except (TypeError, ValueError):
        total_co2e = 0.0
    if total_co2e > 0:
        year = emissions.get("year") or 2024
        if total_co2e >= 1_000_000:
            quantity = f"{total_co2e / 1_000_000:.1f} Mt"
        else:
            quantity = f"{total_co2e:,.0f} t"
        emissions_clause = f"{year} emissions estimated at {quantity} CO₂e"

    return clauses_to_sentence(
        [status_clause, projects_clause, emissions_clause, jv_clause], sep="; "
    )


# --------------------------------------------------------------------------
# eiti_assessment (the EITI Company Assessment of its supporting companies)
# --------------------------------------------------------------------------

#: EITI's own expectation-6 results, mapped to a clause that says what EITI
#: concluded without upgrading it into a claim about the company's ownership.
#: "Not available" is a statement about the *assessment*, not the company —
#: rule 10 (state absence in the same voice as presence) is why it gets a
#: clause of its own rather than being dropped, and rule 2 (assert nothing
#: about risk) is why none of these read as a judgement.
_EITI_BO_CLAUSES: dict[str, str] = {
    "expectation met": "recorded by EITI in {year} as disclosing its beneficial owners",
    "expectation partially met": (
        "recorded by EITI in {year} as partially disclosing its beneficial owners"
    ),
    "expectation not met": (
        "recorded by EITI in {year} as not disclosing its beneficial owners"
    ),
    "not applicable": "not assessed by EITI in {year} on beneficial ownership disclosure",
    "not available": "not assessed by EITI in {year} on beneficial ownership disclosure",
}


def finding_eiti_assessment(bundle: dict[str, Any]) -> str | None:
    """One sentence for the EITI Company Assessment row.

    Says the beneficial ownership assessment first, then the declared
    subsidiaries. **That order is load-bearing**: ``clauses_to_sentence`` drops
    *trailing* clauses to fit :data:`MAX_FINDING_CHARS`, so a template that
    puts its most important clause last loses exactly the thing it was written
    to say. An earlier draft opened with "Assessed by EITI in 2025" and the
    140-character cap silently ate the disclosure clause on every company with
    a subsidiary list.

    Two rules bite hard here.

    **Assert nothing about risk or corroboration.** An expectation EITI records
    as "not met" is a disclosure gap, not a finding against the company, and
    this sentence must not imply otherwise. Every clause is phrased as
    something *EITI recorded*, because that is all that is known.

    **State absence in the same voice as presence.** A company EITI did not
    assess on beneficial ownership gets a clause saying so, rather than a
    sentence that quietly omits the subject and reads as though the question
    was never asked.
    """
    if not bundle or bundle.get("is_stub"):
        return None

    assessments: dict[str, Any] = bundle.get("assessments") or {}
    years = [y for y in assessments if str(y).strip()]
    if not years:
        return None
    year = max(years, key=lambda y: (len(y), y))

    clauses: list[str | None] = []

    result = ((assessments.get(year) or {}).get("exp_6") or {}).get("result") or ""
    result = result.strip()
    if result:
        clauses.append(
            _EITI_BO_CLAUSES.get(
                result.lower(),
                # An unrecognised result still reports that EITI reached one,
                # rather than guessing at what it meant.
                "assessed by EITI in {year} on beneficial ownership disclosure "
                f"({result})",
            ).format(year=year)
        )
    else:
        clauses.append(f"assessed by EITI in {year}")

    subs = bundle.get("subsidiaries") or []
    if subs:
        countries = {
            (s.get("country") or "").strip()
            for s in subs
            if (s.get("country") or "").strip()
        }
        clause = f"declared {len(subs)} controlled subsidiar" + (
            "y" if len(subs) == 1 else "ies"
        )
        if len(countries) > 1:
            clause += f" across {len(countries)} implementing countries"
        elif len(countries) == 1:
            clause += f" in {next(iter(countries))}"
        clauses.append(clause)
    else:
        # Said out loud rather than omitted: a reader who sees no subsidiary
        # clause cannot otherwise tell "declared none" from "we didn't look".
        clauses.append("no subsidiary list carried in the EITI data")

    return clauses_to_sentence(clauses)


# --------------------------------------------------------------------------
# eiti_soe (EITI's roster of state-owned enterprises)
# --------------------------------------------------------------------------


def finding_meip(bundle: dict[str, Any]) -> str | None:
    """One sentence for the OECD-UNSD MEIP register (Phase 208).

    The register's assertion is *membership*: this company is one of the 500
    group heads, or belongs to one of their groups. That leads, with the
    group's name for a member — the fact that changes a decision — and the
    number of subsidiaries listed for a head, because the head-mode card is
    the doorway to the Subsidiaries tab and the count is the register's own
    row count (rule 4: reporting, not arithmetic). The OECD's hierarchy
    classification of the membership (Known / Partial / Unknown) comes next:
    it is the only signal the file gives of how much of the chain the
    register actually resolved. The edition date closes the sentence, since
    the register is annual and a 2024 membership is a claim about 2024.

    **Never "owned by".** MEIP records group membership under a statistical
    methodology, as ``unknownInterest`` with no share and no dates, and the
    Phase 208 review found the head row's LEI belongs to another entity in
    the group for roughly 4% of groups. So the sentence says "in the X group"
    and lets the group head's own card, and GLEIF's Level 2 beside it, say
    who consolidates whom.

    **A LEI on two records is said** (rule 6): 113 companies are listed in two
    groups — AXA Banque Financement under AXA and under BNP Paribas — and a
    sentence naming one group would assert a certainty the register does not
    have.
    """
    if not bundle or bundle.get("is_stub"):
        return None
    records = bundle.get("records") or []
    if not records:
        return None

    clauses: list[str | None] = []
    edition = human_date(bundle.get("edition"))
    heads = [r for r in records if r.get("mode") == "mne_head"]
    members = [r for r in records if r.get("mode") != "mne_head"]

    if heads:
        head = heads[0]
        total = head.get("subsidiaries_total")
        clauses.append(
            f"one of the {GROUP_COUNT_WORDS} largest multinational enterprise groups"
        )
        if isinstance(total, int):
            noun = "subsidiary" if total == 1 else "subsidiaries"
            clauses.append(f"with {total:,} {noun} listed")
    elif members:
        groups: list[str] = []
        for r in members:
            name = ((r.get("group") or {}).get("name") or "").strip()
            if name and name not in groups:
                groups.append(name)
        if len(groups) == 1:
            clauses.append(f"listed in the {groups[0]} group")
        elif len(groups) > 1:
            clauses.append(f"listed in {len(groups)} groups: {' and '.join(groups)}")
        else:
            clauses.append("listed as a group member")
        hierarchy = (members[0].get("hierarchy") or "").strip()
        if hierarchy and hierarchy.lower() != "mne head":
            clauses.append(f"hierarchy {hierarchy.lower()}")

    if edition:
        clauses.append(f"register of {edition}")

    return clauses_to_sentence(clauses)


#: Rule 4 forbids arithmetic; the OECD's own framing is "the 500 largest
#: MNEs", and the spelled-out figure is that framing, not a count of rows.
GROUP_COUNT_WORDS = "500"


def finding_eiti_soe(bundle: dict[str, Any]) -> str | None:
    """One sentence for the EITI state-owned enterprise roster.

    The roster's assertion — this company is state-owned, in this country —
    leads, because it is the only thing here that changes a decision and it is
    what the ``STATE_CONTROLLED`` signal rests on. Reporting years come second
    (a 2017 entry and a 2024 one are not the same claim about today), and
    whether EITI carries a link to the company's audited financial statements
    comes last.

    **The country name is EITI's own ``country_name`` column, never a
    conversion of the ISO code.** Rule 4 bars turning `ZM` into "Zambia"
    ourselves; EITI publishes both, so the sentence uses the one EITI wrote.

    **The audited-financials clause is stated in both directions** (rule 6).
    For a state-owned enterprise, whether its accounts are reachable is exactly
    the transparency fact this dataset uniquely carries, and a sentence that
    silently omitted it when the link is missing would read as though the
    question had not been asked. It describes EITI's roster, not the company:
    "no audited financial statement link" says EITI holds none, and says
    nothing about whether the company publishes accounts elsewhere.

    Deliberately **not** said: which government body controls the enterprise.
    EITI's roster asserts state ownership without naming the organ, and it does
    so for every company in it — a clause identical on all 194 rows is noise in
    a 140-character sentence. It is on the card and in the BODS annotation,
    where there is room to explain it.
    """
    if not bundle or bundle.get("is_stub"):
        return None
    if not bundle.get("is_state_owned"):
        return None

    clauses: list[str | None] = []

    country = (bundle.get("country_name") or "").strip()
    clauses.append(
        f"listed as a state-owned enterprise in {country}"
        if country
        else "listed as a state-owned enterprise"
    )

    years = [str(y).strip() for y in (bundle.get("years") or []) if str(y).strip()]
    if years:
        first, last = min(years), max(years)
        clauses.append(
            f"reported {first}" if first == last else f"reported {first}\u2013{last}"
        )

    clauses.append(
        "with a link to its audited financial statements"
        if (bundle.get("audited_financial_statement") or "").strip()
        else "no audited financial statement link"
    )

    return clauses_to_sentence(clauses)




# --------------------------------------------------------------------------
# Zambia EITI data portal
# --------------------------------------------------------------------------


def finding_eiti_zambia(bundle: dict[str, Any]) -> str | None:
    """One sentence for the Zambia EITI portal.

    A WARMA water-permit offence listing leads when there is one: it is the
    only thing here that can change a decision, and it is stated as the list
    states it ("listed by WARMA: …", its wording verbatim), never as a judgement (rule 7). The
    most recent year of ZRA tax payments comes next, as a **count of payment
    records** — the portal's tables are summed by OpenCheck, and rule 4 keeps
    OpenCheck's arithmetic off this sentence (the totals are on the card,
    labelled). The mining-rights count comes last.
    """
    if not bundle or bundle.get("is_stub"):
        return None
    clauses: list[str | None] = []

    offences = [o for o in bundle.get("water_offences") or [] if (o.get("offence") or "").strip()]
    if offences:
        # WARMA's own wording, verbatim (rule 5).
        clauses.append(f"listed by WARMA: {offences[0]['offence']}")

    tax = bundle.get("zra_tax") or []
    if tax:
        latest = tax[0]
        n = int(latest.get("payments") or 0)
        clauses.append(
            f"{plural(n, 'tax payment')} recorded by the Zambia Revenue Authority in {latest['year']}"
        )

    licences = bundle.get("licences") or []
    if licences:
        clauses.append(f"{plural(len(licences), 'mining right')} in the cadastre")
    elif tax:
        clauses.append("no mining rights matched in the cadastre")

    return clauses_to_sentence(clauses)


# --------------------------------------------------------------------------
# ESTMA (payments to governments reported under Canada's Act)
# --------------------------------------------------------------------------


def finding_estma(bundle: dict[str, Any]) -> str | None:
    """One sentence for the ESTMA payments data.

    Leads with the latest year: the payees and countries the company's own
    report names, as **counts of what was filed** (rule 4 — the CAD totals
    are OpenCheck's sums of the payee lines, and stay on the card, labelled).
    An entity whose payments are filed in another entity's report says whose,
    and never reads as having paid nothing (rule 6). Reporting on behalf of
    other entities is said last; it is a reporting arrangement, never
    ownership, so no ownership word is used (rule 7).
    """
    if not bundle or bundle.get("is_stub"):
        return None
    entities = bundle.get("entities") or []
    if not entities:
        return None
    entity = entities[0]
    reports = entity.get("reports") or []
    if not reports:
        return None
    year = reports[0].get("year")
    same_year = [r for r in reports if r.get("year") == year]
    own = [r for r in same_year if not r.get("included_in")]
    clauses: list[str | None] = []
    if own:
        report = own[0]
        payees = int(report.get("payee_count") or 0)
        countries = len(report.get("by_country") or [])
        lead = (
            f"Reported payments to {plural(payees, 'government payee')} in "
            f"{plural(countries, 'country', 'countries')} for {year}"
        )
        if len(own) > 1:
            lead += f", in {len(own)} reports for that year"
        elif report.get("project_count"):
            lead += f", across {plural(int(report['project_count']), 'project')}"
        clauses.append(lead)
    else:
        parent = same_year[0].get("included_in") or {}
        clauses.append(
            f"Payments for {year} filed in the report of "
            f"{parent.get('name') or parent.get('estma_id')}"
        )
    includes = entity.get("includes") or {}
    others = len(includes.get("entities") or [])
    if others:
        clauses.append(f"its report also covers {plural(others, 'other entity', 'other entities')}")
    return clauses_to_sentence(clauses, sep="; ")


# --------------------------------------------------------------------------
# NRGI National Oil Company Database
# --------------------------------------------------------------------------


def finding_nrgi_noc(bundle: dict[str, Any]) -> str | None:
    """One sentence for NRGI's National Oil Company Database.

    Says that NRGI lists the company and for which years it has figures, then
    what the latest year's report says about audit. No amount: NRGI's figures
    are its own conversions and derivations and stay on the card, labelled.
    Inclusion in NRGI's list is not ownership, so no owner or state share is
    said (rule 1).
    """
    if not bundle or bundle.get("is_stub"):
        return None
    companies = bundle.get("companies") or []
    if not companies:
        return None
    company = companies[0]
    years = company.get("years") or []
    if not years:
        return None
    from .bods.mappers.nrgi_noc import nrgi_year_span

    span = nrgi_year_span([y.get("year") or "" for y in years])
    clauses: list[str | None] = [
        f"National oil company in NRGI's database, figures for {span}"
    ]
    latest = years[0]
    if "transfers_total" in (latest.get("figures") or {}):
        clauses.append(f"transfers to government stated for {latest['year']}")
    audited = (latest.get("answers") or {}).get("audited")
    if audited is True:
        clauses.append(f"{latest['year']} report externally audited")
    elif audited is False:
        clauses.append(f"{latest['year']} report not externally audited")
    if len(companies) > 1:
        clauses.append(f"{plural(len(companies) - 1, 'other NRGI entry', 'other NRGI entries')} linked")
    return clauses_to_sentence(clauses, sep="; ")


# --------------------------------------------------------------------------
# Hong Kong Companies Registry
# --------------------------------------------------------------------------


def finding_cr_hongkong(bundle: dict[str, Any]) -> str | None:
    """What the Hong Kong Companies Registry's open data says: live, what kind
    of company, since when.

    **"Live" is the dataset's own claim, not an inference.** The Registry
    publishes *Registered Office Address of Live Local Companies*: a company is
    in it because the Registry treats it as live, and it carries no status
    field to contradict that. So the lead clause is stated plainly.

    The company type is the Registry's own wording, lower-cased to sit inside
    the sentence ("Private company limited by shares" → "live private company
    limited by shares"). Incorporation comes next, then a re-domiciliation
    date where the Registry has one — the rare case of a company that moved
    its place of incorporation into Hong Kong.

    Deliberately **not** said: that officers, secretaries or shareholders are
    missing. The open data never carries them for any company, so a clause
    saying so would be identical on every row and read as a finding about
    this company when it is a fact about the dataset.
    """
    from .sources.cr_hongkong import clean_field, parse_hk_date  # local import avoids circular

    if not bundle or bundle.get("is_stub"):
        return None
    company = bundle.get("company")
    if not isinstance(company, dict):
        return None

    company_type = clean_field(company.get("Company_Type"))
    lead = f"Live {company_type[0].lower()}{company_type[1:]}" if company_type else (
        "Live on the companies register"
    )
    incorporated = human_date(parse_hk_date(company.get("Date_of_Incorporation")))
    redomiciled = human_date(parse_hk_date(company.get("Re-domiciliation_Date")))

    return clauses_to_sentence(
        [
            lead,
            f"incorporated {incorporated}" if incorporated else None,
            f"re-domiciled into Hong Kong {redomiciled}" if redomiciled else None,
        ]
    )


# --------------------------------------------------------------------------
# Taiwan — Ministry of Economic Affairs company register (GCIS)
# --------------------------------------------------------------------------

#: The register's status wording in English, for the lead clause. A wording
#: not listed is quoted as filed.
_TW_STATUS_WORDS: dict[str, str] = {
    "核准設立": "Active",
    "核准登記": "Registered",
    "解散": "Dissolved, in liquidation",
    "撤銷": "Registration revoked",
    "廢止": "Registration annulled",
    "破產": "Bankrupt",
    "重整": "In reorganisation",
    "合併解散": "Dissolved by merger",
    "分割解散": "Dissolved by division",
    "解散已清算完結": "Dissolved, liquidation completed",
    "撤銷已清算完結": "Revoked, liquidation completed",
    "廢止已清算完結": "Annulled, liquidation completed",
}


def finding_gcis_taiwan(bundle: dict[str, Any]) -> str | None:
    """What Taiwan's company register says: status and form, when it was set
    up, who sits on the board, and how much of the company the board holds.

    * **Not found** says what the number is instead (a branch, a sole-trader
      business) when the platform knows, from the coverage note.
    * The **holdings** clause says what the register files and nothing more:
      the directors' and supervisors' holdings (Company Act art. 393), never
      "the shareholders" or ownership — the register keeps no list of
      shareholders, and the 10%-shareholder filings are not public.
    * Legal-person directors are counted because they are the register's
      corporate parents; they are never called owners.
    """
    from .bods.mappers.taiwan import (  # local import avoids circular
        tw_foreign_prefix,
        tw_holders,
        tw_legal_form,
        tw_legal_person,
        tw_percentages,
        tw_position,
        tw_vacant_rows,
    )
    from .sources.gcis_taiwan import parse_roc_date

    if not bundle:
        return None
    if bundle.get("not_found"):
        return bundle.get("coverage_note") or None
    if bundle.get("is_stub"):
        return None
    company = bundle.get("company")
    if not isinstance(company, dict):
        return None

    name = str(company.get("Company_Name") or "")
    status = str(company.get("Company_Status_Desc") or "").strip()
    status_words = _TW_STATUS_WORDS.get(status) or (f"Status {status}" if status else None)
    form = tw_legal_form(name)
    form_words = form.split(" (")[0].lower() if form else None
    if tw_foreign_prefix(name):
        # A foreign company's Taiwan registration: "Registered" would repeat
        # itself, so only a non-live status is said.
        form_words = "foreign company registered in Taiwan"
        if status in ("核准登記", "核准設立"):
            status_words = None
    lead = " ".join(p for p in (status_words, form_words) if p) or None
    if lead:
        lead = lead[0].upper() + lead[1:]
    setup = human_date(parse_roc_date(company.get("Company_Setup_Date")))

    rows = [r for r in (bundle.get("directors") or []) if isinstance(r, dict)]
    if not bundle.get("directors_read", True):
        return clauses_to_sentence(
            [lead, f"set up {setup}" if setup else None, "directors and supervisors not read"]
        )
    vacant = tw_vacant_rows(rows)
    vacant_ids = {id(r) for r in vacant}
    filled = [r for r in rows if id(r) not in vacant_ids]
    board = sum(1 for r in filled if tw_position(str(r.get("Person_Position_Name") or ""))[0] in ("boardChair", "boardMember"))
    supervisors = sum(1 for r in filled if str(r.get("Person_Position_Name") or "").strip() == "監察人")
    legal_persons = {tw_legal_person(r) for r in rows} - {""}
    pcts = tw_percentages(company, rows)
    held = tw_holders(rows)
    holding_clause = None
    if pcts:
        total = round(sum(pcts.values()), 2)
        holding_clause = f"directors and supervisors hold {percent(total)} between them"
    elif any(held.values()):
        holding_clause = "directors' and supervisors' holdings filed"

    return clauses_to_sentence(
        [
            lead,
            f"set up {setup}" if setup else None,
            plural(board, "director") if board else ("no directors on file" if rows == [] else None),
            plural(len(vacant), "seat") + " vacant" if vacant else None,
            holding_clause,
            plural(len(legal_persons), "legal person", "legal persons") + " on the board"
            if legal_persons else None,
            plural(supervisors, "supervisor") if supervisors else None,
        ]
    )


# --------------------------------------------------------------------------
# South Korea — Open DART
# --------------------------------------------------------------------------


def finding_dart_korea(bundle: dict[str, Any]) -> str | None:
    """What a Korean filer's DART filings say: its listing, the largest
    shareholder and its share of common shares at the latest report's period
    end, how many holders the largest-shareholder group files, the executives,
    and how many reporters file a 5% holding report.

    * Never "owner" or "beneficial owner": Korea has no beneficial ownership
      register, and the table is the largest shareholder **and its related
      persons**, as the filing calls it.
    * No periodic report in the last eighteen months is said, so an empty
      shareholder table never reads as "none".
    """
    from .bods.mappers.korea import (  # local import avoids circular
        kr_largest_shareholder,
        kr_latest_major_reports,
        kr_name_key,
        kr_number,
        kr_shareholder_rows,
    )
    from .sources.dart_korea import LISTING_CLASSES, REPORT_CODES

    if not bundle:
        return None
    if bundle.get("not_found"):
        return bundle.get("coverage_note") or None
    if bundle.get("is_stub"):
        return None
    company = bundle.get("company")
    if not isinstance(company, dict):
        return None

    listing = LISTING_CLASSES.get(str(company.get("corp_cls") or ""))
    lead = (listing[0].upper() + listing[1:]) if listing else "DART filer"
    report = bundle.get("report")
    if not report:
        return clauses_to_sentence([
            lead,
            "periodic reports not read" if not bundle.get("reports_read", True)
            else "no periodic report filed on DART in the last eighteen months",
        ])

    kind = REPORT_CODES.get(str(report.get("reprt_code")), "periodic report")
    rows = kr_shareholder_rows(bundle.get("shareholders") or [])
    largest = kr_largest_shareholder(bundle.get("shareholders") or [])
    if not bundle.get("shareholders_read", True):
        largest_clause = "largest-shareholder table not read"
    elif largest:
        largest_clause = f"largest shareholder {largest[0]} {percent(largest[1])} ({kind})"
    elif rows:
        largest_clause = f"largest-shareholder group filed in the {kind}"
    else:
        largest_clause = f"no largest-shareholder table in the {kind}"
    group = len({kr_name_key(str(r.get("nm") or "")) for r in rows})
    executives = [r for r in (bundle.get("executives") or []) if isinstance(r, dict)]
    registered = sum(1 for r in executives if "미등기" not in str(r.get("rgist_exctv_at") or ""))
    reporters = [
        r for r in kr_latest_major_reports(bundle.get("major_holders") or [])
        if (kr_number(r.get("stkrt")) or 0) >= 5
    ]
    return clauses_to_sentence([
        lead,
        largest_clause,
        plural(group, "holder") + " in the largest-shareholder group" if group > 1 else None,
        (plural(registered, "registered executive") if registered else None)
        if bundle.get("executives_read", True) else "executives not read",
        plural(len(reporters), "holder") + " with a 5% holding report" if reporters else None,
    ], sep="; ")


# --------------------------------------------------------------------------
# Singapore ACRA
# --------------------------------------------------------------------------

#: ACRA's entity-type labels as they read inside a sentence. The register
#: pluralises one ("Variable Capital Companies") and slashes another.
_ACRA_TYPE_PHRASES: dict[str, str] = {
    "variable capital companies": "variable capital company",
    "sole proprietorship/ partnership": "sole proprietorship or partnership",
}


def _acra_type_phrase(label: str) -> str:
    key = " ".join(label.split()).lower()
    return _ACRA_TYPE_PHRASES.get(key, key)


def finding_acra_singapore(bundle: dict[str, Any]) -> str | None:
    """What ACRA's register says: status and kind of entity, since when, and
    under what name before.

    The status is the register's own label; only a label ACRA uses for a live
    entity ("Live Company", "Live", "Registered") is folded into "Live …", so a
    struck-off or liquidating company leads with its actual status, verbatim
    apart from sentence case. The type is the company type where collection 2
    gives one ("public company limited by shares"), else the entity type.

    A single former name is quoted ("formerly …"); several are counted rather
    than listed, because ACRA publishes them as numbered columns without dates
    and the order is not documented — naming one as *the* previous name would
    assert a sequence the data does not state.

    Deliberately **not** said: that officers, shareholders or beneficial owners
    are missing. The open data carries them for no entity, so the clause would
    be identical on every row and read as a finding about this one.
    ``no_of_officers`` is not used either: its meaning (current or all-time) is
    not documented, and DBS Bank's 102 suggests it is not a count of the board.
    """
    from .bods.mapper import _acra_liveness  # local import avoids circular
    from .sources.acra_singapore import clean_field, former_names

    if not bundle or bundle.get("is_stub"):
        return None
    entity = bundle.get("entity")
    if not isinstance(entity, dict):
        return None
    detail = bundle.get("detail") if isinstance(bundle.get("detail"), dict) else {}

    status = clean_field(detail.get("entity_status_description")) or clean_field(
        entity.get("uen_status_desc")
    )
    type_label = (
        clean_field(detail.get("company_type_description"))
        or clean_field(detail.get("entity_type_description"))
        or clean_field(entity.get("entity_type_desc"))
    )
    type_phrase = _acra_type_phrase(type_label) if type_label else ""

    if status and _acra_liveness(status) == "live":
        lead: str | None = f"Live {type_phrase}" if type_phrase else "Live on the register"
    elif status:
        lead = status[0].upper() + status[1:].lower()
        if type_phrase:
            lead = f"{lead}, {type_phrase}"
    else:
        lead = type_phrase[:1].upper() + type_phrase[1:] if type_phrase else None

    incorporated = human_date(clean_field(detail.get("registration_incorporation_date")))
    registered = None if incorporated else human_date(clean_field(entity.get("uen_issue_date")))

    formers = former_names(detail)
    name = clean_field(detail.get("entity_name")) or clean_field(entity.get("entity_name"))
    formers = [f for f in formers if f != name]
    if len(formers) == 1:
        former_clause: str | None = f"formerly {formers[0]}"
    elif formers:
        former_clause = f"{plural(len(formers), 'former name')} on file"
    else:
        former_clause = None

    return clauses_to_sentence(
        [
            lead,
            f"incorporated {incorporated}" if incorporated else None,
            f"UEN issued {registered}" if registered else None,
            former_clause,
        ]
    )


#: Zefix's ``status`` in words. "Cancelled" is the register's English for
#: *gelöscht*: the company has been deleted from the commercial register.
_ZEFIX_STATUS_WORDS: dict[str, str] = {
    "ACTIVE": "Active",
    "BEING_CANCELLED": "Being deleted from the commercial register",
    "CANCELLED": "Deleted from the commercial register",
}


def finding_zefix(bundle: dict[str, Any]) -> str | None:
    """What the Swiss commercial register says: status, legal form and seat.

    The status is one of Zefix's three (``_ZEFIX_STATUS_WORDS``); an unknown
    one drops out rather than being guessed. The legal form is Zefix's own
    English name for it ("Limited liability company"). Zefix publishes no
    owners, so nothing is said about them (the ACRA precedent).
    """
    if not bundle or bundle.get("is_stub"):
        return None
    company = bundle.get("company")
    if not isinstance(company, dict) or not company:
        return None
    status = _ZEFIX_STATUS_WORDS.get(str(company.get("status") or "").upper())
    form_names = (company.get("legalForm") or {}).get("name") or {}
    form = form_names.get("en") if isinstance(form_names, dict) else None
    form = str(form).strip() if form else ""
    seat = str(company.get("legalSeat") or "").strip()
    if status == "Active" and form:
        lead: str | None = f"Active {form[0].lower()}{form[1:]}"
    elif status:
        lead = status + (f", {form[0].lower()}{form[1:]}" if form else "")
    else:
        lead = form or None
    return clauses_to_sentence([lead, f"seat in {seat}" if seat else None])


def finding_abr_australia(bundle: dict[str, Any]) -> str | None:
    """What the Australian Business Register says: the ABN's status and since
    when, the kind of entity, and GST registration.

    The status and entity type are the register's own words. GST is said only
    when the register answered (a status is present): a GST date is
    "registered for GST from …", no date is "not registered for GST".
    """
    if not bundle or bundle.get("is_stub"):
        return None
    status = str(bundle.get("abn_status") or "").strip()
    since = human_date(bundle.get("abn_status_from"))
    lead: str | None = None
    if status:
        lead = f"ABN {status.lower()}" + (f" since {since}" if since else "")
    kind = str(bundle.get("entity_type_name") or "").strip() or None
    gst_clause: str | None = None
    if status:
        gst = human_date(bundle.get("gst"))
        gst_clause = f"registered for GST from {gst}" if gst else "not registered for GST"
    names = [n for n in bundle.get("business_names") or [] if str(n).strip()]
    names_clause = plural(len(names), "business name") + " registered" if names else None
    return clauses_to_sentence([lead, kind, gst_clause, names_clause])


#: The INPI row's sentence when the RNE has no record (see ``finding_inpi``).
INPI_NOT_IN_RNE: str = (
    "No record in the Registre National des Entreprises, which does not cover "
    "associations or foundations without a business activity."
)


def finding_inpi(bundle: dict[str, Any]) -> str | None:
    """What INPI says when it has nothing: that the RNE holds no record.

    Only the not-found case has a sentence. The source card's fuller
    ``coverage_note`` sits in the data drawer, which a card with no BODS
    statements gives the reader no reason to open — so without a row sentence
    the explanation Stephen asked for (11 Sept 2026) would stay out of sight
    and the row would read only "FR-SIREN 425138393".

    The sentence states the register's coverage, not the entity's legal form:
    a 404 alone does not prove the SIREN belongs to an association. A company
    record gets no sentence yet; the row falls back to its summary as before.
    """
    if not bundle or bundle.get("is_stub") or not bundle.get("not_found"):
        return None
    return INPI_NOT_IN_RNE


#: The PRH row's sentence when YTJ holds no record (see ``finding_prh``).
PRH_NOT_IN_YTJ: str = (
    "No record in the Finnish Patent and Registration Office's YTJ open data, "
    "which does not cover municipalities or other public bodies."
)


def finding_prh(bundle: dict[str, Any]) -> str | None:
    """What PRH says when it has nothing: that YTJ holds no record.

    Only the not-found case has a sentence, for the INPI reason: a card with
    no BODS statements gives the reader no reason to open the drawer holding
    the fuller coverage note. It states the register's coverage, not the
    entity's legal form — a miss alone does not prove the entity is public.
    """
    if not bundle or bundle.get("is_stub") or not bundle.get("not_found"):
        return None
    return PRH_NOT_IN_YTJ


#: The UR row's sentence when the register holds no record (see
#: ``finding_ur_latvia``).
UR_LATVIA_NOT_IN_REGISTER: str = (
    "No record in the Latvian Register of Enterprises' open data, which does "
    "not cover municipalities or other public bodies."
)


def finding_ur_latvia(bundle: dict[str, Any]) -> str | None:
    """What UR says when it has nothing: that its open data holds no record.

    Only the not-found case has a sentence, for the INPI / PRH reason: a card
    with no BODS statements gives the reader no reason to open the drawer
    holding the fuller coverage note. It states the register's coverage, not
    the entity's legal form — a miss alone does not prove the entity is public.
    """
    if not bundle or bundle.get("is_stub") or not bundle.get("not_found"):
        return None
    return UR_LATVIA_NOT_IN_REGISTER


def finding_sirene(bundle: dict[str, Any]) -> str | None:
    """What INSEE's Sirene register says about a legal unit: its legal
    category, whether it is active or ceased, when it was created, and — for
    an association — its RNA number and whether the RNA records it as
    dissolved or recognised as of public utility.

    * The 1900-01-01 placeholder is never a creation date; it reads "creation
      date not recorded" unless the RNA gives one.
    * Sirene publishes no officers or owners; the sentence says nothing about
      them (it would be a claim about a list the register does not keep).
    """
    from .bods.mappers.france import sirene_category_label
    from .sources.sirene import PLACEHOLDER_CREATION_DATE

    if not bundle:
        return None
    if bundle.get("not_found"):
        return bundle.get("coverage_note") or None
    if bundle.get("is_stub"):
        return None
    unit = bundle.get("unit")
    if not isinstance(unit, dict):
        return None
    rna_raw = bundle.get("rna")
    rna: dict[str, Any] = rna_raw if isinstance(rna_raw, dict) else {}

    label = sirene_category_label(unit.get("categorieJuridiqueUniteLegale"))
    etat = str(unit.get("etatAdministratifUniteLegale") or "")
    if etat == "C":
        since = human_date(str(unit.get("dateDebut") or "")[:10] or None)
        status = f"ceased{' on ' + since if since else ''}"
    elif etat == "A":
        status = "active"
    else:
        status = None
    created = str(unit.get("dateCreationUniteLegale") or "")[:10]
    if created and created != PLACEHOLDER_CREATION_DATE:
        created_clause = f"created {human_date(created)}"
    elif rna.get("date_creat"):
        created_clause = f"created {human_date(rna['date_creat'])} (RNA)"
    else:
        created_clause = "creation date not recorded"
    rna_clause = None
    if rna.get("id"):
        if rna.get("position") == "D":
            disso = human_date(rna.get("date_disso"))
            rna_clause = f"dissolved in the RNA{' on ' + disso if disso else ''}"
        elif rna.get("rup_mi"):
            rna_clause = "recognised as of public utility"
        else:
            rna_clause = f"RNA {rna['id']}"
    # The BODACC ticket's decision E: the latest collective-procedure notice,
    # as context ("judicial liquidation opened 3 October 2026 (BODACC)").
    bodacc_clause = None
    notice = bundle.get("bodacc_collective")
    if isinstance(notice, dict) and notice.get("label"):
        label_text = str(notice["label"])
        when = human_date(notice.get("effective") or notice.get("published"))
        bodacc_clause = (
            f"{label_text[:1].lower()}{label_text[1:]}{' ' + when if when else ''} (BODACC)"
        )
    lead = label or "Legal unit"
    return clauses_to_sentence([lead, status, bodacc_clause, created_clause, rna_clause])


def finding_anaf_romania(bundle: dict[str, Any]) -> str | None:
    """What ANAF's taxpayer register says: whether it still exists, and its
    VAT and inactive-taxpayer standing.

    Three cases, worded so that "we did not ask" never reads like "there is
    nothing there" (rule 6):

    * A **coverage note** — the company is keyed by its trade-register number
      and no index was available to turn that into a fiscal code — says that
      the register was not queried, and why.
    * **Not found** says ANAF was asked and holds no taxpayer under that code.
    * A record leads with the fact that changes a decision: struck off, then
      declared inactive, then registered — not with the CAEN code.

    VAT registration is stated plainly and never dressed up: being registered
    for VAT is not a finding about a company's standing, and the clause sits
    last so the 140-character cap drops it first.
    """
    if not bundle:
        return None
    if bundle.get("coverage_note"):
        return (
            "Not queried: this company is identified by its trade-register "
            "number, and the register answers only to a fiscal code."
        )
    if bundle.get("not_found"):
        return "No taxpayer record under this fiscal code."
    if bundle.get("is_stub"):
        return None

    record = bundle.get("record")
    if not isinstance(record, dict):
        return None
    general = record.get("date_generale") or {}
    inactive = record.get("stare_inactiv") or {}
    vat = record.get("inregistrare_scop_Tva") or {}

    struck_off = str(inactive.get("dataRadiere") or "").strip()
    inactivated = str(inactive.get("dataInactivare") or "").strip()
    registered = str(general.get("data_inregistrare") or "").strip()

    if struck_off:
        lead = f"Struck off on {struck_off}"
    elif inactive.get("statusInactivi"):
        lead = "On the inactive-taxpayer register"
        if inactivated:
            lead += f" since {inactivated}"
    elif registered:
        lead = f"Registered since {registered}"
    else:
        lead = "On the taxpayer register"

    form = str(general.get("forma_juridica") or "").strip().lower()
    clauses: list[str | None] = [lead, form or None]
    if vat.get("scpTVA") is True:
        clauses.append("registered for VAT")
    elif vat.get("scpTVA") is False:
        clauses.append("not registered for VAT")
    return clauses_to_sentence(clauses)


def finding_onrc_romania(bundle: dict[str, Any]) -> str | None:
    """What the Trade Register says: status, legal form, and who represents it.

    The representative clause counts rather than lists once there is more than
    one, and names a single one because a company with one administrator has
    told you something specific. Roles are the register's own words.

    Deliberately **not** said: that no shareholders or beneficial owners are
    on file. ONRC publishes neither for any company in the open data, so the
    clause would be identical on every row and read as a finding about this
    one (the ACRA precedent).
    """
    if not bundle:
        return None
    if bundle.get("is_stub") or bundle.get("not_found"):
        # Absence said in the same voice as presence (rule 4). A card that
        # explains why the register has nothing beats an empty one — and the
        # drawer is never opened for a card with no statements, so the row
        # sentence is the only place this can be said.
        #
        # Two different misses, two different sentences. Saying "not in the
        # extract" when the truth is "the fiscal code did not pick out one
        # registration" would report a company as absent that may well be
        # sitting there under several historical numbers.
        from .sources.onrc_romania import COVERAGE_CUI_UNRESOLVED

        if bundle.get("coverage_note") == COVERAGE_CUI_UNRESOLVED:
            return (
                "Identified in GLEIF by its fiscal code, which does not "
                "resolve to a single registration in the indexed extract of "
                "the Trade Register."
            )
        return (
            "Not in the indexed extract of the Trade Register, which is built "
            "from ONRC's monthly dump and covers registered companies rather "
            "than sole traders."
        )
    company = bundle.get("company")
    if not isinstance(company, dict):
        return None

    status = str(company.get("status") or "").strip()
    registered = str(company.get("registered_on") or "").strip()
    form = str(company.get("legal_form") or "").strip()

    if status:
        lead = status[0].upper() + status[1:]
        if registered:
            lead += f", registered {registered}"
    elif registered:
        lead = f"Registered {registered}"
    else:
        lead = "On the Trade Register"

    reps = [r for r in (bundle.get("representatives") or []) if r.get("name")]
    rep_clause: str | None = None
    if len(reps) == 1:
        role = str(reps[0].get("role") or "").strip()
        name = str(reps[0].get("name") or "").strip()
        rep_clause = f"{name} on file as {role}" if role else f"{name} on file"
    elif reps:
        rep_clause = f"{len(reps)} legal representatives on file"

    return clauses_to_sentence([lead, form or None, rep_clause])


def finding_bolagsverket(bundle: dict[str, Any]) -> str | None:
    """What Bolagsverket's open data says: whether the organisation is still
    registered, a bankruptcy, liquidation or reorganisation, and its legal
    form (the missing Swedish cards ticket, 24 Dec 2026).

    A code the register does not explain is not worded: a deregistration
    reason is left out, and a proceeding OpenCheck cannot name is said to
    exist without a name. That no officers are on file is not said, because
    the open data carries them for nobody.
    """
    from .bods.mappers.sweden import winding_up
    from .sources.bolagsverket import COVERAGE_API_NO_RECORD, FORMS, PENDING

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        if bundle.get("coverage_note") == COVERAGE_API_NO_RECORD:
            return "No record in the register's API or in its open data as indexed."
        return "Not in the register's open data as indexed, which leaves out sole traders."
    company = bundle.get("company") or {}
    if not company:
        return None
    gone = str(
        (company.get("avregistreradOrganisation") or {}).get("avregistreringsdatum") or ""
    )[:10]
    listed = (
        company.get("pagaendeAvvecklingsEllerOmstruktureringsforfarande") or {}
    ).get("pagaendeAvvecklingsEllerOmstruktureringsforfarandeLista") or []
    since = (company.get("organisationsdatum") or {}).get("registreringsdatum")
    registered = f"registered since {human_date(since)}" if since else "registered"
    pending = winding_up(listed)
    if gone:
        clauses = [f"deregistered on {human_date(gone)}"]
    elif pending:
        words = PENDING[str(pending["kod"]).split("-")[0]][1]
        day = str(pending.get("fromDatum") or "")[:10]
        clauses = [f"{words} since {human_date(day)}" if day else words, registered]
    elif listed:
        clauses = [registered, "with another proceeding on file"]
    else:
        clauses = [registered]
    form = FORMS.get(str((company.get("organisationsform") or {}).get("kod") or "").split("-")[0])
    return clauses_to_sentence([*clauses, f"{form[1]} ({form[0].lower()})" if form else None])


def finding_jar_lithuania(bundle: dict[str, Any]) -> str | None:
    """What Lithuania's Register of Legal Entities says: whether the entity is
    still registered and in what state, and its legal form (Phase 325).

    * **Not in the index** says so, in both of the register's files, rather
      than that the entity does not exist (rule 6).
    * A **deregistered** entity leads with the date, because it changes a
      decision; so does a liquidation, bankruptcy or reorganisation, in the
      register's status with its English gloss.
    * Where the register **withholds the name** (sole proprietorships and
      partnerships) the sentence says so: the name on the card is GLEIF's.

    Deliberately **not** said: that no officers or owners are on file. The
    open data carries neither for any entity, so the clause would be the same
    on every row and read as a finding about this one (the ACRA precedent).
    """
    from .sources.jar_lithuania import STATUSES, form_label

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "Not in the Register of Legal Entities' open data as indexed, among "
            "either registered or deregistered entities."
        )
    form = form_label(bundle.get("legal_form"), bundle.get("legal_form_code"))
    registered = str(bundle.get("registered_on") or "").strip()
    if bundle.get("deregistered"):
        when = str(bundle.get("deregistered_on") or "").strip()
        lead = f"Deregistered on {when}" if when else "Deregistered"
    else:
        cls, gloss, _rank = STATUSES.get(str(bundle.get("status_code") or ""), ("unknown", None, None))
        status = str(bundle.get("status") or "").strip()
        since = str(bundle.get("status_since") or "").strip()
        if cls == "live":
            lead = f"On the register since {registered}" if registered else "On the register"
        elif status:
            words = gloss or status
            lead = f"{words[0].upper()}{words[1:]}" + (f" since {since}" if since else "")
        else:
            lead = f"On the register since {registered}" if registered else "On the register"
    withheld = (
        "the open data publishes no name for this legal form"
        if bundle.get("name_withheld") else None
    )
    return clauses_to_sentence([lead, form, withheld])


def finding_bg_tr(bundle: dict[str, Any]) -> str | None:
    """What Bulgaria's Commercial Register's open data says (the Bulgaria
    Commercial Register ticket, 18 Nov 2026).

    * **No entry since 2021** says exactly that — the open data begins on
      1 January 2021 — never that the company is not registered (rule 6).
    * A deletion, insolvency or liquidation leads, dated.
    * Counts say what the files hold: beneficial owners, owners and
      managers **filed since 2021**. An absent list is unknown, so the
      sentence never says "no beneficial owners"; it says the open data holds
      none, which is a statement about the files.
    """
    from .sources.bg_tr import form_label

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "No entry in the Commercial Register's open data, which holds the "
            "entries made since 1 Jan 2021 only."
        )
    cls = bundle.get("status_class")
    status = str(bundle.get("status") or "").strip()
    since = str(bundle.get("status_since") or "").strip()
    registered = str(bundle.get("registered_on") or "").strip()
    since = human_date(since) or since
    registered = human_date(registered) or registered
    if cls in ("terminal", "pending") and status:
        lead = f"{status[0].upper()}{status[1:]}" + (f" on {since}" if since and cls == "terminal" else (f" since {since}" if since else ""))
    elif registered:
        lead = f"Registered on {registered}"
    else:
        lead = "On the register, with entries since 2021"
    form = form_label(bundle.get("legal_form_code"))
    owners = len(bundle.get("beneficial_owners") or [])
    bo = (
        f"{owners} beneficial owner{'s' if owners != 1 else ''} filed"
        if owners else "no beneficial owners in the open data since 2021"
    )
    from .bods.mappers.bulgaria import bg_join_keyless

    parties = bg_join_keyless(bundle.get("parties") or [])
    # People, not entries: one person is often a representative and a board
    # member (UBB: 22 entries, 14 people).
    def _people(fields_in: bool, fields: tuple[str, ...]) -> int:
        return len({
            p.get("key") or p.get("eik") or " ".join(str(p.get("name") or "").casefold().split())
            for p in parties if (p.get("field") in fields) is fields_in
        })

    officers = _people(False, ("Partners", "SoleCapitalOwner", "PhysicalPersonTrader"))
    holders = _people(True, ("Partners", "SoleCapitalOwner"))
    counts = [
        f"{holders} partner{'s' if holders != 1 else ''} or owner{'s' if holders != 1 else ''}" if holders else None,
        f"{officers} officer{'s' if officers != 1 else ''} or board member{'s' if officers != 1 else ''}" if officers else None,
    ]
    return clauses_to_sentence([lead, bo, *counts, form])


def finding_bce_belgium(bundle: dict[str, Any]) -> str | None:
    """What Belgium's Crossroads Bank for Enterprises says: that the entity is
    on the register and since when, its juridical situation where it is not
    the normal one, and its legal form (the Belgium wiring, 29 Oct 2026).

    * **Not in the index** says so — the monthly file holds active entities
      only — rather than that the enterprise does not exist (rule 6).
    * A **juridical situation** other than the normal one (bankruptcy opened,
      judicial reorganisation, dissolution…) leads, in the register's own
      wording, because it changes a decision.
    * Deliberately **not** said: that no owners or officers are on file. The
      open data carries neither for any entity (the JAR / ACRA precedent).
    """
    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "Not in the KBO open data as indexed, which holds the register's "
            "active entities only; a stopped enterprise is not in it."
        )
    situation = str(bundle.get("juridical_situation") or "").strip()
    normal = situation.lower() in ("", "normal situation", "normale toestand", "situation normale")
    registered = str(bundle.get("start_date") or "").strip()
    cls = str(bundle.get("status_class") or "unknown")
    if cls == "terminal":
        lead = "Stopped"
    elif not normal:
        lead = f"{situation[0].upper()}{situation[1:]}"
    else:
        lead = f"On the register since {registered}" if registered else "On the register"
    form = str(bundle.get("juridical_form") or "").strip() or None
    kind = "natural-person enterprise" if bundle.get("enterprise_type") == "natural person" else None
    return clauses_to_sentence([lead, form, kind])

def finding_edr_ukraine(bundle: dict[str, Any]) -> str | None:
    """What the Ukrainian ЄДР says: the register status, the legal form, and
    how many beneficial owners, founders and signatories it lists — each in
    the same voice when it is zero (rule 6), because the register files a
    *stated reason* for the absence of a beneficial owner and that filing is
    a finding, not silence.

    * **Not in the index** says so, with what the index holds, rather than
      that the company does not exist: the index is the ownership graph, not
      the whole register.
    * A **termination, bankruptcy or cancellation** leads, because it changes
      a decision; a live company leads with its legal form.
    * A filed **absence** is worded by its class: no qualifying person, an
      exemption, or a reason left blank — the register's own Ukrainian text
      is in the BODS statement, not here.
    * A **state executive authority** above the company is said, since the
      register records it only for state enterprises and state holdings of
      25 % or more.
    """
    from .sources.edr_ukraine import (
        ACTIVE_STAN,
        classify_absence,
        form_label,
        status_label,
    )

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "Not in OpenCheck's index of the ЄДР open data, which holds the "
            "register's ownership graph: live entities with a beneficial-"
            "ownership record, a corporate founder or a state authority."
        )
    entity = bundle.get("entity") or {}
    stan = str(entity.get("stan") or "").strip()
    form = form_label(entity.get("opf"))
    if stan and stan != ACTIVE_STAN:
        lead = status_label(stan)
    else:
        lead = "On the register"

    beneficiaries = bundle.get("beneficiaries") or []
    named = [b for b in beneficiaries if b.get("kind") == "named"]
    absences = [b for b in beneficiaries if b.get("kind") == "absence"]
    if named:
        bo = f"{len(named)} beneficial owner{'s' if len(named) != 1 else ''} declared"
    elif absences:
        code = classify_absence(absences[0].get("reason_text") or "")
        bo = {
            "no_qualifying_person": "no beneficial owner declared: no natural person qualifies",
            "structure_filed": "no beneficial owner declared: reason in the filed ownership structure",
            "state_or_municipal": "no beneficial owner declared: state or municipal founder",
            "statutory_exemption": "no beneficial owner declared: statutory exemption",
            "legal_form_exemption": "no beneficial owner declared: legal form exempt",
        }.get(code, "no beneficial owner declared, reason not stated")
    else:
        bo = "no beneficial ownership record"

    founders = [f for f in bundle.get("founders") or [] if (f.get("name") or "").strip()]
    founder_clause = f"{len(founders)} founder{'s' if len(founders) != 1 else ''} on file"
    signers = [r for r in bundle.get("signers") or [] if (r.get("name") or "").strip()]
    signer_clause = (
        f"{len(signers)} signator{'ies' if len(signers) != 1 else 'y'}" if signers else None
    )
    authority = ((bundle.get("executive_power") or {}).get("name") or "").strip()
    state_clause = "under a state executive authority" if authority else None

    return clauses_to_sentence([lead, form, bo, founder_clause, signer_clause, state_clause])


def finding_cyprus_drcor(bundle: dict[str, Any]) -> str | None:
    """What Cyprus's Registrar of Companies says: the register status with its
    date, the legal form, and how many directors and secretaries are on file
    — each count in the same voice when it is zero (rule 6), because the
    open data lists officials for most companies and a company with none is
    a fact about that company (the Cyprus wiring, 29 Oct 2026).

    * **Not in the index** says so rather than that the company does not
      exist: GLEIF may file a number the register does not use.
    * A **strike-off, liquidation or dissolution** leads, dated where the
      register dates it, because it changes a decision.
    * Deliberately **not** said: that no shareholders or beneficial owners
      are on file. The open data carries neither for any company, so the
      clause would read the same on every row (the JAR / ACRA precedent).
    """
    from .sources.cyprus_drcor import form_label, status_class, status_label

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "Not in the Registrar of Companies' open data as indexed; GLEIF "
            "may file a number the register does not use."
        )
    cls = status_class(bundle.get("status"))
    since = str(bundle.get("status_date") or "").strip()
    registered = str(bundle.get("registered_on") or "").strip()
    gloss = status_label(bundle.get("status")) or ""
    if cls == "live":
        lead = f"On the register since {registered}" if registered else "On the register"
    elif gloss:
        # A letter or a notice is an event, dated "on"; a liquidation is a
        # state, dated "since" (the Cyprus reminder-letter ticket).
        word = "on" if gloss.endswith(("sent", "published")) else "since"
        lead = f"{gloss[0].upper()}{gloss[1:]}" + (f" {word} {since}" if since else "")
    else:
        lead = f"On the register since {registered}" if registered else "On the register"
    form = form_label(bundle.get("type_code"), bundle.get("sub_type"))
    officials = bundle.get("officials") or []
    counts: list[str] = []
    if (bundle.get("type_code") or "C") == "C":
        directors = sum(
            1 for o in officials if "Διευθυντής" in str(o.get("position") or "")
        )
        secretaries = sum(
            1 for o in officials if "Γραμματέας" in str(o.get("position") or "")
        )
        counts.append(f"{directors} director{'' if directors == 1 else 's'} on file")
        counts.append(f"{secretaries} secretar{'y' if secretaries == 1 else 'ies'}")
    else:
        n = len(officials)
        counts.append(f"{n} official{'' if n == 1 else 's'} on file")
    return clauses_to_sentence([lead, form, *counts])
def finding_borme(bundle: dict[str, Any]) -> str | None:
    """What the BORME acts since 2020 say (the BORME ticket, 30 Nov 2026).

    * **Not in the index** and **ambiguous** say so, in the reader's terms:
      the index holds acts since 1 January 2020 only, and a name two sheets
      carry at once is not resolved (decision F).
    * An **extinguished** company, or one **dissolved and in liquidation**,
      leads, dated by the act's inscription.
    * Officers are counted as **"appointed per BORME since 2020"** — an
      inference from the acts, never "the board" (decision B); none is said
      as none in that window, not as no officers.
    * A **sole shareholder** is named, because the act declares it and it
      is 100 % of the shares.
    """
    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        if bundle.get("reason") == "ambiguous":
            return (
                "More than one BORME register sheet carries this name at the "
                "same time, so none is attached."
            )
        return (
            "No act in BORME since 2020 under this name; a company with no "
            "act inscribed since then is not in the index."
        )
    cls = bundle.get("status_class")
    since = str(bundle.get("status_date") or "").strip()
    if cls == "terminal":
        lead = "Extinguished" + (f" {since}" if since else "")
    elif cls == "pending":
        lead = "Dissolved, in liquidation" + (f" since {since}" if since else "")
    elif bundle.get("founded"):
        lead = f"Formed {bundle['founded']}"
    else:
        n = int(bundle.get("acts_count") or 0)
        lead = f"{n} act{'' if n == 1 else 's'} in BORME since 2020"
    officers = bundle.get("officers") or []
    n_off = len({(o.get("name") or "").strip().upper() for o in officers if o.get("name")})
    officer_clause: str | None = (
        f"{n_off} officer{'' if n_off == 1 else 's'} appointed per BORME since 2020"
        if n_off else "no officer appointment published since 2020"
    )
    if cls == "terminal":
        officer_clause = None
    sole = bundle.get("sole_shareholder") or {}
    sole_clause = (
        f"sole shareholder {sole['name']}" if (sole.get("name") or "").strip() else None
    )
    closed = (
        f"register sheet closed {bundle['sheet_closed']}" if bundle.get("sheet_closed") else None
    )
    return clauses_to_sentence([lead, closed, officer_clause, sole_clause])


def finding_ccew(bundle: dict[str, Any]) -> str | None:
    """What the Charity Commission's register says: whether the charity is
    registered or removed (and why), its type, how many trustees are on
    file, the state of its accounts and the latest regulatory report (the
    CCEW charities wiring, 30 Nov 2026).

    * **Not in the index** says so, and that Scotland and Northern Ireland
      have their own regulators.
    * A **removal** leads, dated, with the register's reason.
    * The accounts are **facts, never figures** (Stephen, D5): received, late
      or overdue, and the period's end.
    * A **regulatory report** is said in words (Stephen, D6), never a signal.
    * Never that the charity has no owners: no charity does, so the clause
      would read the same on every row.
    """
    from .sources.ccew import REPORTING_WORDS, pending_reasons, report_label

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "Not in the Charity Commission's register extract; charities in "
            "Scotland and Northern Ireland have their own regulators."
        )
    status = str(bundle.get("status") or "").strip()
    registered = human_date(bundle.get("registered_on")) or bundle.get("registered_on")
    if status == "Removed":
        removed = human_date(bundle.get("removed_on")) or bundle.get("removed_on")
        lead = "Removed from the register" + (f" on {removed}" if removed else "")
        reason = str(bundle.get("removal_reason") or "").strip()
        if reason:
            lead += f" ({reason.lower()})"
    else:
        lead = "Registered charity" + (f" since {registered}" if registered else "")
    pending = pending_reasons(bundle) if status == "Registered" else []
    kind = str(bundle.get("charity_type") or "").strip()
    form = None
    if kind == "Charitable company":
        form = "charitable company"
    elif kind == "CIO":
        form = "charitable incorporated organisation"
    elif kind == "Trust":
        form = "trust"
    if bundle.get("suffix"):
        form = f"linked charity of {bundle.get('reg_no')}" + (f", {form}" if form else "")
    trustees = [t for t in bundle.get("trustees") or [] if (t.get("name") or "").strip()]
    trustee_clause = None
    if status == "Registered":
        n = len(trustees)
        trustee_clause = f"{n} trustee{'' if n == 1 else 's'} on file"
    accounts = REPORTING_WORDS.get(str(bundle.get("reporting_status") or "").strip())
    acc_end = human_date(bundle.get("acc_end"))
    if accounts and acc_end and "received" in accounts:
        accounts += f" for the year to {acc_end}"
    reports = bundle.get("reports") or []
    report_clause = None
    if reports:
        latest = reports[-1]
        day = human_date(latest.get("day")) or latest.get("day")
        report_clause = (
            f"{report_label(latest.get('name')).lower()} published"
            + (f" {day}" if day else "")
        )
    return clauses_to_sentence(
        [lead, *pending, report_clause, form, trustee_clause, accounts]
    )


def finding_ccni(bundle: dict[str, Any]) -> str | None:
    """What the Charity Commission for Northern Ireland's register says:
    registered or removed, how many trustees its page names, and the state of
    the annual return (the CCNI charities wiring, 1 Dec 2026).

    * **Not in the index** says so, and that England and Wales and Scotland
      have their own regulators.
    * A **removal** leads, dated when the page gave the date; the register
      publishes no reason.
    * The annual return is **facts, never figures** (Stephen, D5).
    * Trustees are counted only when the page was read; a page that did not
      answer is said, never read as "no trustees". Most pages count the
      trustees and name none: that is said too.
    """
    from .sources.ccni import return_words

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "Not in the Charity Commission for Northern Ireland's register; "
            "charities in England and Wales and in Scotland have their own "
            "regulators."
        )
    status = str(bundle.get("status") or "").strip()
    if status == "Removed":
        removed = human_date(bundle.get("removed_on")) or bundle.get("removed_on")
        lead = "Removed from the register" + (f" on {removed}" if removed else "")
    else:
        registered = human_date(bundle.get("registered_on")) or bundle.get("registered_on")
        lead = "Registered charity" + (f" since {registered}" if registered else "")
    trustee_clause = None
    page = bundle.get("page_read")
    if page == "failed":
        trustee_clause = "trustee names not read"
    elif page == "read" and status != "Removed":
        named = len([t for t in bundle.get("trustees") or [] if (t.get("name") or "").strip()])
        count = bundle.get("trustee_count")
        if named:
            trustee_clause = f"{named} trustee{'' if named == 1 else 's'} named"
        elif count:
            trustee_clause = (
                f"{count} trustee{'' if count == 1 else 's'}, names not published"
            )
    accounts = return_words(bundle) if status != "Removed" else None
    year_end = human_date(bundle.get("year_end"))
    if accounts and year_end and "received" in accounts:
        accounts += f" for the year to {year_end}"
    return clauses_to_sentence([lead, trustee_clause, accounts])


def finding_hatvp_lobbying(bundle: dict[str, Any]) -> str | None:
    """What France's register of interest representatives says about the
    company: registered since when, its latest activity report, and how many
    registered lobbyists name it as a client (the HATVP lobbying wiring,
    1 Dec 2026).

    * A spend band is the register's band, never a figure of OpenCheck's.
    * A report recorded as not filed is said as the register records it.
    * Context only: nothing here is a risk word.
    """
    if not bundle or bundle.get("is_stub"):
        return None
    registrant = bundle.get("registrant") or None
    clauses: list[str | None] = []
    if registrant:
        if registrant.get("ceased_on"):
            clauses.append(
                "Left the lobbying register on "
                + (human_date(registrant["ceased_on"]) or registrant["ceased_on"])
            )
        else:
            since = human_date(registrant.get("first_published"))
            clauses.append("Registered lobbyist" + (f" since {since}" if since else ""))
            latest = registrant.get("latest") or {}
            state, year = latest.get("state"), latest.get("year")
            if state == "filed":
                n = int(latest.get("activities") or 0)
                clause = f"{year} report: {n} {'activity' if n == 1 else 'activities'}"
                if latest.get("spend_words"):
                    clause += f", spend {latest['spend_words']}"
                clauses.append(clause)
            elif state == "no_activity":
                clauses.append(f"{year} report: no activity")
            elif state == "not_filed":
                clauses.append(f"{year} report not filed")
    clients = int(bundle.get("client_of") or 0)
    if clients:
        plural = "" if clients == 1 else "s"
        clauses.append(
            f"client of {clients} other registrant{plural}" if registrant
            else f"named as a client by {clients} registered lobbyist{plural}"
        )
    people = (registrant or {}).get("people_count")
    if people and not (registrant or {}).get("ceased_on"):
        clauses.append(f"{people} {'person' if people == 1 else 'people'} lobbying for it")
    return clauses_to_sentence(clauses)


def finding_audiencias_argentina(bundle: dict[str, Any]) -> str | None:
    """What Argentina's register of meetings to influence decisions says
    about the company (the Argentina lobbying-meetings wiring, 20 Dec 2026):
    how many meetings, over which years, and the latest one.

    * People are counted, never named (decision D3).
    * Context only: nothing here is a risk word.
    """
    if not bundle or bundle.get("is_stub"):
        return None
    n = int(bundle.get("meetings") or 0)
    if n < 1:
        return None
    first = str(bundle.get("first_day") or "")[:4]
    last = str(bundle.get("last_day") or "")[:4]
    span = f"{first}–{last}" if first and last and first != last else (last or first)
    clauses: list[str | None] = [
        f"{plural(n, 'meeting')} with officials recorded" + (f", {span}" if span else "")
    ]
    latest = human_date(bundle.get("last_day"))
    if latest and n > 1:
        clauses.append(f"latest {latest}")
    return clauses_to_sentence(clauses, sep="; ")


def finding_grants_canada(bundle: dict[str, Any]) -> str | None:
    """What the federal Grants and Contributions disclosure says about the
    recipient (the Grants & Contributions ticket, 21 Dec 2026): how many
    agreements, the sum of their published values, over which years.

    * The value is OpenCheck's sum of each agreement's latest published
      value, said as such, never as money paid (the SEAO rule).
    * When no name the departments entered agrees with the company's, the
      sentence says so second, so the 140-character cap never drops it.
    * Context only: nothing here is a risk word.
    """
    recipient = bundle.get("recipient") or {}
    n = int(recipient.get("agreements") or 0)
    if n < 1:
        return None
    value = int(recipient.get("value_cad") or 0)
    first = str(recipient.get("first_start") or "")[:4]
    last = str(recipient.get("last_start") or "")[:4]
    span = f" {first}–{last}" if first and last and first != last else (f" {last}" if last else "")
    lead = (
        f"Federal grants and contributions{span}: "
        f"{n:,} {'agreement' if n == 1 else 'agreements'}, published values totalling CAD {value:,}"
    )
    names = None
    if bundle.get("names_agree") is False:
        names = "entered under another name"
    depts = int(recipient.get("departments") or 0)
    dept_clause = (
        f"from {depts:,} federal {'department' if depts == 1 else 'departments'}" if depts else None
    )
    return clauses_to_sentence([lead, names, dept_clause])


def finding_fintrac_msb(bundle: dict[str, Any]) -> str | None:
    """What FINTRAC's money services business registry says (the FINTRAC
    MSB ticket, 21 Dec 2026): the company's status there, the latest
    revocation first when there is one, and how many registrations.

    * A revocation leads, dated: it is the one fact a reader must not miss.
    * When no legal name FINTRAC holds agrees with the company's, the
      sentence says so, so the 140-character cap keeps it before the count.
    * Context: "revoked" is FINTRAC's word, stated, never graded.
    """
    if not bundle or bundle.get("is_stub"):
        return None
    regs = [r for r in bundle.get("registrations") or [] if isinstance(r, dict)]
    if not regs:
        return None
    status = str(bundle.get("status") or "")
    revoked = sorted(
        (r for r in regs if r.get("status") == "Revoked"),
        key=lambda r: str(r.get("revoked") or ""), reverse=True,
    )
    if revoked:
        when = human_date(revoked[0].get("revoked"))
        lead = "FINTRAC revoked its money services business registration" + (
            f" on {when}" if when else ""
        )
    elif status == "Registered":
        lead = "Registered with FINTRAC as a money services business"
    else:
        lead = f"Money services business registration {status.lower()} with FINTRAC"
    names = "entered under another name" if bundle.get("names_agree") is False else None
    if revoked and status == "Registered":
        # Two sentences: the revocation, then the registration that stands
        # ("It holds another registration that is current (2 in all).").
        first = clauses_to_sentence([lead, names]) or ""
        second = "It holds another registration that is current"
        for tail in (f" ({len(regs):,} in all).", "."):
            sentence = f"{first} {second}{tail}"
            if len(sentence) <= MAX_FINDING_CHARS:
                return sentence
        return first
    count = f"{len(regs):,} registrations" if len(regs) > 1 else None
    return clauses_to_sentence([lead, names, count])


def finding_asic_companies(bundle: dict[str, Any]) -> str | None:
    """What ASIC's company register says: the status (dated where it ended),
    the kind of company, a banned-organisations entry and the latest former
    name (the ASIC companies wiring, 1 Dec 2026).

    * **Not in the index** says so, and that the open extract keeps
      deregistered companies for one year only — never that the company
      does not exist.
    * **A trust filed under its trustee's ACN**, and a name that disagrees,
      name the company the number belongs to.
    * A **banned-organisations entry** is said as the register's fact,
      never as a signal (Stephen's decision 4).
    * Never that there are no officers or owners: the open data carries none
      for any company, so the clause would read the same on every row.
    """
    from .sources.asic_companies import STATUS_WORDS, SUBCLASS_WORDS, TYPE_WORDS

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "Not in ASIC's open company extract, which keeps deregistered "
            "companies for one year only."
        )
    registered_name = bundle.get("registered_name") or "another company"
    if bundle.get("trustee_mismatch"):
        return clauses_to_sentence([
            f"The ACN GLEIF files for this trust is {registered_name}'s, its "
            "trustee company; ASIC registers companies, not trusts",
        ])
    if bundle.get("name_mismatch"):
        return clauses_to_sentence([
            f"ASIC files this ACN for {registered_name}, a name that does not "
            "match the LEI record",
        ])
    status = str(bundle.get("status") or "").strip().upper()
    registered = human_date(bundle.get("registered_on")) or bundle.get("registered_on")
    lead: str | None
    if status == "REGD":
        lead = "Registered" + (f" since {registered}" if registered else "")
    elif status == "DRGD":
        ended = human_date(bundle.get("deregistered_on")) or bundle.get("deregistered_on")
        lead = "Deregistered" + (f" on {ended}" if ended else "")
    else:
        lead = STATUS_WORDS.get(status, status) or None
    kind = TYPE_WORDS.get(str(bundle.get("type") or "").upper())
    if str(bundle.get("subclass") or "").upper() == "LIST":
        kind = SUBCLASS_WORDS["LIST"]
    bans = bundle.get("bans") or []
    ban_clause = None
    if bans:
        # Short, so the 140-character cap never drops it; the kind and the
        # full period are in the BODS note.
        ban = bans[-1]
        where = "on ASIC's banned organisations register"
        if ban.get("permanent"):
            ban_clause = f"permanently {where}"
        elif ban.get("end_on"):
            ban_clause = f"{where} until {human_date(ban['end_on']) or ban['end_on']}"
        elif ban.get("start_on"):
            ban_clause = f"{where} since {human_date(ban['start_on']) or ban['start_on']}"
        else:
            ban_clause = where
    former = [n for n in bundle.get("former_names") or [] if n]
    # The file does not order former names, so only a lone one is named.
    former_clause = None
    if len(former) == 1:
        former_clause = f"formerly {former[0]}"
    elif former:
        former_clause = f"{len(former)} former names on file"
    return clauses_to_sentence([lead, ban_clause, kind, former_clause])


def finding_req_quebec(bundle: dict[str, Any]) -> str | None:
    """What the Registre des entreprises' open data says: the registration
    status (dated), the legal form, a bankruptcy flag, a unanimous
    shareholder agreement and the latest amalgamation (the Quebec REQ
    wiring, 1 Dec 2026).

    * **Not in the index** says so — the file holds struck-off records too,
      so the number is probably not a NEQ.
    * **A name that disagrees** names the enterprise the number belongs to.
    * A **strike-off** is said in the register's words, never as a
      dissolution: it can be revoked.
    * A **sole proprietorship** says the register publishes no name for it.
    * Never that there are no directors or owners: the open data carries
      none for any enterprise.
    """
    from .sources.req_quebec import FORM_WORDS, RELATION_WORDS, STATUS_WORDS

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "Not in the Registre des entreprises open data, which holds "
            "struck-off enterprises too."
        )
    if bundle.get("name_mismatch"):
        registered_name = bundle.get("registered_name") or "another enterprise"
        return clauses_to_sentence([
            f"The Registre des entreprises files this NEQ for {registered_name}, "
            "a name that does not match the LEI record",
        ])
    status = str(bundle.get("status") or "").strip().upper()
    words = STATUS_WORDS.get(status, status) or None
    if status == "IM":
        registered = human_date(bundle.get("registered_on")) or bundle.get("registered_on")
        lead = "Registered in Quebec" + (f" since {registered}" if registered else "")
    elif words:
        since = human_date(bundle.get("status_on")) or bundle.get("status_on")
        lead = words + (f" on {since}" if since else "")
    else:
        lead = None
    form = FORM_WORDS.get(str(bundle.get("form") or ""))
    bankrupt = "marked bankrupt" if bundle.get("bankrupt") else None
    agreement = None
    if bundle.get("shareholder_agreement"):
        agreement = (
            "a unanimous shareholder agreement withdraws the board's powers"
            if bundle.get("board_powers_withdrawn")
            else "a unanimous shareholder agreement is recorded"
        )
    withheld = "no name published for a sole proprietorship" if bundle.get("name_withheld") else None
    merger = None
    components = [r for r in bundle.get("related") or [] if r.get("direction") == "component"]
    if components:
        latest = components[-1]
        kind = RELATION_WORDS.get(str(latest.get("code") or "").upper(), "merger")
        when = human_date(latest.get("effective_on")) or latest.get("effective_on")
        merger = f"{kind} {when}".strip() if kind in ("amalgamation", "short-form amalgamation") else None
    return clauses_to_sentence(
        [lead, _federal_bridge_clause(bundle), bankrupt, agreement, form, withheld, merger]
    )


def finding_si_prs(bundle: dict[str, Any]) -> str | None:
    """What the Slovenian Business Register's open file says: the legal form,
    the registering authority and the settlement (the Slovenia wiring,
    12 Nov 2026).

    * The file publishes **no status and no dates**, so the sentence says the
      unit is on the register and that no status is published — never that
      it is active (rule: state absence in the same voice as presence).
    * **Not in the index** says so rather than that the unit does not exist:
      GLEIF may file a fund's number, and a struck-off unit leaves the file.
    * Deliberately **not** said: officers, members or owners. The file
      carries none for any unit.
    """
    from .sources.si_prs import form_label, organ_label

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "Not in the Slovenian Business Register's open file as indexed; "
            "GLEIF may file a number the register does not use."
        )
    form = form_label(bundle.get("form")) or (bundle.get("form") or None)
    organ = organ_label(bundle.get("organ"))
    settlement = ((bundle.get("address") or {}).get("settlement") or "").strip()
    return clauses_to_sentence([
        "On the register" + (f", {form}" if form else ""),
        "no status published",
        f"registered by {organ}" if organ else None,
        f"in {settlement}" if settlement else None,
    ])


def finding_nta_japan(bundle: dict[str, Any]) -> str | None:
    """What the National Tax Agency's Corporate Number register says: whether
    the registration record is open or closed (with the date, the cause and a
    merger's successor), the kind of body and its prefecture and city (the
    NTA Japan wiring, 16 Nov 2026).

    * The register files the closing of a registration record, never an
      "active" status: an open record is said as "registration record open".
    * ``hihyoji`` is said as what it is — the address no longer exists —
      never as a status.
    * A Web-API read says so: it is newer than the monthly file.
    * **Not in the index** says so rather than that the body does not exist:
      a company registered since the cut, an LLP and a sole proprietor have
      no number in the file.
    * Deliberately **not** said: officers, shareholders or owners. The
      register publishes none for any body.
    """
    from .sources.nta_japan import COVERAGE_NOT_ASSIGNED, close_cause_label, kind_label

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        if bundle.get("coverage_note") == COVERAGE_NOT_ASSIGNED:
            return "The National Tax Agency's Web-API holds no record for this number."
        return (
            "Not in the National Tax Agency's corporate-number file as indexed; "
            "the company may be newer than the monthly file."
        )
    cls = bundle.get("status_class")
    if cls == "terminal":
        closed = human_date(bundle.get("close_date")) or bundle.get("close_date")
        cause = close_cause_label(bundle.get("close_cause"))
        lead = "Registration record closed" + (f" on {closed}" if closed else "")
        if cause:
            lead += f" ({cause})"
    elif cls == "unknown":
        lead = "Trade-name registration struck off; no other status published"
    else:
        lead = "Registration record open"
    successor = bundle.get("successor")
    successor_clause = None
    if successor and cls == "terminal":
        named = (bundle.get("successor_name") or "").strip()
        successor_clause = f"successor {named or 'JP ' + successor}"
    place = "".join(str(bundle.get(k) or "") for k in ("prefecture", "city")).strip()
    if not place and bundle.get("address_outside"):
        place = "head office abroad"
    return clauses_to_sentence([
        lead,
        successor_clause,
        "address no longer exists" if bundle.get("hihyoji") else None,
        kind_label(bundle.get("kind")),
        place or None,
        "read live from the Web-API" if bundle.get("tier") == "api" else None,
    ])


def finding_ica_israel(bundle: dict[str, Any]) -> str | None:
    """What the Israel Corporations Authority says: the register status (with
    a strike-off or insolvency sub-status), the type, the violating-company
    mark, and for a company the last annual report filed (the Israel wiring,
    10 Nov 2026).

    * **Not in the index** says so rather than that the company does not
      exist: GLEIF may file an association's or a cooperative's number, which
      are on other registers.
    * The violating mark is the register's own administrative mark, worded
      as the register words it; it is said, never a signal (Stephen, 10 Nov
      2026).
    * The last annual report is said for a **private** company only: a
      public company reports to the Securities Authority, and its register
      year is often decades old (Bezeq: 2002). Its absence is not said:
      118,000 live private companies have none recorded, new companies among
      them, and the register does not say which are overdue.
    * Deliberately **not** said: officers, shareholders or partners. The open
      data carries none for any entity.
    """
    from .sources.ica_israel import (
        PRIVATE_COMPANY_WORDS,
        form_label,
        status_class,
        status_label,
        sub_status_label,
        violating_label,
    )

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "Not in the Corporations Authority's open data as indexed; GLEIF "
            "may file a number on another register."
        )
    kind = bundle.get("kind") or "company"
    cls = bundle.get("status_class") or status_class(
        kind, bundle.get("status_code"), bundle.get("sub_status")
    )
    incorporated = str(bundle.get("incorporated") or "").strip()
    gloss = status_label(bundle.get("status_words")) or ""
    if cls == "live" or not gloss:
        lead = f"Registered since {human_date(incorporated) or incorporated}" if incorporated else "On the register"
    else:
        lead = f"{gloss[0].upper()}{gloss[1:]}"
    sub = sub_status_label(bundle.get("sub_status"))
    sub_clause = sub if sub and cls == "pending" else None
    form = form_label(bundle.get("type_words"))
    violating = violating_label(bundle.get("violating"))
    violating_clause = f"marked a {violating} by the register" if violating else None
    report_clause = None
    year = bundle.get("last_report_year")
    if year and bundle.get("type_words") == PRIVATE_COMPANY_WORDS:
        report_clause = f"last annual report filed for {year}"
    return clauses_to_sentence([lead, sub_clause, form, violating_clause, report_clause])


def finding_registro_sociedades_argentina(bundle: dict[str, Any]) -> str | None:
    """What Argentina's Registro Nacional de Sociedades and the IGJ say: the
    founding date or the IGJ's removal, the legal form, how many people the
    IGJ filings name and the latest balance sheet (the Argentina wiring,
    11 Nov 2026).

    * **Never "active".** The RNS publishes no status, and the IGJ marks only
      removed entries; the lead is the founding date unless the IGJ removed
      the entry.
    * **People are a count with its limit said** (decision B): the IGJ file
      only grows and gives no dates, so the count is of everyone ever named.
    * Deliberately **not** said: shareholders or beneficial owners. Neither
      dataset publishes them for any company.
    """
    from .sources.registro_sociedades_argentina import form_label

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        if bundle.get("not_found_reason") == "name_mismatch":
            return "The IGJ entry under the number GLEIF files names another entity, so it was not used."
        return "Not in the Registro Nacional de Sociedades or the IGJ register as indexed."
    rns = bundle.get("rns") or {}
    igj = bundle.get("igj") or {}
    cls = igj.get("baja_class")
    founded = human_date(rns.get("founded"))
    if cls == "terminal":
        lead = "Removed from the IGJ register"
    elif cls == "moved":
        lead = "Moved from the IGJ to another jurisdiction"
    elif founded:
        lead = f"Founded {founded}"
    elif igj:
        lead = "On the IGJ register"
    else:
        lead = "On the Registro Nacional de Sociedades"
    form = form_label(rns.get("form")) or ((form_label(igj.get("form")) or "").lower() or None)
    people = int(igj.get("people_named") or 0)
    people_clause = (
        f"{people} {'person' if people == 1 else 'people'} named in IGJ filings over time"
        if people else None
    )
    balance = human_date(igj.get("last_balance"))
    balance_clause = f"latest balance sheet for {balance}" if balance else None
    return clauses_to_sentence([lead, form, people_clause, balance_clause])


def finding_oece_rnp(bundle: dict[str, Any]) -> str | None:
    """What a supplier declared to Peru's Registro Nacional de Proveedores:
    how many partners or shareholders, legal representatives and
    governing-body members it named, and its legal form (the Peru RNP
    wiring, 12 Nov 2026).

    * **A declaration, said as one.** The lead says the supplier declared it
      to OECE; the file is neither a company nor a beneficial ownership
      register.
    * **No percentages and no status**: the file publishes neither, so the
      sentence says nothing about either.
    * **Absence in the same voice**: a supplier that named no partner says
      so.
    """
    from .sources.oece_rnp import form_label

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return "Not among the suppliers to the Peruvian state in OECE's Registro Nacional de Proveedores, as indexed."
    counts = bundle.get("counts") or {}

    def count(code: str, one: str, many: str) -> str | None:
        n = int(counts.get(code) or 0)
        return f"{n} {one if n == 1 else many}" if n else None

    partners = count("S", "partner or shareholder", "partners or shareholders") or "no partner or shareholder"
    lead = f"Declared to OECE's supplier register: {partners}"
    form = form_label(bundle.get("form"))
    return clauses_to_sentence(
        [
            lead,
            count("R", "legal representative", "legal representatives"),
            count("O", "governing-body member", "governing-body members"),
            form,
        ]
    )


def finding_sii_chile(bundle: dict[str, Any]) -> str | None:
    """What the SII's company lists and the RES say about one RUT (the Chile
    SII + RES wiring, 7 Dec 2026): the legal form, how many corporate
    partners the SII records and whether natural persons hold a share, a
    término de giro where one was filed, and the RES constitution date.

    * **Tax records, said as such.** The partners are "recorded by the SII",
      never shareholders of record and never beneficial owners.
    * **A término de giro is a tax notice** that the company ceased business,
      never "dissolved".
    * **Absence in the same voice**: a company the SII records with no
      partners says so.
    """
    from .sources.sii_chile import subtype_label

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return "Not a legal person on the SII's published list, as indexed."
    partners = bundle.get("partners") or []
    corporate = sum(1 for p in partners if p.get("kind") == "E")
    persons = any(p.get("kind") == "N" for p in partners)
    unnamed = sum(1 for p in partners if p.get("kind") == "U")
    own = any(p.get("kind") == "S" for p in partners)
    if not partners:
        lead = "No partners recorded by the SII"
    elif own and not (corporate or persons or unnamed):
        lead = "Recorded by the SII as its own partner, not broken down"
    else:
        bits = []
        if corporate:
            bits.append(f"{corporate} corporate partner{'s' if corporate != 1 else ''}")
        if persons:
            bits.append("natural persons, not named")
        if unnamed:
            bits.append(f"{unnamed} partner{'s' if unnamed != 1 else ''} not published")
        if own:
            bits.append("part recorded as its own, not broken down")
        lead = "Partners recorded by the SII: " + ", ".join(bits)
    tg = human_date(bundle.get("termino_de_giro"))
    res = bundle.get("res") or {}
    constituted = human_date(res.get("constituted"))
    return clauses_to_sentence(
        [
            lead,
            f"término de giro filed {tg}" if tg else None,
            f"constituted {constituted} (RES)" if constituted else None,
            subtype_label(bundle.get("subtype"), bundle.get("subtype_words")),
        ],
        sep="; ",
    )


def finding_corporations_canada(bundle: dict[str, Any]) -> str | None:
    """What Corporations Canada says: the status in the register's own words
    (dated where the API dates a dissolution), the governing Act, how many
    directors are on file, and the latest annual filing (the Canada index
    ticket, 9 Nov 2026).

    * **Not found** says so rather than that the company does not exist:
      GLEIF may file a provincial number under the federal authority. A
      Business Number that names no single corporation is its own sentence.
    * The director count is said in the same voice when it is zero (rule 6),
      but only when the directors were read — without the API key, or when
      the call failed, nothing is said (the failure is a degradation).
    * Individuals with significant control, from the Federal Corporation
      API (17 Dec 2026): how many are named, or the corporation's own
      declaration that there is none, that none can be identified, or that
      it is exempt. Said only when the API was read **and** served something:
      a corporation with no statements may be outside the regime (a
      not-for-profit) or may not have filed, and the API does not say which.
    """
    from .sources.corporations_canada import (
        COVERAGE_BN_UNRESOLVED,
        display_status,
        status_class,
        status_words,
    )

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        if bundle.get("coverage_note") == COVERAGE_BN_UNRESOLVED:
            return (
                "GLEIF files a Business Number, which the federal register's "
                "open data does not tie to exactly one corporation."
            )
        return (
            "Not on Corporations Canada's federal register; GLEIF may file a "
            "provincial or other number under the federal authority."
        )
    row = bundle.get("index") or {}
    corp = bundle.get("corporation") or {}
    if row:
        cls = status_class(row.get("status"), row.get("detail"))
        words = status_words(row.get("status"), row.get("detail"))
    else:
        words = status_words(corp.get("status"))
        cls = status_class(words)
    dissolved_on: str | None = None
    for entry in corp.get("activities") or []:
        activity = entry.get("activity") or {}
        if "dissolution" in str(activity.get("activity") or "").lower():
            dissolved_on = activity.get("date") or dissolved_on
    founded = row.get("anniversary")
    if cls == "live":
        lead = f"Active since {human_date(founded)}" if founded else "Active"
    elif words:
        text = display_status(words)
        lead = text[0].upper() + text[1:]
        if cls == "terminal" and dissolved_on:
            lead += f" on {human_date(dissolved_on)}"
    else:
        lead = "On the federal register"
    act = (corp.get("act") or row.get("act") or "").strip()
    act_clause = f"under the {act}" if act and not act.startswith("More than") else None
    directors_clause = None
    if bundle.get("directors_read"):
        n = len(bundle.get("directors") or [])
        directors_clause = f"{n} director{'' if n == 1 else 's'} on file"
    year = str(row.get("last_filing_year") or "").strip()
    filing_clause = f"last annual return {year}" if year.isdigit() else None
    return clauses_to_sentence(
        # Who controls it comes straight after the status: the sentence is cut
        # from the end at MAX_FINDING_CHARS, and a declaration of no individual
        # was lost behind the Act and the directors (FCA Canada, 17 Dec 2026).
        [lead, _corporations_canada_isc_clause(bundle), act_clause, directors_clause, filing_clause]
    )


def _corporations_canada_isc_clause(bundle: dict[str, Any]) -> str | None:
    if not bundle.get("isc_read"):
        return None
    named = 0
    withheld = 0
    declared: str | None = None
    for stmt in bundle.get("control_statements") or []:
        details = stmt.get("recordDetails") or {}
        if stmt.get("recordType") == "person":
            if details.get("personType") == "anonymousPerson":
                withheld += 1
            else:
                named += 1
        elif stmt.get("recordType") == "entity":
            reason = (details.get("unspecifiedEntityDetails") or {}).get("reason")
            wording: dict[str, str | None] = {
                "noBeneficialOwners": "declares no individual with significant control",
                "subjectUnableToConfirmOrIdentifyBeneficialOwner": (
                    "declares it cannot identify an individual with significant control"
                ),
                "subjectExemptFromDisclosure": (
                    "exempt from the register of individuals with significant control"
                ),
            }
            declared = wording.get(str(reason or ""), declared)
    if named or withheld:
        n = named + withheld
        clause = f"{n} individual{'' if n == 1 else 's'} with significant control"
        if withheld:
            clause += f" ({withheld} not made public)"
        return clause
    return declared


def finding_sunbiz_florida(bundle: dict[str, Any]) -> str | None:
    """What the Florida Division of Corporations says: the status (with the
    dated event behind an inactive one), the filing type, how many officers
    the record lists and the latest annual report (the Florida wiring,
    30 Oct 2026).

    * **Not in the index / a different company** says so rather than that
      the company does not exist.
    * The officer count is said in the same voice when it is zero (rule 6),
      and "list incomplete" when the register records more than six.
    * Deliberately **not** said: shareholders or beneficial owners — Florida
      publishes neither for any company, so the clause would read the same
      on every row (the JAR / ACRA precedent). Officers are never "owners".
    """
    from .sources.sunbiz_florida import filing_type_label

    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("name_mismatch"):
        return (
            "The Division of Corporations holds this document number for a "
            "differently named company; the number GLEIF files may be wrong."
        )
    if bundle.get("not_found"):
        return (
            "Not in the Florida Division of Corporations' quarterly data as "
            "indexed (active records and records an LEI names)."
        )
    cls = bundle.get("status_class")
    words = str(bundle.get("status_words") or "").strip()
    since = human_date(bundle.get("status_since"))
    filed = human_date(bundle.get("file_date"))
    if cls == "live":
        lead = f"Active, filed {filed}" if filed else "Active"
    elif cls == "inactive_foreign":
        lead = (words[0].upper() + words[1:]) if words else "Inactive in Florida"
        lead += f" on {since}" if since else ""
    else:
        lead = (words[0].upper() + words[1:]) if words and words != "inactive" else "Inactive"
        lead += f" on {since}" if since else ""
    form = filing_type_label(bundle.get("filing_type"))
    n = len(bundle.get("officers") or [])
    officers = f"{n} officer{'' if n == 1 else 's'} listed"
    if bundle.get("more_than_six_officers"):
        officers = "more than six officers (list incomplete)"
    reports = bundle.get("annual_reports") or []
    report = f"last annual report {reports[0]['year']}" if reports else None
    return clauses_to_sentence([lead, form, officers, report])


def finding_ariregister(bundle: dict[str, Any]) -> str | None:
    """What the Estonian e-Business Register says: the company's status and
    legal form, and how many shareholders, persons on the registry card and
    declared beneficial owners it lists — each count in the same voice when
    it is zero (rule 6), because an OÜ with no shareholder on file and an AS
    whose shareholders sit at Nasdaq CSD both read "no shareholders on file",
    and silence would read as "nothing to see" (Phase 330). A shareholder of
    an AS the register itself records (an off-card ``S`` row) is a
    shareholder; a supervisory board is counted where there is one.

    * **Not in the register** says so, with the open data's cut and that
      the page holds no record either, rather than that the company does not
      exist.
    * A **liquidation or bankruptcy** leads, because it changes a decision.
    * Which tier answered is said only where it matters: the page, for a
      code the index lacked.
    """
    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        cut = human_date(bundle.get("cut"))
        return clauses_to_sentence([
            "Not in the e-Business Register's open data"
            + (f" of {cut}" if cut else "")
            + ", and the register's page holds no record under this code",
        ])
    status = str(bundle.get("status") or "").strip()
    registered = human_date(bundle.get("registration_date"))
    lower = status.lower()
    lead: str | None
    if "liquidat" in lower:
        lead = "In liquidation"
    elif "bankrupt" in lower:
        lead = "Bankrupt"
    elif "deleted" in lower or "removed" in lower:
        deleted_on = human_date(bundle.get("dissolution_date"))
        lead = "Deleted from the register" + (f" on {deleted_on}" if deleted_on else "")
    elif registered:
        lead = f"In the register since {registered}"
    else:
        lead = "In the register" if status else None
    form = str(bundle.get("legal_form") or "").strip() or None

    def _count(items: Any, singular: str, plural: str, none: str) -> str:
        n = len(items or [])
        if n == 0:
            return none
        return f"{n} {singular if n == 1 else plural}"

    # The persons outside the registry card: an AS shareholder the register
    # records (role S) counts as a shareholder; the supervisory board is
    # said only where there is one (most companies have none, and an absent
    # optional body is not a gap). Founders and auditors are not counted.
    off_card = bundle.get("off_card_persons") or []
    as_shareholders = [p for p in off_card if (p.get("isiku_roll") or "").strip() == "S"]
    supervisory = [p for p in off_card if (p.get("isiku_roll") or "").strip() in ("N", "E")]
    # A registrar on the card (Nasdaq CSD keeps the share register): an AS
    # with no shareholder in the open data has them there, not nowhere.
    registrar = any(
        (o.get("isiku_roll") or "").strip() in ("ARP", "ORP") for o in bundle.get("officers") or []
    )
    # A sole trader (FIE) has no shares, so it gets no shareholder clause:
    # "no shareholders on file" would read as a gap (7 Dec 2026).
    from .bods.mappers.estonia import ee_is_sole_trader  # local: mapper is heavy

    sole_trader = ee_is_sole_trader(bundle)
    counts = ", ".join(c for c in [
        "" if sole_trader else _count(
            list(bundle.get("shareholders") or []) + as_shareholders,
            "shareholder", "shareholders",
            "shareholders kept at Nasdaq CSD" if registrar else "no shareholders on file",
        ),
        _count(bundle.get("officers"), "on the registry card", "on the registry card", "no one on the registry card"),
        _count(supervisory, "on the supervisory board", "on the supervisory board", "") if supervisory else "",
        _bo_count_words(bundle),
    ] if c)
    tier: str | None = None
    if bundle.get("index_miss") and bundle.get("tier") == "rest":
        # The REST tier (the deleted-companies ticket): a deletion is the
        # lead already; a live company the files lack is newer than the cut.
        cut = bundle.get("cut")
        newer = bool(
            cut and bundle.get("registration_date") and str(bundle["registration_date"]) > str(cut)
        )
        if newer and lead and lead.startswith("In the register since"):
            # The lead's date says why the files lack it, in the room one
            # clause takes; the cut's own date would push the counts past
            # the cap.
            lead = f"Entered on {lead.removeprefix('In the register since ')}, after the open data's cut"
        elif newer:
            tier = f"entered after the open data's cut of {human_date(cut) or cut}"
        elif not bundle.get("dissolution_date"):
            tier = "read from the register's REST service, not the open data"
    elif bundle.get("index_miss"):
        tier = "read from the page, not the open data"
    # The chain above the company, where the index followed one: how many
    # Estonian companies it reached, and how many owners it could not follow
    # (foreign registers, a code the files lack, the caps) — a chain cut
    # short must not read as the top of the structure.
    chain = bundle.get("chain") or {}
    related = int(chain.get("related") or 0)
    unfollowed = len(chain.get("unfollowed") or [])
    chain_clauses: list[str | None] = [
        f"{related} more {'company' if related == 1 else 'companies'} followed up the chain" if related else None,
        f"{unfollowed} {'owner' if unfollowed == 1 else 'owners'} not followed" if unfollowed else None,
    ]
    # The register's history (the full-history phase): how many ended
    # ownership records it gave the graph — one per party, however many
    # register rows — or that it was not read, so a current-only graph
    # never reads as a company whose owners never changed. An offline
    # instance reads no live source and says nothing here.
    history = bundle.get("history") or {}
    history_clause: str | None = None
    if history.get("read"):
        records = _ariregister_history_records(history)
        history_clause = (
            f"{records} ended ownership {'record' if records == 1 else 'records'}"
            if records else "no ended ownership on record"
        )
    elif history.get("reason") in ("no_credentials", "upstream_error", "rate_limited"):
        history_clause = "ownership history not read"
    # The general data (the üldandmed phase): an activity suspension in
    # force at the cut.
    general = bundle.get("general") or {}
    suspension = _ee_suspension_clause(general, bundle.get("cut"))
    # The rulings phase: the latest compliance ruling in force (a filed
    # report answering it is already set aside), and the commercial pledges.
    rulings = _ee_rulings_clause(bundle.get("rulings"))
    pledges = bundle.get("pledges") or []
    pledge_clause = (
        f"{len(pledges)} commercial {'pledge' if len(pledges) == 1 else 'pledges'}" if pledges else None
    )
    # Counts before the legal form: the cap drops trailing clauses, and what
    # the register lists matters more than what kind of company it is. A
    # suspension comes next, then the history and the chain; the tier,
    # when it is worth saying, is worth more than the form too.
    # A ruling in force takes the place of the plain "in the register since"
    # lead — it says more about the company's standing than its first entry
    # does, and the cap leaves no room for both before the counts. Under a
    # liquidation or bankruptcy lead it follows the counts.
    def sentence(first: list[str | None], after_counts: str | None) -> str | None:
        return clauses_to_sentence(
            [*first, counts, after_counts, suspension, history_clause, *chain_clauses, pledge_clause, tier, form],
            sep="; ",
        )

    if bundle.get("tier") == "rest" and bundle.get("dissolution_date"):
        # A deleted company read from the REST service (the deleted-companies
        # ticket): every list is empty by definition, so "no shareholders on
        # file, no one on the registry card" says nothing and would push
        # what matters — its ended ownership — past the cap.
        return clauses_to_sentence(
            [lead, history_clause, _no_bo_words(bundle), pledge_clause, form], sep="; ",
        )
    if rulings and (lead is None or lead.startswith("In the register")):
        leading = sentence([rulings], None)
        # The counts are the finding; a ruling that would push them out
        # goes after them instead (and the cap decides).
        if not counts or (leading and counts in leading):
            return leading
    return sentence([lead], rulings)


def _ee_rulings_clause(rulings: Any) -> str | None:
    """The latest compliance ruling in force, in words and dated — "repeat
    annual-report fine 3 April 2024" (the full list, with reasons, is in the
    BODS note). It replaces the
    registration-date lead, or follows the counts under a liquidation or
    bankruptcy lead; it describes the company's standing with the register
    and judges nothing."""
    if not rulings:
        return None
    from .bods.mappers.estonia import EE_RULING_SHORT  # local import avoids a cycle

    latest = rulings[0]
    words = EE_RULING_SHORT.get(str(latest.get("type") or ""), "ruling of the register")
    day = human_date(latest.get("day"))
    clause = words + (f" {day}" if day else "")
    return clause


def _bo_count_words(bundle: dict[str, Any]) -> str:
    """The beneficial-owner count. A board or council member the register
    names because no owner was identified (``J`` / ``C``) is not counted as
    a beneficial owner: "no owner identified, 2 named" — short, because the
    sentence's 140-character cap drops the clauses after it."""
    from .bods.mappers.estonia import ee_bo_is_fallback  # local import avoids a cycle

    rows = list(bundle.get("beneficial_owners") or [])
    named = [r for r in rows if ee_bo_is_fallback(r)]
    owners = len(rows) - len(named)
    if owners:
        return f"{owners} beneficial owner{'' if owners == 1 else 's'}"
    if named:
        n = len(named)
        return f"no owner identified, {n} named"
    return _no_bo_words(bundle)


def _no_bo_words(bundle: dict[str, Any]) -> str:
    """No beneficial owner on file, in the register's terms where its
    general data says whether the company must file them: "beneficial
    owners not required" (an apartment association, a sole trader, a
    branch…) or "beneficial owners due, none published" — the two read the
    same without it (the üldandmed phase). "Published", not "filed": an
    entry can be restricted for a person at risk or a minor, and nothing in
    the open data says so (20 Oct 2026). Short on purpose: the sentence's
    140-character cap drops the clauses after it."""
    if bundle.get("bo_not_read"):
        return "beneficial owners not read"
    general = bundle.get("general") or {}
    if general.get("bo_obliged") is False:
        return "beneficial owners not required"
    if general.get("bo_obliged") is True:
        return "beneficial owners due, none published"
    return "no beneficial owner declared"


def _ee_suspension_clause(general: dict[str, Any], cut: str | None) -> str | None:
    """"activity suspended until 27 July 2035" for a suspension (``TP``)
    the register records as running on the cut day."""
    for period in general.get("activity_periods") or []:
        if period.get("type") != "TP":
            continue
        end = _ee_iso(period.get("end"))
        start = _ee_iso(period.get("start"))
        if end and (not cut or end >= cut) and (not start or not cut or start <= cut):
            return f"activity suspended until {human_date(end)}"
    return None


def _ee_iso(value: str | None) -> str | None:
    """``27.07.2035`` → ``2035-07-27``; anything else None."""
    m = re.match(r"^(\d{2})\.(\d{2})\.(\d{4})$", str(value or "").strip())
    return f"{m.group(3)}-{m.group(2)}-{m.group(1)}" if m else None


def _ariregister_history_records(history: dict[str, Any]) -> int:
    """How many ended-ownership records the mapper draws from the history:
    one per party per list (``_ee_history_statements``), keyed the way the
    adapter identified it."""
    def key(row: dict[str, Any]) -> str:
        return str(
            row.get("isikukood_hash") or row.get("history_key")
            or row.get("isikukood_registrikood") or row.get("valis_kood")
            or f"{row.get('eesnimi') or ''} {row.get('nimi_arinimi') or row.get('nimi') or ''}"
        )
    return (
        len({key(r) for r in history.get("former_shareholders") or []})
        + len({key(r) for r in history.get("former_beneficial_owners") or []})
    )


def finding_asp_moldova(bundle: dict[str, Any]) -> str | None:
    """What Moldova's State Register says: whether a liquidator is on file,
    the legal form, and who runs and founded the company.

    * **Not found** says the company is not in the export as indexed, and why
      that can happen, rather than that it does not exist (rule 6): the index
      leaves out liquidated companies, sole traders and peasant farms.
    * A **liquidator or insolvency administrator** on file leads, in the
      register's own word for the role, because it changes a decision.
    * Directors and founders are named when there is one, and counted when
      there are several. Roles are the register's words.

    Deliberately **not** said: that no beneficial owners are on file, or that
    a joint-stock company lists no founders. The register publishes neither
    for any company of that kind, so the clause would read as a finding about
    this one (the ACRA precedent).
    """
    if not bundle:
        return None
    if bundle.get("not_found"):
        return (
            "Not in the register's weekly export as indexed, which leaves out "
            "liquidated companies and sole traders."
        )
    if bundle.get("is_stub"):
        return None
    company = bundle.get("company")
    if not isinstance(company, dict):
        return None

    officers = [o for o in (bundle.get("officers") or []) if o.get("name")]
    founders = [f for f in (bundle.get("founders") or []) if f.get("name")]
    winding_up = [
        o for o in officers if o.get("interest_type") == "controlByLegalFramework"
    ]
    registered = str(company.get("registered_on") or "").strip()
    form = str(company.get("legal_form") or "").strip().lower()

    if winding_up:
        role = str(winding_up[0].get("role") or "").strip()
        lead = f"{role} on file" if role else "Liquidator on file"
    elif registered:
        lead = f"Registered {registered}"
    else:
        lead = "On the State Register of Legal Entities"

    officer_clause: str | None = None
    if len(officers) == 1:
        role = str(officers[0].get("role") or "").strip()
        officer_clause = f"{officers[0]['name']}" + (f" ({role})" if role else "")
    elif officers:
        officer_clause = f"{len(officers)} directors on file"

    founder_clause: str | None = None
    if len(founders) == 1:
        pct = founders[0].get("share_pct")
        founder_clause = f"founded by {founders[0]['name']}" + (
            f" ({pct:g}%)" if isinstance(pct, (int, float)) else ""
        )
    elif founders:
        founder_clause = f"{len(founders)} founders on file"

    return clauses_to_sentence([lead, form or None, officer_clause, founder_clause])


def finding_apr_serbia(bundle: dict[str, Any]) -> str | None:
    """What Serbia's APR company register says: status, legal form, founding.

    * **Not found** says the company is not in the register as published, and
      why that can happen, rather than that it does not exist (rule 6): APR's
      feed leaves out deleted companies and entrepreneurs.
    * **Liquidation or bankruptcy** leads, in English with the register's
      word after it, because it changes a decision. An active company leads
      with its founding date instead — "Active" alone says nothing.
    * The legal form is the register's own wording.

    Deliberately **not** said: that no directors or owners are on file. The
    feed publishes none for any company, so the clause would read as a finding
    about this one (the ACRA precedent).
    """
    from .sources.apr_serbia import STATUSES

    if not bundle:
        return None
    if bundle.get("not_found"):
        return "Not in APR's open company register, which leaves out deleted companies and entrepreneurs."
    if bundle.get("is_stub"):
        return None
    company = bundle.get("company")
    if not isinstance(company, dict):
        return None

    status = str(company.get("status") or "").strip()
    klass, english = STATUSES.get(status, ("unknown", ""))
    founded = str(company.get("founded_on") or "").strip()
    form = str(company.get("legal_form") or "").strip().lower()

    if klass == "pending":
        lead = f"{english} ({status})"
    elif founded:
        lead = f"Founded {founded}"
    else:
        lead = "On the APR company register"
    sentence = clauses_to_sentence([lead, form or None])
    if sentence and len(sentence) > MAX_FINDING_CHARS:
        sentence = clauses_to_sentence([lead])
    return sentence


def finding_rues_colombia(bundle: dict[str, Any]) -> str | None:
    """What Colombia's RUES records: status, chamber, registration, representative.

    * **A note card** — a number RUES does not hold, a matrícula that belongs
      to another company, or one several chambers use — is its own sentence.
    * A cancelled registration leads, dated: it changes a decision. A
      company that only moved its domicile is not cancelled — the current
      row is the new chamber's.
    * The legal representative is named (name only — RUES's identity number
      is never read). RUES publishes no shareholders and no beneficial
      owners; the sentence never says "none on file" for them.
    """
    from .sources.rues_colombia import STATUS_ACTIVE, TERMINAL_STATUSES, summarise

    if not bundle:
        return None
    if bundle.get("name_mismatch"):
        return (
            "The matrícula on the LEI record belongs to a different company in "
            "RUES, so no record is attached."
        )
    if bundle.get("ambiguous"):
        return (
            "The matrícula on the LEI record matches more than one company in "
            "RUES, so no record is attached."
        )
    if bundle.get("not_in_register"):
        return "No company with this number in RUES, Colombia's chambers of commerce register."
    if bundle.get("is_stub") or not bundle.get("rows"):
        return None

    s = summarise(bundle)
    status = s.get("status") or ""
    chamber = (s.get("chamber") or "").title()
    at = f" at the {chamber} chamber of commerce" if chamber else ""
    if status in TERMINAL_STATUSES:
        when = human_date(s.get("cancelled_on"))
        lead = "Registration cancelled in RUES" + (f" on {when}" if when else "")
    else:
        since = human_date(s.get("first_registered_on"))
        lead = f"Registered{at}" + (f" since {since}" if since else "")
        if status and status != STATUS_ACTIVE:
            lead += f", status {status.lower()}"
    clauses: list[str | None] = [lead]
    if s.get("representative"):
        clauses.append(f"legal representative on file: {s['representative']}")
    form = (s.get("legal_form") or "").lower()
    clauses.append(form or None)
    return clauses_to_sentence(clauses)


def finding_pa_dos(bundle: dict[str, Any]) -> str | None:
    """What the Pennsylvania Department of State lists: the list, the type,
    the people.

    * **A note card** — a number not on the list, or one that belongs to a
      business with another name — is its own sentence. Not on the list is
      never "dissolved": the list holds active registrations only.
    * A record leads with **being on the list**, never "active": the
      Department says the list overstates the active businesses.
    * The people listed are counted (one is named); the Department publishes
      no owners, and the sentence never says "none on file" for them.
    """
    from .sources.pa_dos import summarise

    if not bundle:
        return None
    if bundle.get("name_mismatch"):
        return (
            "The filing number on the LEI record belongs to a business with a "
            "different name at the Pennsylvania Department of State, so no "
            "record is attached."
        )
    if bundle.get("not_on_list"):
        return (
            "Not on the Pennsylvania Department of State's list of active "
            "registrations, which holds no dissolved or withdrawn company."
        )
    if bundle.get("is_stub") or not bundle.get("rows"):
        return None

    s = summarise(bundle)
    clauses: list[str | None] = [
        "On the Pennsylvania Department of State's list of active registrations"
    ]
    created = human_date(s.get("created_on"))
    if created:
        verb = "created" if s.get("domestic") else "registered in Pennsylvania"
        clauses.append(f"{verb} {created}")
    parties = list(s.get("parties") or [])
    if len(parties) == 1:
        titles = parties[0]["titles"]
        role = f" ({titles[0].lower()})" if titles else ""
        clauses.append(f"one person listed: {parties[0]['name']}{role}")
    elif parties:
        clauses.append(f"{len(parties)} governors and officers listed")
    kind = (s.get("registration_type") or "").lower()
    clauses.append(kind or None)
    return clauses_to_sentence(clauses)


def finding_ny_dos(bundle: dict[str, Any]) -> str | None:
    """What the New York Department of State records: status, formation, CEO.

    Worded as what DOS *records*, never as what the company *is* — DOS's own
    overview says the data "is not to be construed as ... the current legal
    status of the entity".

    * **A note card** — a DOS ID DOS does not hold, or one that belongs to a
      different entity — is its own sentence, so the card is not silent.
    * A domestic entity DOS records as **Inactive** leads with that and its
      date: it changes a decision. For a foreign entity the same status means
      only that its authority to do business in New York ended, and says so.
    * The chief executive officer is named where DOS holds one. A
      corporation with none on file says so; an LLC or partnership says
      nothing, because DOS never asks them for one.
    """
    from .sources.ny_dos import STATUS_INACTIVE, summarise

    if not bundle:
        return None
    if bundle.get("name_mismatch"):
        return (
            "The DOS ID on the LEI record belongs to a different entity at the "
            "New York Department of State, so no record is attached."
        )
    if bundle.get("not_in_register"):
        return "No entity with this DOS ID in the New York Department of State's open data."
    if bundle.get("is_stub") or not bundle.get("filings"):
        return None

    s = summarise(bundle)
    status = s.get("status") or ""
    since = s.get("status_since")
    domestic = bool(s.get("domestic"))
    entity_type = (s.get("entity_type") or "").lower()

    if status == STATUS_INACTIVE and domestic:
        lead = "Inactive at the New York Department of State" + (f" since {since}" if since else "")
    elif status == STATUS_INACTIVE:
        lead = "No longer authorised to do business in New York" + (f" since {since}" if since else "")
    elif domestic and s.get("formed_on"):
        lead = f"Formed in New York {s['formed_on']}"
    elif not domestic and s.get("authority_on"):
        lead = f"Authorised to do business in New York since {s['authority_on']}"
    elif status:
        lead = f"{status} at the New York Department of State"
    else:
        lead = "On the New York Department of State's register"

    clauses: list[str | None] = [lead]
    ceos = list(s.get("ceos") or [])
    if len(ceos) == 1:
        clauses.append(f"chief executive officer on file: {ceos[0]}")
    elif ceos:
        clauses.append(f"{len(ceos)} chief executive officers on file")
    elif "corporation" in entity_type:
        clauses.append("no chief executive officer on file")
    former = list(s.get("former_names") or [])
    if len(former) == 1:
        clauses.append(f"formerly {former[0]}")
    elif former:
        clauses.append(f"{len(former)} former names")
    clauses.append(entity_type or None)

    sentence = clauses_to_sentence(clauses)
    if sentence and len(sentence) > MAX_FINDING_CHARS:
        sentence = clauses_to_sentence(clauses[:2])
    return sentence


def finding_ct_sots(bundle: dict[str, Any]) -> str | None:
    """What the Connecticut Secretary of the State records: status, principals.

    * A note card — a business ID the register does not hold, or one that
      belongs to a different business — is its own sentence.
    * A domestic business the register records as ended leads with the
      status and its date; a foreign one that withdrew or lost its
      registration says only that it is no longer registered in Connecticut.
    * Principals are counted by what the register says they are: officers
      and directors, and "members, managers or partners" for the rest — never
      owners. Nothing is said about shareholders or beneficial owners, which
      the register does not publish.
    """
    from .sources.ct_sots import FOREIGN_ENDED_STATUSES, TERMINAL_STATUSES, summarise

    if not bundle:
        return None
    if bundle.get("name_mismatch"):
        return (
            "The business ID on the LEI record belongs to a different business "
            "at the Connecticut Secretary of the State, so no record is attached."
        )
    if bundle.get("not_in_register"):
        return "No business with this ID in the Connecticut Secretary of the State's open data."
    if bundle.get("is_stub") or not bundle.get("master"):
        return None

    s = summarise(bundle)
    status = s.get("status") or ""
    domestic = bool(s.get("domestic"))
    if domestic and status in TERMINAL_STATUSES:
        lead = f"{status} at the Connecticut Secretary of the State" + (
            f" on {s['dissolved_on']}" if s.get("dissolved_on") else ""
        )
    elif not domestic and status in FOREIGN_ENDED_STATUSES:
        lead = f"No longer registered in Connecticut ({status.lower()})"
    elif domestic and status == "Active" and s.get("registered_on"):
        lead = f"Active in Connecticut, registered {s['registered_on']}"
    elif status == "Active" and s.get("registered_on"):
        lead = f"Registered in Connecticut since {s['registered_on']}"
    elif status:
        lead = f"{status} at the Connecticut Secretary of the State"
    else:
        lead = "On the Connecticut Secretary of the State's register"

    clauses: list[str | None] = [lead]
    officers = s.get("officers") or []
    others = s.get("undesignated") or []
    if len(officers) == 1:
        clauses.append("1 officer or director on file")
    elif officers:
        clauses.append(f"{len(officers)} officers and directors on file")
    if len(others) == 1:
        clauses.append("1 member, manager or partner on file")
    elif others:
        clauses.append(f"{len(others)} members, managers or partners on file")
    if not officers and not others:
        clauses.append("no principals on file")
    former = list(s.get("former_names") or [])
    if len(former) == 1:
        clauses.append(f"formerly {former[0]}")
    elif former:
        clauses.append(f"{len(former)} former names")

    sentence = clauses_to_sentence(clauses)
    if sentence and len(sentence) > MAX_FINDING_CHARS:
        sentence = clauses_to_sentence(clauses[:3])
    if sentence and len(sentence) > MAX_FINDING_CHARS:
        sentence = clauses_to_sentence(clauses[:2])
    return sentence


def finding_dlcp_dc(bundle: dict[str, Any]) -> str | None:
    """What DC's Corporations Division register says: status, form, owners.

    The owner count leads with **"owners and controllers"**, never "beneficial
    owners": what § 29-102.11(a)(6) collects is a combined ownership-and-
    control list in which a governance interest qualifies on its own, so a
    nonprofit's whole board appears. Calling that "beneficial owners" in a
    one-line finding would be the register's own wording repeating a claim the
    data does not support.

    * **Not found** says the file number is not in the register as published.
    * **A name mismatch** is its own sentence, because it is the reason the
      record was dropped and the user would otherwise see silence.
    * **A name match** is disclosed: the record was reached from the company's
      name, not from the identifier GLEIF filed, and a reader is entitled to
      know the identifier did not resolve.
    * A terminal status leads — it changes a decision — otherwise the count of
      owners does.
    """
    from .sources.dlcp_dc import clean_field, is_live_status

    if not bundle:
        return None
    if bundle.get("not_in_register"):
        return (
            "No such file number in DC's published Corporations Division register."
        )
    if bundle.get("name_mismatch"):
        return (
            "The DC file number on the LEI record reaches a different company, "
            "so no DLCP record is attached."
        )
    if bundle.get("is_stub"):
        return None
    company = bundle.get("company")
    if not isinstance(company, dict):
        return None

    status = clean_field(company.get("ENTITY_STATUS"))
    model_type = clean_field(company.get("MODELTYPE")).lower()
    owners = bundle.get("owners") or []
    count = len(owners)

    if status and not is_live_status(status):
        lead = status
    elif count:
        lead = (
            f"{count} owner or controller filed"
            if count == 1
            else f"{count} owners and controllers filed"
        )
    elif status:
        lead = status
    else:
        lead = "On the DC Corporations Division register"

    clauses: list[str | None] = [lead]
    if lead != status and status and count:
        clauses.append(status.lower())
    if count and lead == status:
        clauses.append(
            f"{count} owner or controller filed"
            if count == 1
            else f"{count} owners and controllers filed"
        )
    if not count:
        clauses.append("no owners or controllers on the biennial report")
    # Ahead of the legal form: a record reached by name rather than by the
    # filed identifier is a caveat on everything else in the sentence, and
    # ``clauses_to_sentence`` drops from the end to fit the cap.
    if bundle.get("matched_by") == "name":
        clauses.append("matched by name, not by the file number on the LEI record")
    clauses.append(model_type or None)

    sentence = clauses_to_sentence(clauses)
    if sentence and len(sentence) > MAX_FINDING_CHARS:
        sentence = clauses_to_sentence(clauses[:2])
    return sentence


def _brreg_period_words(accounts: dict[str, Any]) -> str | None:
    """``2025`` for a calendar year, else ``the year to 30 June 2025``."""
    start = str(accounts.get("period_start") or "")
    end = str(accounts.get("period_end") or "")
    if len(end) < 10:
        return None
    year = end[:4]
    if start == f"{year}-01-01" and end == f"{year}-12-31":
        return year
    day = human_date(end)
    return f"the year to {day}" if day else None


def brreg_accounts_clauses(accounts: dict[str, Any] | None) -> list[str | None]:
    """The accounts clauses of the Brreg sentence, most important first.

    Facts about the latest filed period only — never a figure (Stephen,
    26 Oct 2026). A company with no accounts in the window is said so, in
    the register's terms: it says nothing about whether the company had to
    file, so never "overdue".
    """
    if not accounts:
        return []
    status = accounts.get("status")
    if status == "none":
        return ["no annual accounts in the last three filed years"]
    if status == "unsupported":
        words = accounts.get("format_words") or accounts.get("format")
        return [
            "annual accounts in a format the open API does not serve"
            + (f" ({words})" if words else "")
        ]
    if status == "unavailable":
        return ["annual accounts not read"]
    if status != "filed":
        return []
    period = _brreg_period_words(accounts)
    lead = "latest annual accounts filed" + (f" for {period}" if period else "")
    if accounts.get("group_accounts"):
        lead += ", with group accounts"
    clauses: list[str | None] = [lead]
    if accounts.get("liquidation_accounts"):
        clauses.append("liquidation accounts")
    if accounts.get("audit_opted_out"):
        clauses.append("audit opted out")
    elif accounts.get("not_audited"):
        clauses.append("accounts not audited")
    return clauses


def finding_brreg(bundle: dict[str, Any]) -> str | None:
    """What Brønnøysundregistrene records: a pending or final status, then
    the latest annual accounts filed with the accounts register.

    The status flags are Enhetsregisteret's (the same flags the mapper reads
    for the entity's register status); the accounts are Regnskapsregisteret's
    facts about the latest filed period (``sources/brreg_accounts.py``). A
    company with neither a status flag nor an accounts answer gets no
    sentence and the row falls back to its summary, as before.
    """
    if not bundle or bundle.get("is_stub"):
        return None
    entity = bundle.get("entity") or {}
    lead: str | None = None
    deleted = human_date(entity.get("slettedato"))
    if deleted:
        lead = f"Deleted from the register on {deleted}"
    elif entity.get("konkurs"):
        lead = "Declared bankrupt (konkurs)"
    elif entity.get("underTvangsavviklingEllerTvangsopplosning"):
        lead = "Under compulsory liquidation or dissolution"
    elif entity.get("underAvvikling"):
        lead = "In liquidation (under avvikling)"
    clauses = [lead, *brreg_accounts_clauses(bundle.get("accounts"))]
    return clauses_to_sentence(clauses, sep="; ")


def _ruz_period_words(period_from: str | None, period_to: str | None) -> str | None:
    """``2025`` for a calendar year, else ``the year to June 2025``. RÚZ
    gives periods as ``YYYY-MM``."""
    start = str(period_from or "")
    end = str(period_to or "")
    if len(end) < 7 or not end[:4].isdigit() or not end[5:7].isdigit():
        return None
    year, month = end[:4], int(end[5:7])
    if not 1 <= month <= 12:
        return None
    if start == f"{year}-01" and month == 12:
        return year
    return f"the year to {ui_month(year, month)}"


def finding_ruz_slovakia(bundle: dict[str, Any]) -> str | None:
    """What the Slovak Register of Financial Statements records: whether and
    when the latest financial statements were filed, never a figure (the RÚZ
    ticket, decision 2). A miss is a note card; a failed read says the
    accounts were not read, never that none were filed.
    """
    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return (
            "No accounting unit under this IČO in the Register of Financial "
            "Statements; one registered in the last few weeks may not be in it yet."
        )
    unit = bundle.get("unit") or {}
    accounts = bundle.get("accounts") or {}
    lead: str | None = None
    dissolved = human_date(unit.get("datumZrusenia"))
    if dissolved:
        lead = f"Recorded as dissolved on {dissolved}"
    elif bundle.get("non_public_unit"):
        lead = "Held in the register's non-public part"
    clauses: list[str | None] = [lead]
    status = accounts.get("status")
    if status == "none":
        clauses.append("no financial statements filed yet")
    elif status == "unavailable":
        clauses.append("financial statements not read")
    elif status == "filed":
        period = _ruz_period_words(accounts.get("period_from"), accounts.get("period_to"))
        words = "latest consolidated financial statements" if accounts.get("consolidated") else "latest financial statements"
        if period:
            words += f" for {period}"
        filed = human_date(accounts.get("filed"))
        if filed:
            words += f" filed {filed}"
        if accounts.get("not_public"):
            words += ", not public"
        clauses.append(words)
        if accounts.get("ifrs"):
            clauses.append("IFRS")
        if accounts.get("auditor_report"):
            clauses.append("auditor's report attached")
        annual = accounts.get("annual_report") or {}
        if annual:
            annual_period = _ruz_period_words(annual.get("period_from"), annual.get("period_to"))
            clauses.append("annual report filed" + (f" for {annual_period}" if annual_period else ""))
    return clauses_to_sentence(clauses, sep="; ")
