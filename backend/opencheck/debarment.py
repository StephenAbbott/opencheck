"""What a debarment says: who barred the party, why, and until when.

The ``DEBARMENT`` and ``RELATED_DEBARMENT`` signals fire on OpenSanctions'
``debarment`` topic. Until this module the signal said only that "OpenSanctions
lists this record as debarred from public contracts". The record OpenSanctions
serves at ``/entities/{id}`` nests its ``Sanction`` entities, and for a
debarment list they carry what a reader needs to act on the finding: the
authority, the decision number, the reason as filed and the ban's start and
end dates. This module reads them.

Moldova's procurement ban list (the MTender Black List ticket, 13 Nov 2026) is
why: the Public Procurement Agency's list on tender.gov.md is the one current
copy (the ``/api/banned-operators`` endpoint on mtender.gov.md is a snapshot
loaded on 27 May 2021 whose every ban ended by April 2024), it publishes no
IDNO, it answers 403 to every datacentre address, and OpenSanctions crawls it
daily as ``md_interdictie``, in its ``default`` and ``debarment`` collections.
So OpenCheck already matched the companies on it by name; what it did not say
was that the match is a three-year ban decided by the Ministry of Finance for
presenting false documents, and when it ends.

Rules, each of which will be re-derived otherwise:

* **The terms describe, never decide.** No change of confidence: the
  terms add a sentence to the signal's summary and ``debarment_terms`` to its
  evidence. A ban whose every term has ended is worded as ended
  (``debarment_ended: true``) and keeps its code — the listing is still on the
  record OpenSanctions serves, and dropping it is OpenSanctions' call.
* **What the party is excluded from is the list's to say** (the Glencore
  ticket, 23 Dec 2026). The topic was worded "debarred from public contracts"
  whatever list set it, so Glencore read as barred from public contracts
  because Norway's sovereign wealth fund will not hold coal companies.
  ``list_kind`` maps each dataset to a kind; an unmapped one reads "on an
  exclusion list". An investor's exclusion is a signal of its own,
  ``INVESTOR_EXCLUSION``, and context: it is about what a fund holds.
* **Which ``Sanction`` is a debarment.** Those from a dataset known to set the
  topic. When a record nests none, and it carries no sanctions topic, every
  nested ``Sanction`` is one — an OFAC programme never is.
* **Words as filed.** The authority and the reason are OpenSanctions' copy of
  the publisher's words, in the publisher's language (Moldova's reasons are
  Romanian), quoted and never translated.
* **Related parties are read, not searched.** A search or ``/match`` answer
  carries no nested sanctions, so ``describe_debarment_signals`` reads each
  matched record once through the OpenSanctions adapter's cached ``fetch`` (at
  most ``MAX_READS``, the PEP role check's pattern). A record that cannot be
  read leaves its signal as it was — the finding stands without its dates.
"""

from __future__ import annotations

import asyncio
import logging
import re
from datetime import date, datetime, timezone
from typing import Any, Iterable, NamedTuple

from .findings import human_date

_LOG = logging.getLogger(__name__)

INVESTOR_CODES: frozenset[str] = frozenset({"INVESTOR_EXCLUSION", "RELATED_INVESTOR_EXCLUSION"})
DEBARMENT_CODES: frozenset[str] = (
    frozenset({"DEBARMENT", "RELATED_DEBARMENT"}) | INVESTOR_CODES
)

#: What an exclusion list keeps a party out of.
PUBLIC_CONTRACTS = "public_contracts"
DEVELOPMENT_BANK = "development_bank"
HEALTH_PROGRAMME = "health_programme"
#: An investor's own choice about what it holds. Never a debarment.
INVESTOR = "investor"
#: A list we know that is none of the above: the sentence names the list.
OTHER = "other"
#: A list we do not know: "an exclusion list", never a guess.
UNKNOWN = "unknown"

#: OpenSanctions' state Medicaid lists, one dataset per state. A rule rather
#: than fifty rows: two states were added between 13 Nov and 23 Dec 2026.
_STATE_HEALTH_LIST = re.compile(r"us_[a-z]{2}_med_exclusions")

#: Every other OpenSanctions dataset that sets the ``debarment`` topic, read
#: from each dataset's published ``entities.ftm.json`` on 23 Dec 2026. The
#: topic does not say what the party is debarred from; the dataset does.
_LIST_KIND: dict[str, str] = {
    "br_ceis": PUBLIC_CONTRACTS,
    "br_tcu_debarred": PUBLIC_CONTRACTS,
    "eu_edes": PUBLIC_CONTRACTS,
    "md_interdictie": PUBLIC_CONTRACTS,
    "ph_gppb_debarred": PUBLIC_CONTRACTS,
    "us_dc_exclusions": PUBLIC_CONTRACTS,
    "us_sam_exclusions": PUBLIC_CONTRACTS,
    "adb_sanctions": DEVELOPMENT_BANK,
    "afdb_sanctions": DEVELOPMENT_BANK,
    "ebrd_ineligible": DEVELOPMENT_BANK,
    "iadb_sanctions": DEVELOPMENT_BANK,
    "worldbank_debarred": DEVELOPMENT_BANK,
    "us_hhs_exclusions": HEALTH_PROGRAMME,
    "no_nbim_exclusions": INVESTOR,
}

#: Lists of kind ``OTHER``, under OpenSanctions' own titles.
_OTHER_LIST_TITLE: dict[str, str] = {
    "ae_dfsa_prohibited": "United Arab Emirates DFSA Prohibited/Restricted Individuals",
    "au_abf_sanctioned_sponsors": (
        "Australian Sanctions Imposed on Sponsors of Skilled Foreign Worker Visas"
    ),
    "br_bcb_prohibited": "Brazil Entities Prohibited from Offering Auditing Services",
    "in_nse_debarred": "India National Stock Exchange Debarred Entities",
    "li_entsg": "Liechtenstein Posted Workers Act (EntsG) Sanctions",
    "ps_ohchr_settlement": (
        "OHCHR List of Companies Linked to Illegal Settlement in the West Bank"
    ),
    "si_conflicts": "Slovenia Business Restrictions",
    "us_ddtc_debarred": "US Directorate of Defense Trade Controls AECA Debarments",
    "us_dod_chinese_milcorps": "US DoD Chinese military companies",
    "us_fcc_covered_list": "US FCC Covered List",
    "us_fda_restricted": "US FDA Clinical Investigator Disqualification Proceedings",
    "us_ori_admin_actions": "US ORI PHS Administrative Actions",
    "us_special_leg": "US Special Legislative Exclusions",
}

#: The lists of a known kind, under OpenSanctions' own titles (26 Dec 2026).
#: Norges Bank's is shortened: its title names the companies it only watches.
#: The state Medicaid lists are left out, so they are never named.
_KIND_LIST_TITLE: dict[str, str] = {
    "br_ceis": "Brazil National Register of Disreputable and Suspended Companies",
    "br_tcu_debarred": "Brazil List of Debarred Bidders",
    "eu_edes": "EU Early Detection and Exclusion System",
    "md_interdictie": "Moldovan Ban List of Economic Operators",
    "ph_gppb_debarred": "Philippines GPPB Consolidated Blacklisting Report",
    "us_dc_exclusions": "US Washington DC Excluded Parties List",
    "us_sam_exclusions": "US SAM Procurement Exclusions",
    "adb_sanctions": "Asian Development Bank Sanctions",
    "afdb_sanctions": "African Development Bank Debarred Entities",
    "ebrd_ineligible": "EBRD Ineligible Entities",
    "iadb_sanctions": "Inter-American Development Bank Sanctions",
    "worldbank_debarred": "World Bank Debarred Providers",
    "us_hhs_exclusions": "US Health and Human Services Inspector General Exclusions",
    "no_nbim_exclusions": "Norges Bank exclusion list",
}

_KIND_PHRASE: dict[str, str] = {
    PUBLIC_CONTRACTS: "debarred from public contracts",
    DEVELOPMENT_BANK: "debarred from contracts funded by a development bank",
    HEALTH_PROGRAMME: "excluded from a US health programme",
}
_UNKNOWN_PHRASE = "on an exclusion list"
_KIND_ORDER = (PUBLIC_CONTRACTS, DEVELOPMENT_BANK, HEALTH_PROGRAMME, OTHER, UNKNOWN)

#: The finding of an investor's exclusion (``INVESTOR_EXCLUSION``). One list is
#: behind it, so the fund is named here rather than per dataset.
INVESTOR_PHRASE = (
    "excluded from the investments of Norway's sovereign wealth fund, which "
    "Norges Bank Investment Management runs"
)
INVESTOR_NOTE = (
    "This is an investor's decision about what it holds, not a bar on public contracts."
)


def list_kind(dataset: str) -> str | None:
    """What a dataset's exclusion covers; ``None`` for one that is not known
    to set the ``debarment`` topic."""
    if dataset in _LIST_KIND:
        return _LIST_KIND[dataset]
    if dataset in _OTHER_LIST_TITLE:
        return OTHER
    return HEALTH_PROGRAMME if _STATE_HEALTH_LIST.fullmatch(dataset) else None


def is_debarment_list(datasets: Iterable[Any] | None) -> bool:
    """Is any of these datasets one that sets the ``debarment`` topic?"""
    return any(list_kind(str(d)) for d in datasets or ())


class Exclusion(NamedTuple):
    """What a record's ``debarment`` topic means, by the lists it is on."""

    #: An investor's list excludes the party.
    investor: bool
    #: Another list does, or no known list explains the topic.
    debarred: bool
    #: The debarment's kinds, in reading order; empty when ``debarred`` is not.
    kinds: tuple[str, ...]
    #: "debarred from public contracts", "on an exclusion list" …
    phrase: str


def _nested_sanctions(entity: dict[str, Any]) -> list[dict[str, Any]]:
    nested = (entity.get("properties") or {}).get("sanctions") or []
    return [i for i in nested if isinstance(i, dict)] if isinstance(nested, list) else []


def _is_observation(item: dict[str, Any]) -> bool:
    """Norges Bank's list holds companies it only watches beside those it
    excludes. OpenSanctions says which in ``description``."""
    p = item.get("properties") or {}
    return "no_nbim_exclusions" in (item.get("datasets") or []) and (
        (_first(p, "description") or "").lower().startswith("observation")
    )


def _lists_behind(entity: dict[str, Any]) -> tuple[set[str], set[str]]:
    """``(investor's, others)``: the known lists that explain the topic, among
    the datasets of the record and of its nested sanctions. An investor's list
    that only watches the party is left out."""
    known = {str(d) for d in entity.get("datasets") or [] if list_kind(str(d))}
    nested = _nested_sanctions(entity)
    known |= {str(d) for i in nested for d in i.get("datasets") or [] if list_kind(str(d))}
    investor = {d for d in known if list_kind(d) == INVESTOR}
    others = known - investor
    if investor:
        entries = [i for i in nested if investor & {str(d) for d in i.get("datasets") or []}]
        if entries and all(_is_observation(i) for i in entries):
            investor = set()
    return investor, others


def list_titles(entity: dict[str, Any] | None) -> list[str]:
    """The exclusion lists a record is on, by title. Empty when none is known,
    or when one has no title: naming the rest would read as the full set."""
    investor, others = _lists_behind(entity or {})
    titles = {**_KIND_LIST_TITLE, **_OTHER_LIST_TITLE}
    found = sorted(investor | others)
    return [titles[d] for d in found] if all(d in titles for d in found) else []


def classify(entity: dict[str, Any] | None) -> Exclusion:
    """What the ``debarment`` topic on an OpenSanctions record means.

    A record names every dataset it was merged from, not which one set the
    topic, so the known lists among them are read. One that is on an investor's
    list and no other known list is an investor's exclusion alone."""
    investor, others = _lists_behind(entity or {})
    if investor and not others:
        return Exclusion(True, False, (), "")
    found = {list_kind(d) or UNKNOWN for d in others} or {UNKNOWN}
    kinds = tuple(k for k in _KIND_ORDER if k in found)
    parts = [_KIND_PHRASE[k] for k in kinds if k in _KIND_PHRASE]
    titles = sorted(_OTHER_LIST_TITLE[d] for d in others if d in _OTHER_LIST_TITLE)
    if titles:
        parts.append("on the list " + ", and the list ".join(f'"{t}"' for t in titles))
    phrase = " and ".join(parts) if parts else _UNKNOWN_PHRASE
    return Exclusion(bool(investor), True, kinds, phrase)


#: Records read for related-party debarment matches, per lookup.
MAX_READS = 25
_READ_CONCURRENCY = 4

#: Longest reason quoted in a summary; the full text stays in the evidence.
_REASON_MAX = 160


def _today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _first(props: dict[str, Any], key: str) -> str | None:
    values = props.get(key)
    if isinstance(values, list):
        for v in values:
            if isinstance(v, str) and v.strip():
                return v.strip()
        return None
    if isinstance(values, str) and values.strip():
        return values.strip()
    return None


def _day(value: str | None) -> str | None:
    """A full ISO day, or ``None`` (a year or year-month is not a ban date)."""
    if not value or len(value) < 10:
        return None
    try:
        return date.fromisoformat(value[:10]).isoformat()
    except ValueError:
        return None


def _on_sanctions_list(entity: dict[str, Any]) -> bool:
    props = entity.get("properties") or {}
    topics = props.get("topics") or []
    return any(
        isinstance(t, str) and (t == "sanction" or t.startswith("sanction."))
        and t != "sanction.counter"
        for t in topics
    )


def debarment_terms(
    entity: dict[str, Any] | None, *, today: str | None = None, investor: bool = False
) -> list[dict[str, Any]]:
    """The bans an OpenSanctions record's nested ``Sanction`` entities state,
    newest first; with ``investor``, the investor's exclusions instead. Empty
    for a search card (nothing nested) or a record with no sanctions."""
    if not isinstance(entity, dict):
        return []
    nested = [
        (item, sorted({str(d) for d in item.get("datasets") or [] if d}))
        for item in _nested_sanctions(entity)
        if not _is_observation(item)
    ]
    on_investor_list = [r for r in nested if any(list_kind(d) == INVESTOR for d in r[1])]
    if investor:
        rows = on_investor_list
    else:
        rest = [r for r in nested if r not in on_investor_list]
        rows = [r for r in rest if is_debarment_list(r[1])]
        if not rows and not _on_sanctions_list(entity):
            rows = rest
    today = today or _today()
    out: list[dict[str, Any]] = []
    for item, datasets in rows:
        p = item.get("properties") or {}
        start = _day(_first(p, "startDate")) or _day(_first(p, "listingDate"))
        end = _day(_first(p, "endDate"))
        term: dict[str, Any] = {
            "datasets": datasets,
            "authority": _first(p, "authority"),
            "decision": _first(p, "authorityId") or _first(p, "unscId"),
            "program": _first(p, "program"),
            "reason": _one_line(_first(p, "reason") or _first(p, "summary")),
            "start_date": start,
            "end_date": end,
            "ended": bool(end and end < today),
            "source_url": _first(p, "sourceUrl"),
        }
        out.append({k: v for k, v in term.items() if k == "ended" or v not in (None, [], "")})
    out.sort(key=lambda t: (t.get("start_date") or "", t.get("end_date") or ""), reverse=True)
    return out


def _one_line(text: str | None) -> str | None:
    """The text on one line. From 15 Dec 2026 OpenSanctions passes a source's
    ``\r`` / ``\r\n`` through in ``reason`` and ``summary``; the evidence keeps
    the reason, so it is collapsed where it is read, not only in the sentence."""
    if not text:
        return text
    return " ".join(str(text).split()) or None


def _clip(text: str) -> str:
    text = " ".join(text.split())
    if len(text) <= _REASON_MAX:
        return text
    return text[: _REASON_MAX - 1].rstrip() + "…"


def _term_words(term: dict[str, Any]) -> tuple[str, str]:
    """The term's verb and noun. Only a list known to bar a party is said to
    have barred it: a UN database of companies, or a list OpenCheck does not
    know, "listed" it. A term with no dataset is a register's own debarment
    (``risk._dgcp_debarment_signals``)."""
    kinds = {list_kind(d) for d in term.get("datasets") or []}
    if INVESTOR in kinds:
        return "Excluded", "exclusion"
    return ("Barred", "ban") if not kinds or kinds & _KIND_PHRASE.keys() else ("Listed", "listing")


def term_sentence(term: dict[str, Any]) -> str:
    """One ban in words: ``Barred by X (decision 11/26) from 2 October 2026
    until 2 October 2029; reason given: "…".``"""
    by = f" by {term['authority']}" if term.get("authority") else ""
    decision = f" (decision {term['decision']})" if term.get("decision") else ""
    start = human_date(term.get("start_date"))
    end = human_date(term.get("end_date"))
    if start and end:
        span = f" from {start} until {end}"
    elif end:
        span = f" until {end}"
    elif start:
        span = f" from {start}, with no end date given"
    else:
        span = ""
    word, noun = _term_words(term)
    verb = f"Was {word.lower()}" if term.get("ended") else word
    sentence = f"{verb}{by}{decision}{span}"
    if term.get("ended") and end:
        sentence += f"; the {noun} has ended"
    if term.get("reason"):
        sentence += f'; reason given: "{_clip(term["reason"])}"'
    return sentence + "."


def terms_summary(terms: list[dict[str, Any]]) -> str:
    """The sentence the signal's summary gains. The latest ban is spelled
    out; earlier ones are counted (all of them are in the evidence)."""
    if not terms:
        return ""
    head = term_sentence(terms[0])
    if len(terms) == 1:
        return head
    noun = _term_words(terms[0])[1]
    return f"{head} {len(terms) - 1} earlier {noun}{'s' if len(terms) > 2 else ''} on record."


def subject_signal(record: str, entity: dict[str, Any]) -> list[tuple[bool, str, dict[str, Any]]]:
    """``(investor, summary, evidence)`` for each signal the ``debarment``
    topic on the subject's own record gives rise to. ``record`` is "its record
    of X"."""
    found = classify(entity)
    out: list[tuple[bool, str, dict[str, Any]]] = []
    if found.debarred:
        terms = debarment_terms(entity)
        as_ = "" if found.phrase.startswith("on ") else "as "
        out.append((
            False,
            f"OpenSanctions lists {record} {as_}{found.phrase}. {terms_summary(terms)}".rstrip(),
            {"debarment_kinds": list(found.kinds), **_terms_evidence(terms)},
        ))
    if found.investor:
        terms = debarment_terms(entity, investor=True)
        said = f"OpenSanctions lists {record} as {INVESTOR_PHRASE}. {terms_summary(terms)}".rstrip()
        out.append((True, f"{said} {INVESTOR_NOTE}", _terms_evidence(terms)))
    return out


def _terms_evidence(terms: list[dict[str, Any]]) -> dict[str, Any]:
    if not terms:
        return {}
    evidence: dict[str, Any] = {"debarment_terms": terms}
    if all(t.get("ended") for t in terms):
        evidence["debarment_ended"] = True
    return evidence


def enrich(signal: dict[str, Any], entity: dict[str, Any] | None, *, today: str | None = None) -> dict[str, Any]:
    """A copy of a debarment or investor-exclusion signal dict with the
    record's terms added; the signal itself when there are none."""
    terms = debarment_terms(entity, today=today, investor=signal.get("code") in INVESTOR_CODES)
    if not terms:
        return signal
    evidence = {**(signal.get("evidence") or {}), **_terms_evidence(terms)}
    summary = str(signal.get("summary") or "").rstrip()
    return {**signal, "summary": f"{summary} {terms_summary(terms)}".strip(), "evidence": evidence}


async def _read_record(upstream_id: str, *, purpose: str = "debarment") -> dict[str, Any] | None:
    from .sources import REGISTRY

    adapter = REGISTRY.get("opensanctions")
    if adapter is None:
        return None
    try:
        from . import opensanctionsstats

        with opensanctionsstats.purpose(purpose):
            bundle = await adapter.fetch(upstream_id)
    except Exception as exc:  # noqa: BLE001 — a refinement; never fail the lookup
        _LOG.info("%s: could not read %s (%s)", purpose, upstream_id, type(exc).__name__)
        return None
    if not isinstance(bundle, dict) or bundle.get("is_stub"):
        return None
    entity = bundle.get("entity")
    return entity if isinstance(entity, dict) else None


async def describe_debarment_signals(
    signals: Iterable[dict[str, Any]], *, today: str | None = None
) -> list[dict[str, Any]]:
    """Add the ban's terms to every name-matched debarment signal.

    Reads each distinct OpenSanctions record once (cached ``fetch``), at most
    ``MAX_READS`` per call. A signal that already carries terms, or whose
    record cannot be read, is returned unchanged. An investor's exclusion is
    dropped when the record read shows the investor only watches the party,
    which a search card does not say.
    """
    from .pep_merge import upstream_record_id

    out = list(signals)
    targets: dict[str, list[int]] = {}
    for i, sig in enumerate(out):
        if sig.get("code") not in DEBARMENT_CODES:
            continue
        if (sig.get("evidence") or {}).get("debarment_terms"):
            continue
        uid = upstream_record_id(sig)
        if uid:
            targets.setdefault(uid, []).append(i)
    if not targets:
        return out

    ids = list(targets)[:MAX_READS]
    gate = asyncio.Semaphore(_READ_CONCURRENCY)

    async def read(uid: str) -> dict[str, Any] | None:
        async with gate:
            return await _read_record(uid)

    records = await asyncio.gather(*(read(u) for u in ids))
    watched_only: set[int] = set()
    for uid, entity in zip(ids, records):
        if entity is None:
            continue
        excluded = classify(entity).investor
        for i in targets[uid]:
            if out[i].get("code") in INVESTOR_CODES and not excluded:
                watched_only.add(i)
            out[i] = enrich(out[i], entity, today=today)
    return [s for i, s in enumerate(out) if i not in watched_only]


__all__ = [
    "DEBARMENT_CODES",
    "Exclusion",
    "INVESTOR_CODES",
    "MAX_READS",
    "classify",
    "debarment_terms",
    "describe_debarment_signals",
    "enrich",
    "is_debarment_list",
    "list_kind",
    "list_titles",
    "subject_signal",
    "term_sentence",
    "terms_summary",
]
