"""The BODS statement factories every mapper is built from.

Split out of ``mapper.py`` in Phase 168, unchanged. It had grown to 10,824
lines — one module holding both *how a BODS statement is made* and *how
forty-odd sources are read* — and the first of those is the part a new
adapter actually needs. Everything here is source-agnostic:

* ``make_entity_statement`` / ``make_person_statement`` /
  ``make_relationship_statement`` — the three statement kinds, each wrapping
  a ``recordDetails`` object;
* ``_stable_id`` — deterministic statement IDs (source id + stable local
  key), so re-mapping a payload twice produces the same IDs, which is what
  dedup across runs and the graph's node keys both depend on;
* ``_source_block``, ``_statement_date``, ``_addr``, ``_country_obj`` —
  the shared blocks;
* ``set_beneficial_ownership`` — the one place BODS's three-state
  ``beneficialOwnershipOrControl`` policy is decided, moved here from the
  middle of the FtM section, which is not where a policy about every source
  belongs;
* ``BODSBundle`` — what a mapper returns.

``mapper.py`` re-exports all of it, so every existing import path still
works, including the private helpers that tests and ``routers/lookup.py``
reach for by name.

Reference: https://standard.openownership.org/en/0.4.0/
"""

from __future__ import annotations

from .. import instance as _instance

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import date
from collections.abc import Callable
from typing import Any, Iterable, Iterator

import pycountry

from .. import names as _names_mod
from .. import provenance as _provenance
from .annotations import (
    as_person_document,
    commenting,
    person_identifier_note,
    pointer,
    transformation,
)
from . import lifecycle as _lifecycle
from .countries import country_code
from .psc_natures import describe_nature

# ----------------------------------------------------------------------
# PSC "nature of control" → BODS v0.4 interest codelist
# ----------------------------------------------------------------------
#
# UK PSC "natures of control" are strings like
# ``ownership-of-shares-50-to-75-percent-as-trust`` or
# ``voting-rights-25-to-50-percent``. We extract:
#   1. The interest type (shareholding / votingRights / ...).
#   2. The share band, if present.
#
# BODS v0.4 interest types (camelCase): shareholding, votingRights,
# appointmentOfBoard, otherInfluenceOrControl, controlViaCompanyRulesOrArticles,
# controlByLegalFramework, boardMember, boardChair, unknownInterest,
# unpublishedInterest, enjoymentAndUseOfAssets, rightToProfitOrIncomeFromAssets.

_INTEREST_PREFIX = {
    "ownership-of-shares": "shareholding",
    "voting-rights": "votingRights",
    "right-to-appoint-and-remove-directors": "appointmentOfBoard",
    "right-to-appoint-and-remove-members": "appointmentOfBoard",
    # Scottish-partnership codes use the singular "person"
    # (``right-to-appoint-and-remove-person[-as-firm|-as-trust]``). The previous
    # plural prefix never matched them, so they fell through to
    # ``otherInfluenceOrControl``. The singular prefix matches the singular form
    # and any plural form via ``startswith``.
    "right-to-appoint-and-remove-person": "appointmentOfBoard",
    # LLP (``right-to-share-surplus-assets-*``) and Scottish-partnership
    # (``part-right-to-share-surplus-assets-*``) surplus-asset rights.
    "right-to-share-surplus-assets": "rightsToSurplusAssetsOnDissolution",
    "part-right-to-share-surplus-assets": "rightsToSurplusAssetsOnDissolution",
    "significant-influence-or-control": "otherInfluenceOrControl",
    # NOTE: ``registered-owner-as-nominee-*`` (registered overseas entity) codes
    # are intentionally NOT mapped to the ``nominee`` interest type here. BODS
    # requires nominee arrangements to be modelled via an intermediary
    # ``arrangement`` entity (entityType.subtype ``nomination``) linked by
    # ``nominator``/``nominee`` relationships — not a bare ``nominee`` interest
    # on a direct PSC relationship. See
    # https://standard.openownership.org/en/0.4.0/standard/modelling/repr-nominations.html
    # Until that arrangement model is implemented these fall through to
    # ``otherInfluenceOrControl``; the descriptor carried in ``interest.details``
    # preserves the nominee meaning.
}

_SHARE_BAND_RE = re.compile(r"(\d+)-to-(\d+)-percent")


def _birth_date_precision_note(birth_date: str | None) -> dict[str, Any] | None:
    """Explain an imprecise birthDate rather than leaving it ambiguous.

    BODS permits ``YYYY``, ``YYYY-MM`` and ``YYYY-MM-DD`` for ``birthDate``, so
    an imprecise value here is correct output, not a defect — Companies House
    publishes only month and year for PSCs and officers, deliberately, for
    privacy. But a consumer reading "1975-08" cannot tell a privacy-limited
    register from a truncation on our side. The annotation says which, and uses
    motivation ``commenting`` rather than ``transformation`` because nothing
    was transformed: the value is exactly what the register published.

    Rounding it to a full date would be actively wrong here — it would
    fabricate a day the register withheld on purpose.
    """
    if not birth_date:
        return None
    if len(birth_date) == 7:
        detail = "month and year only"
    elif len(birth_date) == 4:
        detail = "year only"
    else:
        return None
    return commenting(
        pointer("recordDetails", "birthDate"),
        (
            f"Source publishes {detail} for this person's date of birth; the "
            "remaining precision was never disclosed, not withheld or lost by "
            "OpenCheck. BODS permits an imprecise birthDate for this reason."
        ),
        creation_date=_today(),
    )


def _parse_nature(nature: str) -> dict[str, Any]:
    """Return a BODS ``interests`` entry for a single PSC nature-of-control string."""
    lowered = nature.lower()

    interest_type = "otherInfluenceOrControl"
    for prefix, mapped in _INTEREST_PREFIX.items():
        if lowered.startswith(prefix):
            interest_type = mapped
            break

    # Prefer the official human-readable descriptor for the code; fall back to
    # the raw code string for any code not in the vendored enumeration.
    # No beneficialOwnershipOrControl here: the flag depends on WHO holds the
    # interest (individual PSC vs corporate RLE), which only the caller knows —
    # _emit_company_statements routes it through the regimes registry.
    # ``directOrIndirect`` is "unknown", not "direct" (Phase 183). Every PSC
    # condition in Schedule 1A to the Companies Act 2006 is met by holding the
    # interest "directly or indirectly", and the nature-of-control code does
    # not say which: a registrable PSC may hold through a chain of entities
    # that are not themselves registrable. The BODS modelling guidance says
    # unknown directness MUST be "unknown"; "direct" was an over-assertion.
    entry: dict[str, Any] = {
        "type": interest_type,
        "directOrIndirect": "unknown",
        "details": describe_nature(nature) or nature,
    }

    band = _SHARE_BAND_RE.search(lowered)
    if band:
        # BODS v0.4: ``share.exclusiveMinimum`` is a *number* (the exclusive
        # lower bound), not a boolean.  PSC ranges like "25-to-50-percent"
        # mean strictly more than 25 % and up to (inclusive) 50 %.
        entry["share"] = {
            "exclusiveMinimum": int(band.group(1)),
            "maximum": int(band.group(2)),
        }
    elif "75-to-100-percent" in lowered:
        entry["share"] = {"exclusiveMinimum": 75, "maximum": 100}

    return entry


#: Nature-of-control prefixes that amount to a *majority stake* on their own
#: (Companies Act 2006, Sch 1A para 18: the right to appoint or remove a
#: majority of the board).
_MAJORITY_STAKE_PREFIXES = (
    "right-to-appoint-and-remove-directors",
    "right-to-appoint-and-remove-members",
    "right-to-appoint-and-remove-person",
)


def is_majority_stake(natures: Iterable[str]) -> bool:
    """Whether a set of PSC nature-of-control codes amounts to a majority stake.

    The PSC regime (Companies Act 2006, Sch 1A paras 18–19) lets a person hold
    an interest *indirectly* only through a chain of legal entities in each of
    which the holder has a **majority stake**: a majority of the voting rights,
    the right to appoint or remove a majority of the board, or dominant
    influence or control. Companies House records those as the ``50-to-75``
    and ``75-to-100`` bands of ``voting-rights`` / ``ownership-of-shares`` (the
    share band is read as carrying its votes — the register does not separate
    them) and the ``right-to-appoint-and-remove-*`` codes. The ``-as-trust`` /
    ``-as-firm`` variants of those count too: they are the fifth PSC condition
    — the person controls a trust or firm whose trustees or members hold the
    stake — and the register lists that person as the PSC on the trustees'
    holding, which is how every UK family group reaches its individuals (a
    live check of Timpson and JCB found no other route). The ``25-to-50``
    band and ``significant-influence-or-control`` are not a majority stake:
    ``significant`` influence is the fourth PSC condition, not the
    ``dominant`` influence of para 18(d), and the two are deliberately not
    conflated here.
    """
    for nature in natures:
        lowered = (nature or "").lower()
        if lowered.startswith(_MAJORITY_STAKE_PREFIXES):
            return True
        if lowered.startswith(("ownership-of-shares", "voting-rights")):
            band = _SHARE_BAND_RE.search(lowered)
            if band and int(band.group(1)) >= 50:
                return True
            if "75-to-100-percent" in lowered:
                return True
    return False


# ----------------------------------------------------------------------
# Statement ID generation
# ----------------------------------------------------------------------


def _stable_id(*parts: str) -> str:
    """Deterministic, stable statement/record ID from source parts."""
    digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()
    return f"opencheck-{digest[:24]}"


def content_digest(record_details: Any, record_status: str) -> str:
    """The digest of what a statement asserts — ``recordDetails`` and
    ``recordStatus`` — that makes its ``statementId`` content-addressed (the
    record-ID ticket's phase B; Stephen's decision of 23 Oct 2026).

    A ``statementId`` is "a persistent globally unique identifier for this
    Statement": the same record said twice the same way is one statement, and
    said differently is a new statement with the same ``recordId``. Left out
    on purpose: ``annotations`` and ``recordDetails.publicListing`` (a
    post-mapping pass — the integrated-ownership note, the listing applied at
    fold time — must not move an id the signals already cite),
    ``statementDate``, ``publicationDetails`` and ``source`` (so a re-fetch
    that finds nothing changed gives the same id, and replay caches and saved
    reports stay comparable across runs).
    """
    details = record_details
    if isinstance(details, dict) and "publicListing" in details:
        # The listing (Phase 236) is applied at fold time to a copy of the
        # subject's statement, after the signals have cited its id; like an
        # annotation it must not move the id.
        details = {k: v for k, v in details.items() if k != "publicListing"}
    body = json.dumps(
        {"recordDetails": details, "recordStatus": record_status},
        sort_keys=True, ensure_ascii=False, default=str, separators=(",", ":"),
    )
    return hashlib.sha256(body.encode("utf-8")).hexdigest()[:16]


def content_statement_id(record_id: str, record_details: Any, record_status: str) -> str:
    """``statementId`` = the record's identity plus its content digest.

    Derived from the ``recordId`` (not the source parts), so
    ``refresh_statement_id`` can recompute it from the statement alone.
    """
    return _stable_id(record_id, "content", content_digest(record_details, record_status))


def refresh_statement_id(stmt: dict[str, Any]) -> dict[str, Any]:
    """Recompute an OpenCheck statement's content-addressed ``statementId``
    after its ``recordDetails`` or ``recordStatus`` were edited, in place.

    The factories compute the id when the statement is built; a mapper or an
    enrichment pass that edits the record afterwards (the Estonian account-
    prefix strip, the state-body classification, the listing) calls this so
    the id still names the content. The test suite's mapper guard fails any
    mapper whose yielded statement carries a stale id. Statements with no
    ``recordId``, and another publisher's (no ``opencheck-`` recordId — the
    OECD's MEIP, Open Ownership's bundles), are left alone.
    """
    rid = stmt.get("recordId")
    if not isinstance(rid, str) or not rid.startswith("opencheck-"):
        return stmt
    stmt["statementId"] = content_statement_id(
        rid, stmt.get("recordDetails"), str(stmt.get("recordStatus") or "new")
    )
    return stmt


def content_addressed(mapper: Callable[..., Any]) -> Callable[..., Any]:
    """Decorate a ``map_<source>`` so every statement it yields or returns
    leaves with a ``statementId`` that names its content.

    A mapper builds a statement with a factory and then, often, edits it —
    a register status written by ``apply_register_status``, a legal-form
    label, an industry code, a name stripped of an account prefix. Each edit
    moves the content the id was computed from. Rather than ask forty
    mappers to call ``refresh_statement_id`` after their last edit (and the
    guard to catch the one that forgot), the id is recomputed as the
    statement leaves the mapper. A generator stays a generator, so the
    Phase 314 rule — consume it inside the provenance scope that made it —
    is unchanged; a ``BODSBundle`` or list is refreshed in place. Another
    publisher's statements (no ``opencheck-`` recordId) are left alone.
    """
    import functools

    from .undated import note_undated

    def _finish_statement(stmt: dict[str, Any]) -> dict[str, Any]:
        # The undated-relationship note (bods/undated.py) is decided here,
        # after the mapper's last edit, like the id; annotations are outside
        # the digest, so the order does not matter.
        return refresh_statement_id(note_undated(stmt))

    import inspect

    def _refresh_all(result: Any) -> Any:
        if inspect.isgenerator(result) or (
            not isinstance(result, (list, BODSBundle)) and hasattr(result, "__next__")
        ):
            return (_finish_statement(s) if isinstance(s, dict) else s for s in result)
        if isinstance(result, BODSBundle):
            for s in result.statements:
                if isinstance(s, dict):
                    _finish_statement(s)
            return result
        if isinstance(result, list):
            for s in result:
                if isinstance(s, dict):
                    _finish_statement(s)
            return result
        return result

    if inspect.isgeneratorfunction(mapper):
        @functools.wraps(mapper)
        def gen_wrapper(*args: Any, **kwargs: Any) -> Any:
            for s in mapper(*args, **kwargs):
                yield _finish_statement(s) if isinstance(s, dict) else s
        gen_wrapper.__opencheck_content_addressed__ = True  # type: ignore[attr-defined]
        return gen_wrapper

    @functools.wraps(mapper)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        return _refresh_all(mapper(*args, **kwargs))

    wrapper.__opencheck_content_addressed__ = True  # type: ignore[attr-defined]
    return wrapper


def stale_statement_id(stmt: dict[str, Any]) -> bool:
    """True when an OpenCheck statement's ``statementId`` no longer names its
    content — an edit after the factory without ``refresh_statement_id``."""
    rid = stmt.get("recordId")
    if not isinstance(rid, str) or not rid.startswith("opencheck-"):
        return False
    expected = content_statement_id(
        rid, stmt.get("recordDetails"), str(stmt.get("recordStatus") or "new")
    )
    return stmt.get("statementId") != expected


def _today() -> str:
    return date.today().isoformat()


def _country_obj(code: str) -> dict[str, str] | None:
    """Return a BODS-compliant country object ``{"name": ..., "code": ...}`` or
    ``None`` if *code* is empty.

    Accepts ISO 3166-1 alpha-2 or alpha-3 codes, ISO 3166-2 subdivision codes
    or free-text country names. The code is :func:`countries.country_code`'s —
    the one resolver ``_country_code`` and ``residence.resolve_country`` share,
    so the helpers cannot disagree (the country-lookup ticket: "Russia" had no
    code here and "Turkey" had none in ``_country_code``). The name is
    pycountry's ISO name.

    An unknown value keeps the name and OMITS the code: BODS Country requires
    ``name`` and only SHOULD carry a two-letter ISO code, and a raw string as
    ``code`` breaks the length-2 constraint and the risk engine's ISO-keyed
    lists. Name-only is conformant and loses nothing.
    """
    if not code:
        return None
    stripped = code.strip()
    if not stripped:
        return None
    alpha2 = country_code(stripped)
    c = pycountry.countries.get(alpha_2=alpha2) if alpha2 else None
    if c is None:
        return {"name": stripped}
    return {"name": c.name, "code": c.alpha_2}


def _addr(type_: str, address: str, country_code: str = "") -> dict[str, Any]:
    """Build a single BODS address dict with an optional country object.

    ``country_code`` should be an ISO 3166-1 alpha-2 string; if absent or
    unresolvable the ``country`` key is omitted so the address still validates.
    """
    d: dict[str, Any] = {"type": type_, "address": address}
    co = _country_obj(country_code)
    if co:
        d["country"] = co
    return d


# ----------------------------------------------------------------------
# Statement factories
# ----------------------------------------------------------------------


def _publication_details_block(publication_date: str | None = None) -> dict[str, Any]:
    """Build a BODS v0.4 ``publicationDetails`` block.

    ``bodsVersion``, ``publisher``, and ``publicationDate`` are all required
    by the BODS v0.4 schema.

    Semantics (per BODS dates guidance):
      publicationDate  — the date **this** statement was published, by the
                         publisher named in this same block. That publisher is
                         OpenCheck, so the date is OpenCheck's, and the default
                         (today) is nearly always the right answer.

    This used to hold the *source's* date instead — a PSC notification date, a
    SEC filing date, a GLEIF last-update date — which put a register's
    declaration into a field describing OpenCheck's publication. Those belong in
    ``statementDate``: "the date this statement was declared by the source".
    Open Ownership's own published bundles model it exactly that way
    (statementDate 2024-06-06, publicationDate 2025-02-28, publisher Open
    Ownership). See ``_statement_date``.

    The parameter survives for the rare case where a caller genuinely knows a
    different OpenCheck publication date — replaying an archived run, say.
    """
    return {
        "bodsVersion": "0.4",
        "publicationDate": publication_date or _today(),
        # The instance's own name (Stephen, 10 Dec 2026): "OpenCheck" on the
        # reference instance, a provider's own name on its copy.
        "publisher": _instance.publisher(),
        **_instance.software(),
    }


def make_entity_statement(
    *,
    source_id: str,
    local_id: str,
    name: str,
    jurisdiction: tuple[str, str | None] | None = None,
    identifiers: Iterable[dict[str, str]] = (),
    founding_date: str | None = None,
    dissolution_date: str | None = None,
    addresses: Iterable[dict[str, str]] = (),
    alternate_names: Iterable[str] = (),
    entity_type: str = "registeredEntity",
    entity_details: str | None = None,
    source_url: str | None = None,
    publication_date: str | None = None,
    statement_date: str | None = None,
) -> dict[str, Any]:
    # The recordId is the party's stable identity — ``_stable_id(source,
    # kind, local)``, what a relationship references (BODS v0.4) and what a
    # mapper predicts for a party before building it. The statementId is
    # this statement's own id: the same identity plus a digest of its
    # content (``content_statement_id``), so a changed record is a new
    # statement under the same recordId. Every consumer resolves a reference
    # through ``bods/refs.py`` rather than comparing it against statementIds —
    # ``tests/test_record_id_references.py`` holds them to that.
    record_id = _stable_id(source_id, "entity", local_id)

    entity_type_obj: dict[str, Any] = {"type": entity_type}
    if entity_details:
        entity_type_obj["details"] = entity_details
    record_details: dict[str, Any] = {
        "isComponent": False,
        "entityType": entity_type_obj,
        "name": name,
        "identifiers": list(identifiers),
    }
    if jurisdiction:
        # ``code`` is optional in BODS and, where present, must be ISO 3166-1
        # alpha-2 or 3166-2 — a source that knows the country's name but not
        # its code gives the name alone rather than a stand-in (Phase 239).
        record_details["jurisdiction"] = {"name": jurisdiction[0]}
        if jurisdiction[1]:
            record_details["jurisdiction"]["code"] = jurisdiction[1]
    # Phase 255: BODS v0.4 types foundingDate / dissolutionDate as a full
    # ``date`` (unlike a person's birthDate, which may be partial). A source
    # that knows only the year — OpenSanctions gives Showa Shell Sekiyu's
    # founding as "1942" — used to fail schema validation on the whole
    # export. The value is left out, never completed to 1942-01-01, and what
    # the source said is recorded.
    dropped_dates: list[dict[str, Any]] = []
    for key, raw in (("foundingDate", founding_date), ("dissolutionDate", dissolution_date)):
        if not raw:
            continue
        text = str(raw).strip()
        if _FULL_DATE.match(text):
            record_details[key] = text[:10]
        elif text:
            label = "founding" if key == "foundingDate" else "dissolution"
            dropped_dates.append(transformation(
                pointer("recordDetails"),
                (
                    f"{SOURCE_NAMES.get(source_id, source_id)} gives the {label} "
                    f"date as “{text}”. BODS requires a full date for {key}, so "
                    "it is left out here rather than completed to one."
                ),
            ))
    addresses = list(addresses)
    if addresses:
        record_details["addresses"] = addresses
    alternate_names = list(alternate_names)
    # Phase E (rigour adoption): a Cyrillic/Greek primary name gains a
    # deterministic Latin transliteration as an alternate, so downstream
    # consumers (search, exports, screening) always have a Latin form.
    translit = _names_mod.transliterate_display(name)
    if translit and translit != name and translit not in alternate_names:
        alternate_names.append(translit)
    if alternate_names:
        record_details["alternateNames"] = alternate_names

    statement: dict[str, Any] = {
        "statementId": content_statement_id(record_id, record_details, "new"),
        "recordId": record_id,
        # A default only: the network's subject is stamped after mapping, by
        # ``bods.declaration`` — right as it stands for the subject itself,
        # and for nothing else (the declaration-subject phase).
        "declarationSubject": record_id,
        "recordType": "entity",
        "recordStatus": "new",
        "statementDate": _statement_date(statement_date),
        "publicationDetails": _publication_details_block(publication_date),
        "recordDetails": record_details,
        "source": _source_block(source_id, source_url),
    }
    if dropped_dates:
        statement["annotations"] = dropped_dates
    return statement


#: A full ISO date at the start of a value ("2016-03-07" or a datetime).
_FULL_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}(?:$|[T ])")


def make_person_statement(
    *,
    source_id: str,
    local_id: str,
    full_name: str,
    person_type: str = "knownPerson",
    nationalities: Iterable[dict[str, str]] = (),
    birth_date: str | None = None,
    addresses: Iterable[dict[str, str]] = (),
    identifiers: Iterable[dict[str, str]] = (),
    other_names: Iterable[tuple[str, str]] = (),
    source_url: str | None = None,
    publication_date: str | None = None,
    statement_date: str | None = None,
    political_exposure: dict[str, Any] | None = None,
) -> dict[str, Any]:
    record_id = _stable_id(source_id, "person", local_id)  # see make_entity_statement

    # The legal name stays at index 0. Readers that pick "the person's name"
    # should ask for the type (they now do — see cross_check._person_full_name),
    # but until every one of them does, order is what holds them up.
    person_names: list[dict[str, str]] = [{"type": "legal", "fullName": full_name}]
    # Phase E (rigour adoption): Cyrillic/Greek person names carry a typed
    # transliteration entry (BODS v0.4 nameType codelist: "transliteration").
    _translit = _names_mod.transliterate_display(full_name)
    if _translit and _translit != full_name:
        person_names.append({"type": "transliteration", "fullName": _translit})
    # ``other_names``: (fullName, BODS nameType) pairs — a source's aliases,
    # former names and short forms. Deduplicated on case and spacing only
    # (``display_name_key``, never ``normalise_name`` — see its docstring)
    # against everything already present, so a transliteration the source also
    # publishes as an alias is stored once, while its Cyrillic original is
    # kept as the distinct name it is.
    _seen = {_names_mod.display_name_key(n["fullName"]) for n in person_names}
    _seen.discard("")
    for _full, _type in other_names:
        _text = str(_full).strip()
        _key = _names_mod.display_name_key(_text)
        if not _text or not _key or _key in _seen:
            continue
        _seen.add(_key)
        person_names.append({"type": _type, "fullName": _text})
    record_details: dict[str, Any] = {
        "isComponent": False,
        "personType": person_type,
        "names": person_names,
    }
    # Phase 255: only identity-document schemes stay in ``identifiers``; any
    # other person identifier (a Wikidata Q-id, an OpenSanctions record id, a
    # register's person key) moves to an ``identifying`` annotation, which is
    # where BODS lets it be said. Grouping and the exports read it back.
    identifier_notes: list[dict[str, Any]] = []
    kept_identifiers: list[dict[str, str]] = []
    for ident in identifiers:
        # Phase 256: a personal tax number filed under an organisation-style
        # scheme (RU-INN) is rewritten to its {ISO3}-TAXID form and kept.
        document = as_person_document(ident or {})
        if document is not None:
            kept_identifiers.append(document)
        else:
            note = person_identifier_note(ident or {})
            if note:
                identifier_notes.append(note)
    if kept_identifiers:
        record_details["identifiers"] = kept_identifiers
    nationalities = list(nationalities)
    if nationalities:
        record_details["nationalities"] = nationalities
    if birth_date:
        record_details["birthDate"] = birth_date
    addresses = list(addresses)
    if addresses:
        record_details["addresses"] = addresses
    if political_exposure:
        record_details["politicalExposure"] = political_exposure

    statement: dict[str, Any] = {
        "statementId": content_statement_id(record_id, record_details, "new"),
        "recordId": record_id,
        "declarationSubject": record_id,  # a default — see make_entity_statement
        "recordType": "person",
        "recordStatus": "new",
        "statementDate": _statement_date(statement_date),
        "publicationDetails": _publication_details_block(publication_date),
        "recordDetails": record_details,
        "source": _source_block(source_id, source_url),
    }
    if identifier_notes:
        statement["annotations"] = identifier_notes
    return statement


def make_relationship_statement(
    *,
    source_id: str,
    local_id: str,
    subject_statement_id: str,
    interested_party_statement_id: str | None = None,
    interested_party_type: str = "person",
    interested_party_unspecified: dict[str, Any] | None = None,
    interests: Iterable[dict[str, Any]] = (),
    source_url: str | None = None,
    publication_date: str | None = None,
    statement_date: str | None = None,
    record_status: str = "new",
    is_component: bool = False,
    component_records: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Build a BODS v0.4 relationship statement.

    ``subject_statement_id`` / ``interested_party_statement_id`` are the
    parties' **recordIds** — the names predate the distinction, and every
    OpenCheck mapper passes the value its factory returned under both keys.
    What is written to ``subject`` / ``interestedParty`` is a recordId, as
    BODS v0.4 requires; consumers resolve it with ``bods/refs.py``.

    *is_component* marks a secondary (component) record — a hop inside an
    indirect chain whose primary relationship lists it in ``componentRecords``.
    *component_records* is that list for the primary: the ``recordId`` of every
    intermediary entity and every hop relationship it is assembled from, which
    MUST all be published in the same file (BODS modelling guidance,
    *Representing beneficial ownership*). Phase 183 uses both for UK
    corporate-PSC chains; see ``mapper._rollup_ch_chains``.

    Lifecycle (BODS 0.4 *Information updates* + *Record identifiers* modelling
    requirements):

    * The ``recordId`` of a relationship MUST be **stable over time** — every
      statement in the record's lifecycle (``new`` → ``updated`` → ``closed``)
      shares the same ``recordId``. It is derived purely from ``local_id`` here,
      so it never changes as the relationship's status changes. Consumers link a
      record's versions together through this shared ``recordId``.
    * Each ``statementId`` MUST be unique. For non-``new`` lifecycle stages the
      statementId is varied (by status + publication date) so the closed/updated
      statement is a distinct statement from the original ``new`` one, while the
      ``recordId`` stays put.

    BODS 0.4 **removed** the ``replacesStatements`` field (see the 0.4.0
    changelog "Removed" section): supersession is expressed solely through the
    shared, stable ``recordId``, so this factory does not emit
    ``replacesStatements``.

    **One lifecycle rule (Phase 317).** A relationship whose every interest
    has an ``endDate`` on or before today is ``closed``, whatever the caller
    passed: an ended relationship carries both signals BODS offers, the dated
    interest and the closed record. A mapper that knows a relationship ended
    without a date passes ``record_status="closed"`` itself (the CAC rule);
    one with a future ``endDate`` — a scheduled end — stays open. Ended
    relationships are emitted, never dropped (Phase 219).
    """
    interests = list(interests)
    if record_status == "new" and _lifecycle.relationship_lifecycle(
        [i for i in interests if isinstance(i, dict)], False
    ).ended:
        record_status = "closed"
    record_id = _stable_id(source_id, "relationship-record", local_id)
    record_details: dict[str, Any] = {
        "isComponent": bool(is_component),
        "subject": subject_statement_id,
        "interestedParty": (
            interested_party_unspecified
            if interested_party_unspecified is not None
            else interested_party_statement_id
        ),
        "interests": interests,
    }
    if component_records is not None:
        record_details["componentRecords"] = list(component_records)

    statement: dict[str, Any] = {
        # Content-addressed like a party's (phase B): a closed record and the
        # open one it replaced are two statements of one record, as before —
        # the status is in the digest — and so is any change to its interests.
        "statementId": content_statement_id(record_id, record_details, record_status),
        "recordId": record_id,
        # A default — the network's subject, not necessarily this edge's
        # (a chain deeper than one layer); stamped by ``bods.declaration``.
        "declarationSubject": subject_statement_id,
        "recordType": "relationship",
        "recordStatus": record_status,
        "statementDate": _statement_date(statement_date),
        "publicationDetails": _publication_details_block(publication_date),
        "recordDetails": record_details,
        "source": _source_block(source_id, source_url),
    }
    return statement


#: ``source.description`` stamped on every statement a source contributes,
#: keyed by source id. Module-level (rather than local to ``_source_block``)
#: because the frontend lineage table is generated from it: the FullCheck
#: network holds these labels, not adapter ids, so the label is the join key.
SOURCE_NAMES: dict[str, str] = {
    "abr_australia": "Australian Business Register — ABN Lookup (Australian Taxation Office)",
    "acra_singapore": "ACRA — Accounting and Corporate Regulatory Authority (Singapore)",
    "anaf_romania": "ANAF — Agenția Națională de Administrare Fiscală (Romania)",
    "apr_serbia": "APR — Business Registers Agency company register (Serbia)",
    "ariregister": "Estonian e-Business Register (e-Äriregister)",
    "asp_moldova": "ASP — State Register of Legal Entities (Moldova)",
    "bce_belgium": "BCE/KBO — Banque-Carrefour des Entreprises (Belgian Business Register)",
    "bods_gleif": "GLEIF — Global LEI Foundation (BODS bulk dataset)",
    "bods_uk_psc": "UK Companies House — Persons with Significant Control (BODS bulk dataset)",
    "bolagsverket": "Bolagsverket — Swedish Companies Registration Office",
    "cac_nigeria": "CAC — Corporate Affairs Commission (Nigeria) Persons with Significant Control register",
    "brreg": "Brønnøysundregistrene — Norwegian Register Centre",
    "brightquery": "BrightQuery / OpenData.org",
    "chilecompra": "ChileCompra — Mercado Público (Chilean public procurement)",
    "austender": "AusTender — Australian Government contracts",
    "kimdis_greece": "ΚΗΜΔΗΣ — Greek public contracts",
    "compras_gov_br": "Compras.gov.br — Brazilian public procurement",
    "bg_ppa": "CAIS EOP — Bulgarian public contracts",
    "seao_quebec": "SEAO — Québec public contracts",
    "dgcp_dominican": "DGCP — Dominican Republic public procurement",
    "mtender_moldova": "MTender — Moldovan public procurement",
    "prozorro_ukraine": "Prozorro — Ukrainian public procurement",
    "find_tender_uk": "Find a Tender (UK public procurement)",
    "climatetrace": "Global Energy Monitor / Climate TRACE",
    "companies_house": "UK Companies House",
    "corporations_canada": "Corporations Canada — ISED federal register",
    "ccew": "Charity Commission for England and Wales — Register of Charities",
    "asic_companies": "ASIC company register",
    "req_quebec": "Registre des entreprises du Québec",
    "ccni": "Charity Commission for Northern Ireland — Register of Charities",
    "hatvp_lobbying": "HATVP — Répertoire des représentants d'intérêts (France)",
    "cyprus_drcor": "Cyprus DRCOR — Department of Registrar of Companies and Intellectual Property",
    "borme": "BORME — Boletín Oficial del Registro Mercantil (Spain)",
    "nta_japan": "National Tax Agency — Corporate Number Publication Site (国税庁法人番号公表サイト, Japan)",
    "dart_korea": "Open DART — Financial Supervisory Service disclosure filings (금융감독원 전자공시시스템, South Korea)",
    "ica_israel": "Israel Corporations Authority — Registrar of Companies and Partnerships (רשות התאגידים)",
    "si_prs": "AJPES — Slovenian Business Register (Poslovni register Slovenije)",
    "registro_sociedades_argentina": "Registro Nacional de Sociedades and Inspección General de Justicia (Argentina, Ministerio de Justicia)",
    "audiencias_argentina": "Registro Único de Audiencias de Gestión de Intereses (Argentina, Ministerio del Interior)",
    "grants_canada": "Grants and Contributions — Government of Canada proactive disclosure (open.canada.ca)",
    "fintrac_msb": "FINTRAC — Money Services Business registry (Canada)",
    "oece_rnp": "OECE — Registro Nacional de Proveedores, declared legal make-up of suppliers (Peru)",
    "sii_chile": "SII company lists and Registro de Empresas y Sociedades (Chile)",
    "burtgel_mongolia": "Mongolia — General Authority for State Registration",
    "bg_tr": "Commercial Register and Register of Non-Profit Legal Entities (Registry Agency, Bulgaria)",
    "edr_ukraine": "ЄДР — Unified State Register of Legal Entities, Individual Entrepreneurs and Public Organisations (Ministry of Justice of Ukraine)",
    "cnpj_brazil": "Receita Federal — CNPJ register (Brazil)",
    "cr_hongkong": "Hong Kong Companies Registry (公司註冊處)",
    "cro": "CRO — Companies Registration Office Ireland",
    "cvr_denmark": "CVR — Det Centrale Virksomhedsregister (Danish Business Authority)",
    "everypolitician": "EveryPolitician",
    "firmenbuch": "Firmenbuch — Austrian Commercial Register",
    "gleif": "GLEIF",
    "gemi_greece": "ΓΕΜΗ — Greek General Commercial Registry (Γενικό Εμπορικό Μητρώο)",
    "gcis_taiwan": "Taiwan company register — Ministry of Economic Affairs (經濟部商工登記公示資料)",
    "inpi": "INPI — Registre National des Entreprises",
    "sirene": "Sirene — INSEE register of legal units (France), with the Répertoire national des associations",
    "jar_lithuania": "JAR — Juridinių asmenų registras (Lithuanian Register of Legal Entities)",
    "krs_poland": "KRS — Polish National Court Register (Krajowy Rejestr Sądowy)",
    "kvk": "KvK — Netherlands Chamber of Commerce",
    "malta_mbr": "Malta Business Registry (MBR)",
    "mca_india": "MCA — Ministry of Corporate Affairs Company Master Data (India)",
    "nz_companies": "New Zealand Companies Register (NZBN)",
    "openaleph": "OpenAleph",
    "onrc_romania": "ONRC — Oficiul Național al Registrului Comerțului (Romania)",
    "opencorporates": "OpenCorporates",
    "opensanctions": "OpenSanctions",
    "prh": "PRH — Finnish Patent and Registration Office (Patentti- ja rekisterihallitus)",
    "rpo_slovakia": "RPO — Slovak Register of Legal Persons",
    "rpvs_slovakia": "RPVS — Slovak Public Sector Partners Register",
    "ruz_slovakia": "RÚZ — Slovak Register of Financial Statements (Register účtovných závierok)",
    "sec_edgar": "SEC EDGAR — U.S. Securities and Exchange Commission",
    "sudreg_croatia": "Sudski registar — Croatian Court Register",
    "ted_eu": "TED — Tenders Electronic Daily (EU procurement notices)",
    "eiti": "EITI — Extractive Industries Transparency Initiative",
    "eiti_bo": "EITI countries — national beneficial ownership registers (pooled: ITIE-RDC, Armenia State Register, Nigeria CAC/NEITI subset)",
    "dlcp_dc": "DLCP — Department of Licensing and Consumer Protection Corporations Division (Washington, DC)",
    "ny_dos": "New York Department of State — Division of Corporations",
    "ct_sots": "Connecticut Secretary of the State — Business Registry",
    "pa_dos": "Pennsylvania Department of State — Bureau of Corporations (data.pa.gov)",
    "rues_colombia": "RUES — Registro Único Empresarial y Social (Colombian chambers of commerce, Confecámaras)",
    "sunbiz_florida": "Florida Department of State — Division of Corporations (Sunbiz)",
    "eiti_assessment": "EITI Company Assessment",
    "eiti_soe": "EITI State-Owned Enterprises Database",
    "eiti_zambia": "Zambia EITI data portal (ZEITI)",
    "estma": "ESTMA payments to governments (Statistics Canada)",
    "nrgi_noc": "NRGI National Oil Company Database",
    "meip": "OECD-UNSD Multinational Enterprise Information Platform (MEIP)",
    "ur_latvia": "UR — Latvian Register of Enterprises (data.gov.lv)",
    "ares": "ARES — Czech Administrativní registr ekonomických subjektů",
    "wikidata": "Wikidata",
    "wikirate": "Wikirate",
    "zefix": "Zefix — Swiss Commercial Registry",
}


#: Sources whose statements carry ``source.type: ["officialRegister"]``;
#: every other source is ``thirdParty``. Phase 313 (the dates audit, decided
#: by Stephen on 9 Oct 2026): ``gleif`` joins — GLEIF is the official register
#: of LEIs, and it now agrees with ``bods_gleif`` — and ``opencorporates``
#: leaves, because it aggregates registers rather than being one.
OFFICIAL_REGISTER_SOURCES: frozenset[str] = frozenset({
    "abr_australia",
    "acra_singapore",
    "apr_serbia",
    "anaf_romania",
    "ariregister",
    "asp_moldova",
    "bce_belgium",
    "bods_gleif",
    "bods_uk_psc",
    "bolagsverket",
    "brreg",
    "cac_nigeria",
    "companies_house",
    "corporations_canada",
    "cyprus_drcor",
    "borme",
    "asic_companies",
    "req_quebec",
    "ccew",
    "ccni",
    "nta_japan",
    "edr_ukraine",
    "bg_tr",
    "ica_israel",
    "si_prs",
    "registro_sociedades_argentina",
    "oece_rnp",
    "sii_chile",
    "cnpj_brazil",
    "cr_hongkong",
    "cro",
    "cvr_denmark",
    "dart_korea",
    "dlcp_dc",
    "ny_dos",
    "ct_sots",
    "rues_colombia",
    "pa_dos",
    "sunbiz_florida",
    "eiti_bo",
    "firmenbuch",
    "gemi_greece",
    "gcis_taiwan",
    "gleif",
    "onrc_romania",
    "inpi",
    "sirene",
    "jar_lithuania",
    "krs_poland",
    "kvk",
    "malta_mbr",
    "mca_india",
    "nz_companies",
    "prh",
    "rpo_slovakia",
    "rpvs_slovakia",
    "ruz_slovakia",
    "sec_edgar",
    "sudreg_croatia",
    "ur_latvia",
    "ares",
    "zefix",
    "burtgel_mongolia",
})


def _source_block(source_id: str, source_url: str | None) -> dict[str, Any]:
    source_names = SOURCE_NAMES
    block: dict[str, Any] = {
        "type": (
            ["officialRegister"]
            if source_id in OFFICIAL_REGISTER_SOURCES
            else ["thirdParty"]
        ),
        "description": source_names.get(source_id, source_id),
        # Phase 267: the adapter id itself, so licence lookups never have to
        # recover it from the display name above (``bods/source_ids.py``).
        # An extension field — BODS v0.4 leaves Source's properties open.
        "opencheckSourceId": source_id,
    }
    # ``retrievedAt`` is a factual claim about when OpenCheck downloaded the
    # data, not a timestamp of when this function happened to run. It is
    # emitted only where the pipeline actually observed a retrieval — so stub
    # output, and curated fixtures whose real retrieval date is unknown, carry
    # no claim at all. (Previously every statement asserted datetime.utcnow()
    # at mapping time, which was false for cached, snapshot, curated and stub
    # payloads alike.)
    provenance = _provenance.current_mapping_provenance()
    retrieved_at = provenance.retrieved_at_iso()
    if retrieved_at:
        block["retrievedAt"] = retrieved_at
    # How OpenCheck read the source for this statement, and the source's own
    # cut of the data, so both travel with the statement and not only in the
    # lookup response's ``source_liveness`` (the PROV-O alignment ticket,
    # 16 Dec 2026). Like ``retrievedAt`` they are claims, made only when
    # something was observed: a statement mapped under the stub default says
    # neither. The key is ``opencheckReadAs`` and not "liveness" because
    # ``bods/liveness.py`` already uses that word for whether the *register*
    # still treats an entity as existing.
    if provenance.liveness != "stub":
        block["opencheckReadAs"] = provenance.liveness
    source_as_of = provenance.source_as_of_iso()
    if source_as_of:
        block["opencheckSourceAsOf"] = source_as_of
    if source_url:
        block["url"] = source_url
    return block


def record_date(value: Any) -> str | None:
    """A source's own record date as ``YYYY-MM-DD``, or ``None`` (Phase 315).

    For the ``statement_date=`` a mapper passes: an ISO date or datetime
    string (``2026-09-02``, ``2026-09-02T02:22:05``, ``…Z``, ``…+02:00``) is
    cut to its calendar day; anything else — empty, partial ("2026-09"), a
    local format — is ``None``, so the statement falls back to the source's
    cut or the retrieval rather than carrying a half-read date. Local formats
    (epoch milliseconds, ``DD.MM.YYYY``) are the mapper's own helper's job.
    A date after today is ``None`` too.
    """
    text = str(value or "").strip()
    if len(text) < 10:
        return None
    day = text[:10]
    try:
        parsed = date.fromisoformat(day)
    except ValueError:
        return None
    # A declaration cannot postdate the day it is read: a future "date" is a
    # due date or a validity horizon, never a claim (DLCP's next report due,
    # RPVS validity running to a set day).
    if parsed > date.today():
        return None
    return day


def latest_record_date(values: Iterable[Any]) -> str | None:
    """The latest of several record dates (see :func:`record_date`)."""
    days = [d for d in (record_date(v) for v in values) if d]
    return max(days) if days else None


def dated_by_cut(
    statements: Iterable[dict[str, Any]], cut: Any
) -> Iterator[dict[str, Any]]:
    """Every statement of a single-snapshot mapper, dated by that snapshot.

    For bulk sources whose every statement comes from one register cut
    (Phase 315): the cut is the claim's date, stated explicitly on the
    statement rather than left to the ``source_as_of`` fallback, so the date
    survives a mapper being called outside a provenance scope. With no
    readable cut the statements keep whatever the factories gave them.
    """
    day = record_date(cut)
    for statement in statements:
        if day:
            statement["statementDate"] = day
        yield statement


def _statement_date(explicit: str | None = None) -> str:
    """The date the source claimed this was true.

    Precedence:

    1. A date the source itself supplies for this record (a filing or
       last-update date), passed in by the individual mapper.
    2. The source's own cut date for the payload (``source_as_of``: a bulk
       extract date, a monthly cut, a publish watermark — Phase 314). The
       record was true as of the cut; that is the source's claim.
    3. The date OpenCheck retrieved the payload. For a live or cached read
       this is the honest consolidation date — "the date on which several
       sources of information were resolved to make a coherent claim".
    4. Today, only where nothing at all was recorded (a stub). A snapshot or
       curated payload reaching this branch is a source that forgot to
       declare its dates; ``tests/conftest.py`` fails the test that maps one.
    """
    if explicit:
        return explicit
    prov = _provenance.current_mapping_provenance()
    for moment in (prov.source_as_of, prov.retrieved_at):
        if moment is not None:
            return moment.date().isoformat()
    return _today()


# ----------------------------------------------------------------------
# Companies House → BODS
# ----------------------------------------------------------------------


@dataclass
class BODSBundle:
    """A bundle of BODS statements about a single subject entity."""

    statements: list[dict[str, Any]] = field(default_factory=list)

    def extend(self, more: Iterable[dict[str, Any]]) -> None:
        self.statements.extend(more)

    def __iter__(self):
        return iter(self.statements)

    def __len__(self):
        return len(self.statements)


# Country strings Companies House uses in PSC identification blocks to
# indicate a UK-registered entity (mirrors the set in the CH source adapter).
# Kept for re-export; the mapper and the adapter now gate on
# ``identifiers.ch_identification_is_uk`` (Phase 177), which also accepts the
# free-text variants filers actually use ("England And Wales", "Great
# Britain", "United Kingdom (England)") and a blank country with
# ``place_registered`` "Companies House".
_CH_UK_COUNTRY_STRINGS: frozenset[str] = frozenset({
    "united kingdom", "england", "scotland", "wales", "northern ireland", "gb", "uk",
    "great britain", "england and wales", "england & wales",
})


def _country_code(name: str | None) -> str:
    """Resolve a free-text country name or code to an ISO 3166-1 alpha-2 code,
    or ``""`` when it names no single country.

    A thin wrapper over :func:`countries.country_code`, the resolver
    ``_country_obj`` and ``residence.resolve_country`` share. Two letters are
    an ISO code or nothing (Phase 239: "UK" is read as GB by the alias table,
    and any other non-ISO pair is ``""`` rather than reaching
    ``jurisdiction.code``).
    """
    return country_code(name)


# ----------------------------------------------------------------------
# beneficialOwnershipOrControl — one policy, stated once
# ----------------------------------------------------------------------
# BODS distinguishes three states: true, false, and absent ("not stated").
# Collapsing "absent" into "true" is the error this policy exists to prevent.
#
# A shareholding is a LEGAL holding. Whether it is also a BENEFICIAL one is a
# separate fact that only a register, or a beneficial ownership declaration
# regime, can supply. Equating the two is the error the nominee concept exists
# to name — and it is the wrong direction of error for a transparency tool,
# because over-claiming beneficial ownership is a reputational assertion about
# a named person that travels into every export (RDF, FtM, Senzing, BigQuery),
# well beyond any caveat the UI can attach.
#
# The reasoning was already written down for the FtM path
# (_FTM_BO_ASSERTING_DATASETS below): "otherwise leave the flag unset ('not
# stated') rather than asserting a registered holding is a beneficial one." It
# had simply never been applied to the commercial-register mappers, which
# inferred the flag from the shape of the interest — `interest_type in
# ("shareholding", "votingRights")` for OpenCorporates network relationships,
# `kind == "person"` for New Zealand, and a hard-coded True for every SEC
# 13D/13G filer.
#
# Sources that publish or validate an actual beneficial ownership declaration,
# and may therefore assert the flag. Extend only with a source whose ownership
# records are demonstrably beneficial ownership, not merely registered holdings.
# The per-jurisdiction legal definitions behind this list — statute, threshold,
# reporting basis, per-record-kind policy — live in ``bo_regimes.py`` and are
# rendered to ``docs/bo-regimes.md``.
_BO_ASSERTING_SOURCES: frozenset[str] = frozenset({
    "bods_uk_psc",      # UK PSC register — a BO regime; the flag is copied verbatim
    "bods_gleif",       # Open Ownership's processed output; flag copied verbatim
    "companies_house",  # PSC records are BO declarations under the UK regime
    "rpvs_slovakia",    # Register of Public Sector Partners — verified KUV
    "ur_latvia",        # Latvian BO register records
    "cac_nigeria",      # CAC Persons with Significant Control register
    "ariregister",      # Estonian register files BO alongside shareholders
    "dlcp_dc",          # DC biennial-report owner/controller disclosure (§ 29-102.11(a)(6))
    "burtgel_mongolia", # Mongolian state register's ultimate owners (эцсийн өмчлөгч)
})


def source_may_assert_beneficial_ownership(source_id: str) -> bool:
    """True when *source_id* publishes or validates BO declarations.

    Every other source describes registered/legal holdings. For those, omit
    ``beneficialOwnershipOrControl`` entirely rather than guessing — see
    ``set_beneficial_ownership``.
    """
    return source_id in _BO_ASSERTING_SOURCES


def set_beneficial_ownership(
    interest: dict[str, Any],
    source_id: str,
    *,
    asserted: bool | None = None,
    record_kind: str | None = None,
) -> dict[str, Any]:
    """Set ``beneficialOwnershipOrControl`` on *interest*, or leave it unset.

    ``asserted`` is what the SOURCE said:

    * ``True`` / ``False`` — the register stated it. Emitted as given, for any
      source, because an explicit statement outranks our classification.
    * ``None`` — the source said nothing; what happens next depends on
      ``record_kind``.

    ``record_kind`` names what kind of record the interest came from (a BO
    declaration, a registered holding, an officer role, ...) and looks the
    policy up in the per-jurisdiction regimes registry
    (``bo_regimes.boc_policy``): ``assert_true`` -> True, ``assert_false`` ->
    False, anything else (``omit``, unknown kind, unknown source) -> the flag
    stays unset. Pass it whenever the record kind is known — it is the fix for
    the source-level/record-level conflation the 2026-08 audit flagged: a
    source that publishes BO declarations ALSO publishes plain holdings, and
    "the source may assert" never meant "every record asserts".

    Without ``record_kind`` the legacy source-level rule applies: the flag is
    emitted only if the source publishes BO declarations at all; otherwise it
    is omitted, which BODS reads as "not stated".

    Mutates and returns *interest* so it can be used inline.
    """
    if asserted is not None:
        interest["beneficialOwnershipOrControl"] = asserted
        return interest
    if record_kind is not None:
        from .bo_regimes import boc_policy

        policy = boc_policy(source_id, record_kind)
        if policy == "assert_true":
            interest["beneficialOwnershipOrControl"] = True
        elif policy == "assert_false":
            interest["beneficialOwnershipOrControl"] = False
        return interest
    if source_may_assert_beneficial_ownership(source_id):
        interest["beneficialOwnershipOrControl"] = True
    return interest
