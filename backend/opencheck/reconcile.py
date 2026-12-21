"""Cross-source reconciliation.

Given the hits returned by a single fan-out search, identify which of
them describe the same real-world entity or person. The output drives
the "cross-source links" panel in the report — one of the named GODIN
hooks: every bridge is shown alongside the identifier that made it.

Bridge keys (in order of confidence):

1. ``wikidata_qid`` — primary, applies to both persons and entities
2. ``lei`` — entities only (corporate identity)
3. ``gb_coh`` — UK Companies House number
4. ``opensanctions_id`` — same canonical FtM id across OpenSanctions
   and EveryPolitician (both pull from the same database)

Weak bridges (``possibly-same-as``) — surfaced separately, not merged:

* ``name`` (case-folded, punctuation-stripped), persons only, between
  records whose stated birth years do not conflict
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Iterable

from . import identifiers, names
from .matching import canonical_identifier, is_matchable_name
from .ra_codes import is_ra_scheme
from .sources import SearchKind, SourceHit, lineage


@dataclass
class CrossSourceLink:
    """A confirmed bridge: ``hits`` all describe the same subject.

    ``key`` and ``key_value`` say *why* — e.g. ``("lei",
    "213800LBDB8WB3QGVN21")``. ``confidence`` is one of:

    * ``"strong"`` — shared structured identifier (Q-ID / LEI / CH /
      OpenSanctions id).
    * ``"possible"`` — persons whose names agree and whose stated birth years
      do not conflict. Never an identity: the key is ``name`` and the value a
      normalised name, not an identifier.

    ``independent_source_count`` is how many *independent* origins the hits
    represent once source lineage is applied (``sources/lineage.py``): GLEIF
    and OpenSanctions sharing an LEI is one origin, because OpenSanctions'
    company record is GLEIF's. The link is still emitted — it is a true
    statement about which results carry the identifier, and the panel that
    lists it is provenance — but anything that *counts sources* as
    corroboration must count this field, not ``len(hits)``.
    """

    key: str
    key_value: str
    confidence: str
    hits: list[SourceHit] = field(default_factory=list)

    @property
    def independent_source_count(self) -> int:
        return lineage.independent_count(h.source_id for h in self.hits)

    def to_dict(self) -> dict:
        return {
            "key": self.key,
            "key_value": self.key_value,
            "confidence": self.confidence,
            "independent_source_count": self.independent_source_count,
            "hits": [
                {
                    "source_id": hit.source_id,
                    "hit_id": hit.hit_id,
                    "name": hit.name,
                }
                for hit in self.hits
            ],
        }


_STRONG_KEYS: tuple[str, ...] = (
    "wikidata_qid",
    "lei",
    "gb_coh",
    "opensanctions_id",
)

# Keys where a single-source hit is still worth surfacing in the panel.
# ``wikidata_qid`` is the canonical cross-source bridge and is worth showing
# even when only Wikidata carries it — GLEIF does not yet publish an official
# Wikidata mapping, so the QID is always Wikidata-sourced.
_SINGLE_SOURCE_OK: frozenset[str] = frozenset({"wikidata_qid"})


def reconcile(hits: Iterable[SourceHit]) -> list[CrossSourceLink]:
    """Group hits by shared identifier and return confirmed bridges.

    For most keys, at least two independent sources must share the identifier
    before a link is emitted — a single-source match is not a *bridge*.

    Exception: keys in ``_SINGLE_SOURCE_OK`` (currently ``wikidata_qid``) are
    surfaced even with only one source because the identifier itself is the
    canonical provenance marker — no corroboration is required.
    """
    hits = list(hits)
    seen: set[tuple[str, str]] = set()
    links: list[CrossSourceLink] = []

    for key in _STRONG_KEYS:
        groups: dict[str, list[SourceHit]] = {}
        for hit in hits:
            value = hit.identifiers.get(key)
            if not value or value.upper() in {"Q0", "STUB000000000000LEI0", "00000000"}:
                continue
            # Malformed identifiers must not become strong bridges: QIDs are
            # shape-checked (``Q`` + digits, no ``Q0``/leading zeros — see
            # identifiers.is_valid_qid), LEIs additionally checksum-checked
            # when enforcement is on.
            if key == "wikidata_qid" and not identifiers.is_valid_qid(value):
                continue
            if (
                key == "lei"
                and identifiers.checksums_enforced()
                and not identifiers.is_valid_lei(value, checksum=True)
            ):
                continue
            groups.setdefault(value, []).append(hit)

        min_group = 1 if key in _SINGLE_SOURCE_OK else 2
        for value, group in groups.items():
            if len(group) < min_group:
                continue
            if (key, value) in seen:
                continue
            seen.add((key, value))
            links.append(
                CrossSourceLink(
                    key=key,
                    key_value=value,
                    confidence="strong",
                    hits=group,
                )
            )

    # Weak fallback: same normalised name across persons.
    person_groups: dict[str, list[SourceHit]] = {}
    for hit in hits:
        if hit.kind != SearchKind.PERSON:
            continue
        # Skip persons already covered by a strong bridge above.
        if any(hit in link.hits for link in links):
            continue
        norm = _normalise_name(hit.name)
        if norm:
            person_groups.setdefault(norm, []).append(hit)

    for norm, group in person_groups.items():
        if len(group) < 2:
            continue
        # Single-token names ("Ivanov") are too generic to bridge two people
        # on name alone (ftmg drops single-token names from matching).
        if not is_matchable_name(norm):
            continue
        # Don't pretend two stubs match.
        if any(hit.is_stub for hit in group):
            continue
        for same in _split_on_birth_year(group):
            if len(same) < 2:
                continue
            links.append(
                CrossSourceLink(
                    key="name",
                    key_value=norm,
                    confidence="possible",
                    hits=same,
                )
            )

    return links


def birth_years(raw: object) -> set[int]:
    """The birth years a person record states: FollowTheMoney ``birthDate``
    values, or a Companies House officer's ``date_of_birth.year``.

    The one reader for the name link here and for the birth-year filter and
    corroboration in ``cross_check``: two readers once disagreed, and the
    person check rated officers born in 1956 strong matches for 1980.
    """
    if not isinstance(raw, dict):
        return set()
    props = raw.get("properties")
    values: list[object] = []
    for container in (raw, props if isinstance(props, dict) else {}):
        for key in ("birthDate", "birthDates"):
            value = container.get(key)
            values.extend(value if isinstance(value, list) else [value])
    dob = raw.get("date_of_birth")
    if isinstance(dob, dict):
        values.append(dob.get("year"))
    matches = (re.match(r"\d{4}", str(v)) for v in values if v)
    return {int(m.group()) for m in matches if m}


def _split_on_birth_year(group: list[SourceHit]) -> list[list[SourceHit]]:
    """Split same-name person records whose stated birth years conflict.

    Years one apart agree, as in ``cross_check._birth_year_compatible``. A
    record that states no year stays with the others while they all agree;
    once they conflict nothing says which person it is, so it joins none.
    """
    buckets: list[list[tuple[SourceHit, set[int]]]] = []
    undated: list[SourceHit] = []
    for hit in group:
        years = birth_years(hit.raw)
        if not years:
            undated.append(hit)
            continue
        for bucket in buckets:
            if all(any(abs(a - b) <= 1 for a in years for b in ys) for _, ys in bucket):
                bucket.append((hit, years))
                break
        else:
            buckets.append([(hit, years)])
    if len(buckets) <= 1:
        return [group]
    return [[hit for hit, _ in bucket] for bucket in buckets]


def _normalise_name(name: str) -> str:
    """Shared comparable form (Phase B) — see ``opencheck/names.py``. This
    module's local normaliser had NO fold table, so ``Ørsted`` bridged in
    cross_check but not here; delegating closes that gap."""
    return names.normalise_name(name)



# ---------------------------------------------------------------------
# POSSIBLY_SAME_AS — name-only "likely same" entity candidates.
#
# Operates on the assembled BODS bundle (entity statements carry name +
# jurisdiction + foundingDate, which SourceHits do not). Surfaces the residual
# the identifier bridges above can't: distinct entity statements that share an
# exact normalised name + jurisdiction but no shared identifier. The Splink
# spike (Notion) showed this rule beats fuzzy matching and a trained
# probabilistic model on OpenCheck's data (F1 0.95). These are **suggestions
# for a human** (rendered as a dashed "likely same" edge), never a silent merge.
# A founding-date tiebreaker rejects the same-name/different-entity case (e.g.
# distinct same-named subsidiaries incorporated in different years); address is
# deliberately not used — cross-source formatting is too noisy to require.
#
# Mirror of frontend ``possiblySameAs`` in ``frontend/src/lib/reconcile.ts`` —
# keep the two in sync.
# ---------------------------------------------------------------------


@dataclass
class PossiblySame:
    """A name-only 'likely same' candidate between two entity statements.

    ``a_name`` / ``b_name`` / ``jurisdiction`` are carried so the QuickCheck
    report can render the pair without re-assembling the BODS bundle (it only
    holds SourceHits, not the entity statements these statementIds point at)."""

    a: str  # statementId
    b: str  # statementId
    reason: str
    a_name: str = ""
    b_name: str = ""
    jurisdiction: str = ""
    # Which source asserted each record — the key context for a human
    # reviewing a name-only match ("GLEIF vs OpenCorporates" reads very
    # differently from "OpenAleph vs OpenAleph").
    a_source: str = ""
    b_source: str = ""

    def to_dict(self) -> dict:
        return {
            "a": self.a,
            "b": self.b,
            "reason": self.reason,
            "a_name": self.a_name,
            "b_name": self.b_name,
            "jurisdiction": self.jurisdiction,
            "a_source": self.a_source,
            "b_source": self.b_source,
        }


_LEI_RE = identifiers.LEI_STRICT_SHAPE


#: Scheme segments marking a NON-register identifier (tax, securities,
#: classification). Mirror of ``NON_REGISTER_SEGMENTS`` in
#: ``frontend/src/lib/reconcile.ts`` — a test asserts the two sets match. Such
#: a scheme never joins the jurisdiction bridge (``JUR:<country>:<value>``):
#: a PL-NIP or AT-UID that equals another company's register number in the
#: same country must not merge the two. Until the VAT-group ticket
#: (3 Dec 2026) the bridge here excluded only schemes containing "VAT".
NON_REGISTER_SEGMENTS: frozenset[str] = frozenset(
    {
        "VAT", "UID", "TVA", "MOMS", "MWST", "KMKR", "DIC", "NIP", "OIB", "BN",
        "EIN", "FEIN", "UTR", "TAX", "CIK", "ISIN", "CUSIP", "NACE", "NACE2",
        "SIC", "TOL",
    }
)

#: Scheme segments whose numbers give no merge key at all, not even
#: scheme-scoped: tax and VAT numbers, and activity classification codes. A
#: VAT group files one number for every member — AS LHV Pank and AS LHV
#: Finance both file ``EE-KMKR`` EE100530247, and on the Estonia release the
#: scheme-scoped key chained sixteen LHV and Everaus companies into one
#: referent group. No source says which numbers are group numbers (Stephen,
#: 3 Dec 2026: option 1 on the ticket "Stop shared VAT group numbers merging
#: unrelated companies"). The identifiers stay on the statement; they only
#: stop being merge keys. A subset of ``NON_REGISTER_SEGMENTS``: the SEC CIK,
#: ISIN and CUSIP still merge scheme-scoped (one filer or issuer per value).
#: Tax numbers that are also the national company register's key — ``PE-RUC``,
#: ``CL-RUT``, ``AR-CUIT``, ``RO-CUI``, ``RU-INN`` — name no segment here and
#: still merge. Mirror of ``NO_MERGE_SEGMENTS`` in ``reconcile.ts``.
NO_MERGE_SEGMENTS: frozenset[str] = frozenset(
    {
        "VAT", "UID", "TVA", "MOMS", "MWST", "KMKR", "DIC", "NIP", "OIB", "BN",
        "EIN", "FEIN", "UTR", "TAX", "NACE", "NACE2", "SIC", "TOL",
    }
)


def _scheme_segments(scheme: str) -> list[str]:
    """The segments of *scheme* after its jurisdiction prefix, or the whole
    scheme when it has a single segment (a bare ``VAT`` or ``NACE2``)."""
    segs = re.split(r"[-_]", str(scheme or "").strip().upper())
    return segs[1:] if len(segs) > 1 else segs


def gives_no_merge_key(scheme: str) -> bool:
    """Whether identifiers under *scheme* give no merge key
    (``NO_MERGE_SEGMENTS``). Mirror of ``givesNoMergeKey`` in reconcile.ts."""
    return any(seg in NO_MERGE_SEGMENTS for seg in _scheme_segments(scheme))


def _register_like(scheme: str) -> bool:
    """Whether a labelled scheme may join the jurisdiction bridge: no segment
    after its prefix marks a non-register type. Mirror of
    ``isRegisterLikeScheme`` in reconcile.ts."""
    segs = re.split(r"[-_]", str(scheme or "").strip().upper())[1:]
    return not any(seg in NON_REGISTER_SEGMENTS for seg in segs)


def _entity_jurisdiction(rd: dict) -> str:
    # GLEIF entity statements use `incorporatedInJurisdiction`; OpenSanctions
    # (and some others) use `jurisdiction`. Read both.
    jur = rd.get("jurisdiction") or rd.get("incorporatedInJurisdiction") or {}
    code = jur.get("code") if isinstance(jur, dict) else ""
    return str(code or "").strip().upper().split("-")[0]


def _identifier_keys(stmt: dict) -> set[str]:
    """Identifier-merge keys for an entity (mirror of frontend ``identKeys``):
    LEI (scheme-agnostic) + scheme-scoped values + a jurisdiction-scoped key for
    bare national registration numbers (tax, VAT, securities and classification
    schemes excluded — ``NON_REGISTER_SEGMENTS``); tax, VAT and classification
    schemes give no key at all (``NO_MERGE_SEGMENTS``). Two
    statements that share any key are already linked by identifier, so they are
    NOT name-only candidates."""
    rd = stmt.get("recordDetails") or {}
    jur = _entity_jurisdiction(rd)
    keys: set[str] = set()
    for i in rd.get("identifiers") or []:
        raw = str(i.get("id") or "").strip().upper()
        if not raw:
            continue
        if identifiers.classify_lei(raw):
            keys.add(f"LEI:{raw}")
            continue
        # Canonicalise the value the way ftmg does (StrictFormat: strip
        # separators/punctuation) so the SAME registration number written
        # differently across sources ("556056-6258" vs "5560566258") produces
        # one merge key — two records that share it are correctly treated as
        # identifier-linked rather than surfaced as a name-only "possibly same"
        # pair. Falls back to the raw value when StrictFormat yields nothing.
        scheme = str(i.get("scheme") or "?").strip().upper()
        # A tax or VAT number, or an industry code, joins nothing
        # (``NO_MERGE_SEGMENTS``): a VAT group shares one number.
        if gives_no_merge_key(scheme):
            continue
        # ``match_value``: a number some publishers zero-pad (the SEC CIK)
        # compares without its leading zeros (the MCP testing of 7 Nov 2026).
        val = identifiers.match_value(scheme, canonical_identifier(raw, min_len=0) or raw)
        keys.add(f"{scheme}:{val}")
        # A bare RA code (Phase 239) is GLEIF's registration number with its
        # authority named, where the scheme used to be blank.
        if (
            jur
            and (scheme == "" or is_ra_scheme(scheme) or (scheme.startswith(f"{jur}-") and _register_like(scheme)))
            and "/" not in val
        ):
            keys.add(f"JUR:{jur}:{val}")
        # ``REG-<country>`` is the mappers' fallback for a register number
        # whose register is not named (OpenAleph's ``registrationNumber``,
        # a PSC filed as registered in "England And Wales"): a national
        # registration number in that country, so it bridges to the
        # jurisdiction key like a named register scheme does —
        # ``subject_keys`` already reads the two as one. Ørsted's three
        # OpenAleph records carried ``REG-DK 36213728`` and never joined the
        # GLEIF record's ``DK-CVR 36213728`` (the one-subject-per-source
        # ticket, 24 Oct 2026). The statement's own jurisdiction, where it
        # has one, must agree.
        if scheme.startswith("REG-") and "/" not in val:
            country = scheme[4:]
            if len(country) == 2 and country.isalpha() and (not jur or jur == country):
                keys.add(f"JUR:{country}:{val}")
        # A bare ``REG`` on a FollowTheMoney record is a register number the
        # record files with several countries (``ftm_registration_country``
        # names none of them). It is a register number in one of the
        # countries the record itself lists, so it gets the jurisdiction key
        # for each of them, never for a country the record does not name.
        # Bank Saderat PLC's OFAC and Trade CSL records in OpenAleph file
        # ``01126618`` with ``ir`` and ``gb`` (addresses in Tehran and
        # London) and joined no referent group, so each named itself as
        # the declaration subject (the BODS quality sweep, 23 Nov 2026).
        # FtM sources only: Companies House writes a bare ``REG`` for a
        # corporate officer whose country is read from a service address,
        # which says where post goes, not which register holds the number.
        if scheme == "REG" and "/" not in val and _source_id(stmt) in _FTM_SOURCES:
            for country in _record_countries(rd, jur):
                keys.add(f"JUR:{country}:{val}")
    return keys


#: The sources mapped from FollowTheMoney records (``bods/mappers/ftm.py``),
#: whose bare ``REG`` means "one of the countries this record lists".
_FTM_SOURCES = frozenset({"openaleph", "opensanctions"})


def _source_id(stmt: dict) -> str:
    src = stmt.get("source") or {}
    return str(src.get("opencheckSourceId") or "") if isinstance(src, dict) else ""


def _record_countries(rd: dict, jur: str) -> set[str]:
    """The ISO 3166-1 countries an entity statement names: its jurisdiction
    and its addresses' countries."""
    out: set[str] = {jur} if jur else set()
    for addr in rd.get("addresses") or []:
        country = addr.get("country") if isinstance(addr, dict) else None
        code = country.get("code") if isinstance(country, dict) else None
        code = str(code or "").strip().upper().split("-")[0]
        if len(code) == 2 and code.isalpha():
            out.add(code)
    return out


def _founding_year(stmt: dict) -> str | None:
    rd = stmt.get("recordDetails") or {}
    m = re.match(r"(\d{4})", str(rd.get("foundingDate") or ""))
    return m.group(1) if m else None


def _founding_compatible(a: dict, b: dict) -> bool:
    """Compatible unless BOTH founding years are present and differ."""
    ya, yb = _founding_year(a), _founding_year(b)
    return not (ya and yb and ya != yb)


def possibly_same_entities(bods: list[dict]) -> list[PossiblySame]:
    """Candidate 'likely same' entity pairs: exact normalised name + jurisdiction,
    passing the founding-date tiebreaker. Run on the assembled BODS bundle."""
    ents = [s for s in (bods or []) if s.get("recordType") == "entity" and s.get("statementId")]
    id_keys = {s["statementId"]: _identifier_keys(s) for s in ents}
    groups: dict[tuple[str, str, str], list[dict]] = {}
    for s in ents:
        rd = s.get("recordDetails") or {}
        raw = rd.get("name") or ""
        jur = _entity_jurisdiction(rd)
        if not raw or not jur:  # both required — name alone over-merges
            continue
        # Phase C (rigour adoption): candidate keys are org-type aware, so
        # "Foo Ltd" / "Foo Limited" / cross-language equivalents group, plus
        # a despaced secondary key for tokenisation artefacts ("A/S" ↔ "AS" —
        # not in rigour's org-type aliases). An entity joins every key's
        # group; pairs are deduped downstream via ``seen``.
        org = names.org_comparable_name(raw, generic=True)
        if not org:
            continue
        # The despaced key is computed from the PLAIN normalised form, not the
        # org-typed one: rigour aliases bare "AS" (→ jsc) but not "A/S", so
        # despacing the org form would put "…A/S" and "…AS" in different
        # groups. Despacing the plain form collides them ("…a s" and "…as"
        # both despace to "…as"). Re-verified against rigour 2.3.1
        # (2026-08-01): "A/S" is still not in the alias data, so the twist
        # stays — tests/test_names.py pins the gap as a canary that fails
        # when a future rigour covers it (then simplify here).
        keys = {
            ("org", org, jur),
            ("despace", names.despace(names.normalise_name(raw)), jur),
        }
        for key in keys:
            groups.setdefault(key, []).append(s)

    out: list[PossiblySame] = []
    seen: set[tuple[str, str]] = set()
    for group in groups.values():
        if len(group) < 2:
            continue
        for i in range(len(group)):
            for j in range(i + 1, len(group)):
                a, b = group[i], group[j]
                if a["statementId"] == b["statementId"]:
                    continue
                # Skip pairs already linked by a shared identifier — they are
                # known-same (the bundle just isn't identifier-merged here),
                # not the name-only residual this surfaces.
                if id_keys[a["statementId"]] & id_keys[b["statementId"]]:
                    continue
                if not _founding_compatible(a, b):
                    continue
                pair = tuple(sorted((a["statementId"], b["statementId"])))
                if pair in seen:
                    continue
                seen.add(pair)
                by_id = {a["statementId"]: a, b["statementId"]: b}
                rd_a = by_id[pair[0]].get("recordDetails") or {}
                rd_b = by_id[pair[1]].get("recordDetails") or {}

                def _src(stmt: dict) -> str:
                    return str(((stmt.get("source") or {}).get("description")) or "")

                out.append(
                    PossiblySame(
                        pair[0],
                        pair[1],
                        "same name + jurisdiction",
                        a_name=str(rd_a.get("name") or ""),
                        b_name=str(rd_b.get("name") or ""),
                        jurisdiction=_entity_jurisdiction(rd_a),
                        a_source=_src(by_id[pair[0]]),
                        b_source=_src(by_id[pair[1]]),
                    )
                )
    return out
