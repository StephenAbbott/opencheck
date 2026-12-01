"""Australia — Australian Business Register (ABN Lookup) → BODS.

Split out of ``mapper.py`` in Phase 246, unchanged; ``mapper.py``
re-exports every name defined here.
"""

from __future__ import annotations

from typing import Any, Iterable

from .. import liveness as _liveness
from ..statements import SOURCE_NAMES, _addr, make_entity_statement, record_date
from ..statements import content_addressed


# ---------------------------------------------------------------------------
# Australian Business Register — ABN Lookup (data.gov.au, CC BY 3.0 AU)
# ---------------------------------------------------------------------------
#
# ABN Lookup publishes entity-level firmographic data only — no officers or
# beneficial owners — so this mapper produces a single entity statement.


@content_addressed
def map_abr_australia(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Yield a BODS v0.4 entity statement for an Australian ABR entity.

    Identifiers: ``AU-ABN`` (always) and ``AU-ACN`` (companies only).
    Business/trading names become ``alternateNames``; the registered state and
    postcode become a partial registered address.
    """
    if not bundle or bundle.get("is_stub"):
        return

    abn = (bundle.get("abn") or "").strip()
    acn = (bundle.get("acn") or "").strip()
    name = (bundle.get("name") or "").strip()
    if not (abn or acn) or not name:
        return

    local_id = abn or acn
    source_url = bundle.get("link") or "https://abr.business.gov.au/"

    # ── Identifiers ───────────────────────────────────────────────────────
    identifiers: list[dict[str, str]] = []
    if abn:
        identifiers.append({
            "id": abn,
            "scheme": "AU-ABN",
            "schemeName": "Australian Business Number — Australian Business Register",
        })
    if acn:
        identifiers.append({
            "id": acn,
            "scheme": "AU-ACN",
            "schemeName": "Australian Company Number — Australian Securities and Investments Commission",
        })

    # ── Partial registered address (state + postcode only) ────────────────
    addresses: list[dict[str, Any]] = []
    addr_parts = [p for p in (bundle.get("state"), bundle.get("postcode")) if p]
    if addr_parts:
        addresses.append(_addr("registered", " ".join(addr_parts), "AU"))

    # ── Business / trading names → alternateNames ─────────────────────────
    alternate_names = [
        b for b in (bundle.get("business_names") or []) if isinstance(b, str) and b.strip()
    ]

    stmt = make_entity_statement(
        source_id="abr_australia",
        local_id=local_id,
        name=name,
        jurisdiction=("Australia", "AU"),
        identifiers=identifiers,
        addresses=addresses,
        alternate_names=alternate_names,
        source_url=source_url,
        # ABR's entity type name ("Commonwealth Government Entity") is the
        # register's local wording, so it goes to entityType.details — never
        # entityType.subtype, a closed BODS 0.4 codelist. It is not mapped to
        # an enum value such as stateAgency either: that would be a
        # classification the register did not publish (Phase 214).
        entity_details=(bundle.get("entity_type_name") or "").strip() or None,
    )

    # Cancelled-status annotation.
    abn_status = (bundle.get("abn_status") or "").strip().lower()
    # ABN Lookup publishes the ABN's status ("Active" / "Cancelled") and the
    # date it took effect. A cancelled ABN is the register's terminal state
    # for the registration OpenCheck resolved (Phase 151 — previously written
    # as the literal "unknown" when no date was given, which the schema
    # forbids; now the date is set only when ABR gives one).
    _liveness.apply_register_status(
        stmt,
        source_label=SOURCE_NAMES["abr_australia"],
        liveness=_liveness.classify(abn_status, live=("active",), terminal=("cancelled",)),
        raw=(bundle.get("abn_status") or "").strip() or None,
        since=bundle.get("abn_status_from") if abn_status and abn_status != "active" else None,
    )

    yield stmt


# ---------------------------------------------------------------------------
# AusTender — Australian Government contract notices (CC BY 3.0 AU)
# ---------------------------------------------------------------------------
#
# Contracts won are activity, not ownership: one entity statement for the
# supplier, the TED / ChileCompra precedent. AusTender publishes the
# supplier's ABN on every notice it files, so the ABN is asserted, written as
# digits the way the ABR and GLEIF statements write it, so the three
# corroborate.


def _austender_aud(value: int) -> str:
    """Published values summed in full — ``AUD 1,249,028``, never rounded."""
    return f"AUD {value:,}"


@content_addressed
def map_austender(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map an AusTender fetch bundle to one BODS entity statement."""
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return
    supplier = bundle.get("supplier") or {}
    abn = str(bundle.get("abn") or "").strip()
    if not supplier or not abn:
        return
    contracts = int(supplier.get("contracts") or 0)
    parts = [
        "Supplier to the Australian Government on AusTender",
        f"{contracts:,} contract notice{'s' if contracts != 1 else ''} with published "
        f"values summing to {_austender_aud(int(supplier.get('value_aud') or 0))}",
    ]
    first, last = supplier.get("first_date"), supplier.get("last_date")
    if first and last:
        parts.append(f"published {first} to {last}")
    name = (supplier.get("name") or bundle.get("legal_name") or "").strip()
    yield make_entity_statement(
        source_id="austender",
        local_id=abn,
        name=name or abn,
        identifiers=[
            {
                "id": abn,
                "scheme": "AU-ABN",
                "schemeName": "Australian Business Number — Australian Business Register",
            }
        ],
        entity_details="; ".join(parts),
        source_url=bundle.get("link") or None,
        # The latest notice AusTender published for this supplier — its own
        # dated assertion about the record (the TED latest-notice precedent).
        statement_date=last or None,
    )


# ---------------------------------------------------------------------------
# ASIC company register (data.gov.au, CC BY 3.0 AU)
# ---------------------------------------------------------------------------
#
# The open extract carries the company and nothing about its people: no
# officers, shareholders or beneficial owners. One entity statement, with
# the register's status, former names and ASIC's banned-organisations
# entries as notes (Stephen's decision 4, 1 Dec 2026: a fact, never a signal).

ASIC_SCHEME = "AU-ACN"
ASIC_SCHEME_NAME = "Australian Company Number — Australian Securities and Investments Commission"

#: A foreign company's or a registrable body's number in ASIC's ACN column.
ASIC_ARBN_NOTE = (
    "ASIC files this {kind}'s Australian Registered Body Number (ARBN) in the "
    "column that holds a company's ACN; the two are allotted from one series."
)


def _asic_day(day: str | None) -> str:
    from ...findings import human_date

    return (human_date(day) or day) if day else ""


def asic_ban_sentence(ban: dict[str, Any]) -> str:
    """One entry on ASIC's banned and disqualified organisations register, in
    words: "Australian Financial Services banning, 7 November 2006 to
    7 November 2008"."""
    kind = str(ban.get("kind") or "").strip() or "Banning"
    start = _asic_day(ban.get("start_on"))
    if ban.get("permanent"):
        period = f"from {start}, permanent" if start else "permanent"
    elif ban.get("end_on"):
        end = _asic_day(ban.get("end_on"))
        period = f"{start} to {end}" if start else f"until {end}"
    else:
        period = f"from {start}" if start else ""
    return f"{kind}, {period}" if period else kind


def asic_entity_details(bundle: dict[str, Any]) -> str:
    """The register's type, class and sub-class in words."""
    from ...sources.asic_companies import CLASS_WORDS, SUBCLASS_WORDS, TYPE_WORDS

    type_code = str(bundle.get("type") or "").upper()
    parts = [TYPE_WORDS.get(type_code, type_code or "Company registered with ASIC")]
    klass = CLASS_WORDS.get(str(bundle.get("company_class") or "").upper())
    if klass:
        parts.append(klass)
    sub = SUBCLASS_WORDS.get(str(bundle.get("subclass") or "").upper())
    if sub and sub not in parts[0]:
        parts.append(sub)
    text = ", ".join(parts)
    return text[:1].upper() + text[1:]


@content_addressed
def map_asic_companies(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map an AsicCompaniesAdapter fetch bundle to one BODS v0.4 entity
    statement. A note card (not in the index, a name that disagrees, a
    trust filed under its trustee's number) and a stub yield nothing."""
    from ...sources.asic_companies import STATUS_WORDS, display_acn, status_class
    from ..annotations import annotate, commenting
    from .. import former_names as _former_names

    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return
    if bundle.get("name_mismatch") or bundle.get("trustee_mismatch"):
        return
    acn = str(bundle.get("acn") or "").strip()
    if not acn:
        return
    name = bundle.get("name") or bundle.get("legal_name") or f"ACN {display_acn(acn)}"
    source_url = bundle.get("link") or None
    type_code = str(bundle.get("type") or "").upper()
    kind = bundle.get("number_kind") or "ACN"

    identifiers: list[dict[str, str]] = [
        {"id": acn, "scheme": ASIC_SCHEME, "schemeName": ASIC_SCHEME_NAME}
    ]
    abn = str(bundle.get("abn") or "").strip()
    if abn:
        identifiers.append({
            "id": abn,
            "scheme": "AU-ABN",
            "schemeName": "Australian Business Number — Australian Business Register",
        })

    alternate_names: list[str] = []
    for former in bundle.get("former_names") or []:
        text = str(former or "").strip()
        if text and text.casefold() != str(name).casefold() and text not in alternate_names:
            alternate_names.append(text)
    # ``name_since`` is when the current name took effect: the day the last
    # former name stopped. With several former names it dates only one of
    # them, and the file does not say which, so none is dated.
    since = bundle.get("name_since") if len(alternate_names) == 1 else None
    former = [(n, since, None) for n in alternate_names]

    # A foreign company's home country is not in the file, and its Australian
    # registration is not its founding; an Australian company's registration
    # is its incorporation.
    foreign = type_code == "FNOS"
    registered_on = record_date(bundle.get("registered_on"))
    founding = registered_on if type_code in ("APTY", "APUB", "CCIV") else None

    entity = make_entity_statement(
        source_id="asic_companies",
        local_id=acn,
        name=name,
        jurisdiction=None if foreign else ("Australia", "AU"),
        identifiers=identifiers,
        founding_date=founding,
        alternate_names=alternate_names,
        entity_type="registeredEntity",
        entity_details=asic_entity_details(bundle),
        source_url=source_url,
    )
    annotate(entity, *_former_names.former_name_annotations(alternate_names, former))

    status = str(bundle.get("status") or "").strip().upper()
    cls = status_class(bundle)
    _liveness.apply_register_status(
        entity,
        source_label=SOURCE_NAMES["asic_companies"],
        liveness=_liveness.classify(
            cls, live=("live",), pending=("pending",), terminal=("terminal",)
        ),
        raw=STATUS_WORDS.get(status, status) or None,
        since=bundle.get("deregistered_on") if cls == "terminal" else None,
    )

    notes: list[dict[str, Any] | None] = []
    if kind == "ARBN":
        notes.append(commenting(
            "/recordDetails/identifiers/0",
            ASIC_ARBN_NOTE.format(
                kind="foreign company" if foreign else "registrable Australian body"
            ),
        ))
    if registered_on and not founding:
        where = "in Australia" if foreign else "with ASIC"
        notes.append(commenting(
            "/recordDetails",
            f"Registered {where} on {_asic_day(registered_on)}; the register "
            "does not say when the body was formed"
            + (" or where." if foreign else "."),
        ))
    if bundle.get("prev_state"):
        number = str(bundle.get("state_number") or "").strip()
        notes.append(commenting(
            "/recordDetails",
            f"First registered in {bundle['prev_state']}"
            + (f" under the state number {number}" if number else "")
            + ", before the national register began in 1991.",
        ))
    for ban in bundle.get("bans") or []:
        note = commenting(
            "/recordDetails",
            "On ASIC's register of banned and disqualified organisations: "
            + asic_ban_sentence(ban) + ".",
        )
        if note is not None and ban.get("url"):
            note["url"] = ban["url"]
        notes.append(note)
    annotate(entity, *notes)
    yield entity
