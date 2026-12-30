"""Czechia — ARES → BODS.

Split out of ``mapper.py`` in Phase 246, unchanged; ``mapper.py``
re-exports every name defined here.
"""

from __future__ import annotations

from typing import Any, Iterable

import pycountry

from .. import liveness as _liveness
from ..annotations import annotate, entry_date_as_start, pointer, transformation
from ..officer_roles import mark_officer
from ..residence import residence_address, residence_note
from ..statements import (
    content_addressed,
    SOURCE_NAMES,
    _addr,
    make_entity_statement,
    make_person_statement,
    make_relationship_statement,
)


# ----------------------------------------------------------------------
# ARES (Czechia) → BODS
# ----------------------------------------------------------------------


_ARES_BOARD_INTEREST = {"board_member": "boardMember", "board_chair": "boardChair"}


def _ares_stake_number(value: Any) -> float | None:
    """A share as a number: the adapter's parsed percentage, or a bundle
    cached before it parsed one (a string such as ``"100"``)."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        pct = float(value)
    else:
        try:
            pct = float(str(value).strip().replace(";", ".").replace(",", "."))
        except ValueError:
            return None
    return pct if 0 <= pct <= 100 else None


def _ares_party_key(row: dict[str, Any]) -> tuple[str, ...] | None:
    """Who a register row names, for merging one party's roles: a person by
    name and birth date, a company by its IČO. A row with neither key is
    never merged; two people can share a name."""
    name = (row.get("name") or "").strip().casefold()
    if row.get("type") == "person":
        birth = (row.get("birth_date") or "").strip()
        return ("person", name, birth) if name and birth else None
    o_ico = str(row.get("ico") or "").strip()
    return ("entity", o_ico.zfill(8)) if o_ico else None


def _ares_person(
    local_id: str,
    name: str,
    nationalities: list[dict[str, str]],
    birth_date: str | None,
    residence_code: str | None,
    source_url: str,
) -> dict[str, Any]:
    """A person named on the commercial register, with the country of the
    residence (bydliště) the register files — the country only."""
    residence = residence_address(residence_code)
    stmt = make_person_statement(
        source_id="ares",
        local_id=local_id,
        full_name=name,
        nationalities=nationalities,
        birth_date=birth_date,
        addresses=[residence] if residence else (),
        source_url=source_url,
    )
    return annotate(
        stmt,
        residence_note(residence_code, 0, register="The Czech commercial register"),
    )


@content_addressed
def map_ares(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map an AresAdapter fetch bundle to BODS v0.4 statements.

    Yields, in order:
    1. One entity statement for the registered company.
    2. For each current shareholder / partner (from VR akcionari / spolecnici):
       a person or entity statement, then the OOC relationship statement.
       A founder (a ``ZAKLADATEL_SEKCE`` group) is never a shareholder.
    3. For each current director (from VR statutarniOrgany) and member of the
       supervisory or administrative board (from VR ostatniOrgany):
       a person or entity statement, then the OOC relationship statement.

    Ownership data is only present when the entity is registered in the
    Czech commercial register (VR); entities registered only in other
    sub-registers (ROS, RZP, RES, etc.) will have an entity statement only.
    """
    if not bundle or bundle.get("is_stub"):
        return

    ico: str = (bundle.get("cz_ico") or bundle.get("hit_id") or "").strip()
    entity_rec: dict[str, Any] = bundle.get("entity") or {}
    if not ico:
        return

    name: str = (entity_rec.get("name") or bundle.get("name") or "").strip() or f"CZ-{ico}"

    # ----------------------------------------------------------------
    # 1.  Entity statement
    # ----------------------------------------------------------------

    entity_type_label: str = (entity_rec.get("entity_type") or "").strip()
    # Map common Czech legal-form labels to BODS entity type vocabulary.
    _BODS_ENTITY_TYPE: dict[str, str] = {
        "s.r.o.": "registeredEntity",
        "a.s.": "registeredEntity",
        "v.o.s.": "registeredEntity",
        "k.s.": "registeredEntity",
        "state enterprise": "stateBody",
        "organisational unit of state": "stateBody",
    }
    entity_type: str = "registeredEntity"
    for kw, bods_type in _BODS_ENTITY_TYPE.items():
        if kw.lower() in entity_type_label.lower():
            entity_type = bods_type
            break
    # A foundation (nadace) is a registered legal person, not a BODS
    # ``arrangement``: the form is said in words instead (see poland.py).
    entity_details = (
        entity_type_label
        if entity_type_label.startswith(("Nadace", "Nadační fond", "Spolek", "Pobočný spolek"))
        else None
    )

    raw_address: str = (entity_rec.get("address") or "").strip()
    addresses: list[dict[str, Any]] = (
        [_addr("registered", raw_address, "CZ")] if raw_address else []
    )

    identifiers: list[dict[str, str]] = [
        {
            "id": ico,
            "scheme": "CZ-ICO",
            "schemeName": "Czech ARES (Administrativní registr ekonomických subjektů)",
        }
    ]
    vat = (entity_rec.get("vat_number") or "").strip()
    if vat:
        identifiers.append({
            "id": vat,
            "scheme": "CZ-DIC",
            "schemeName": "Czech DIČ (daňové identifikační číslo)",
        })

    founding_date: str | None = entity_rec.get("incorporation_date")

    source_url: str = (
        entity_rec.get("link")
        or f"https://or.justice.cz/ias/ui/rejstrik-firma.vysledky?subjektId={ico}&typ=PLATNY"
    )

    # datumAktualizace — when ARES last refreshed the record (live-verified
    # 2026-08-14). Distinct from datumVzniku, the founding date carried above
    # as foundingDate.
    ares_last_updated = entity_rec.get("last_updated") or bundle.get("last_updated")

    entity_stmt = make_entity_statement(
        source_id="ares",
        local_id=ico,
        name=name,
        jurisdiction=("Czechia", "CZ"),
        identifiers=identifiers,
        founding_date=founding_date,
        addresses=addresses,
        entity_type=entity_type,
        entity_details=entity_details,
        source_url=source_url,
        statement_date=ares_last_updated,
    )
    # ARES status, normalised by the adapter's ``_STATUS_MAP`` (Phase 151):
    # active; liquidation (pending); dissolved / dissolved-merger /
    # not-registered (terminal). ``datumZaniku`` is the dissolution date when
    # the adapter passes it through.
    ares_status = (entity_rec.get("status") or "").strip()
    _liveness.apply_register_status(
        entity_stmt,
        source_label=SOURCE_NAMES["ares"],
        liveness=_liveness.classify(
            ares_status,
            live=("active",),
            pending=("liquidation",),
            terminal=("dissolved", "dissolved-merger", "not-registered"),
        ),
        raw=ares_status or None,
        since=str(entity_rec.get("datumZaniku") or "")[:10] or None,
    )
    yield entity_stmt
    entity_stmt_id: str = entity_stmt["recordId"]

    # ----------------------------------------------------------------
    # 2.  Owners (shareholders / partners)
    # ----------------------------------------------------------------

    # One party per person or company within this record: a sole společník
    # who is also the jednatel is one person with two relationships, not two
    # people (the ARES fraction ticket; the PR #832 pattern). The first
    # appearance keeps its local id, so no owner's statementId moves.
    seen: dict[tuple[str, ...], str] = {}

    owners: list[dict[str, Any]] = bundle.get("owners") or []
    # Phase 317: shareholders and partners the register has struck off
    # (``datumVymazu``) are ended ownership, emitted closed with their end date
    # rather than dropped. Their own local-id prefix keeps every current
    # owner's statementId exactly what it was.
    former: list[dict[str, Any]] = bundle.get("former_owners") or []
    for prefix, idx, owner in [("owner", i, o) for i, o in enumerate(owners)] + [
        ("former-owner", i, o) for i, o in enumerate(former)
    ] + [("founder", i, o) for i, o in enumerate(bundle.get("founders") or [])]:
        o_name: str = (owner.get("name") or "").strip()
        if not o_name:
            continue

        role: str = owner.get("role", "shareholder")
        start_date: str | None = owner.get("start_date")
        stake = _ares_stake_number(owner.get("stake_percent"))
        stake_text: str | None = owner.get("stake_text") or (
            None if owner.get("stake_percent") in (None, "") else f"{owner['stake_percent']}%"
        )

        if owner.get("type") == "person":
            given = (owner.get("given_name") or "").strip()
            family = (owner.get("family_name") or "").strip()
            birth_date: str | None = owner.get("birth_date")
            nat_code: str | None = owner.get("nationality")
            nationalities: list[dict[str, str]] = []
            if nat_code:
                try:
                    country = pycountry.countries.get(alpha_2=nat_code)
                    if country:
                        nationalities = [{"name": country.name, "code": nat_code}]
                except Exception:  # noqa: BLE001
                    pass

            key = _ares_party_key(owner)
            if key in seen:
                interested_party_id = seen[key]
            else:
                person_local_id = f"{prefix}-person-{ico}-{idx}"
                person_stmt = _ares_person(
                    person_local_id, o_name, nationalities, birth_date,
                    owner.get("residence_country"), source_url,
                )
                yield person_stmt
                interested_party_id = person_stmt["recordId"]
                if key:
                    seen[key] = interested_party_id
            interested_party_type = "person"

        else:
            # Legal entity shareholder / partner
            o_ico: str | None = owner.get("ico")
            o_country: str | None = owner.get("country")
            o_address: str | None = owner.get("address")

            o_identifiers: list[dict[str, str]] = []
            if o_ico:
                o_identifiers.append({
                    "id": str(o_ico).strip().zfill(8),
                    "scheme": "CZ-ICO",
                    "schemeName": "Czech ARES",
                })

            o_addresses: list[dict[str, Any]] = (
                [_addr("registered", o_address, o_country or "CZ")]
                if o_address
                else []
            )

            o_jur: tuple[str, str] | None = None
            if o_country:
                try:
                    _c = pycountry.countries.get(alpha_2=o_country)
                    o_jur = (_c.name if _c else o_country, o_country)
                except Exception:  # noqa: BLE001
                    o_jur = (o_country, o_country)

            key = _ares_party_key(owner)
            if key in seen:
                interested_party_id = seen[key]
            else:
                entity_local_id = f"{prefix}-entity-{ico}-{idx}"
                o_entity_stmt = make_entity_statement(
                    source_id="ares",
                    local_id=entity_local_id,
                    name=o_name,
                    jurisdiction=o_jur,
                    identifiers=o_identifiers,
                    addresses=o_addresses,
                    entity_type="registeredEntity",
                    source_url=source_url,
                )
                yield o_entity_stmt
                interested_party_id = o_entity_stmt["recordId"]
                if key:
                    seen[key] = interested_party_id
            interested_party_type = "entity"

        # Relationship: owner → subject entity
        interests: list[dict[str, Any]] = []
        interest: dict[str, Any] = {
            "type": "shareholding" if role in ("shareholder", "partner") else "otherInfluenceOrControl",
            "directOrIndirect": "direct",
            "beneficialOwnershipOrControl": False,
        }
        if stake_text:
            interest["details"] = f"Stake: {stake_text}"
        if stake is not None:
            interest["share"] = {"exact": stake}
        if start_date:
            interest["startDate"] = start_date
        if owner.get("end_date"):
            interest["endDate"] = owner["end_date"]
        if role == "founder":
            # Nobody holds shares in a foundation, and BODS has no type for a
            # founder ("settlor" is for trusts), so the role is said in words.
            mark_officer(interest, f"Founder ({(owner.get('role_label') or 'zakladatel').lower()})")
        interests.append(interest)

        rel_local_id = f"{prefix}-rel-{ico}-{idx}"
        owner_rel = make_relationship_statement(
            source_id="ares",
            local_id=rel_local_id,
            subject_statement_id=entity_stmt_id,
            interested_party_statement_id=interested_party_id,
            interested_party_type=interested_party_type,
            interests=interests,
            source_url=source_url,
            statement_date=ares_last_updated,
        )
        if start_date:
            annotate(owner_rel, entry_date_as_start("The Czech public register (ARES)", "datumZapisu"))
        if stake is not None and stake_text:
            annotate(owner_rel, transformation(
                target=pointer("recordDetails", "interests", 0, "share"),
                description=(
                    "The Czech commercial register (ARES) files the size of this "
                    f"share as {stake_text} (velikostPodilu); OpenCheck states it "
                    "as a percentage."
                ),
            ))
        yield owner_rel

    # ----------------------------------------------------------------
    # 3.  Directors, then the members of the other boards
    # ----------------------------------------------------------------

    directors: list[dict[str, Any]] = bundle.get("directors") or []
    boards: list[dict[str, Any]] = bundle.get("board_members") or []
    for prefix, idx, director in [("director", i, d) for i, d in enumerate(directors)] + [
        ("board", i, d) for i, d in enumerate(boards)
    ]:
        d_name: str = (director.get("name") or "").strip()
        if not d_name:
            continue

        role_label: str = director.get("role_label") or "Director"
        start_date_d: str | None = director.get("start_date")

        if director.get("type") == "person":
            birth_date_d: str | None = director.get("birth_date")
            nat_code_d: str | None = director.get("nationality")
            nats_d: list[dict[str, str]] = []
            if nat_code_d:
                try:
                    country_d = pycountry.countries.get(alpha_2=nat_code_d)
                    if country_d:
                        nats_d = [{"name": country_d.name, "code": nat_code_d}]
                except Exception:  # noqa: BLE001
                    pass

            dir_local_id = f"{prefix}-person-{ico}-{idx}"
            dir_stmt: dict[str, Any] | None = None
            if _ares_party_key(director) not in seen:
                dir_stmt = _ares_person(
                    dir_local_id, d_name, nats_d, birth_date_d,
                    director.get("residence_country"), source_url,
                )
        else:
            d_ico: str | None = director.get("ico")
            d_country: str | None = director.get("country")
            d_ids: list[dict[str, str]] = []
            if d_ico:
                d_ids.append({
                    "id": str(d_ico).strip().zfill(8),
                    "scheme": "CZ-ICO",
                    "schemeName": "Czech ARES",
                })
            d_jur: tuple[str, str] | None = None
            if d_country:
                try:
                    _dc = pycountry.countries.get(alpha_2=d_country)
                    d_jur = (_dc.name if _dc else d_country, d_country)
                except Exception:  # noqa: BLE001
                    d_jur = (d_country, d_country)

            dir_local_id = f"{prefix}-entity-{ico}-{idx}"
            dir_stmt = None
            if _ares_party_key(director) not in seen:
                dir_stmt = make_entity_statement(
                    source_id="ares",
                    local_id=dir_local_id,
                    name=d_name,
                    jurisdiction=d_jur,
                    identifiers=d_ids,
                    entity_type="registeredEntity",
                    source_url=source_url,
                )

        d_key = _ares_party_key(director)
        if dir_stmt is not None:
            yield dir_stmt
            director_party_id: str = dir_stmt["recordId"]
            if d_key:
                seen[d_key] = director_party_id
        else:
            assert d_key is not None
            director_party_id = seen[d_key]

        # A member of the statutory body manages the company. BODS reserves
        # appointmentOfBoard for the *power to appoint* directors, so this
        # was the wrong type; seniorManagingOfficial since Phase 295, which
        # also brings a corporate member under the Phase 293 officer gate. A
        # supervisory board oversees and does not manage: boardMember.
        dir_interest: dict[str, Any] = {
            "type": _ARES_BOARD_INTEREST.get(str(director.get("role")), "seniorManagingOfficial"),
            "directOrIndirect": "direct",
            "beneficialOwnershipOrControl": False,
            "details": role_label,
        }
        if start_date_d:
            dir_interest["startDate"] = start_date_d

        dir_rel_local_id = f"{prefix}-rel-{ico}-{idx}"
        director_rel = make_relationship_statement(
            source_id="ares",
            local_id=dir_rel_local_id,
            subject_statement_id=entity_stmt_id,
            interested_party_statement_id=director_party_id,
            interested_party_type="person" if director.get("type") == "person" else "entity",
            interests=[dir_interest],
            source_url=source_url,
            statement_date=ares_last_updated,
        )
        if start_date_d:
            annotate(director_rel, entry_date_as_start("The Czech public register (ARES)", "datumZapisu"))
        yield director_rel
