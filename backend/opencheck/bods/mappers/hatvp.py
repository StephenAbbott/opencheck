"""France — the HATVP's register of interest representatives → BODS.

One entity statement for the company, with notes saying what the register
records about it as a lobbyist and as a client. Nothing else is drawn
(Stephen, decision 3, 1 Dec 2026): a consultancy that names the company as a
client is not a party to it, and the people who lobby are counted, never
named. The decisions are in ``sources/hatvp_lobbying.py``'s docstring.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from ..annotations import annotate, commenting
from ..statements import content_addressed, make_entity_statement, record_date

HATVP_SIREN_SCHEME = "FR-INSEE"
HATVP_SIREN_SCHEME_NAME = "SIREN (INSEE)"

#: Said on every statement: what the register is, and that it is context.
HATVP_REGISTER_NOTE = (
    "Read from the Haute Autorité pour la transparence de la vie publique's "
    "register of interest representatives. Registration says who lobbies "
    "French public officials and is required only past the Sapin II "
    "thresholds; it describes the company and is not a finding against it."
)

#: The register's two reasons a registrant left it.
CEASED_REASONS: dict[str, str] = {
    "CESSATION": "it stopped lobbying",
    "ABANDON": "its registration was withdrawn",
}


def _hatvp_day(day: str | None) -> str:
    from ...findings import human_date

    return (human_date(day) or day) if day else ""


def registrant_note(registrant: dict[str, Any], cut: str | None) -> str:
    """The registration in one note: since when, how many people, the latest
    report."""
    parts: list[str] = []
    since = _hatvp_day(registrant.get("first_published"))
    parts.append(
        "Registered as an interest representative" + (f" since {since}" if since else "")
    )
    if registrant.get("ceased_on"):
        reason = CEASED_REASONS.get(str(registrant.get("ceased_reason") or ""))
        parts.append(
            f"left the register on {_hatvp_day(registrant['ceased_on'])}"
            + (f" ({reason})" if reason else "")
        )
    people = registrant.get("people_count")
    if people:
        parts.append(f"{people} {'person' if people == 1 else 'people'} declared as lobbying for it")
    latest = registrant.get("latest") or {}
    state = latest.get("state")
    year = latest.get("year")
    if state == "filed":
        n = int(latest.get("activities") or 0)
        bits = [f"its {year} activity report declares {n} {'activity' if n == 1 else 'activities'}"]
        if latest.get("spend_words"):
            bits.append(f"lobbying spend of {latest['spend_words']}")
        parts.append(" and ".join(bits))
    elif state == "no_activity":
        parts.append(f"its {year} report declares no lobbying activity")
    elif state == "not_filed":
        parts.append(f"the register records its {year} activity report as not filed")
    text = "; ".join(parts) + "."
    if cut:
        text += f" HATVP open data file of {_hatvp_day(cut)}."
    return text[0].upper() + text[1:]


def client_note(count: int) -> str:
    return (
        f"Named as a current client by {count} interest "
        f"representative{'' if count == 1 else 's'} on the HATVP register. A "
        "client relationship is a lobbying mandate, not ownership or control, "
        "and is not drawn."
    )


@content_addressed
def map_hatvp_lobbying(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a HatvpLobbyingAdapter fetch bundle to BODS v0.4 statements. A
    stub yields nothing."""
    if not bundle or bundle.get("is_stub"):
        return
    siren = str(bundle.get("siren") or "").strip()
    if not siren:
        return
    registrant = bundle.get("registrant") or None
    name = (
        (registrant or {}).get("name") or bundle.get("legal_name")
        or bundle.get("name") or f"SIREN {siren}"
    )
    latest = (registrant or {}).get("latest") or {}
    entity = make_entity_statement(
        source_id="hatvp_lobbying",
        local_id=siren,
        name=name,
        jurisdiction=("France", "FR"),
        identifiers=[{"id": siren, "scheme": HATVP_SIREN_SCHEME, "schemeName": HATVP_SIREN_SCHEME_NAME}],
        entity_type="registeredEntity",
        source_url=bundle.get("link") or None,
        statement_date=record_date(latest.get("filed_on")),
    )
    notes: list[dict[str, Any] | None] = [commenting("/recordDetails", HATVP_REGISTER_NOTE)]
    if registrant:
        notes.append(commenting("/recordDetails", registrant_note(registrant, bundle.get("cut"))))
    clients = int(bundle.get("client_of") or 0)
    if clients:
        notes.append(commenting("/recordDetails", client_note(clients)))
    annotate(entity, *notes)
    yield entity
