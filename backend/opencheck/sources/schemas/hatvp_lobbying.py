"""Pydantic schema for HATVP lobbying-register fetch bundles.

Only the fields the BODS mapper (``map_hatvp_lobbying``) and the finding read
are declared; everything else passes through via ``extra="allow"``. The
bundle is assembled by ``HatvpLobbyingAdapter.fetch`` from the local SQLite
index built by ``scripts/build_hatvp_lobbying_index.py``. It never carries a
person's name, a phone number, an e-mail, a street address or an activity
sheet (Stephen's decisions 4 and 5, 1 Dec 2026), and the schema refuses one.
"""

from __future__ import annotations

from pydantic import model_validator

from . import _Base

#: Fields the file publishes and the bundle must never carry.
FORBIDDEN_KEYS = frozenset({
    "dirigeants", "collaborateurs", "people", "directors", "emailDeContact",
    "telephoneDeContact", "email", "phone", "adresse", "address", "activites",
    "activities_sheets", "clients",
})


class HatvpLatestReport(_Base):
    year: int | None = None
    start: str | None = None
    end: str | None = None
    # ``filed`` / ``no_activity`` / ``not_filed`` (``LATEST_STATES``).
    state: str
    spend: str | None = None
    spend_words: str | None = None
    activities: int | None = None
    filed_on: str | None = None


class HatvpRegistrant(_Base):
    name: str | None = None
    category: str | None = None
    first_published: str | None = None
    ceased_on: str | None = None
    ceased_reason: str | None = None
    # How many people the registrant declares lobby for it — a count only.
    people_count: int | None = None
    reports_filed: int | None = None
    latest: HatvpLatestReport | None = None

    @model_validator(mode="before")
    @classmethod
    def _no_people(cls, data):  # type: ignore[no-untyped-def]
        if isinstance(data, dict):
            found = sorted(FORBIDDEN_KEYS & set(data))
            if found:
                raise ValueError(f"a registrant must not carry {found}")
        return data


class HatvpLobbyingBundle(_Base):
    """Top-level shape returned by HatvpLobbyingAdapter.fetch."""

    siren: str
    name: str | None = None
    legal_name: str | None = None
    registrant: HatvpRegistrant | None = None
    # How many registrants still on the register name the company as a
    # current client.
    client_of: int = 0
    cut: str | None = None
    link: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _no_people(cls, data):  # type: ignore[no-untyped-def]
        if isinstance(data, dict):
            found = sorted(FORBIDDEN_KEYS & set(data))
            if found:
                raise ValueError(f"a lobbying bundle must not carry {found}")
        return data
