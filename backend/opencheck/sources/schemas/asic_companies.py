"""Pydantic schema for ASIC company-register fetch bundles.

Only the fields the BODS mapper (``map_asic_companies``) reads are declared;
everything else passes through via ``extra="allow"``. The bundle is assembled
by ``AsicCompaniesAdapter.fetch`` from the local SQLite index built by
``scripts/build_asic_companies_index.py``.
"""

from __future__ import annotations

from . import _Base


class AsicBan(_Base):
    """One entry on ASIC's banned and disqualified organisations register."""

    kind: str | None = None
    start_on: str | None = None
    end_on: str | None = None
    permanent: int | bool = 0
    url: str | None = None
    comment: str | None = None


class AsicCompaniesBundle(_Base):
    """Top-level shape returned by AsicCompaniesAdapter.fetch."""

    # Nine digits: the ACN, or the ARBN for a foreign company or a
    # registrable Australian body (``number_kind``).
    acn: str
    number_kind: str | None = None
    name: str | None = None
    legal_name: str | None = None
    type: str | None = None
    # ``class`` is a Python keyword, so the field is aliased.
    company_class: str | None = None
    subclass: str | None = None
    status: str | None = None
    status_class: str | None = None
    registered_on: str | None = None
    deregistered_on: str | None = None
    prev_state: str | None = None
    state_number: str | None = None
    abn: str | None = None
    name_since: str | None = None
    former_names: list[str] = []
    bans: list[AsicBan] = []
    cut: str | None = None
    banned_cut: str | None = None
    link: str | None = None
    not_found: bool = False
    name_mismatch: bool = False
    trustee_mismatch: bool = False
    registered_name: str | None = None
    coverage_note: str | None = None
