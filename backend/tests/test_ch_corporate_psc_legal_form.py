"""A corporate PSC keeps the legal form Companies House holds for it."""

from __future__ import annotations

from typing import Any

import pytest

from opencheck.bods import map_companies_house, validate_shape
from opencheck.risk import _trust_matches


def _psc(**identification: Any) -> dict[str, Any]:
    return {
        "name": "HOLDCO",
        "kind": "corporate-entity-person-with-significant-control",
        "natures_of_control": ["ownership-of-shares-75-to-100-percent"],
        "notified_on": "2016-04-06",
        "etag": "e1",
        "identification": identification,
    }


SWEDISH = {"registration_number": "556000-0001", "country_registered": "Sweden",
           "place_registered": "Bolagsverket"}
UK = {"registration_number": "2999029", "country_registered": "England",
      "place_registered": "Companies House", "legal_form": "Limited By Shares"}


def _statements(psc: dict[str, Any], related: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    return list(map_companies_house({
        "source_id": "companies_house",
        "company_number": "00070274",
        "profile": {"company_name": "DEMO LTD", "type": "ltd"},
        "officers": {"items": []},
        "pscs": {"items": [psc]},
        "related_companies": related or {},
    }).statements)


def _holdco(statements: list[dict[str, Any]]) -> dict[str, Any]:
    (s,) = [s for s in statements
            if s["recordType"] == "entity" and s["recordDetails"]["name"] == "HOLDCO"]
    return s


def test_the_filed_legal_form_is_kept_in_details_never_subtype():
    statements = _statements(_psc(**SWEDISH, legal_form=" Aktiebolag "))
    assert _holdco(statements)["recordDetails"]["entityType"] == {
        "type": "registeredEntity", "details": "Legal form: Aktiebolag"}
    assert validate_shape(statements) == []


@pytest.mark.parametrize("filed", [{}, {"legal_form": ""}, {"legal_form": None}])
def test_no_legal_form_filed_says_nothing(filed):
    assert "details" not in _holdco(_statements(_psc(**SWEDISH, **filed)))["recordDetails"]["entityType"]


def test_the_registers_own_type_replaces_the_filers_words():
    """The owner's profile was fetched too: one statement, the register's type."""
    related = {"02999029": {"company_number": "02999029",
                            "profile": {"company_name": "HOLDCO", "type": "ltd"},
                            "officers": {"items": []}, "pscs": {"items": []}}}
    assert _holdco(_statements(_psc(**UK)))["recordDetails"]["entityType"]["details"] == (
        "Legal form: Limited By Shares")
    assert _holdco(_statements(_psc(**UK), related))["recordDetails"]["entityType"]["details"] == (
        "Private limited company")


def test_a_filed_trust_is_read_as_one_and_a_trust_law_is_not():
    law = _psc(**SWEDISH, legal_form="Limited company", legal_authority="Trusts Act 1984")
    assert _trust_matches(_statements(law)) == []
    assert len(_trust_matches(_statements(_psc(**SWEDISH, legal_form="Discretionary trust")))) == 1
