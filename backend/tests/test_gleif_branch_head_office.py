"""A GLEIF branch's head office is read, mapped and said (the head-office ticket).

Found by the weekly production explorer on 30 Nov 2026: CHUBB EUROPEAN GROUP
SE - UK BRANCH (``2138005I1R7WGYHAFP94``) is a GLEIF ``BRANCH`` record whose
``head-office`` relationship names CHUBB EUROPEAN GROUP SE
(``213800XUISJWTBJ8XR15``). No surface showed it, and the profile read FR —
the head office's jurisdiction — for a UK branch with no explanation. The
shapes below are GLEIF's own answers of 30 Nov 2026, trimmed.
"""

from __future__ import annotations

import pytest

import opencheck.bods as bods_pkg
from opencheck import disclosure, entity_pages, gleif_throttle
from opencheck.bods.mapper import GLEIF_HEAD_OFFICE_DETAILS, gleif_head_office
from opencheck.config import get_settings
from opencheck.findings import finding_gleif
from opencheck.gleif_throttle import GleifRateLimitedError
from opencheck.sources.gleif import GleifAdapter

BRANCH = "2138005I1R7WGYHAFP94"
HEAD = "213800XUISJWTBJ8XR15"


@pytest.fixture
def _live(monkeypatch, tmp_path):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "1")
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    get_settings.cache_clear()
    monkeypatch.setattr(entity_pages, "get_store", lambda: None)
    yield
    get_settings.cache_clear()


def _branch_record() -> dict:
    return {
        "type": "lei-records",
        "id": BRANCH,
        "attributes": {
            "lei": BRANCH,
            "entity": {
                "legalName": {"name": "CHUBB EUROPEAN GROUP SE - UK BRANCH"},
                "legalAddress": {"country": "GB", "city": "LONDON"},
                "jurisdiction": "FR",
                "category": "BRANCH",
                "status": "ACTIVE",
            },
            "registration": {"status": "ISSUED", "lastUpdateDate": "2026-11-18T16:27:32Z"},
        },
    }


def _head_record() -> dict:
    return {
        "type": "lei-records",
        "id": HEAD,
        "attributes": {
            "lei": HEAD,
            "entity": {
                "legalName": {"name": "CHUBB EUROPEAN GROUP SE"},
                "legalAddress": {"country": "FR", "city": "COURBEVOIE"},
                "registeredAt": {"id": "RA000192"},
                "registeredAs": "450 327 374",
                "jurisdiction": "FR",
                "category": "GENERAL",
                "status": "ACTIVE",
            },
            "registration": {"status": "ISSUED", "lastUpdateDate": "2026-11-17T11:24:27Z"},
        },
    }


def _head_rr() -> dict:
    return {
        "type": "relationship-records",
        "attributes": {
            "relationship": {
                "startNode": {"id": BRANCH, "type": "LEI"},
                "endNode": {"id": HEAD, "type": "LEI"},
                "type": "IS_INTERNATIONAL_BRANCH_OF",
                "status": "ACTIVE",
                "periods": [
                    {"startDate": "2022-05-18T17:05:39Z", "type": "RELATIONSHIP_PERIOD"}
                ],
            },
            "registration": {"lastUpdateDate": "2026-11-18T16:27:32Z", "status": "PUBLISHED"},
        },
    }


def _bundle(**extra) -> dict:
    return {
        "lei": BRANCH,
        "record": _branch_record(),
        "direct_parent": None,
        "ultimate_parent": None,
        "direct_parent_exception": None,
        "ultimate_parent_exception": None,
        "direct_children": [],
        "direct_children_total": 0,
        **extra,
    }


# --- the adapter --------------------------------------------------------------


async def test_a_branch_reads_its_head_office_discretionarily(_live, monkeypatch):
    adapter = GleifAdapter()
    calls: list[str] = []

    async def _get_optional(path, **kwargs):
        calls.append(path)
        assert gleif_throttle._discretionary.get(), "enrichment must be discretionary"
        if path.endswith("/head-office-relationship"):
            return {"data": _head_rr()}
        if path.endswith("/head-office"):
            return {"data": _head_record()}
        raise AssertionError(path)

    monkeypatch.setattr(adapter, "_get_optional", _get_optional)
    bundle = _bundle()
    await adapter._attach_head_office(BRANCH, bundle)
    assert bundle["head_office_read"] is True
    assert bundle["head_office"]["id"] == HEAD
    assert bundle["head_office_relationship"]["attributes"]["relationship"]["endNode"]["id"] == HEAD
    assert len(calls) == 2


async def test_a_company_that_is_not_a_branch_spends_nothing(_live, monkeypatch):
    adapter = GleifAdapter()

    async def _no_call(*a, **k):
        raise AssertionError("not a branch: no head-office call")

    monkeypatch.setattr(adapter, "_get_optional", _no_call)
    bundle = _bundle()
    bundle["record"]["attributes"]["entity"]["category"] = "GENERAL"
    await adapter._attach_head_office(BRANCH, bundle)
    assert "head_office_read" not in bundle
    assert "head_office" not in bundle


async def test_a_refusal_costs_the_head_office_never_the_anchor(_live, monkeypatch):
    adapter = GleifAdapter()

    async def _refused(*a, **k):
        raise GleifRateLimitedError("held for lookups", reason="held_for_lookups")

    monkeypatch.setattr(adapter, "_get_optional", _refused)
    bundle = _bundle()
    await adapter._attach_head_office(BRANCH, bundle)
    assert bundle["head_office_read"] is False
    assert "head_office" not in bundle
    assert finding_gleif(bundle) == (
        "An international branch; its head office was not read; a branch reports "
        "its head office, not a consolidating parent."
    )


async def test_an_unreadable_head_office_record_keeps_the_lei(_live, monkeypatch):
    adapter = GleifAdapter()

    async def _get_optional(path, **kwargs):
        if path.endswith("/head-office-relationship"):
            return {"data": _head_rr()}
        return None

    monkeypatch.setattr(adapter, "_get_optional", _get_optional)
    bundle = _bundle()
    await adapter._attach_head_office(BRANCH, bundle)
    assert bundle["head_office"] == {"id": HEAD, "attributes": {"lei": HEAD}}


# --- the mapper -----------------------------------------------------------------


def _mapped() -> list[dict]:
    bundle = _bundle(head_office=_head_record(), head_office_relationship=_head_rr())
    return list(bods_pkg.map_gleif(bundle))


def test_the_head_office_is_an_entity_the_branch_is_part_of():
    statements = _mapped()
    entities = {
        s["recordDetails"]["name"]: s for s in statements if s["recordType"] == "entity"
    }
    assert set(entities) == {"CHUBB EUROPEAN GROUP SE - UK BRANCH", "CHUBB EUROPEAN GROUP SE"}
    rels = [s for s in statements if s["recordType"] == "relationship"]
    assert len(rels) == 1
    rel = rels[0]
    rd = rel["recordDetails"]
    assert rd["subject"] == entities["CHUBB EUROPEAN GROUP SE - UK BRANCH"]["recordId"]
    assert rd["interestedParty"] == entities["CHUBB EUROPEAN GROUP SE"]["recordId"]
    (interest,) = rd["interests"]
    assert interest["type"] == "otherInfluenceOrControl"
    assert interest["beneficialOwnershipOrControl"] is False
    assert interest["details"] == GLEIF_HEAD_OFFICE_DETAILS
    # GLEIF stores a local midnight as UTC; 17:05Z is read as the next day (event_day).
    assert interest["startDate"] == "2022-05-19"
    assert rel["statementDate"] == "2026-11-18"
    assert gleif_head_office(rel)
    # FullCheck follows the head office's LEI.
    head_ids = entities["CHUBB EUROPEAN GROUP SE"]["recordDetails"]["identifiers"]
    assert {"id": HEAD, "scheme": "XI-LEI"}.items() <= head_ids[0].items()


def test_a_branch_says_why_its_jurisdiction_is_the_head_offices():
    statements = _mapped()
    branch = next(
        s for s in statements
        if s["recordType"] == "entity" and s["recordDetails"]["name"].endswith("UK BRANCH")
    )
    notes = [
        a for a in branch.get("annotations") or []
        if a["statementPointerTarget"] == "/recordDetails/jurisdiction"
    ]
    assert len(notes) == 1
    assert "head office's jurisdiction (FR)" in notes[0]["description"]
    assert "legal address is in GB" in notes[0]["description"]
    head = next(
        s for s in statements
        if s["recordType"] == "entity" and s["recordDetails"]["name"] == "CHUBB EUROPEAN GROUP SE"
    )
    assert not any(
        a["statementPointerTarget"] == "/recordDetails/jurisdiction"
        for a in head.get("annotations") or []
    )


# --- the finding and the disclosure status ------------------------------------


def test_the_finding_names_the_head_office():
    bundle = _bundle(head_office=_head_record(), head_office_relationship=_head_rr(),
                     head_office_read=True)
    assert finding_gleif(bundle) == (
        "International branch of CHUBB EUROPEAN GROUP SE; a branch reports its "
        "head office, not a consolidating parent."
    )


def test_a_branch_with_no_head_office_on_file_says_so():
    assert finding_gleif(_bundle(head_office_read=True)) == (
        "An international branch; no head office is on file; a branch reports its "
        "head office, not a consolidating parent."
    )


def test_the_disclosure_status_says_head_office_not_parent():
    statements = _mapped()
    branch_id = next(
        s["statementId"] for s in statements
        if s["recordType"] == "entity" and s["recordDetails"]["name"].endswith("UK BRANCH")
    )
    entries = disclosure.entries_from_statements(
        "gleif", statements, "2026-11-30", subject_ids=[branch_id]
    )
    assert entries == [
        {
            "value": "declared",
            "covers": "parent",
            "count": 1,
            "details": [disclosure.HEAD_OFFICE_DETAIL],
        }
    ]
