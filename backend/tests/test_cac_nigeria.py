"""Tests for the Nigeria CAC beneficial ownership adapter + mapper.

Two layers:
* Fixture-driven unit tests (no committed artifact) for the adapter contract
  and the BODS mapping (interest types, person vs entity BOC, shared-owner
  dedup, the corroboration rule).
* A regression test that runs the **real committed** index
  (opencheck/data/cac_nigeria_psc.json) through the mapper and asserts every
  statement validates — so a bad data edit is caught in CI.
"""

from __future__ import annotations

import pytest

from opencheck.bods import map_cac_nigeria, validate_shape
from opencheck.routers.lookup import (
    _bh_cac_nigeria,
    _build_result_hit,
    _dispatch,
    _LookupCtx,
    _offline_index_covers,
)
from opencheck.sources import REGISTRY, cac_nigeria
from opencheck.sources.base import SearchKind

# 20-char format-valid dummy LEIs.
_LEI_A = "5493001KJTIIGC8Y1R12"
_LEI_B = "213800WSGIIZCXF1P572"
_LEI_MISS = "9999009999999999XX99"

# Two subjects sharing a corporate owner ("Shared Holdings Ltd") to exercise
# cross-subject statement dedup, plus a person owner and a control-only owner.
_FIXTURE = {
    _LEI_A: {
        "company": "ALPHA PLC",
        "rc": "111111",
        "lei": _LEI_A,
        "lei_status": "ISSUED",
        "status": "ACTIVE",
        "pscs": [
            {
                "owner_name": "Shared Holdings Ltd", "owner_kind": "entity",
                "owner_rc": None, "owner_jurisdiction": "NG", "nationality": None,
                "notified": "2023-05-07", "shares": True, "share_pct_direct": 96.6,
                "share_pct_indirect": 0, "voting": False, "voting_pct_direct": None,
                "voting_pct_indirect": None, "appoint_board": True,
                "sig_influence_company": False, "sig_influence_trust_firm": False,
            },
        ],
    },
    _LEI_B: {
        "company": "BETA PLC",
        "rc": "222222",
        "lei": _LEI_B,
        "lei_status": "LAPSED",
        "status": "ACTIVE",
        "pscs": [
            {
                "owner_name": "Shared Holdings Ltd", "owner_kind": "entity",
                "owner_rc": None, "owner_jurisdiction": "NG", "nationality": None,
                "notified": "2023-07-29", "shares": True, "share_pct_direct": 66.9,
                "share_pct_indirect": 0, "voting": True, "voting_pct_direct": 66.87,
                "voting_pct_indirect": 0, "appoint_board": True,
                "sig_influence_company": True, "sig_influence_trust_firm": True,
            },
            {
                "owner_name": "Jane Founder", "owner_kind": "person",
                "owner_rc": None, "owner_jurisdiction": None, "nationality": "NIGERIA",
                "notified": "2023-07-29", "shares": True, "share_pct_direct": 5.4,
                "share_pct_indirect": 0, "voting": True, "voting_pct_direct": 5.38,
                "voting_pct_indirect": None, "appoint_board": True,
                "sig_influence_company": True, "sig_influence_trust_firm": True,
            },
        ],
    },
}


@pytest.fixture(autouse=True)
def _inject_index(monkeypatch):
    monkeypatch.setattr(cac_nigeria, "_index", dict(_FIXTURE))
    yield
    cac_nigeria._reset_index_for_tests()


@pytest.fixture
def adapter():
    return cac_nigeria.CacNigeriaAdapter()


def _ctx(lei, name):
    return _LookupCtx(
        lei=lei, legal_name=name, jurisdiction="NG", registered_as="",
        derived={}, ocid=None, spglobal=None, qid=None,
    )


async def test_info(adapter):
    info = adapter.info
    assert info.id == "cac_nigeria"
    assert info.category == "cdd"
    assert info.requires_api_key is False
    assert info.is_national_register is True
    assert info.country == "NG"
    assert SearchKind.ENTITY in info.supports
    # Licence is a public register, not non-commercial → no NC warning.
    assert "nc" not in info.license.lower()


async def test_search_is_empty(adapter):
    assert await adapter.search("anything", SearchKind.ENTITY) == []


async def test_fetch_by_lei_match_miss_case(adapter):
    b = await adapter.fetch_by_lei(_LEI_A)
    assert b is not None and b["source_id"] == "cac_nigeria"
    assert b["is_stub"] is False and b["record"]["company"] == "ALPHA PLC"
    assert await adapter.fetch_by_lei(_LEI_A.lower()) is not None
    assert await adapter.fetch_by_lei(_LEI_MISS) is None
    stub = await adapter.fetch(_LEI_MISS)
    assert stub["is_stub"] is True


async def test_mapper_shapes_and_validate(adapter):
    b = await adapter.fetch_by_lei(_LEI_B)
    stmts = list(map_cac_nigeria(b))
    assert validate_shape(stmts) == []
    kinds = [s["recordType"] for s in stmts]
    # subject + Shared Holdings entity + Jane person + 2 relationships
    assert kinds.count("entity") == 2
    assert kinds.count("person") == 1
    assert kinds.count("relationship") == 2


async def test_person_vs_entity_beneficial_ownership_flag(adapter):
    stmts = list(map_cac_nigeria(await adapter.fetch_by_lei(_LEI_B)))
    by_id = {s["recordId"]: s for s in stmts}
    for s in stmts:
        if s["recordType"] != "relationship":
            continue
        party = by_id[s["recordDetails"]["interestedParty"]]
        boc = {i["beneficialOwnershipOrControl"] for i in s["recordDetails"]["interests"]}
        if party["recordType"] == "person":
            assert boc == {True}
        else:
            assert boc == {False}


async def test_five_conditions_map_to_interest_types(adapter):
    stmts = list(map_cac_nigeria(await adapter.fetch_by_lei(_LEI_B)))
    # Jane Founder has all five conditions set.
    rel = next(
        s for s in stmts
        if s["recordType"] == "relationship"
        and any(
            p["recordType"] == "person"
            for p in stmts
            if p["recordId"] == s["recordDetails"]["interestedParty"]
        )
    )
    types = [i["type"] for i in rel["recordDetails"]["interests"]]
    assert "shareholding" in types
    assert "votingRights" in types
    assert "appointmentOfBoard" in types
    assert types.count("otherInfluenceOrControl") == 2  # conditions 4 and 5
    # Share percentage carried through.
    sh = next(i for i in rel["recordDetails"]["interests"] if i["type"] == "shareholding")
    assert sh["share"]["exact"] == 5.4


async def test_shared_owner_dedup_across_subjects(adapter):
    a = list(map_cac_nigeria(await adapter.fetch_by_lei(_LEI_A)))
    b = list(map_cac_nigeria(await adapter.fetch_by_lei(_LEI_B)))

    def owner_id(stmts):
        return next(
            s["recordId"] for s in stmts
            if s["recordType"] == "entity"
            and s["recordDetails"]["name"] == "Shared Holdings Ltd"
        )

    assert owner_id(a) == owner_id(b)


async def test_hit_builder_asserts_rc_not_lei(adapter):
    b = await adapter.fetch_by_lei(_LEI_A)
    hit = _bh_cac_nigeria(b, _ctx(_LEI_A, "ALPHA PLC"))
    assert hit.source_id == "cac_nigeria"
    assert hit.identifiers == {"ng_cac_rc": "111111"}
    assert "lei" not in hit.identifiers  # corroboration rule
    assert hit.is_stub is False
    # Subtitle counts PSC filings (register rows), not persons/owners: declared
    # parties may be companies or be listed by control rather than ownership.
    assert "PSC filing" in hit.summary
    assert "with significant control" not in hit.summary


async def test_build_result_hit_gates_on_record(adapter):
    b = await adapter.fetch_by_lei(_LEI_A)
    assert _build_result_hit("cac_nigeria", b, _ctx(_LEI_A, "ALPHA PLC")) is not None
    assert _build_result_hit("cac_nigeria", None, _ctx(_LEI_MISS, "x")) is None


async def test_source_block_is_official_register(adapter):
    stmts = list(map_cac_nigeria(await adapter.fetch_by_lei(_LEI_A)))
    src = stmts[0]["source"]
    assert src["type"] == ["officialRegister"]
    assert "Corporate Affairs Commission" in src["description"]


def test_registered_in_registry():
    assert REGISTRY.get("cac_nigeria") is not None


# ---------------------------------------------------------------------------
# Regression: the real committed index maps cleanly (catches bad data edits)
# ---------------------------------------------------------------------------


async def test_committed_index_maps_and_validates():
    """Run the shipped opencheck/data/cac_nigeria_psc.json through the mapper."""
    cac_nigeria._reset_index_for_tests()  # ignore the fixture; load the real file
    adapter = cac_nigeria.CacNigeriaAdapter()
    index = cac_nigeria._get_index()
    assert len(index) == 30, "expected 30 curated Nigerian entities"
    total_rel = 0
    for lei in index:
        bundle = await adapter.fetch_by_lei(lei)
        stmts = list(map_cac_nigeria(bundle))
        assert validate_shape(stmts) == [], f"{lei} produced invalid BODS"
        assert any(s["recordType"] == "entity" for s in stmts)
        total_rel += sum(1 for s in stmts if s["recordType"] == "relationship")
        # Hit builder must never assert the LEI (corroboration rule).
        hit = _bh_cac_nigeria(bundle, _ctx(lei, index[lei]["company"]))
        assert "lei" not in hit.identifiers
    assert total_rel >= 30
    cac_nigeria._reset_index_for_tests()


# ---------------------------------------------------------------------------
# Applicability — a register that cannot hold this company is not queried
# ---------------------------------------------------------------------------


def test_covers_lei_is_membership_in_the_committed_set(adapter):
    assert adapter.covers_lei(_LEI_A) is True
    assert adapter.covers_lei(_LEI_A.lower()) is True
    assert adapter.covers_lei("213800LH1BZH3DI6G760") is False  # BP
    assert adapter.covers_lei("") is False


def test_not_dispatched_for_a_company_the_set_cannot_hold():
    """BP is not in the Nigerian BO register example set, so it is not one of
    the sources the report says it queried.

    Raised from production: BP and Rosneft both listed CAC among the sources
    consulted, and it was counted in "N of N sources answered". Membership in
    the index is the same applicability test a jurisdiction code gives the
    RA-derived adapters for free.
    """
    ctx = _LookupCtx(
        lei="213800LH1BZH3DI6G760", legal_name="BP P.L.C.", jurisdiction="GB",
        registered_as="", derived={}, ocid=None, spglobal=None, qid=None,
    )
    pairs = _dispatch(ctx)
    dispatched = [sid for sid, _coro in pairs]
    for _sid, coro in pairs:
        coro.close()  # nothing awaits these; do not leak "never awaited"
    assert "cac_nigeria" not in dispatched


def test_dispatched_for_a_company_it_does_hold():
    ctx = _ctx(_LEI_A, "A NIGERIAN COMPANY PLC")
    pairs = _dispatch(ctx)
    dispatched = [sid for sid, _coro in pairs]
    for _sid, coro in pairs:
        coro.close()
    assert "cac_nigeria" in dispatched


def test_index_membership_check_fails_open():
    """An unreadable index is a fault to surface through the source-error
    path, not a reason to quietly drop the source."""

    class _Broken:
        def covers_lei(self, lei):
            raise OSError("index unreadable")

    assert _offline_index_covers(_Broken(), "X" * 20) is True
    # An adapter that does not declare the check is always applicable.
    assert _offline_index_covers(object(), "X" * 20) is True


# ---------------------------------------------------------------------------
# Phase 213 — the v1 API: filing history, unnamed owners, no personal data
# ---------------------------------------------------------------------------

_LEI_H = "5493000IBP32UQZ0KL24"

_BASE_ROW = {
    "owner_rc": None, "owner_jurisdiction": None, "nationality": None,
    "notified": "2022-01-25", "shares": True, "share_pct_direct": None,
    "share_pct_indirect": None, "voting": False, "voting_pct_direct": None,
    "voting_pct_indirect": None, "appoint_board": False,
    "sig_influence_company": False, "sig_influence_trust_firm": False,
}


def _row(**kw):
    return {**_BASE_ROW, **kw}


# Dangote Cement's shape: an owner filed three times and still current, two
# owners whose every filing is INACTIVE, plus NNPC's two blank-name 50% rows.
_HISTORY = {
    _LEI_H: {
        "company": "GAMMA PLC", "rc": "333333", "lei": _LEI_H,
        "lei_status": "ISSUED", "status": "ACTIVE",
        "pscs": [
            _row(psc_id=1, psc_status="INACTIVE", owner_name="Holdco Ltd",
                 owner_named=True, owner_kind="entity", share_pct_direct=90),
            _row(psc_id=2, psc_status="ACTIVE", owner_name="Holdco Ltd",
                 owner_named=True, owner_kind="entity", share_pct_direct=96.55,
                 notified="2023-05-07"),
            _row(psc_id=3, psc_status="INACTIVE", owner_name="Nominees Ltd",
                 owner_named=True, owner_kind="entity"),
            _row(psc_id=4, psc_status="CEASED", owner_name="Former Chair",
                 owner_named=True, owner_kind="person"),
            _row(psc_id=5, psc_status="ACTIVE", owner_name=None, owner_named=False,
                 owner_kind="entity", share_pct_direct=50),
            _row(psc_id=6, psc_status="ACTIVE", owner_name=None, owner_named=False,
                 owner_kind="entity", share_pct_indirect=50, shares=True),
            _row(psc_id=7, psc_status="ACTIVE", owner_name="Overfiled Ltd",
                 owner_named=True, owner_kind="entity", share_pct_direct=120),
        ],
    },
}


@pytest.fixture
def history_adapter(monkeypatch):
    monkeypatch.setattr(cac_nigeria, "_index", dict(_HISTORY))
    return cac_nigeria.CacNigeriaAdapter()


def _rels(stmts):
    by_id = {s["recordId"]: s for s in stmts}
    out = {}
    for s in stmts:
        if s["recordType"] != "relationship":
            continue
        party = by_id[s["recordDetails"]["interestedParty"]]
        name = party["recordDetails"].get("name") or party["recordDetails"]["names"][0]["fullName"]
        out.setdefault(name, []).append(s)
    return out, by_id


async def test_superseded_filings_of_a_current_owner_are_not_a_second_relationship(history_adapter):
    stmts = list(map_cac_nigeria(await history_adapter.fetch_by_lei(_LEI_H)))
    assert validate_shape(stmts) == []
    rels, _ = _rels(stmts)
    holdco = rels["Holdco Ltd"]
    assert len(holdco) == 1
    assert holdco[0]["recordStatus"] == "new"
    share = holdco[0]["recordDetails"]["interests"][0]
    # Built from the ACTIVE row only — the INACTIVE 90% is not merged in.
    assert share["share"]["exact"] == 96.55
    assert share["startDate"] == "2023-05-07"


async def test_an_owner_with_no_current_filing_is_closed_without_an_invented_date(history_adapter):
    stmts = list(map_cac_nigeria(await history_adapter.fetch_by_lei(_LEI_H)))
    rels, _ = _rels(stmts)
    for name in ("Nominees Ltd", "Former Chair"):
        (rel,) = rels[name]
        assert rel["recordStatus"] == "closed"
        assert all("endDate" not in i for i in rel["recordDetails"]["interests"])


async def test_blank_name_rows_are_kept_as_separate_unknown_entities(history_adapter):
    stmts = list(map_cac_nigeria(await history_adapter.fetch_by_lei(_LEI_H)))
    rels, by_id = _rels(stmts)
    unnamed = rels["Unnamed corporate owner"]
    # Two blank rows are two parties: nothing says they are one owner.
    assert len(unnamed) == 2
    parties = {by_id[r["recordDetails"]["interestedParty"]]["recordId"] for r in unnamed}
    assert len(parties) == 2
    for r in unnamed:
        party = by_id[r["recordDetails"]["interestedParty"]]
        # unknownEntity, never anonymousEntity — the register's API dropped the
        # name; the company withheld nothing, so no opaque-ownership signal.
        assert party["recordDetails"]["entityType"]["type"] == "unknownEntity"
        assert all(i["beneficialOwnershipOrControl"] is False
                   for i in r["recordDetails"]["interests"])
    shares = sorted(
        (i["directOrIndirect"], i["share"]["exact"])
        for r in unnamed for i in r["recordDetails"]["interests"]
    )
    assert shares == [("direct", 50), ("indirect", 50)]


async def test_direction_is_unknown_without_a_usable_percentage(history_adapter):
    stmts = list(map_cac_nigeria(await history_adapter.fetch_by_lei(_LEI_H)))
    rels, _ = _rels(stmts)
    (rel,) = rels["Overfiled Ltd"]
    (interest,) = rel["recordDetails"]["interests"]
    # 120% is not a share; the flag alone does not say direct or indirect.
    assert "share" not in interest
    assert interest["directOrIndirect"] == "unknown"


async def test_unnamed_owners_raise_no_opaque_ownership_signal(history_adapter):
    from opencheck.risk import assess_bundle

    bundle = await history_adapter.fetch_by_lei(_LEI_H)
    stmts = list(map_cac_nigeria(bundle))
    codes = {sig.code for sig in assess_bundle("cac_nigeria", bundle, stmts, hit_id=_LEI_H)}
    assert not any("OPAQUE" in c for c in codes)


async def test_hit_summary_counts_current_filings(history_adapter):
    b = await history_adapter.fetch_by_lei(_LEI_H)
    hit = _bh_cac_nigeria(b, _ctx(_LEI_H, "GAMMA PLC"))
    assert hit.summary.startswith("7 PSC filings · 4 current")


def test_raw_harvest_holds_no_personal_contact_or_identity_fields():
    """The register's /psc endpoint returns emails, phone numbers, full dates
    of birth and ID numbers. The harvester copies an allowlist; this pins that
    nothing outside it is committed."""
    import importlib.util
    import json
    from pathlib import Path

    backend = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "build_cac_nigeria_index", backend / "scripts" / "build_cac_nigeria_index.py"
    )
    build = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(build)
    _PSC_FIELDS = build._PSC_FIELDS

    raw = json.loads(
        (backend / "opencheck" / "data" / "cac_nigeria_raw.json").read_text(encoding="utf-8")
    )
    banned = {"email", "phoneNumber", "dateOfBirth", "identityNumber", "address",
              "city", "state", "lga", "occupation", "gender"}
    assert not banned & set(_PSC_FIELDS)
    for e in raw["entities"]:
        for p in e["pscs"]:
            assert set(p) <= set(_PSC_FIELDS), e["rc"]


async def test_committed_nnpc_is_wholly_held_by_two_unnamed_owners():
    """NNPC Ltd's register filing names neither of its two 50% holders.

    The August 2026 API named them (MOPI and MOFI); the v1 API does not. The
    stakes stay on the graph as unnamed owners rather than disappearing."""
    cac_nigeria._reset_index_for_tests()
    adapter = cac_nigeria.CacNigeriaAdapter()
    stmts = list(map_cac_nigeria(await adapter.fetch_by_lei("9845007375EBB04C6F49")))
    rels, _ = _rels(stmts)
    assert set(rels) == {"Unnamed corporate owner"}
    shares = sorted(
        i["share"]["exact"]
        for r in rels["Unnamed corporate owner"]
        for i in r["recordDetails"]["interests"]
        if i["type"] == "shareholding"
    )
    assert shares == [50, 50]
    cac_nigeria._reset_index_for_tests()


def _build_module():
    import importlib.util
    from pathlib import Path

    backend = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "build_cac_nigeria_index", backend / "scripts" / "build_cac_nigeria_index.py"
    )
    build = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(build)
    return build, backend


def test_browser_snippet_copies_the_same_allowlist_as_the_harvester():
    """The December 2026 refresh was read in a browser (the API refuses
    non-browser clients): the snippet must keep exactly the harvester's fields."""
    import json
    import re

    build, backend = _build_module()
    js = (backend / "scripts" / "cac_nigeria_browser_harvest.js").read_text(encoding="utf-8")
    psc = json.loads(re.search(r"const PSC = (\[.*?\]);", js).group(1))
    co = json.loads(re.search(r"const CO = (\[.*?\]);", js).group(1))
    assert tuple(psc) == build._PSC_FIELDS
    assert tuple(co) == build._COMPANY_FIELDS
    ids = json.loads(re.search(r"const IDS = (\{.*?\});", js).group(1))
    raw = json.loads(
        (backend / "opencheck" / "data" / "cac_nigeria_raw.json").read_text(encoding="utf-8")
    )
    assert ids == {e["rc"]: e["company"]["companyId"] for e in raw["entities"]}


def test_import_merges_browser_files_and_drops_fields_outside_the_allowlist(tmp_path):
    import json

    build, _ = _build_module()
    raw = {"harvested": "2026-09-16", "entities": [
        {"rc": "1", "lei": "X", "company": {"companyId": 10, "registrationDate": "01-01-2000"},
         "pscs": [{"id": 1, "surname": "OLD"}]},
        {"rc": "2", "lei": "Y", "company": {"companyId": 20, "registrationDate": None},
         "pscs": []},
    ]}
    raw_path = tmp_path / "raw.json"
    raw_path.write_text(json.dumps(raw))
    first = tmp_path / "a.json"
    first.write_text(json.dumps({"harvested": "2026-12-01", "companies": {
        "1": {"company": {"companyId": 10, "status": "INACTIVE", "registrationDate": None},
              "pscs": [{"id": 2, "surname": "NEW", "email": "x@example.org"}]},
    }}))
    with pytest.raises(RuntimeError, match="RC 2"):
        build.import_browser(raw_path, [str(first)], None)
    retry = tmp_path / "b.json"
    retry.write_text(json.dumps({"harvested": "2026-12-01", "companies": {
        "2": {"company": {"companyId": 20}, "pscs": []},
    }}))
    out = build.import_browser(raw_path, [str(first), str(retry)], None)
    one = out["entities"][0]
    assert one["company"]["status"] == "INACTIVE"
    assert one["company"]["registrationDate"] == "01-01-2000"
    assert one["pscs"][0]["surname"] == "NEW"
    assert "email" not in one["pscs"][0]
    assert out["harvested"] == "2026-12-01"
