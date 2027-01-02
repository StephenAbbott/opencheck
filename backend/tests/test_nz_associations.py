"""Tests for the NZ director/shareholder associations enrichment.

Focus is the address-tiered matching in ``summarise_person`` (the heart of the
nominee / mass-directorship red flag), plus endpoint gating. No network.
"""

from __future__ import annotations

import pytest
from fastapi import HTTPException

from opencheck.config import get_settings
from opencheck.nz_associations import (
    _basis,
    _collect_role_holders,
    _extract_records,
    _role_search,
    _to_pct,
    assemble_associations,
    summarise_person,
)
from opencheck.routers.nz_associations import nz_associations

_SUBJECT = "1166320"

_RH = {
    "name": "John Doe",
    "paf_id": "580631",
    "address": "1 Queen St, Auckland, 1010",
    "roles_here": {"director"},
}


def _phys(paf=None, lines=None, postcode=None):
    a = {}
    if paf is not None:
        a["pafId"] = paf
    if lines is not None:
        a["addressLines"] = lines
    if postcode is not None:
        a["postCode"] = postcode
    return a


def _director_rec(company_number, name, *, phys, nzbn=None, resigned=None):
    rec = {
        "roleType": "Director", "status": "active",
        "associatedCompanyNumber": company_number, "associatedCompanyName": name,
        "physicalAddress": phys,
    }
    if nzbn:
        rec["associatedCompanyNzbn"] = nzbn
    if resigned:
        rec["resignationDate"] = resigned
    return rec


def _shareholder_rec(company_number, name, pct, *, phys, nzbn=None):
    return {
        "roleType": "IndividualShareholder", "status": "active",
        "physicalAddress": phys,
        "shareholdings": [{
            "associatedCompanyNumber": company_number, "associatedCompanyName": name,
            "associatedCompanyNzbn": nzbn, "sharePercentage": pct,
        }],
    }


def test_tiering_dedup_split_and_subject_exclusion():
    records = [
        # high — exact PAF match, director of ALPHA
        _director_rec("111", "ALPHA LTD", phys=_phys(paf="580631"), nzbn="9429000000111"),
        # high — exact PAF match, shareholder of BETA
        _shareholder_rec("222", "BETA LTD", 50, phys=_phys(paf="580631"), nzbn="9429000000222"),
        # medium — same address lines, no PAF, director of GAMMA
        _director_rec("444", "GAMMA LTD",
                      phys=_phys(lines=["1 Queen St", "Auckland"], postcode="1010")),
        # low — different PAF + address → name-only, but still counted
        _director_rec("333", "DELTA LTD", phys=_phys(paf="999", lines=["99 Other Rd"])),
        # the subject company itself → excluded
        _director_rec(_SUBJECT, "SUBJECT LTD", phys=_phys(paf="580631")),
    ]
    p = summarise_person(_RH, records, _SUBJECT)

    # Every name match counts now (incl. the name-only DELTA), minus the subject.
    assert p["other_company_count"] == 4            # 111, 222, 444, 333
    assert p["high_confidence_count"] == 2          # 111, 222
    assert p["address_match_count"] == 3            # 111, 222 (high) + 444 (medium)
    assert p["name_only_count"] == 1               # 333
    assert p["as_director"] == 3                    # 111, 444, 333
    assert p["as_shareholder"] == 1                # 222

    nums = {c["number"] for c in p["companies"]}
    assert nums == {"111", "222", "444", "333"}
    assert _SUBJECT not in nums
    gamma = next(c for c in p["companies"] if c["number"] == "444")
    assert gamma["confidence"] == "medium"
    assert gamma["basis"] == "Overlapping address"
    delta = next(c for c in p["companies"] if c["number"] == "333")
    assert delta["confidence"] == "low"
    # Address-matched companies sort ahead of name-only.
    assert p["companies"][-1]["number"] == "333"


def test_ceased_directorship_is_skipped():
    records = [
        _director_rec("555", "OLD CO", phys=_phys(paf="580631"), resigned="2015-01-01"),
    ]
    p = summarise_person(_RH, records, _SUBJECT)
    assert p["other_company_count"] == 0


def test_no_subject_address_means_name_only_is_counted():
    rh = {"name": "Common Name", "paf_id": None, "address": None, "roles_here": {"director"}}
    records = [_director_rec("777", "SOME LTD", phys=_phys(paf="580631"))]
    p = summarise_person(rh, records, _SUBJECT)
    # No subject address to corroborate against → counts as a name-only match
    # (shown, clearly labelled) rather than being dropped.
    assert p["other_company_count"] == 1
    assert p["name_only_count"] == 1
    assert p["address_match_count"] == 0
    assert p["companies"][0]["confidence"] == "low"


def test_prolific_name_surfaces_total_records():
    records = [_director_rec("111", "ALPHA LTD", phys=_phys(paf="580631"))]
    p = summarise_person(_RH, records, _SUBJECT, total_records=200)
    assert p["total_records_under_name"] == 200
    assert p["truncated"] is True  # 200 records exist, only 1 fetched/tiered here


def test_career_director_with_differing_addresses_surfaces_as_name_only():
    # Regression: a career director files a different address on each board, so
    # nothing corroborates by PAF/address. Previously every match was hidden
    # ("weaker, not counted") leaving the panel empty; now they surface as
    # name-only matches that are clearly labelled.
    records = [
        _director_rec("201", "BOARD ONE LTD", phys=_phys(paf="111", lines=["1 First St"])),
        _director_rec("202", "BOARD TWO LTD", phys=_phys(paf="222", lines=["2 Second St"])),
        _shareholder_rec("203", "BOARD THREE LTD", 10, phys=_phys(paf="333")),
    ]
    p = summarise_person(_RH, records, _SUBJECT)  # _RH has paf 580631 / Queen St
    assert p["other_company_count"] == 3
    assert p["address_match_count"] == 0
    assert p["name_only_count"] == 3
    assert all(c["confidence"] == "low" for c in p["companies"])


def test_company_role_merges_director_and_shareholder():
    records = [
        _director_rec("888", "DUAL LTD", phys=_phys(paf="580631")),
        _shareholder_rec("888", "DUAL LTD", 100, phys=_phys(paf="580631")),
    ]
    p = summarise_person(_RH, records, _SUBJECT)
    assert p["other_company_count"] == 1
    dual = p["companies"][0]
    assert set(dual["roles"]) == {"director", "shareholder"}


# ---------------------------------------------------------------------------
# Role Search request shaping — the required role-type param + recommended name
# order. These were the cause of zero associations: role-type is mandatory and
# was missing, and first-name-first names match less of the register.
# ---------------------------------------------------------------------------


class _CaptureResponse:
    is_success = True
    status_code = 200

    def __init__(self, payload):
        self._payload = payload

    def json(self):
        return self._payload


class _CaptureClient:
    """Async client stand-in that records the URLs it is asked to GET."""

    def __init__(self):
        self.urls: list[str] = []

    async def get(self, url, headers=None):  # noqa: ANN001
        self.urls.append(url)
        return _CaptureResponse({"totalResults": 0, "roles": []})


async def test_role_search_sends_required_role_type_and_name():
    client = _CaptureClient()
    await _role_search(client, "KRAMER Holly Suzanna", key="k")
    assert client.urls, "expected at least one request"
    first = client.urls[0]
    # role-type is required by the API; omitting it returned nothing.
    assert "role-type=ALL" in first
    assert "registered-only=true" in first
    # Name is URL-encoded into the query.
    assert "KRAMER" in first and "Holly" in first


def test_collect_role_holders_uses_surname_first_search_name():
    bundle = {
        "roles": [
            {"kind": "person", "name": "Holly Suzanna Kramer",
             "search_name": "Kramer Holly Suzanna", "paf_id": "1", "address": "x"},
        ],
        "shareholders": [
            # Organisation shareholder — no search_name → falls back to display name.
            {"kind": "entity", "name": "BIG HOLDINGS LTD", "paf_id": None, "address": None},
        ],
    }
    holders = _collect_role_holders(bundle)
    person = next(h for h in holders if h["name"] == "Holly Suzanna Kramer")
    assert person["search_name"] == "Kramer Holly Suzanna"
    org = next(h for h in holders if h["name"] == "BIG HOLDINGS LTD")
    assert org["search_name"] == "BIG HOLDINGS LTD"  # fallback


# ---------------------------------------------------------------------------
# Response-shape robustness — the live API shape isn't pinned by a schema, so
# parsing must be tolerant and must never raise (panel-only → no 500s).
# ---------------------------------------------------------------------------


def test_extract_records_tolerates_alternate_keys_and_fallback():
    assert _extract_records({"roles": [{"a": 1}]}) == [{"a": 1}]
    # Alternate array key the API might use instead of "roles".
    assert _extract_records({"items": [{"b": 2}]}) == [{"b": 2}]
    # Unknown key → fall back to the first list-of-dicts value.
    assert _extract_records({"weird": [{"c": 3}]}) == [{"c": 3}]
    # Nothing usable → empty, not an error.
    assert _extract_records({"totalResults": 0}) == []
    assert _extract_records("not a dict") == []


def test_to_pct_coerces_any_shape():
    assert _to_pct(50) == 50.0
    assert _to_pct(50.5) == 50.5
    assert _to_pct("50") == 50.0
    assert _to_pct("50.0") == 50.0
    assert _to_pct("50%") == 50.0
    assert _to_pct(None) is None
    assert _to_pct("n/a") is None
    assert _to_pct(True) is None  # don't treat bool as a number


def test_summarise_person_never_raises_on_malformed_records():
    # physicalAddress as a list, shareholdings as a dict, percentage as junk —
    # exactly the kind of unexpected shape that previously 500'd.
    records = [
        {"roleType": "Director", "associatedCompanyNumber": "900",
         "physicalAddress": ["unexpected", "list"]},
        {"roleType": "Shareholder", "shareholdings": {"not": "a list"}},
        {"roleType": "Shareholder", "shareholdings": [
            {"associatedCompanyNumber": "901", "sharePercentage": "33%"}]},
        "a bare string that is not a dict",  # type: ignore[list-item]
    ]
    p = summarise_person(_RH, [r for r in records if isinstance(r, dict)], _SUBJECT)
    # 900 (director) + 901 (shareholder) survive; the malformed ones are skipped.
    nums = {c["number"] for c in p["companies"]}
    assert nums == {"900", "901"}
    sh = next(c for c in p["companies"] if c["number"] == "901")
    assert sh["share_percentage"] == 33.0  # "33%" coerced


def test_official_swagger_example_record_parses():
    # The exact RoleInEntity example from the v3 OpenAPI definition, with numeric
    # values returned as bare integers (as the live API does) even though the
    # schema types them as strings — this is what previously 500'd. Director +
    # shareholder of the SAME company → one merged company with both roles.
    rec = {
        "middleName": "Martin", "lastName": "SMITH", "firstName": "John",
        "appointmentDate": "2013-04-03",
        "associatedCompanyNumber": 1884264,            # int, not string
        "associatedCompanyNzbn": 123456789012,
        "associatedCompanyStatusCode": 80,
        "status": "active",                             # active (no resignation)
        "associatedCompanyName": "TIMARU BUS SERVICES LIMITED",
        "roleType": "Director",
        "physicalAddress": {
            "addressLines": ["1 Queen St"], "postCode": 1025,
            "countryCode": "NZ", "pafId": 580631,       # int, matches _RH paf
        },
        "shareholdings": [{
            "associatedCompanyNumber": 1884264, "associatedCompanyNzbn": 123456789012,
            "jointlyHeld": False, "sharePercentage": 100,
            "associatedCompanyName": "TIMARU BUS SERVICES LIMITED",
            "associatedCompanyStatusCode": 80, "numberOfShares": 150,
        }],
    }
    p = summarise_person(_RH, [rec], subject_number="999")
    assert p["other_company_count"] == 1
    co = p["companies"][0]
    assert co["number"] == "1884264"
    assert set(co["roles"]) == {"director", "shareholder"}
    assert co["share_percentage"] == 100.0
    assert co["confidence"] == "high"   # pafId 580631 matches the subject holder


# ---------------------------------------------------------------------------
# Gating + endpoint
# ---------------------------------------------------------------------------

async def test_assemble_unavailable_without_key(monkeypatch):
    monkeypatch.delenv("NZBN_ROLE_SEARCH_API_KEY", raising=False)
    monkeypatch.delenv("OPENCHECK_ALLOW_LIVE", raising=False)
    get_settings.cache_clear()
    res = await assemble_associations("1166320")
    get_settings.cache_clear()
    assert res["available"] is False
    assert res["people"] == []


async def test_endpoint_rejects_bad_number():
    with pytest.raises(HTTPException) as exc:
        await nz_associations(request=None, response=None, company_number="not-a-number")
    assert exc.value.status_code == 400


async def test_endpoint_accepts_13_digit_nzbn(monkeypatch):
    # Some NZ entities carry the 13-digit NZBN in GLEIF registeredAs (e.g. ADT
    # Security 9429040916057) — must not 400.
    monkeypatch.delenv("NZBN_ROLE_SEARCH_API_KEY", raising=False)
    monkeypatch.delenv("OPENCHECK_ALLOW_LIVE", raising=False)
    get_settings.cache_clear()
    res = await nz_associations(request=None, response=None, company_number="9429040916057")
    get_settings.cache_clear()
    assert res["company_number"] == "9429040916057"  # accepted, not rejected


# ---------------------------------------------------------------------------
# Companies (Address Information) Amendment Act 2025 (Phase 271)
#
# From 18 Nov 2026 a director may publish an *alternative* physical address on
# the public register instead of their residential one. The tiers are
# unchanged — the panel's counts and ordering keep their meaning — but a
# shared alternative address must not be *described* as a shared residence:
# an alternative address is typically the office of the accountant or agent
# who provides it, shared by every one of their clients.
#
# Note the asymmetry these pin down: only the NZBN side carries an
# ``addressType``. The Role Search ``physicalAddress`` has no such field
# (checked live against entity-roles v3 on 1 Oct 2026), so the wording is
# graded on what the *subject* filed.
# ---------------------------------------------------------------------------

_RH_ALT = {**_RH, "address_type": "ALTERNATIVE"}
_RH_PHYS = {**_RH, "address_type": "PHYSICAL"}


def test_alternative_address_is_not_described_as_a_shared_residence():
    records = [_director_rec("111", "ALPHA LTD", phys=_phys(paf="580631"))]
    p = summarise_person(_RH_ALT, records, _SUBJECT)
    alpha = p["companies"][0]
    # A shared pafId on an alternative address is at most medium (Stephen,
    # 27 Oct 2026): it corroborates a service provider, not an identity. It
    # still counts as address-matched.
    assert alpha["confidence"] == "medium"
    assert p["high_confidence_count"] == 0
    assert p["address_match_count"] == 1
    # The basis does not claim a shared registered address.
    assert alpha["basis"] == "Same alternative address — may be a shared service address"
    assert "registered" not in alpha["basis"].lower()


def test_alternative_address_relabels_an_overlapping_match_too():
    records = [_director_rec("444", "GAMMA LTD",
                             phys=_phys(lines=["1 Queen St", "Auckland"], postcode="1010"))]
    p = summarise_person(_RH_ALT, records, _SUBJECT)
    gamma = p["companies"][0]
    assert gamma["confidence"] == "medium"
    assert gamma["basis"] == "Overlapping alternative address"


def test_alternative_address_leaves_a_name_only_match_alone():
    """A name-only match makes no address claim, so there is nothing to soften."""
    records = [_director_rec("333", "DELTA LTD", phys=_phys(paf="999", lines=["99 Other Rd"]))]
    p = summarise_person(_RH_ALT, records, _SUBJECT)
    assert p["companies"][0]["confidence"] == "low"
    assert p["companies"][0]["basis"] == "Same name — may differ"


def test_residential_and_untyped_subjects_keep_the_original_wording():
    """Pre-Act (untyped) and PHYSICAL subjects are unaffected — this change is
    inert until MBIE starts returning ALTERNATIVE on 18 Nov 2026."""
    records = [_director_rec("111", "ALPHA LTD", phys=_phys(paf="580631"))]
    for rh in (_RH, _RH_PHYS):
        p = summarise_person(rh, records, _SUBJECT)
        assert p["companies"][0]["basis"] == "Same registered address"


def test_basis_helper_is_case_insensitive_and_tolerant():
    assert _basis("high", "alternative").startswith("Same alternative")
    assert _basis("high", " ALTERNATIVE ").startswith("Same alternative")
    assert _basis("high", None) == "Same registered address"
    assert _basis("high", "PHYSICAL") == "Same registered address"
    assert _basis("low", "ALTERNATIVE") == "Same name — may differ"


def test_collect_role_holders_carries_the_address_type():
    bundle = {
        "roles": [
            {"kind": "person", "name": "Kimberley Hetherington",
             "search_name": "Hetherington Kimberley", "paf_id": "1",
             "address": "Level 2, 100 Devon St", "address_type": "ALTERNATIVE"},
        ],
        "shareholders": [
            {"kind": "person", "name": "Scott Hetherington",
             "search_name": "Hetherington Scott", "paf_id": "2",
             "address": "19 Manakohi St", "address_type": None},
        ],
    }
    holders = _collect_role_holders(bundle)
    kim = next(h for h in holders if h["name"] == "Kimberley Hetherington")
    assert kim["address_type"] == "ALTERNATIVE"
    scott = next(h for h in holders if h["name"] == "Scott Hetherington")
    assert scott["address_type"] is None


def test_address_type_is_backfilled_when_a_name_holds_two_roles():
    """A person who is both director and shareholder is merged into one holder;
    an address type on either filing must survive the merge."""
    bundle = {
        "roles": [
            {"kind": "person", "name": "Jane Smith", "search_name": "Smith Jane",
             "paf_id": None, "address": None, "address_type": None},
        ],
        "shareholders": [
            {"kind": "person", "name": "Jane Smith", "search_name": "Smith Jane",
             "paf_id": "7", "address": "Level 2, 100 Devon St",
             "address_type": "ALTERNATIVE"},
        ],
    }
    holders = _collect_role_holders(bundle)
    assert len(holders) == 1
    assert holders[0]["address_type"] == "ALTERNATIVE"
    assert holders[0]["roles_here"] == {"director", "shareholder"}


# ---------------------------------------------------------------------------
# One person at a time — the BackgroundCheck card (NZ associations transfer)
#
# The card asks about one director or shareholder, by the name the NZ filing
# gives. The name must be a role holder of the company: the filing supplies
# the address the matches are graded against, and it keeps the endpoint from
# becoming a free name search.
# ---------------------------------------------------------------------------

from opencheck import nz_associations as _nza  # noqa: E402
from opencheck.routers.nz_associations import nz_person_associations  # noqa: E402

_BUNDLE = {
    "nz_company_number": _SUBJECT,
    "company": {"name": "MERIDIAN ENERGY LIMITED"},
    "roles": [{"name": "John Doe", "search_name": "Doe John", "paf_id": "580631",
               "address": "1 Queen St, Auckland, 1010", "address_type": "PHYSICAL"}],
    "shareholders": [{"name": "Jane Roe", "paf_id": None, "address": None}],
}


class _MemCache:
    def __init__(self):
        self.store = {}

    def get_payload(self, key, *a, **k):
        return (self.store[key], None) if key in self.store else None

    def put(self, key, value, *a, **k):
        self.store[key] = value


@pytest.fixture
def live_nz(monkeypatch):
    monkeypatch.setenv("NZBN_ROLE_SEARCH_API_KEY", "k")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "1")
    get_settings.cache_clear()
    cache = _MemCache()
    monkeypatch.setattr(_nza, "_cache", cache)

    async def fake_fetch(number, legal_name=""):
        return _BUNDLE

    monkeypatch.setattr(_nza.REGISTRY["nz_companies"], "fetch_with_addresses", fake_fetch)
    searched: list[str] = []

    async def fake_search(client, name, key):
        searched.append(name)
        return [_director_rec("111", "ALPHA LTD", phys=_phys(paf="580631")),
                _director_rec(_SUBJECT, "MERIDIAN ENERGY LIMITED", phys=_phys(paf="580631"))], 2

    monkeypatch.setattr(_nza, "_role_search", fake_search)
    yield cache, searched
    get_settings.cache_clear()


async def test_person_view_searches_one_holder_and_grades_by_their_filing(live_nz):
    cache, searched = live_nz
    res = await _nza.person_associations(_SUBJECT, "John Doe")
    assert res["available"] is True
    assert searched == ["Doe John"]          # the filing's search order, one call
    p = res["person"]
    assert p["role_here"] == ["director"]
    assert [c["number"] for c in p["companies"]] == ["111"]   # subject excluded
    assert p["companies"][0]["confidence"] == "high"          # graded on the filing's PAF
    # Cached: a second ask makes no call.
    await _nza.person_associations(_SUBJECT, "DOE, John")
    assert searched == ["Doe John"]


async def test_person_view_refuses_a_name_not_on_the_company(live_nz):
    _, searched = live_nz
    res = await _nza.person_associations(_SUBJECT, "Somebody Else")
    assert res["available"] is False
    assert "not a director or shareholder" in res["reason"]
    assert res["person"] is None
    assert searched == []


async def test_person_view_reads_a_cached_company_view_without_a_call(live_nz):
    cache, searched = live_nz
    cache.store[f"nz_associations/v2/{_SUBJECT}"] = {
        "company_number": _SUBJECT, "available": True, "subject_name": "M",
        "people": [{"name": "Jane Roe", "other_company_count": 0, "companies": []}],
    }
    res = await _nza.person_associations(_SUBJECT, "jane roe")
    assert res["available"] is True and res["person"]["name"] == "Jane Roe"
    assert searched == []


async def test_person_view_unavailable_without_key(monkeypatch):
    monkeypatch.delenv("NZBN_ROLE_SEARCH_API_KEY", raising=False)
    monkeypatch.delenv("OPENCHECK_ALLOW_LIVE", raising=False)
    get_settings.cache_clear()
    res = await nz_person_associations(
        request=None, response=None, company_number=_SUBJECT, name="John Doe")
    get_settings.cache_clear()
    assert res["available"] is False and res["person"] is None


async def test_person_endpoint_rejects_bad_number():
    with pytest.raises(HTTPException) as exc:
        await nz_person_associations(
            request=None, response=None, company_number="x1", name="John Doe")
    assert exc.value.status_code == 400


# ---------------------------------------------------------------------------
# A pafId is not guaranteed on any register address (MBIE, 15 Oct 2026: an
# approved alternative address is keyed in by hand and has none until an
# authority holder re-enters it with the address lookup). When either side
# lacks one, the grading falls back to the address text.
# ---------------------------------------------------------------------------

def test_subject_without_paf_falls_back_to_address_text():
    rh = {**_RH, "paf_id": None}
    rec = _director_rec("111", "ALPHA LTD",
                        phys=_phys(paf="580631", lines=["1 Queen St", "Auckland"], postcode="1010"))
    c = summarise_person(rh, [rec], _SUBJECT)["companies"][0]
    assert c["confidence"] == "medium" and c["basis"] == "Overlapping address"


def test_record_without_paf_falls_back_to_address_text():
    rec = _director_rec("111", "ALPHA LTD",
                        phys=_phys(lines=["1 Queen St", "Auckland"], postcode="1010"))
    c = summarise_person(_RH, [rec], _SUBJECT)["companies"][0]
    assert c["confidence"] == "medium" and c["basis"] == "Overlapping address"


def test_paf_on_one_side_and_a_different_address_on_the_other_is_name_only():
    rh = {**_RH, "paf_id": None}
    rec = _director_rec("111", "ALPHA LTD", phys=_phys(paf="580631", lines=["99 Other Rd"]))
    assert summarise_person(rh, [rec], _SUBJECT)["companies"][0]["confidence"] == "low"
