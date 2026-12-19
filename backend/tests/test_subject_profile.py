"""The subject profile — what the registers say the company is (Phase 154).

Facts assembled from the subject's own entity statements only, the register
preferred, the worst register status winning, sources counted for
independence. Never a finding.
"""

from __future__ import annotations

import json
from typing import Any

from opencheck.bods import liveness
from opencheck.bods.mapper import SOURCE_NAMES
from opencheck.subject_profile import build_subject_profile, subject_statements

LEI = "21380068P1DRHMJ8KU70"


def _entity(
    source_id: str,
    sid: str,
    *,
    identifiers: list[dict[str, str]],
    details: str | None = None,
    legal_form_label: str | None = None,
    founding: str | None = None,
    address: str | None = None,
    address_type: str = "registered",
    status: str | None = None,
    since: str | None = None,
    jurisdiction: str = "GB",
) -> dict[str, Any]:
    rd: dict[str, Any] = {
        "isComponent": False,
        "entityType": {"type": "registeredEntity"},
        "name": "SHELL PLC",
        "identifiers": identifiers,
        "jurisdiction": {"code": jurisdiction, "name": "United Kingdom"},
    }
    if details:
        rd["entityType"]["details"] = details
    if legal_form_label:
        rd["legalFormLabel"] = legal_form_label
    if founding:
        rd["foundingDate"] = founding
    if address:
        rd["addresses"] = [
            {"type": address_type, "address": address, "country": {"code": "GB", "name": "United Kingdom"}}
        ]
    stmt = {
        "statementId": sid,
        "recordType": "entity",
        "recordDetails": rd,
        "source": {"description": SOURCE_NAMES[source_id]},
    }
    if status:
        liveness.apply_register_status(
            stmt, source_label=SOURCE_NAMES[source_id], liveness=status, since=since
        )
    return stmt


def _shell_bundle(ch_status: str = liveness.LIVE) -> list[dict[str, Any]]:
    gleif = _entity(
        "gleif", "s-gleif",
        identifiers=[{"scheme": "XI-LEI", "id": LEI}, {"scheme": "GB-COH", "id": "04366849"}],
        legal_form_label="Public Limited Company",
        founding="2002-02-05",
        address="Shell Centre, London, SE1 7NA, GB",
        status=liveness.LIVE,
    )
    ch = _entity(
        "companies_house", "s-ch",
        identifiers=[{"scheme": "GB-COH", "id": "04366849"}],
        details="Public limited company",
        founding="2002-02-05",
        address="Shell Centre, London, SE1 7NA, United Kingdom",
        status=ch_status,
        since="2026-01-31" if ch_status != liveness.LIVE else None,
    )
    oc = _entity(
        "opencorporates", "s-oc",
        identifiers=[{"scheme": "GB-COH", "id": "04366849"}],
        details="Public limited company",
        founding="2002",
        status=liveness.LIVE,
    )
    unrelated = _entity(
        "gleif", "sub-1",
        identifiers=[{"scheme": "XI-LEI", "id": "AAAA00000000000000A1"}],
        legal_form_label="Private Limited Company",
        founding="1999-01-01",
        jurisdiction="KY",
    )
    return [gleif, ch, oc, unrelated]


def test_subject_is_the_referent_group_holding_the_lei() -> None:
    ids = {s["statementId"] for s in subject_statements(LEI, _shell_bundle())}
    assert ids == {"s-gleif", "s-ch", "s-oc"}


def test_profile_prefers_the_register_and_lists_agreeing_sources() -> None:
    p = build_subject_profile(LEI, _shell_bundle())
    assert p is not None
    # Legal form: Companies House's wording wins; GLEIF's ELF label agrees
    # case-insensitively; OpenCorporates republishes Companies House.
    assert p["legal_form"]["value"] == "Public limited company"
    assert p["legal_form"]["sources"] == ["companies_house", "gleif", "opencorporates"]
    assert p["legal_form"]["independent_sources"] == 2
    assert p["legal_form"]["other_values"] == []
    # Founding: the most precise agreeing value is displayed; "2002" agrees.
    assert p["founding_date"]["value"] == "2002-02-05"
    assert p["founding_date"]["sources"] == ["companies_house", "gleif", "opencorporates"]
    # Address: the register's text, GLEIF agreeing after normalisation is
    # NOT claimed — "GB" and "United Kingdom" differ, and that is honest.
    assert p["registered_address"]["value"].startswith("Shell Centre")
    assert p["registered_address"]["country"] == "GB"
    assert "companies_house" in p["registered_address"]["sources"]
    assert p["jurisdiction"] == "GB"
    # The unrelated subsidiary never contaminates the profile.
    assert "1999" not in p["founding_date"]["value"]
    assert "sub-1" not in p["statement_ids"]


def test_register_status_names_the_register_when_all_agree() -> None:
    p = build_subject_profile(LEI, _shell_bundle())
    rs = p["register_status"]
    assert rs["liveness"] == "live"
    assert rs["source_id"] == "companies_house"
    assert rs["sources"] == ["companies_house", "gleif", "opencorporates"]
    assert rs["independent_sources"] == 2
    assert rs["other_values"] == []


def test_the_worst_register_status_wins_whoever_said_it() -> None:
    # A dissolved company with an ACTIVE LEI — the Phase 151 case.
    p = build_subject_profile(LEI, _shell_bundle(ch_status=liveness.TERMINAL))
    rs = p["register_status"]
    assert rs["liveness"] == "terminal"
    assert rs["source_id"] == "companies_house"
    assert rs["since"] == "2026-01-31"
    assert {o["source_id"] for o in rs["other_values"]} == {"gleif", "opencorporates"}
    # And GLEIF alone saying terminal still outranks a live register.
    bods = _shell_bundle()
    bods[0]["annotations"] = []
    liveness.apply_register_status(
        bods[0], source_label=SOURCE_NAMES["gleif"], liveness=liveness.PENDING
    )
    p = build_subject_profile(LEI, bods)
    assert p["register_status"]["liveness"] == "pending"
    assert p["register_status"]["source_id"] == "gleif"


def test_a_lone_gleif_statement_still_profiles() -> None:
    bods = _shell_bundle()[:1]
    p = build_subject_profile(LEI, bods)
    assert p is not None
    assert p["legal_form"]["value"] == "Public Limited Company"
    assert p["legal_form"]["sources"] == ["gleif"]
    assert p["register_status"]["source_id"] == "gleif"


def test_no_subject_statement_means_no_profile() -> None:
    assert build_subject_profile(LEI, []) is None
    assert build_subject_profile(LEI, _shell_bundle()[3:]) is None
    assert build_subject_profile("", _shell_bundle()) is None


def test_profile_carries_no_risk_vocabulary() -> None:
    import json

    p = build_subject_profile(LEI, _shell_bundle(ch_status=liveness.TERMINAL))
    text = json.dumps(p).lower()
    for word in ("risk", "suspicious", "flag", "warning"):
        assert word not in text


def test_a_procurement_summary_is_never_read_as_a_legal_form() -> None:
    """CHUBB EUROPEAN GROUP SE - UK BRANCH, 30 Nov 2026: the Find a Tender
    card's summary sentence appeared as a second legal form beside GLEIF's
    "Société européenne"."""
    from opencheck.bods.mappers.find_tender import map_find_tender_uk

    fts = list(map_find_tender_uk({
        "company_number": "04366849",
        "supplier": {
            "name": "SHELL PLC", "awards": 1, "buyers": 1,
            "first_date": "2026-03-09", "last_date": "2026-03-09",
        },
    }))
    assert fts[0]["recordDetails"]["entityType"]["details"].startswith("Supplier to UK")
    p = build_subject_profile(LEI, _shell_bundle() + fts)
    assert p is not None
    assert p["legal_form"]["value"] == "Public limited company"
    assert p["legal_form"]["other_values"] == []
    assert "find_tender_uk" not in p["legal_form"]["sources"]


def test_a_gleif_category_is_never_read_as_a_legal_form() -> None:
    """Savukosken kunta, 14 Dec 2026: the profile's legal form read
    "Resident government entity in GLEIF (local government)" — the details
    ``state_bodies`` writes from GLEIF's entity category — where GLEIF's own
    ELF label says "Kunta"."""
    from opencheck.bods.mapper import GLEIF_FUND_DETAILS
    from opencheck.bods.state_bodies import DETAILS_PREFIX

    for category in (f"{DETAILS_PREFIX} (local government)", GLEIF_FUND_DETAILS):
        gleif = _entity(
            "gleif", "s-gleif",
            identifiers=[{"scheme": "XI-LEI", "id": LEI}],
            details=category,
            legal_form_label="Kunta",
        )
        p = build_subject_profile(LEI, [gleif])
        assert p is not None
        assert p["legal_form"]["value"] == "Kunta"
        # No ELF label at all: the category is still not a legal form.
        bare = _entity("gleif", "s-gleif", identifiers=[{"scheme": "XI-LEI", "id": LEI}],
                       details=category)
        p = build_subject_profile(LEI, [bare])
        assert p is not None and p["legal_form"] is None


def test_a_registers_form_label_wins_over_its_details_sentence() -> None:
    """DISAN COLOMBIA S.A.S., 14 Dec 2026: RUES's details name the register
    and the matrícula; the profile shows the form alone (the fixture is
    another S.A.S. of the same shape)."""
    from pathlib import Path

    from opencheck.bods.mappers.colombia import map_rues_colombia

    rows = json.loads(
        (Path(__file__).parent / "fixtures" / "rues_colombia" / "matricula_759723.json")
        .read_text(encoding="utf-8")
    )
    rues = next(
        s for s in map_rues_colombia({
            "source_id": "rues_colombia", "key": "x", "is_stub": False,
            "matched_by": "matricula", "rows": rows,
        })
        if s["recordType"] == "entity"
    )
    assert "matrícula" in rues["recordDetails"]["entityType"]["details"]
    rues["recordDetails"]["identifiers"].append({"scheme": "XI-LEI", "id": LEI})
    gleif = _entity(
        "gleif", "s-gleif",
        identifiers=[{"scheme": "XI-LEI", "id": LEI}],
        legal_form_label="Sociedad por Acciones Simplificada",
        jurisdiction="CO",
    )
    p = build_subject_profile(LEI, [gleif, rues])
    assert p is not None
    assert p["legal_form"]["value"] == "Sociedades por acciones simplificadas (SAS)"
    assert "matrícula" not in json.dumps(p["legal_form"])


def test_activity_details_sources_are_registered_sources() -> None:
    from opencheck.sources import REGISTRY
    from opencheck.subject_profile import ACTIVITY_DETAILS_SOURCES

    assert ACTIVITY_DETAILS_SOURCES <= set(REGISTRY), (
        ACTIVITY_DETAILS_SOURCES - set(REGISTRY)
    )


# ---------------------------------------------------------------------
# Recently incorporated (AMLA draft Guidelines on risk factors, 23(t))
# ---------------------------------------------------------------------

from datetime import date  # noqa: E402

from opencheck.subject_profile import recently_incorporated  # noqa: E402


def test_recently_incorporated_counts_whole_months_before_the_run() -> None:
    run = date(2026, 12, 18)
    assert recently_incorporated("2026-07-21", run) == {"months": 4, "as_of": "2026-12-18"}
    assert recently_incorporated("2026-12-18", run) == {"months": 0, "as_of": "2026-12-18"}
    assert recently_incorporated("2025-12-19", run) == {"months": 11, "as_of": "2026-12-18"}


def test_a_year_or_more_says_nothing() -> None:
    run = date(2026, 12, 18)
    assert recently_incorporated("2025-12-18", run) is None
    assert recently_incorporated("2023-07-21", run) is None


def test_only_a_full_past_day_counts() -> None:
    run = date(2026, 12, 18)
    assert recently_incorporated("2026", run) is None
    assert recently_incorporated("2026-07", run) is None
    assert recently_incorporated("2027-01-02", run) is None
    assert recently_incorporated(None, run) is None


def test_the_profile_states_the_age_against_the_run_date() -> None:
    p = build_subject_profile(LEI, _shell_bundle(), as_of=date(2002, 6, 1))
    assert p is not None
    assert p["founding_date"]["value"] == "2002-02-05"
    assert p["recently_incorporated"] == {"months": 3, "as_of": "2002-06-01"}
    older = build_subject_profile(LEI, _shell_bundle(), as_of=date(2026, 12, 18))
    assert older is not None and older["recently_incorporated"] is None
