"""Tax and VAT numbers never merge two records (the VAT-group ticket, 3 Dec 2026).

A VAT group files one number for every member: AS LHV Pank and AS LHV Finance
both file ``EE-KMKR`` EE100530247, and on the Estonia release the
scheme-scoped merge key chained sixteen LHV and Everaus companies into one
referent group. Stephen chose option 1 on the Notion ticket "Stop shared VAT
group numbers merging unrelated companies": tax, VAT and classification
numbers stay on the statement and give no merge key. The backend's
jurisdiction bridge now excludes the same non-register schemes the frontend
always did.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from opencheck import reconcile
from opencheck.consistency import referent_groups
from opencheck.cross_check import _statement_identifier_keys
from opencheck.reconcile import _identifier_keys, gives_no_merge_key

FRONTEND_RECONCILE = Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib" / "reconcile.ts"


def _entity(sid: str, name: str, idents: list[dict], jur: str = "EE") -> dict:
    return {
        "statementId": sid,
        "recordId": sid,
        "recordType": "entity",
        "recordDetails": {
            "entityType": {"type": "registeredEntity"},
            "name": name,
            "jurisdiction": {"code": jur, "name": jur},
            "identifiers": idents,
        },
    }


def _lhv() -> list[dict]:
    """Three members of one Estonian VAT group: one KMKR number, three
    registry codes."""
    return [
        _entity("lhv-pank", "AS LHV Pank", [
            {"id": "10539549", "scheme": "EE-ARIREGISTER"},
            {"id": "EE100530247", "scheme": "EE-KMKR"},
        ]),
        _entity("lhv-finance", "AS LHV Finance", [
            {"id": "12280528", "scheme": "EE-ARIREGISTER"},
            {"id": "EE100530247", "scheme": "EE-KMKR"},
        ]),
        _entity("lhv-group", "AS LHV Group", [
            {"id": "11098261", "scheme": "EE-ARIREGISTER"},
            {"id": "EE100530247", "scheme": "EE-KMKR"},
        ]),
    ]


def test_a_shared_vat_group_number_merges_nothing() -> None:
    assert referent_groups(_lhv()) == []


def test_the_vat_number_stays_on_the_statement() -> None:
    stmts = _lhv()
    referent_groups(stmts)
    schemes = {i["scheme"] for i in stmts[0]["recordDetails"]["identifiers"]}
    assert "EE-KMKR" in schemes


def test_register_numbers_still_merge_beside_a_vat_number() -> None:
    a = _entity("a", "AS LHV Pank", [
        {"id": "10539549", "scheme": "EE-ARIREGISTER"},
        {"id": "EE100530247", "scheme": "EE-KMKR"},
    ])
    b = _entity("b", "AS LHV Pank", [{"id": "10539549", "scheme": "RA000181"}])
    groups = referent_groups([a, b])
    assert [sorted(s["statementId"] for s in g) for g in groups] == [["a", "b"]]


@pytest.mark.parametrize(
    "scheme, value",
    [
        ("EE-KMKR", "EE100530247"),
        ("XI-VAT", "BE0202239951"),
        ("AT-UID", "ATU12345678"),
        ("PL-NIP", "5260250995"),
        ("CZ-DIC", "CZ00177041"),
        ("HR-OIB", "12345678901"),
        ("CA-BN", "123456789"),
        ("US-EIN", "123456789"),
        ("FI-TOL", "62010"),
        ("NACE2", "6419"),
    ],
)
def test_tax_vat_and_industry_schemes_give_no_merge_key(scheme: str, value: str) -> None:
    stmt = _entity("x", "X", [{"id": value, "scheme": scheme}], jur=scheme[:2] if "-" in scheme else "IE")
    assert gives_no_merge_key(scheme)
    assert _identifier_keys(stmt) == set()


@pytest.mark.parametrize(
    "scheme",
    # Register keys that are also tax numbers, and per-filer ids: these merge.
    ["PE-RUC", "CL-RUT", "AR-CUIT", "RO-CUI", "RU-INN", "US-SEC-CIK", "ISIN",
     "EE-ARIREGISTER", "NZ-NZBN", "GB-COH", "BN-ROC", ""],
)
def test_register_and_filer_schemes_still_give_a_key(scheme: str) -> None:
    assert not gives_no_merge_key(scheme)


@pytest.mark.parametrize("scheme", ["PL-NIP", "AT-UID", "EE-KMKR", "US-SEC-CIK", "CZ-DIC"])
def test_no_non_register_scheme_joins_the_jurisdiction_bridge(scheme: str) -> None:
    """Until this ticket the backend bridged every ``<JUR>-`` scheme whose name
    lacked "VAT", so a PL-NIP equal to another company's KRS number merged the
    two in the backend and not on the page."""
    jur = scheme[:2]
    stmt = _entity("x", "X", [{"id": "0000123456", "scheme": scheme}], jur=jur)
    assert not any(k.startswith("JUR:") for k in _identifier_keys(stmt))


def test_a_tax_number_cannot_equal_another_companys_register_number() -> None:
    tax = _entity("tax", "Spółka A", [{"id": "0000123456", "scheme": "PL-NIP"}], jur="PL")
    reg = _entity("reg", "Spółka B", [{"id": "0000123456", "scheme": "PL-KRS"}], jur="PL")
    assert referent_groups([tax, reg]) == []


def test_a_vat_number_never_ties_a_party_to_a_screening_record() -> None:
    """``cross_check.identifier_match`` keeps a hit on a shared identifier
    alone: a VAT group sibling's number must not be one."""
    stmt = _entity("x", "AS LHV Finance", [
        {"id": "12280528", "scheme": "EE-ARIREGISTER"},
        {"id": "EE100530247", "scheme": "EE-KMKR"},
    ])
    assert _statement_identifier_keys(stmt) == {"12280528"}


def _ts_set(name: str) -> set[str]:
    text = FRONTEND_RECONCILE.read_text(encoding="utf-8")
    block = re.search(rf"{name} = new Set\(\[(.*?)\]\)", text, re.S).group(1)
    return set(re.findall(r'"([A-Z0-9]+)"', block))


def test_no_merge_segments_match_the_frontend() -> None:
    assert _ts_set("NO_MERGE_SEGMENTS") == set(reconcile.NO_MERGE_SEGMENTS)


def test_non_register_segments_match_the_frontend() -> None:
    assert _ts_set("NON_REGISTER_SEGMENTS") == set(reconcile.NON_REGISTER_SEGMENTS)


def test_no_merge_is_a_subset_of_non_register() -> None:
    assert reconcile.NO_MERGE_SEGMENTS <= reconcile.NON_REGISTER_SEGMENTS
