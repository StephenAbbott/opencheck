"""A party several sources describe is shown under an official register's name.

Persia International Bank (213800HTIY6D1KMBG757): Companies House files its
50–75% owner as "Bank Mellat", and OpenSanctions' record of the same bank was
met first, so the row credited to Companies House was named in Hebrew.
"""

from __future__ import annotations

import pytest

from opencheck import integrated_ownership as io
from opencheck import owners, sanctions_ownership

AS_OF = "2026-12-23"
HEBREW = "בנק מלת"
_SOURCES = {
    "companies_house": ("officialRegister", "UK Companies House"),
    "opensanctions": ("thirdParty", "OpenSanctions"),
}


def _source(sid: str) -> dict:
    kind, label = _SOURCES[sid]
    return {"type": [kind], "description": label, "opencheckSourceId": sid}


def _entity(sid: str, name: str, source: str, number: str, country: str) -> dict:
    return {
        "statementId": sid, "recordId": sid, "recordType": "entity",
        "source": _source(source),
        "recordDetails": {
            "entityType": {"type": "registeredEntity"}, "name": name,
            "jurisdiction": {"code": country, "name": country},
            "identifiers": [{"scheme": f"REG-{country}", "id": number}],
        },
    }


BODS = [
    _entity("bank", "PERSIA INTERNATIONAL BANK PLC", "companies_house", "04218020", "GB"),
    _entity("os-mellat", HEBREW, "opensanctions", "38077", "IR"),
    _entity("ch-mellat", "Bank Mellat", "companies_house", "38077", "IR"),
    {
        "statementId": "rel", "recordId": "rel", "recordType": "relationship",
        "source": _source("companies_house"),
        "recordDetails": {
            "subject": "bank", "interestedParty": "ch-mellat",
            "interests": [{
                "type": "shareholding", "directOrIndirect": "direct",
                "share": {"minimum": 50, "maximum": 75},
            }],
        },
    },
]


@pytest.mark.parametrize("bods", [BODS, BODS[::-1]], ids=["os-first", "register-first"])
def test_the_register_names_the_party_whatever_the_order(bods) -> None:
    canon = io.lookup_canon(bods)
    assert canon.get("os-mellat", "os-mellat") == canon.get("ch-mellat", "ch-mellat")
    [holder] = io.compute(bods, ["bank"], AS_OF, canon)["holders"]
    assert holder["name"] == "Bank Mellat"


def test_with_no_official_name_the_first_name_met_stands() -> None:
    names = io.canonical_names(BODS[:2], lambda x: x)
    assert names == {"bank": "PERSIA INTERNATIONAL BANK PLC", "os-mellat": HEBREW}


def test_the_ownership_map_and_the_50_percent_test_use_it() -> None:
    net = owners.Network(
        bods=BODS, subject_ids=["bank"],
        payload=io.compute(BODS, ["bank"], AS_OF, io.lookup_canon(BODS)),
        expanded=set(), refused={}, hops=0, capped=False, depth_reached=1,
    )
    answer, svg = owners.ownership_map(
        lei=None, legal_name="PERSIA INTERNATIONAL BANK PLC", net=net, as_of=AS_OF
    )
    assert "Bank Mellat" in str(answer) and HEBREW not in str(answer)
    assert svg and "Bank Mellat" in svg and HEBREW not in svg

    signal = {
        "code": "RELATED_SANCTIONED", "source_id": "opensanctions",
        "evidence": {"subject_statement_id": "os-mellat", "datasets": ["us_ofac_sdn"]},
    }
    result = sanctions_ownership.assess(
        BODS, ["bank"], [signal], AS_OF, io.lookup_canon(BODS)
    )
    assert result is not None
    assert "Bank Mellat" in str(result) and HEBREW not in str(result)
