"""A kind of holder ("treasury stock") on Wikidata's "owned by" is not a holder.

Nestlé's 3.3% of treasury stock was listed as a company of that name.
"""

from __future__ import annotations

import pytest

from opencheck.bods import map_wikidata
from opencheck.bods.refs import OWN_SHARES
from opencheck.disclosure import unnamed_words
from opencheck.findings import finding_wikidata
from opencheck.owners import unnamed_holdings
from opencheck.ownership_answer import _unnamed_label
from opencheck.sources.wikidata import _HOLDER_KINDS, _parse_ownership, _summarise_bindings

_ENT = "http://www.wikidata.org/entity/"
AS_OF = "2026-12-26"


def _row(owner, label, prop=None):
    row = {
        "owner": {"value": _ENT + owner},
        "ownerLabel": {"value": label},
        "via": {"value": "P127"},
    }
    if prop is not None:
        row["proportion"] = {"value": prop}
    return row


def _bundle(*rows):
    return {
        "qid": "Q160746",
        "summary": {
            "qid": "Q160746",
            "label": "Nestlé",
            "is_entity": True,
            "controlling_owners": _parse_ownership(list(rows)),
        },
    }


def _nestle():
    return _bundle(
        _row("Q1516464", "treasury stock", "0.033"),
        _row("Q219635", "BlackRock", "0.05"),
    )


def test_treasury_stock_is_a_stake_with_no_party():
    bods = list(map_wikidata(_nestle()))
    names = [s["recordDetails"].get("name") for s in bods if s["recordType"] == "entity"]
    assert names == ["Nestlé", "BlackRock"]
    parties = [
        s["recordDetails"]["interestedParty"] for s in bods if s["recordType"] == "relationship"
    ]
    assert parties[0] == {"reason": "informationUnknownToPublisher", "description": OWN_SHARES}
    assert isinstance(parties[1], str)


def test_treasury_stock_is_worded_as_the_companys_own_shares():
    bods = list(map_wikidata(_nestle()))
    subject = bods[0]["statementId"]
    (held,) = unnamed_holdings(bods, [subject], AS_OF)
    assert (held["text"], held["described_as"]) == ("3.3%", OWN_SHARES)
    rel = next(s for s in bods if s["recordType"] == "relationship")
    said = unnamed_words(rel, rel["recordDetails"]["interestedParty"], AS_OF)
    assert said == "3.3% is the company's own shares (treasury stock)"
    assert _unnamed_label(OWN_SHARES) == "The company's own shares"


@pytest.mark.parametrize("qid", sorted(_HOLDER_KINDS))
def test_no_kind_of_holder_becomes_an_entity(qid):
    bods = list(map_wikidata(_bundle(_row(qid, "a kind of holder"))))
    assert [s["recordType"] for s in bods] == ["entity", "relationship"]


def test_a_kind_of_holder_never_leads_the_row_sentence_or_the_parents():
    summary = _bundle(_row("Q1516464", "treasury stock", "0.9"))["summary"]
    assert "treasury" not in (finding_wikidata(summary) or "")
    parsed = _summarise_bindings("Q160746", [{
        "ownedBy": {"value": _ENT + "Q1516464"},
        "ownedByLabel": {"value": "treasury stock"},
    }])
    assert parsed["parent_orgs"] == []
