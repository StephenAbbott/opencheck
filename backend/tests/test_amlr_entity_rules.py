"""Foundations, trusts, associations and funds have rules of their own in the
EU AML Regulation, and the owners answer says so instead of "No party is
calculated" (the AMLR Chapter IV ticket, 29 Dec 2026)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from opencheck import amlr_entity_rules as R
from opencheck.bods.mapper import GLEIF_FUND_DETAILS
from tests.test_owners_phase340 import X, answer, ent, per, rel
from tests.test_owners_phase340 import _before_the_amlr_applies  # noqa: F401 — autouse

NOBODY = "No party is calculated"


def _form(stmt, *, code=None, label=None, details=None, etype=None, subtype=None):
    rd = stmt["recordDetails"]
    if code:
        rd["legalFormCode"] = code
    if label:
        rd["legalFormLabel"] = label
    if details:
        rd["entityType"]["details"] = details
    if etype:
        rd["entityType"]["type"] = etype
    if subtype:
        rd["entityType"]["subtype"] = subtype
    return stmt


def _kind(**kw):
    found = R.classify([_form(ent("T", "Target", "gleif"), **kw)])
    return found and found.kind


@pytest.mark.parametrize("kw,kind", [
    ({"code": "1NKP", "label": "Sihtasutus"}, "foundation"),
    ({"code": "2JZ4", "label": "Foundation"}, "foundation"),
    ({"code": "ZZKE"}, "association"),
    ({"details": "Sihtasutus"}, "foundation"),
    ({"details": "stowarzyszenie (association)"}, "association"),
    ({"details": "fundacja rodzinna (family foundation)"}, "foundation"),
    ({"details": "Nadace — foundation"}, "foundation"),
    ({"details": GLEIF_FUND_DETAILS, "label": "Unit Trust"}, "fund"),
    ({"details": GLEIF_FUND_DETAILS, "code": "V44D"}, "fund"),
    ({"etype": "arrangement", "subtype": "trust"}, "trust"),
    ({"etype": "arrangement"}, "trust"),
    # Not clearly one of them: read as companies.
    ({"etype": "arrangement", "subtype": "nomination"}, None),
    ({"code": "4FSX", "label": "Statutory Trust"}, None),
    ({"label": "Non-deposit Trust Company"}, None),
    ({"label": "Cooperative Association"}, None),
    ({"code": "2HBR", "label": "Gesellschaft mit beschränkter Haftung"}, None),
    ({}, None),
])
def test_what_the_sources_say_it_is(kw, kind):
    assert _kind(**kw) == kind


def test_every_code_is_one_gleif_publishes_and_in_one_group():
    path = Path(R.__file__).parent / "data" / "elf_forms.json"
    published = {f["code"] for f in json.loads(path.read_text(encoding="utf-8"))["forms"]}
    listed = " ".join(R._CODES.values()).split()
    assert set(listed) <= published
    assert len(listed) == len(set(listed))


def test_a_subject_is_never_read_by_its_name():
    s = ent("T", "Global Legal Entity Identifier Foundation")
    assert R.classify([s]) is None
    assert R.classify([s], by_name=True).by_name is True


@pytest.mark.parametrize("name,found", [
    ("Robert Bosch Stiftung", True), ("Stichting Pensioenfonds X", True),
    ("Carlsberg Foundation", True), ("X Stiftung & Co. KG", False),
    ("Foundation Medicine Inc", False), ("Stiftung", False),
])
def test_a_name_counts_only_when_the_form_is_its_first_or_last_word(name, found):
    assert (R.classify([ent("H", name)], by_name=True) is not None) is found


def test_a_name_is_not_read_when_a_source_gives_the_form():
    s = _form(ent("H", "Acme Foundation"), code="2HBR", label="GmbH")
    assert R.classify([s], by_name=True) is None


@pytest.mark.parametrize("kw,article,word", [
    ({"code": "1NKP", "label": "Sihtasutus"}, "57", "founders"),
    ({"etype": "arrangement", "subtype": "trust"}, "58", "settlors"),
    ({"code": "PRTB"}, "52(4)", "means other than ownership"),
    ({"details": GLEIF_FUND_DETAILS}, "61", "units"),
])
def test_the_summary_names_the_rule_not_nobody(kw, article, word):
    a = answer([_form(ent("T", "Target", "gleif"), **kw)], "EE", rule="amlr")
    assert a["entity_rule"]["article"] == article and a["entity_rule"]["applied"] is True
    assert NOBODY not in a["summary"]
    assert f"Article {article} of the EU AML Regulation" in a["summary"] and word in a["summary"]


def test_under_a_national_rule_it_is_said_as_what_is_coming():
    s = _form(ent("T", "Target", "gleif"), code="1NKP")
    a = answer([s], "EE")
    assert a["entity_rule"]["applied"] is False
    assert "From 10 July 2027, Article 57" in a["summary"] and NOBODY in a["summary"]
    # Never where the Regulation will not apply, nor to a caller's own number.
    assert answer([s], "GB")["entity_rule"] is None
    assert answer([s], "EE", threshold=10)["entity_rule"] is None


def test_a_company_has_no_entity_rule():
    a = answer([ent("T", "Target")], "EE", rule="amlr")
    assert a["entity_rule"] is None and NOBODY in a["summary"]


def _owned_by(holder, *more):
    return [ent("T", "Target"), holder, rel("r", "T", "H", X(60)), *more]


def test_a_chain_stops_at_a_foundation_for_the_right_reason():
    (stop,) = answer(_owned_by(ent("H", "Robert Bosch Stiftung")), "DE", rule="amlr")["chain_stops"]
    assert stop["entity"] == "foundation"
    assert stop["reason"].startswith("named as a foundation: a foundation has no owners to follow")
    assert "Article 55" in stop["note"] and "no LEI" not in stop["reason"]
    # Under the national rule the reason holds, without the Regulation's article.
    (stop,) = answer(_owned_by(ent("H", "Robert Bosch Stiftung")), "DE")["chain_stops"]
    assert "no owners to follow" in stop["reason"] and "note" not in stop


def test_a_trust_with_recorded_parties_is_still_a_stop_under_the_amlr():
    trust = _form(ent("H", "The Pat Trust"), etype="arrangement", subtype="trust")
    bods = _owned_by(trust, per("A", "Ann"), per("B", "Bo"), per("C", "Cy"),
                     rel("1", "H", "A", t="settlor"), rel("2", "H", "B", t="trustee"),
                     rel("3", "H", "C", t="trustee", end="2020-01-01"))
    a = answer(bods, "DE", rule="amlr")
    (stop,) = a["chain_stops"]
    assert set(stop) == {"name", "lei", "figures", "reason", "entity", "note"}
    assert "The chain stops at The Pat Trust" in a["summary"]
    assert a["summary"].count("Article 55") == 1
    assert answer(bods, "DE")["chain_stops"] == []


def test_an_ordinary_company_stops_as_before():
    a = answer(_owned_by(ent("H", "HoldCo")), "DE", rule="amlr")
    (stop,) = a["chain_stops"]
    assert stop["reason"].startswith("no LEI to follow") and "entity" not in stop
    assert "1 chain(s) stop at a company" in a["summary"]
