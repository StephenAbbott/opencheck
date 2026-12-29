"""Polish and Czech associations and foundations are registered legal persons,
never a BODS ``arrangement`` (the AMLR Chapter IV ticket, 29 Dec 2026).

STOWARZYSZENIE INWESTORÓW INDYWIDUALNYCH (259400P6T27SNHLLBQ81), an ordinary
association, drew a high-confidence trust risk signal and the verdict said its
ownership was "recorded in a form that obscures who benefits"."""

from __future__ import annotations

import pytest

from opencheck.bods import map_ares, map_krs_poland
from opencheck.risk import TRUST_OR_ARRANGEMENT, assess_amla
from opencheck.sources.ares import _LEGAL_FORMS
from opencheck.sources.krs_poland import _legal_form_label

KRS = "0000025801"
ICO = "00000001"


def _polish(form):
    return list(map_krs_poland({
        "pl_krs": KRS, "name": "X", "legal_form": form, "legal_form_label": _legal_form_label(form),
    }))


def _czech(code):
    return list(map_ares({"cz_ico": ICO, "entity": {"name": "X", "entity_type": _LEGAL_FORMS[code]}}))


def _signals(source, hit, bods):
    return {s.code for s in assess_amla(source, {"entity_id": hit}, bods)}


def _type(bods):
    return next(s for s in bods if s["recordType"] == "entity")["recordDetails"]["entityType"]


def test_a_polish_association_is_no_trust():
    bods = _polish("STOWARZYSZENIE")
    assert _type(bods) == {"type": "registeredEntity", "details": "stowarzyszenie (association)"}
    assert TRUST_OR_ARRANGEMENT not in _signals("krs_poland", KRS, bods)


@pytest.mark.parametrize("form", ["FUNDACJA", "FUNDACJA RODZINNA"])
def test_a_polish_foundation_is_an_entity_and_keeps_the_signal(form):
    """Whether a foundation stays a risk signal is Stephen's open decision, so
    this fix leaves it as it was."""
    bods = _polish(form)
    assert _type(bods)["type"] == "registeredEntity"
    assert TRUST_OR_ARRANGEMENT in _signals("krs_poland", KRS, bods)


def test_a_czech_foundation_is_an_entity_and_keeps_the_signal():
    bods = _czech("801")
    assert _type(bods) == {"type": "registeredEntity", "details": "Nadace — foundation"}
    assert TRUST_OR_ARRANGEMENT in _signals("ares", ICO, bods)


def test_ordinary_companies_and_state_enterprises_are_unchanged():
    assert _type(_polish("SPÓŁKA AKCYJNA")) == {"type": "registeredEntity"}
    assert _type(_polish("PRZEDSIĘBIORSTWO PAŃSTWOWE")) == {"type": "stateBody"}
    assert _type(_czech("121")) == {"type": "registeredEntity"}
