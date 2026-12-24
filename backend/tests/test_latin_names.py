"""A name in Latin letters beside a name filed in another script
(``opencheck.latin_names``, the Latin-letters ticket)."""

from __future__ import annotations

import pytest

from opencheck import chain_entities, integrated_ownership as io, latin_names as L, owners
from opencheck.bods import make_entity_statement, make_person_statement, map_gemi_greece, map_gleif
from opencheck.bods.declaration import stamp_bundle
from opencheck.lookup_replay import fold_lookup_events
from opencheck.mcp import shaping
from opencheck.reporting import diagram
from opencheck.reporting.html_report import build_report_html
from opencheck.reporting.markdown_report import build_report_markdown
from opencheck.routers.lookup import LookupResponse
from tests.test_ownership_answer import AS_OF, answer, ent, per, rel, shares

OLENA, OLENA_LATIN = "Поночевна Олена Вікторівна", "Ponochevna Olena Viktorivna"


def entity(name, source="opensanctions", **kw):
    return make_entity_statement(source_id=source, local_id=name, name=name, **kw)


@pytest.mark.parametrize(("filed", "latin"), [
    (OLENA, OLENA_LATIN),
    ("ΔΡΑΚΑΤΟΣ ΧΡΗΣΤΟΣ ΝΙΚΟΛΑΟΣ", "DRAKATOS CHRISTOS NIKOLAOS"),
    ("Κώστας Παπαδόπουλος", "Kostas Papadopoulos"),
    ("ΠΑΠΑΣΤΕΦΑΝΗ ΠΑΡΑΣΚΕΥΗ", "PAPASTEFANI PARASKEVI"),
    ("Λευτέρης Αγγελόπουλος Μπούρας", "Lefteris Angelopoulos Bouras"),
    ("ОБЩЕСТВО Юнг-Энергонефть", "OBSHCHESTVO Yung-Energoneft"),
    ("Мөнхбаярын Үүрээ", "Monkhbayaryn Uuree"),
    ("이재용", "I Jaeyong"),
    # The spelling leaves out what a reader needs, so none is offered.
    ("شركة أبوظبى الوطنية للطاقة", None),
    ("王崇旭", None),  # Mandarin, Cantonese or Japanese: the source decides
])
def test_transliteration(filed, latin):
    assert L.transliterate(filed, person=True) == latin


@pytest.mark.skipif(L._icu is None, reason="pinyin needs pyicu")
@pytest.mark.parametrize(("filed", "person", "latin"), [
    ("王崇旭", True, "Wang Chongxu"),
    ("歐陽娜娜", True, "Ouyang Nana"),
    ("漁仁企業股份有限公司", False, "Yu Ren Qi Ye Gufen Youxian Gongsi"),
])
def test_taiwans_register_is_read_in_pinyin(filed, person, latin):
    assert L.transliterate(filed, person=person, source_id="gcis_taiwan") == latin


def test_a_name_in_latin_letters_needs_nothing():
    for name in ("Bank Mellat", "Ørsted A/S", "GROUMAN ΑΕ", "3M"):
        assert L.latin_name(entity(name)) is None


def test_a_name_the_source_gives_comes_before_a_spelling():
    stmt = entity("Роснефть", alternate_names=["ПАО Роснефть", "Rosneft Oil Company"])
    assert L.latin_name(stmt) == L.Latin("Rosneft Oil Company", L.SOURCE_NAME)
    # What ``bods.statements`` adds by itself is a spelling, not the source's.
    assert L.latin_name(entity("Роснефть")) == L.Latin("Rosneft", L.TRANSLITERATION)


def gleif(name, *others, transliterated=()):
    return map_gleif({"lei": "253400JT3MQWNDKMJE44", "record": {"attributes": {"entity": {
        "legalName": {"name": name}, "jurisdiction": "RU", "status": "ACTIVE",
        "otherNames": [{"name": n, "type": t, "language": lang} for n, t, lang in others],
        "transliteratedOtherNames": [{"name": n, "type": t} for n, t in transliterated],
    }}}})


@pytest.mark.parametrize(("others", "transliterated", "latin"), [
    ([("Oude Naam", "PREVIOUS_LEGAL_NAME", "nl"), ("Compagnie", "ALTERNATIVE_LANGUAGE_LEGAL_NAME", "fr"),
      ("Company", "ALTERNATIVE_LANGUAGE_LEGAL_NAME", "en")], [], ("Company", L.GLEIF_NAME)),
    ([], [("KOMPANIYA", "AUTO_ASCII_TRANSLITERATED_LEGAL_NAME")], ("KOMPANIYA", L.TRANSLITERATION)),
    # A former name and a trading name are not readings of this one.
    ([("Old Name Ltd", "PREVIOUS_LEGAL_NAME", "en"), ("Shop", "TRADING_OR_OPERATING_NAME", "en")], [],
     ("Kompaniya", L.TRANSLITERATION)),
])
def test_gleifs_names_are_chosen_by_their_type(others, transliterated, latin):
    stmt = next(s for s in gleif("Компания", *others, transliterated=transliterated) if s["recordType"] == "entity")
    note = next(a for a in stmt["annotations"] if L.LATIN_NAME_PROPERTY in a)
    assert note[L.LATIN_NAME_PROPERTY] == {"name": latin[0], "basis": latin[1], "filed": "Компания"}
    assert note["statementPointerTarget"] == "/recordDetails/name"
    assert stmt["recordDetails"]["name"] == "Компания"


def test_a_greek_trading_title_is_not_the_companys_name():
    company = {"arGemi": "148718222000", "coNameEl": "ΠΑΠΑΣΤΕΦΑΝΗ ΙΚΕ", "coTitlesEn": ["UNIQUE WHITE"]}
    stmt = next(iter(map_gemi_greece({"gr_argemi": "148718222000", "company": company})))
    assert L.latin_name(stmt) == L.Latin("PAPASTEFANI IKE", L.TRANSLITERATION)
    stmt = next(iter(map_gemi_greece({"company": {**company, "coNamesEn": ["PAPASTEFANI P.C."]}})))
    assert L.latin_name(stmt) == L.Latin("PAPASTEFANI P.C.", L.SOURCE_NAME)


def test_every_mapped_bundle_is_annotated_and_nothing_else_changes():
    person = make_person_statement(source_id="edr_ukraine", local_id="p", full_name=OLENA)
    latin = make_person_statement(source_id="edr_ukraine", local_id="q", full_name="Ann Alder")
    out = stamp_bundle([person, latin], source_id="edr_ukraine", record=False)
    assert out[1] is latin
    (note,) = [a for a in out[0]["annotations"] if L.LATIN_NAME_PROPERTY in a]
    assert note["motivation"] == "transformation"
    assert note["statementPointerTarget"] == "/recordDetails/names/0/fullName"
    assert note[L.LATIN_NAME_PROPERTY] == {"name": OLENA_LATIN, "basis": L.TRANSLITERATION, "filed": OLENA}
    assert {k: v for k, v in out[0].items() if k != "annotations"} == {
        k: v for k, v in person.items() if k != "annotations"}
    # A second pass over a stamped bundle adds nothing.
    assert stamp_bundle(out, source_id="edr_ukraine", record=False) == out


def test_the_headline_gives_both_names():
    a = answer(per("p", OLENA), rel("r", "p", shares(100, bo=True)), home="UA")
    both = f"{OLENA} ({OLENA_LATIN})"
    assert a["sentence"] == f"{both} owns 100% of it."
    assert a["holders"][0]["name"] == a["bar"][0]["label"] == both
    assert a["paths"]["paths"][0]["top"] == both
    assert a["comparison"]["rows"][0]["label"] == both
    assert a["comparison"]["rows"][0]["cells"][0]["sentence"] == a["sentence"]
    two = answer(per("p", OLENA), per("q", "Ann Alder"), rel("r", "p", shares(60)), rel("s", "q", shares(40)))
    assert two["sentence"] == f"Two people own it: {OLENA} ({OLENA_LATIN}, 60%) and Ann Alder (40%)."


def test_a_transliteration_is_labelled_as_one():
    olena = answer(per("p", OLENA), rel("r", "p", shares(100)))
    assert olena["latin_note"] == "Names in brackets are transliterations, not names a source gives."
    mixed = answer(per("p", OLENA), ent("c", "Холдинг", other=["Holding Group"]),
                   rel("r", "p", shares(60)), rel("s", "c", shares(40)))
    assert mixed["latin_note"].startswith("Some names in brackets are transliterations")
    assert answer(ent("c", "Холдинг", other=["Holding Group"]), rel("s", "c", shares(40)))["latin_note"] is None
    assert olena["latin_note"] in build_report_markdown({**report(), "ownership_answer": olena})


def test_the_run_opens_with_the_legal_names_latin_form():
    gleif = {"legalName": {"name": "Роснефть"}, "otherNames": [
        {"name": "Rosneft", "language": "en", "type": "ALTERNATIVE_LANGUAGE_LEGAL_NAME"}]}
    fields = L.legal_name_fields("Роснефть", gleif_entity=gleif)
    assert fields == {"legal_name_latin": "Rosneft", "legal_name_latin_basis": L.GLEIF_NAME}
    assert L.legal_name_fields("Ціль")["legal_name_latin_basis"] == L.TRANSLITERATION
    assert L.legal_name_fields("Shell plc", gleif_entity=gleif) == {}

    def fold(**extra):
        lei = "253400JT3MQWNDKMJE44"
        return fold_lookup_events(lei, [("gleif_done", {
            "lei": lei, "legal_name": "Роснефть", "jurisdiction": "RU", "derived_identifiers": {}, **extra})])

    assert fold(**fields).legal_name_latin == "Rosneft"
    # A run recorded before the field existed.
    assert fold().legal_name_latin is None


def test_the_official_registers_latin_name_stands_alone():
    """Bank Mellat: the name shown is Companies House's, already readable."""
    a = answer(ent("b", "Bank Mellat", other=["بانک ملت"]), rel("r", "b", shares(100)))
    assert a["sentence"] == "Bank Mellat owns 100% of it."


def report():
    bods = [
        ent("T", "Ціль", code="UA"), ent("c", "Холдинг", code="UA"), per("p", OLENA),
        rel("r1", "c", shares(100)), rel("r2", "p", shares(100, bo=True), subj="c"),
        rel("r3", "p", {"type": "otherInfluenceOrControl", "beneficialOwnershipOrControl": True}),
    ]
    payload = io.compute(bods, ["T"], AS_OF)
    from opencheck import ownership_answer

    rep = {"lei": "253400JT3MQWNDKMJE44", "legal_name": "Ціль", "jurisdiction": "UA", "bods": bods,
           "query": "", "kind": "entity", "hits": [], "errors": {}, "cross_source_links": [], "bods_issues": [],
           "license_notices": [], "risk_signals": [], "integrated_ownership": {**payload, "subject_ids": ["T"]}}
    return {**rep, "ownership_answer": ownership_answer.for_report(rep)}


def test_agents_get_the_filed_name_and_the_latin_one():
    rep = report()
    holder = {"name": OLENA, "name_latin": OLENA_LATIN, "name_latin_basis": L.TRANSLITERATION}
    shaped = shaping.shape_lookup(LookupResponse(**rep))
    assert (shaped["legal_name"], shaped["legal_name_latin"]) == ("Ціль", "Tsil")
    assert shaped["summary"].startswith("Ціль (Tsil) (LEI 2534")
    row = next(h for h in shaped["integrated_ownership"]["holders"] if h["name"] == OLENA)
    assert holder.items() <= row.items()

    net = owners.Network(bods=rep["bods"], subject_ids=["T"], payload=rep["integrated_ownership"],
                         expanded=set(), refused={}, hops=0, capped=False, depth_reached=1)
    out = owners.owners_answer(
        lei=None, legal_name="Ціль", jurisdiction="UA", net=net, rule=owners.resolve_rule("UA", None, None),
        depth=1, as_of=AS_OF, comparison=rep["ownership_answer"]["comparison"])
    assert holder.items() <= next(o for o in out["calculated_owners"] if o["name"] == OLENA).items()
    assert holder.items() <= out["declared_beneficial_owners"][0].items()
    assert f"{OLENA} ({OLENA_LATIN}) (" in out["summary"]
    assert any("Холдинг (Kholding)" in (f["route"] or "")
               for o in out["calculated_owners"] for f in o["figures"])

    drawn, svg = owners.ownership_map(lei=None, legal_name="Ціль", net=net, as_of=AS_OF)
    edge = next(e for e in drawn["edges"] if e["owner"] == OLENA and e["owned"] == "Холдинг")
    assert (edge["owner_latin"], edge["owned_latin"]) == (OLENA_LATIN, "Kholding")
    assert drawn["chain_entities"]["entities"][0]["name_latin"] == "Kholding"
    assert OLENA in svg and OLENA_LATIN.split()[0] in svg


def test_the_reports_give_both_names():
    rep = report()
    both = f"{OLENA} ({OLENA_LATIN})"
    for text in (build_report_markdown(rep), build_report_html(rep)):
        assert "Ціль (Tsil)" in text
        assert both in text
        assert "Холдинг (Kholding)" in text
    (row,) = chain_entities.for_report(rep)
    assert (row["name"], row["name_latin"]) == ("Холдинг", "Kholding")


def test_a_long_filed_name_never_hides_the_latin_one_in_a_diagram():
    filed = "ТОВАРИСТВО З ОБМЕЖЕНОЮ ВІДПОВІДАЛЬНІСТЮ ГОГОБЕГ"
    lines = diagram.node_label_lines(diagram.two_names(filed, L.Latin("GOGOBAG LLC", L.GLEIF_NAME)))
    assert lines[-1] == "(GOGOBAG LLC)"
    assert len(lines) == 2 and lines[0].endswith("…")


def test_two_parties_of_one_filed_name_are_read_each_by_its_own_statement():
    a, b = entity("Нафта", alternate_names=["Naphtha Group"]), entity("Нафта", source="wikidata")
    names = L.LatinNames([a, b])
    assert names.show("Нафта", a["statementId"]) == "Нафта (Naphtha Group)"
    assert names.show("Нафта", b["statementId"]) == "Нафта (Nafta)"
    # Named alone, neither can be told from the other.
    assert names.show("Нафта") == "Нафта (Nafta)"
