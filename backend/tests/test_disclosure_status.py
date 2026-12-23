"""The normalised disclosure status per source (``opencheck.disclosure``).

Stephen's decisions of 3 Nov 2026 are in the module docstring; each test
below pins one of them on statements the real mappers produce.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from opencheck import disclosure
from opencheck.bods.declaration import stamp_bundle
from opencheck.bods.mapper import map_companies_house, map_gleif
from opencheck.coverage import source_coverage

from .test_bods_mapper import _sample_bundle
from .test_lei_registration import afpc_client  # noqa: F401 — fixture

AS_OF = "2026-11-03"
PKG = Path(__file__).resolve().parents[1] / "opencheck"
FRONTEND = Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib" / "disclosureStatus.ts"


def _ch(payload: dict) -> list[dict]:
    return stamp_bundle(
        list(map_companies_house(payload)),
        source_id="companies_house",
        hit_id=payload["company_number"],
    )


def _gleif(**parents) -> list[dict]:
    bundle = {
        "lei": "213800LBDB8WB3QGVN21",
        "record": {
            "id": "213800LBDB8WB3QGVN21",
            "attributes": {
                "lei": "213800LBDB8WB3QGVN21",
                "entity": {
                    "legalName": {"name": "TEST GMBH"},
                    "jurisdiction": "DE",
                    "registeredAt": {"id": "RA000561", "other": None},
                    "legalAddress": {"addressLines": ["Musterstr. 1"], "city": "Berlin",
                                     "postalCode": "10115", "country": "DE"},
                },
            },
        },
        "direct_parent": None,
        "ultimate_parent": None,
        "direct_parent_exception": None,
        "ultimate_parent_exception": None,
        "direct_children": [],
    }
    bundle.update(parents)
    return stamp_bundle(list(map_gleif(bundle)), source_id="gleif", ref="213800LBDB8WB3QGVN21")


def _values(entries: list[dict]) -> list[tuple[str, str | None]]:
    return [(e["value"], e.get("covers")) for e in disclosure._merge(entries)]


def _psc_statements(*codes: str) -> dict:
    return {"items": [{"statement": c, "notified_on": "2017-01-01", "etag": f"s{i}"}
                      for i, c in enumerate(codes)]}


# --- reading one source -------------------------------------------------------


def test_companies_house_lists_every_value_it_supports() -> None:
    """Three decisions in one: the PSCs are declared, the unidentified owner is
    not provided, and both are listed — no precedence picks one."""
    payload = _sample_bundle()
    payload["psc_statements"] = _psc_statements("psc-exists-but-not-identified")
    entries = disclosure.entries_from_statements("companies_house", _ch(payload), AS_OF)
    merged = disclosure._merge(entries)
    assert _values(entries) == [
        ("declared", "beneficial_owners"),
        ("not_provided", "beneficial_owners"),
    ]
    assert merged[0]["count"] == 2  # Jane Smith and the corporate PSC
    assert merged[1]["reasons"] == ["subjectUnableToConfirmOrIdentifyBeneficialOwner"]


def test_no_registrable_person_is_none_exist() -> None:
    payload = {
        "company_number": "00088888",
        "profile": {"company_name": "Gap Co Ltd", "company_number": "00088888"},
        "officers": {"items": []},
        "pscs": {"items": []},
        "psc_statements": _psc_statements("no-individual-or-entity-with-signficant-control"),
    }
    entries = disclosure.entries_from_statements("companies_house", _ch(payload), AS_OF)
    assert _values(entries) == [("none_exist", "beneficial_owners")]


def test_contacted_no_response_is_not_provided() -> None:
    payload = {
        "company_number": "00088888",
        "profile": {"company_name": "Gap Co Ltd", "company_number": "00088888"},
        "officers": {"items": []},
        "pscs": {"items": []},
        "psc_statements": _psc_statements("psc-contacted-but-no-response"),
    }
    entries = disclosure.entries_from_statements("companies_house", _ch(payload), AS_OF)
    assert _values(entries) == [("not_provided", "beneficial_owners")]


@pytest.mark.parametrize(
    ("exception", "value"),
    [("NATURAL_PERSONS", "exempt"), ("NO_KNOWN_PERSON", "exempt"),
     ("NON_CONSOLIDATING", "exempt"), ("NON_PUBLIC", "not_provided")],
)
def test_gleif_exceptions_are_about_the_parent(exception: str, value: str) -> None:
    stmts = _gleif(direct_parent_exception={"type": exception, "reason": exception})
    entries = disclosure.entries_from_statements("gleif", stmts, AS_OF)
    assert _values(entries) == [(value, "parent")]
    assert disclosure._merge(entries)[0]["reasons"] == [exception]


def test_an_officer_is_never_an_owner() -> None:
    payload = _sample_bundle()
    payload["pscs"] = {"items": []}
    payload["officers"] = {"items": [{
        "name": "DOE, John", "officer_role": "director", "appointed_on": "2020-01-01",
        "links": {"officer": {"appointments": "/officers/abc/appointments"}},
    }]}
    entries = disclosure.entries_from_statements("companies_house", _ch(payload), AS_OF)
    assert all(e["value"] != "declared" for e in entries)


def test_a_source_that_is_not_an_ownership_source_reads_nothing() -> None:
    payload = _sample_bundle()
    assert disclosure.entries_from_statements("opensanctions", _ch(payload), AS_OF) == []


# --- one lookup ----------------------------------------------------------------


def _hit(source_id: str, *, found: bool = True) -> dict:
    return {"source_id": source_id, "hit_id": "x", "raw": {} if found else {"not_found": True},
            "is_stub": False}


def _lookup(bods: list[dict], hits: list[dict], *, errors=None, degraded=(),
            knowability=None, hints=None, countries=None) -> dict:
    cov = source_coverage(hits, errors or {}, [h["source_id"] for h in hits])
    return disclosure.for_lookup(
        bods=bods, coverage=cov, degraded=list(degraded), knowability=knowability,
        hints=hints, as_of=AS_OF, source_countries=countries or {},
    )


def test_a_record_with_no_owner_and_no_reason_is_none_filed() -> None:
    payload = {"company_number": "00077777",
               "profile": {"company_name": "Quiet Ltd", "company_number": "00077777"},
               "officers": {"items": []}, "pscs": {"items": []}}
    out = _lookup(_ch(payload), [_hit("companies_house")])
    assert out["sources"]["companies_house"]["values"] == ["none_filed"]


def test_unreachable_no_record_and_not_covered() -> None:
    out = _lookup(
        [],
        [_hit("companies_house"), _hit("nz_companies", found=False), _hit("opensanctions")],
        errors={"companies_house": "HTTP 503"},
        degraded=[{"source_id": "companies_house", "check": "source_fetch",
                   "reason": "upstream_error"}],
    )
    s = out["sources"]
    assert s["companies_house"]["values"] == ["unreachable"]
    assert s["nz_companies"]["values"] == ["no_record"]
    assert s["opensanctions"]["values"] == ["not_covered"]
    assert "opensanctions" in out["not_covered"]
    assert "gleif" in s  # the anchor is applicable on every LEI lookup
    # A value for every applicable source.
    assert set(s) >= {"companies_house", "nz_companies", "opensanctions", "gleif"}


def test_restricted_only_for_a_register_in_the_closed_country() -> None:
    knowability = {"code": "NL", "access": "legitimate_interest", "stated_absence": False}
    countries = {"kvk": "NL", "opensanctions": None, "brreg": "NO"}
    out = _lookup([], [_hit("kvk"), _hit("opensanctions"), _hit("brreg")],
                  knowability=knowability, countries=countries)
    s = out["sources"]
    assert s["kvk"]["entries"] == [{"value": "restricted", "covers": "beneficial_owners"}]
    assert s["opensanctions"]["values"] == ["not_covered"]
    assert s["brreg"]["values"] == ["not_covered"]


def test_a_closed_register_that_fails_is_restricted_not_unread() -> None:
    # ICA Gruppen (23 Dec 2026): Bolagsverket failed, and the report said a
    # source that may name an owner did not answer. It never names one.
    failed = {"check": "source_fetch", "reason": "unavailable", "detail": "x"}
    out = _lookup(
        [], [_hit("bolagsverket"), _hit("gemi_greece")],
        degraded=[{"source_id": "bolagsverket", **failed}, {"source_id": "gemi_greece", **failed}],
        knowability={"code": "SE", "access": "legitimate_interest", "stated_absence": False},
        countries={"bolagsverket": "SE", "gemi_greece": "SE"},
    )
    s = out["sources"]
    assert s["bolagsverket"]["entries"] == [{"value": "restricted", "covers": "beneficial_owners"}]
    # One that does publish shareholders hid something, and is closed on the rest.
    assert {(e["value"], e["covers"]) for e in s["gemi_greece"]["entries"]} == {
        ("unreachable", "shareholders"), ("restricted", "beneficial_owners")}

    from opencheck import ownership_answer

    def said(*sids: str) -> dict[str, Any]:
        kept = {**out, "sources": {sid: s[sid] for sid in sids}}
        a = ownership_answer.for_lookup(
            [{"statementId": "s", "recordId": "s", "recordType": "entity", "declarationSubject": "s",
              "recordDetails": {"name": "ICA"}}],
            jurisdiction="SE", integrated={"subject_ids": ["s"], "as_of": "2026-12-23"}, disclosure=kept)
        assert a is not None
        return a

    assert said("bolagsverket")["sentence"] == "No source read names an owner."
    assert said("bolagsverket")["people"] == "Beneficial owners in Sweden are not public."
    assert "did not answer" in said("gemi_greece")["sentence"]


def test_a_public_register_is_never_restricted() -> None:
    knowability = {"code": "NL", "access": "public", "stated_absence": False}
    out = _lookup([], [_hit("kvk")], knowability=knowability, countries={"kvk": "NL"})
    assert out["sources"]["kvk"]["values"] == ["not_covered"]


def test_a_partial_read_adds_not_read_beside_what_was_read() -> None:
    payload = _sample_bundle()
    out = _lookup(_ch(payload), [_hit("companies_house")],
                  errors={"companies_house": "timeout"},
                  degraded=[{"source_id": "companies_house", "check": "source_read",
                             "reason": "timeout"}])
    assert out["sources"]["companies_house"]["values"] == ["declared", "unreachable"]


# --- Estonia: what the statements cannot say ------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ({"general": {"bo_obliged": False}}, ("exempt", "beneficial_owners")),
        ({"general": {"bo_obliged": True}}, ("none_filed", "beneficial_owners")),
        ({"bo_not_read": True}, ("unreachable", "beneficial_owners")),
        ({"beneficial_owners": [{"kontrolli_teostamise_viis": "J"}]},
         ("none_exist", "beneficial_owners")),
    ],
)
def test_estonia_hints(raw: dict, expected: tuple[str, str]) -> None:
    hints = disclosure.bundle_hints("ariregister", raw)
    assert [(e["value"], e["covers"]) for e in hints] == [expected]


def test_estonia_with_owners_needs_no_hint() -> None:
    raw = {"beneficial_owners": [{"kontrolli_teostamise_viis": "O"}],
           "general": {"bo_obliged": True}}
    assert disclosure.bundle_hints("ariregister", raw) == []


def test_a_hint_fills_the_gap_instead_of_none_filed() -> None:
    hints = {"ariregister": disclosure.bundle_hints("ariregister", {"general": {"bo_obliged": False}})}
    out = _lookup([], [_hit("ariregister")], hints=hints)
    vals = [(e["value"], e["covers"]) for e in out["sources"]["ariregister"]["entries"]]
    assert vals == [("exempt", "beneficial_owners"), ("none_filed", "shareholders")]


def test_a_latvian_joint_stock_company_is_never_none_on_record_for_shareholders() -> None:
    # AS "Remars-Rīga" (20 Nov 2026): the lookup reads only the SIA members
    # table, so an AS read "Shareholders: None on record" beside a History
    # tab saying the register no longer shows them.
    raw = {"is_stub": False, "entity": {"type": "AS"}, "members": []}
    hints = {"ur_latvia": disclosure.bundle_hints("ur_latvia", raw)}
    out = _lookup([], [_hit("ur_latvia")], hints=hints)
    entries = out["sources"]["ur_latvia"]["entries"]
    vals = [(e["value"], e["covers"]) for e in entries]
    assert ("none_filed", "shareholders") not in vals
    assert ("restricted", "shareholders") in vals
    detail = next(e for e in entries if e["covers"] == "shareholders")["details"][0]
    assert detail == disclosure.LV_AS_SHAREHOLDERS


@pytest.mark.parametrize("raw", [
    {"is_stub": False, "entity": {"type": "SIA"}, "members": []},
    {"is_stub": True, "entity": {"type": "AS"}},
    {"is_stub": False, "read_failed": "upstream_error", "entity": {"type": "AS"}},
])
def test_a_latvian_sia_or_unread_record_needs_no_hint(raw: dict) -> None:
    assert disclosure.bundle_hints("ur_latvia", raw) == []


def test_the_latvian_detail_passes_the_banned_vocabulary() -> None:
    from opencheck.knowability import BANNED_VOCABULARY

    words = disclosure.LV_AS_SHAREHOLDERS.lower()
    assert not [w for w in BANNED_VOCABULARY if re.search(rf"\b{re.escape(w)}\b", words)]


# --- BODS -----------------------------------------------------------------------


def test_bods_gets_one_annotation_on_the_subject_and_no_new_statement() -> None:
    stmts = _gleif(direct_parent_exception={"type": "NATURAL_PERSONS", "reason": "x"})
    payload = _lookup(stmts, [_hit("gleif")])
    subject = next(s for s in stmts if s["recordType"] == "entity"
                   and s["recordDetails"].get("name") == "TEST GMBH")
    out = disclosure.apply_to_bods(stmts, payload, [subject["statementId"]])
    assert len(out) == len(stmts)
    new = next(s for s in out if s["statementId"] == subject["statementId"])
    ann = new["annotations"][-1]
    assert ann["motivation"] == "commenting"
    assert ann["statementPointerTarget"] == "/recordDetails"
    assert "Parent: Exempt" in ann["description"]
    assert "annotations" not in subject or ann not in subject["annotations"]  # copied


# --- the rules around it ----------------------------------------------------------


def test_every_value_and_word_is_in_the_vocabulary() -> None:
    from opencheck.knowability import BANNED_VOCABULARY

    assert set(disclosure.VALUE_WORDS) == set(disclosure.VALUES)
    assert set(disclosure.COVERS_WORDS) == set(disclosure.COVERS)
    for words in [*disclosure.VALUE_WORDS.values(), *disclosure.COVERS_WORDS.values()]:
        for banned in BANNED_VOCABULARY:
            assert not re.search(rf"\b{re.escape(banned)}\b", words, re.I), (words, banned)


def test_every_reason_maps_to_a_value() -> None:
    assert set(disclosure.REASON_VALUES.values()) <= set(disclosure.VALUES)


def test_discloses_names_registered_sources_and_every_bo_register() -> None:
    from opencheck.bods.bo_regimes import REGIMES
    from opencheck.sources import REGISTRY

    assert set(disclosure.DISCLOSES) <= set(REGISTRY)
    for sid, covers in disclosure.DISCLOSES.items():
        assert covers and set(covers) <= set(disclosure.COVERS), sid
    for sid, regime in REGIMES.items():
        if regime.regime_kind == "bo_register" and sid in REGISTRY:
            assert "beneficial_owners" in disclosure.DISCLOSES.get(sid, ()), sid


def test_restricted_access_matches_bo_access() -> None:
    from opencheck import bo_access

    assert disclosure.RESTRICTED_ACCESS == bo_access._RESTRICTED_NOW


@pytest.mark.parametrize("module", ["risk.py", "verdict.py", "signalstats.py", "narrative"])
def test_the_status_raises_nothing(module: str) -> None:
    """Describes only (Stephen, 3 Nov 2026): no signal, verdict or narrative
    module may read it."""
    paths = [PKG / module] if module.endswith(".py") else sorted((PKG / module).rglob("*.py"))
    for path in paths:
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ""] + [a.name for a in node.names]
            assert not any("disclosure" in n for n in names), path


def test_frontend_words_match() -> None:
    src = FRONTEND.read_text()
    for table, words in (("VALUE_WORDS", disclosure.VALUE_WORDS),
                         ("COVERS_WORDS", disclosure.COVERS_WORDS)):
        block = re.search(rf"export const {table}[^=]*=\s*\{{(.*?)\n\}}", src, re.S)
        assert block, table
        parsed = dict(re.findall(r'^\s*(\w+):\s*"([^"]*)",?\s*$', block.group(1), re.M))
        assert parsed == words, table


# --- through the pipeline ----------------------------------------------------------


def test_a_lookup_carries_a_value_for_every_applicable_source(afpc_client) -> None:  # noqa: F811
    from tests.test_lei_registration import AFPC

    body = afpc_client.get("/lookup", params={"lei": AFPC}).json()
    status = body["disclosure_status"]
    for sid in ["gleif", *body["sources_applicable"]]:
        assert status["sources"][sid]["values"], sid
    assert status["as_of"]
    # GLEIF is an ownership source (the parent) and says something about it.
    gleif = status["sources"]["gleif"]
    assert gleif["ownership_source"] is True
    assert {e["covers"] for e in gleif["entries"]} == {"parent"}


def test_the_mcp_lookup_carries_one_line_per_ownership_source(afpc_client) -> None:  # noqa: F811
    from opencheck.mcp import shaping
    from opencheck.routers.lookup import LookupResponse
    from tests.test_lei_registration import AFPC

    body = afpc_client.get("/lookup", params={"lei": AFPC}).json()
    shaped = shaping.shape_lookup(LookupResponse.model_validate(body))
    block = shaped["disclosure_status"]
    rows = {r["source"]: r for r in block["by_source"]}
    assert "gleif" in rows and rows["gleif"]["line"].startswith("Parent: ")
    assert not set(rows) & set(block["not_covered"])
    assert "not an exemption" in block["hint"]


def test_the_batch_row_and_csv_cell() -> None:
    payload = {
        "sources": {
            "companies_house": {"values": ["exempt"], "entries": [
                {"value": "exempt", "covers": "beneficial_owners"}]},
            "gleif": {"values": ["exempt"], "entries": [{"value": "exempt", "covers": "parent"}]},
            "opencorporates": {"values": ["no_record"], "entries": [{"value": "no_record"}]},
            "wikidata": {"values": ["not_covered"], "entries": [{"value": "not_covered"}]},
        },
    }
    tokens = disclosure.row_tokens(payload)
    assert tokens == {
        "companies_house": ["beneficial_owners=exempt"],
        "gleif": ["parent=exempt"],
        "opencorporates": ["no_record"],
    }
    assert disclosure.csv_cell(tokens) == (
        "companies_house/beneficial_owners=exempt gleif/parent=exempt opencorporates/no_record"
    )
    assert disclosure.csv_cell(None) == ""


def test_the_batch_row_carries_the_field_and_the_csv_its_column(afpc_client) -> None:  # noqa: F811
    from opencheck import batch as _batch
    from opencheck.mcp.shaping import shape_batch_row
    from opencheck.routers.lookup import LookupResponse
    from tests.test_lei_registration import AFPC

    body = afpc_client.get("/lookup", params={"lei": AFPC}).json()
    row = shape_batch_row(LookupResponse.model_validate(body))
    assert row["disclosure"]["gleif"][0].startswith("parent=")
    # ``disclosure`` was last until ``name_only_leads`` joined after it.
    assert _batch.CSV_COLUMNS[-2:] == ["disclosure", "name_only_leads"]
    text = _batch.rows_csv(_batch.BatchResult(rows=[row]), origin="https://opencheck.world")
    assert text.strip().split("\r\n")[1].endswith(
        disclosure.csv_cell(row["disclosure"]) + f",{row['name_only_leads']}"
    )


def test_the_export_tool_carries_the_block(afpc_client) -> None:  # noqa: F811
    from opencheck.mcp.server import _disclosure_status_block
    from opencheck.routers.lookup import LookupResponse
    from tests.test_lei_registration import AFPC

    body = afpc_client.get("/lookup", params={"lei": AFPC}).json()
    block = _disclosure_status_block(LookupResponse.model_validate(body))
    assert any(r["source"] == "gleif" for r in block["by_source"])


def test_an_older_payload_shapes_to_null() -> None:
    from types import SimpleNamespace

    from opencheck.mcp.shaping import _disclosure_status

    assert _disclosure_status(SimpleNamespace(disclosure_status=None)) is None


def test_the_reports_carry_the_section() -> None:
    from opencheck.reporting.html_report import _disclosure as html_section
    from opencheck.reporting.markdown_report import _disclosure as md_section

    report = {"disclosure_status": {
        "sources": {
            "gleif": {"values": ["exempt"], "entries": [
                {"value": "exempt", "covers": "parent", "details": ["controlled by natural persons"]}]},
            "ted_eu": {"values": ["not_covered"], "entries": [{"value": "not_covered", "covers": None}]},
        },
        "not_covered": ["ted_eu"],
        "as_of": AS_OF,
    }}
    html = html_section(report)
    md = "\n".join(md_section(report))
    for out in (html, md):
        assert disclosure.REPORT_HEADING in out
        assert "Parent: Exempt — controlled by natural persons" in out
        assert "Not ownership sources:" in out
    assert html_section({}) == "" and md_section({}) == []


def test_the_docs_page_maps_every_reason() -> None:
    doc = (PKG.parent.parent / "docs" / "disclosure-status.md").read_text()
    for reason in disclosure.REASON_VALUES:
        assert f"`{reason}`" in doc, reason
    for value in disclosure.VALUES:
        assert f"`{value}`" in doc, value


# --- another publisher's bundle: only the subject's relationships count -------


def _oo_bundle() -> list[dict]:
    """Open Ownership's stored UK PSC extract, as served for the curated
    examples: the subject (an exempt listed company, no PSC of its own) and
    two subsidiaries whose PSCs are filed, every record naming itself as its
    ``declarationSubject``."""
    src = {"type": ["officialRegister"], "description": "UK Companies House"}

    def entity(sid: str, number: str, name: str) -> dict:
        return {"statementId": sid, "recordId": f"GB-COH-{number}", "recordType": "entity",
                "declarationSubject": f"GB-COH-{number}", "source": src,
                "recordDetails": {"entityType": {"type": "registeredEntity"}, "name": name,
                                  "identifiers": [{"scheme": "GB-COH", "id": number}]}}

    def rel(sid: str, subject: str, party: str) -> dict:
        return {"statementId": sid, "recordId": f"rel-{sid}", "recordType": "relationship",
                "recordStatus": "new", "declarationSubject": subject, "source": src,
                "recordDetails": {"subject": subject, "interestedParty": party,
                                  "interests": [{"type": "shareholding",
                                                 "beneficialOwnershipOrControl": True,
                                                 "startDate": "2016-04-06"}]}}

    return [
        entity("s-parent", "00102498", "PARENT P.L.C."),
        entity("s-sub1", "00000001", "SUB ONE LIMITED"),
        entity("s-sub2", "00000002", "SUB TWO LIMITED"),
        rel("r1", "GB-COH-00000001", "GB-COH-00102498"),
        rel("r2", "GB-COH-00000002", "GB-COH-00000001"),
    ]


def test_another_publishers_subsidiary_pscs_are_not_the_subjects_owners() -> None:
    # BP P.L.C., 4 Nov 2026: "28 declared" beside its PSC exemption, from its
    # subsidiaries' PSCs in Open Ownership's bundle.
    stmts = _oo_bundle()
    assert disclosure.entries_from_statements(
        "companies_house", stmts, AS_OF, subject_ids=["s-parent"]) == []
    # Without the lookup's subject, several declaration subjects name no one.
    assert disclosure.entries_from_statements("companies_house", stmts, AS_OF) == []

    exempt = [{"value": "exempt", "covers": "beneficial_owners",
               "reasons": ["psc-exempt-as-trading-on-uk-regulated-market"]}]
    cov = source_coverage([_hit("companies_house")], {}, ["companies_house"])
    out = disclosure.for_lookup(
        bods=stmts, coverage=cov, degraded=[], knowability=None,
        hints={"companies_house": exempt}, as_of=AS_OF, source_countries={},
        subject_ids=iter(["s-parent", "s-gleif"]),
    )
    assert out["sources"]["companies_house"]["values"] == ["exempt"]


def test_the_subjects_own_psc_in_another_publishers_bundle_still_counts() -> None:
    stmts = _oo_bundle()
    stmts.append({**stmts[3], "statementId": "r3", "recordId": "rel-r3",
                  "declarationSubject": "GB-COH-00102498",
                  "recordDetails": {**stmts[3]["recordDetails"],
                                    "subject": "GB-COH-00102498",
                                    "interestedParty": "GB-COH-00000002"}})
    entries = disclosure.entries_from_statements(
        "companies_house", stmts, AS_OF, subject_ids=["s-parent"])
    assert entries == [{"value": "declared", "covers": "beneficial_owners", "count": 1}]


def test_subject_ids_from_other_sources_fall_back_to_the_stamped_subject() -> None:
    payload = {"company_number": "00012345",
               "profile": {"company_name": "Owned Ltd", "company_number": "00012345"},
               "officers": {"items": []},
               "pscs": {"items": [{"kind": "individual-person-with-significant-control",
                                   "name": "Jane Doe", "notified_on": "2017-01-01",
                                   "natures_of_control": ["ownership-of-shares-75-to-100-percent"]}]}}
    entries = disclosure.entries_from_statements(
        "companies_house", _ch(payload), AS_OF, subject_ids=["gleif-only"])
    assert [e["value"] for e in entries] == ["declared"]


# --- a note card is "no record", never "Not public" ------------------------------

_NOTE_CARD_BUILDERS = (
    "ariregister", "onrc_romania", "jar_lithuania", "edr_ukraine", "bg_tr",
    "cyprus_drcor", "ica_israel", "si_prs", "nta_japan", "oece_rnp",
    "sii_chile", "bce_belgium", "corporations_canada",
)


@pytest.mark.parametrize("source_id", _NOTE_CARD_BUILDERS)
def test_an_index_miss_note_card_carries_not_found(source_id: str) -> None:
    """Coverage, the MCP ``sources`` row and the disclosure status all read
    ``raw.not_found`` to tell a note card from a record. Bulgaria's card left
    it out, so a company missing from the open data counted as "with data"
    and its beneficial owners fell through to "Not public" (19 Nov 2026)."""
    from opencheck.routers import hit_builders
    from opencheck.routers.lookup import _LookupCtx

    builder = getattr(hit_builders, f"_bh_{source_id}")
    raw = {"not_found": True, "is_stub": False, "coverage_note": "not in the index"}
    hit = builder(raw, "831391124", _LookupCtx(lei="254900GJOBKSEBN2NA75", legal_name="X"))
    assert hit.raw.get("not_found") is True
    assert hit.identifiers == {}


def test_a_bulgarian_company_missing_from_the_open_data_is_no_record() -> None:
    """СДРУЖЕНИЕ БЪЛГАРСКА СТОПАНСКА КАМАРА (254900GJOBKSEBN2NA75): the index
    holds no entry since 2021. Bulgaria's register access is restricted, but
    the open data publishes owners, so the honest value is the source's
    absence of a record — not "restricted"."""
    from opencheck.routers.hit_builders import _bh_bg_tr
    from opencheck.routers.lookup import _LookupCtx

    card = _bh_bg_tr(
        {"not_found": True, "is_stub": False, "coverage_note": "no entry since 2021"},
        "831391124", _LookupCtx(lei="254900GJOBKSEBN2NA75", legal_name="X"),
    ).model_dump()
    knowability = {"code": "BG", "access": "legitimate_interest", "stated_absence": False}
    hints = {"bg_tr": disclosure.bundle_hints("bg_tr", card["raw"])}
    out = _lookup([], [card], knowability=knowability, hints=hints, countries={"bg_tr": "BG"})
    assert out["sources"]["bg_tr"]["entries"] == [{"value": "no_record", "covers": None}]


# --- a role on the register is not an owner declaration (7 Dec 2026) -----------

#: Riho Hint FIE (10764690, LEI 984500483HB810D5AC29), as the index reads it:
#: the register's page says "Sole trader" and "The legal person is not
#: required to provide data of the beneficial owners" (checked 7 Dec 2026).
_FIE = {
    "source_id": "ariregister", "registry_code": "10764690", "name": "Riho Hint",
    "legal_form": "Füüsilisest isikust ettevõtja", "status": "Entered into the register",
    "status_code": "R", "registration_date": "2001-06-06", "tier": "index", "cut": "2026-12-01",
    "officers": [{
        "kirje_id": 5, "isiku_tyyp": "F", "isiku_roll": "FIE",
        "isiku_roll_tekstina": "Füüsilisest isikust ettevõtja", "eesnimi": "Riho",
        "nimi_arinimi": "Hint", "isikukood_hash": "92a3b4c5-d6e7-58f9-0123-456789012345",
        "algus_kpv": "06.06.2001",
    }],
    "shareholders": [], "beneficial_owners": [], "general": {"bo_obliged": False},
    "is_stub": False,
}


def _fie_statements() -> list[dict]:
    from opencheck.bods.mapper import map_ariregister

    return stamp_bundle(list(map_ariregister(dict(_FIE))), source_id="ariregister",
                        hit_id="10764690")


def test_a_sole_traders_proprietor_is_not_a_declared_beneficial_owner() -> None:
    statements = _fie_statements()
    rels = [s for s in statements if s["recordType"] == "relationship"]
    assert rels and all(
        "beneficialOwnershipOrControl" not in i
        for r in rels for i in r["recordDetails"]["interests"]
    )
    assert disclosure.entries_from_statements("ariregister", statements, AS_OF) == []


def test_a_sole_trader_reads_exempt_and_no_shares() -> None:
    hints = {"ariregister": disclosure.bundle_hints("ariregister", dict(_FIE))}
    out = _lookup(_fie_statements(), [_hit("ariregister")], hints=hints)
    entries = out["sources"]["ariregister"]["entries"]
    assert [(e["value"], e["covers"]) for e in entries] == [
        ("none_exist", "shareholders"),
        ("exempt", "beneficial_owners"),
    ]
    assert "declared" not in out["sources"]["ariregister"]["values"]
    assert any(disclosure.EE_SOLE_TRADER_SHARES in (e.get("details") or []) for e in entries)


def test_the_sole_trader_finding_has_no_shareholder_clause() -> None:
    from opencheck.findings import finding_ariregister

    sentence = finding_ariregister(dict(_FIE)) or ""
    assert "shareholder" not in sentence
    assert "beneficial owners not required" in sentence


def _rel(*interests: dict) -> list[dict]:
    from opencheck.bods.statements import make_relationship_statement

    return [make_relationship_statement(
        source_id="edr_ukraine", local_id="x", subject_statement_id="s",
        interested_party_statement_id="p", interested_party_type="person",
        interests=list(interests),
    )]


@pytest.mark.parametrize(
    ("interest", "expected"),
    [
        # A declaration: the register states the flag, either way.
        ({"type": "otherInfluenceOrControl", "beneficialOwnershipOrControl": True},
         "beneficial_owners"),
        ({"type": "otherInfluenceOrControl", "beneficialOwnershipOrControl": False},
         "beneficial_owners"),
        # A holding, sized or not.
        ({"type": "shareholding"}, "shareholders"),
        ({"type": "unknownInterest"}, "shareholders"),
        # A role, with no flag and no holding: nothing declared.
        ({"type": "otherInfluenceOrControl"}, None),
        ({"type": "controlByLegalFramework"}, None),
    ],
)
def test_what_one_relationship_declares(interest: dict, expected: str | None) -> None:
    rd = _rel(dict(interest, directOrIndirect="direct"))[0]["recordDetails"]
    got = disclosure._owner_covers(rd["interests"], ("beneficial_owners", "shareholders"))
    assert got == expected


def test_a_shareholders_only_source_reads_every_relationship_as_a_holder() -> None:
    assert disclosure._owner_covers([{"type": "otherInfluenceOrControl"}], ("shareholders",)) \
        == "shareholders"
