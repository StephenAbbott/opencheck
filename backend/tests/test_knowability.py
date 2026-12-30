"""Phase 223 — the per-jurisdiction "what is knowable" statement.

Three families of guard:

* **coverage** — every jurisdiction an adapter reads has a row, every row
  has a name, a code and a source; the EU/EEA set is complete;
* **voice** — no sentence uses a word that turns a register fact into a
  judgement, absence is stated rather than omitted, and the sentence flips
  on the dates in the data with no code change;
* **parity** — ``bo_access.notice_for`` (now a view over the same data) and
  ``bo_regimes`` thresholds agree with what the table says.
"""

from __future__ import annotations

import json
import re
from datetime import date, timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import opencheck.knowability as know
from opencheck.app import app
from opencheck.bods.bo_regimes import REGIMES
from opencheck.knowability import (
    ACCESS_STATUSES,
    BANNED_VOCABULARY,
    JURISDICTIONS,
    BoRegister,
    Jurisdiction,
    KnowabilityStatement,
    chain_jurisdictions,
    opencheck_reads,
    statement_for,
    statements_for,
)
from opencheck.sources import REGISTRY

_TODAY = date(2026, 9, 18)
_EU_EEA = set(
    "AT BE BG HR CY CZ DK EE FI FR DE GR HU IE IT LV LT LU MT NL PL PT RO SK SI ES SE IS LI NO".split()
)


# ----------------------------------------------------------------------
# Coverage
# ----------------------------------------------------------------------
def test_every_adapter_jurisdiction_has_a_row() -> None:
    missing = sorted(
        {
            (a.info.country or "").upper()
            for a in REGISTRY.values()
            if a.info.country and a.info.country.upper() not in JURISDICTIONS
        }
    )
    assert not missing, f"adapter jurisdictions with no row in jurisdictions.json: {missing}"


def test_every_eu_eea_state_has_a_row() -> None:
    assert _EU_EEA <= set(JURISDICTIONS), sorted(_EU_EEA - set(JURISDICTIONS))


def test_chain_jurisdictions_from_the_ticket_have_rows() -> None:
    # KY, VG, BM, JE, GG, IM, LU — the Phase 223 scope decision (18 Sept 2026).
    for code in ("KY", "VG", "BM", "JE", "GG", "IM", "LU"):
        assert code in JURISDICTIONS, code


def test_rows_are_well_formed() -> None:
    for code, j in JURISDICTIONS.items():
        assert code == j.code
        assert j.name.strip(), code
        if j.bo_register.access is not None:
            assert j.bo_register.access in ACCESS_STATUSES, code
        for s in j.sources:
            assert s.url.startswith("https://") or s.url.startswith("http://"), (code, s.url)


def test_a_verified_row_carries_the_date_and_an_unverified_row_says_so() -> None:
    statuses = {j.review_status for j in JURISDICTIONS.values()}
    assert statuses <= {"verified", "unverified"}
    for j in JURISDICTIONS.values():
        st = statement_for(j.code, _TODAY)
        assert st.review_status == j.review_status
        assert (st.last_verified is not None) == (j.last_verified is not None)


def test_data_file_is_generated_not_hand_edited() -> None:
    raw = json.loads(
        (Path(__file__).resolve().parents[1] / "opencheck" / "data" / "jurisdictions.json").read_text()
    )
    assert "sync_jurisdictions.py" in raw["_comment"]
    assert raw["notion_data_source_id"] == "b6be86df-6d76-422b-93bd-f1ece5a99781"
    assert raw["generated_at"]


# ----------------------------------------------------------------------
# Voice
# ----------------------------------------------------------------------
_BANNED_RE = re.compile(r"\b(" + "|".join(re.escape(w) for w in BANNED_VOCABULARY) + r")\w*\b", re.I)


@pytest.mark.parametrize("code", sorted(JURISDICTIONS) + ["XX", "ZZ-1"])
def test_no_sentence_uses_risk_vocabulary(code: str) -> None:
    st = statement_for(code, _TODAY)
    hit = _BANNED_RE.search(st.sentence)
    assert hit is None, f"{code}: {hit.group(0)!r} in {st.sentence!r}"


def test_every_sentence_is_capitalised_and_full_stopped() -> None:
    for code in JURISDICTIONS:
        st = statement_for(code, _TODAY)
        assert st.sentences, code
        for s in st.sentences:
            assert s[0].isupper() and s.endswith("."), (code, s)
        assert st.sentence == " ".join(st.sentences)


def test_unknown_jurisdiction_is_a_stated_absence_not_silence() -> None:
    st = statement_for("XX", _TODAY)
    assert st.stated_absence is True
    assert st.review_status == "absent"
    assert "holds no register notes" in st.sentence
    assert "says nothing about what" in st.sentence
    assert st.opencheck_reads == []


def test_unknown_jurisdiction_is_named_when_pycountry_knows_it() -> None:
    st = statement_for("AQ", _TODAY)  # Antarctica has no row
    assert st.stated_absence is True
    assert "Antarctica" in st.sentence or "AQ" in st.sentence


def test_a_subdivision_falls_back_to_its_country() -> None:
    assert statement_for("US-DE", _TODAY).code == "US"


def test_absence_of_an_adapter_is_stated_in_the_reads_sentence() -> None:
    st = statement_for("KY", _TODAY)
    assert st.opencheck_reads == []
    assert "OpenCheck reads no Cayman Islands register" in st.sentence
    assert "says nothing about what the Cayman Islands holds" in st.sentence


def test_an_adapter_that_reads_beneficial_owners_is_said_to() -> None:
    st = statement_for("GB", _TODAY)
    ids = {s.source_id for s in st.opencheck_reads}
    assert "companies_house" in ids
    assert any(s.reads_beneficial_owners for s in st.opencheck_reads if s.source_id == "companies_house")
    assert "OpenCheck reads beneficial owners from" in st.sentence


def test_an_adapter_that_reads_only_the_company_register_is_not_credited_with_owners() -> None:
    # KvK: the UBO register is a separate, restricted product OpenCheck does
    # not read, and the open data it does read names no one at all (Wet
    # hergebruik van overheidsinformatie art. 2(1)(h); KvK, 17 Nov 2026).
    st = statement_for("NL", _TODAY)
    assert st.opencheck_reads and not any(s.reads_beneficial_owners for s in st.opencheck_reads)
    assert "not officers or owners" in st.sentence


def test_opencheck_reads_is_derived_from_the_registry() -> None:
    for code in JURISDICTIONS:
        expected = sorted(
            sid for sid, a in REGISTRY.items() if (a.info.country or "").upper() == code
        )
        assert [s.source_id for s in opencheck_reads(code)] == expected, code


def test_reads_beneficial_owners_agrees_with_bo_regimes() -> None:
    for code in JURISDICTIONS:
        for s in opencheck_reads(code):
            regime = REGIMES.get(s.source_id)
            # assert_true, or the register's own flag passed through
            # (copy_verbatim: Mongolia's ultimate-owner rows).
            expected = bool(regime) and bool(
                {"assert_true", "copy_verbatim"} & set(regime.record_kinds.values())
            )
            assert s.reads_beneficial_owners == expected, s.source_id


# ----------------------------------------------------------------------
# The sentence flips on the data, never on code
# ----------------------------------------------------------------------
def _fixture(**bo: object) -> Jurisdiction:
    return Jurisdiction(code="EE", name="Estonia", bo_register=BoRegister(**bo))


def test_estonia_shape_public_then_restricted_flips_on_the_date(monkeypatch) -> None:
    """The Estonia fixture: public today, a restriction announced for a
    future date, then restricted. The sentence changes with the date alone."""
    public = _fixture(name="e-Business Register", access="public", next_change_expected=date(2030, 7, 10))
    monkeypatch.setitem(JURISDICTIONS, "EE", public)
    before = statement_for("EE", date(2030, 7, 1))
    assert "is open to the public" in before.sentence
    assert "a change is announced for 10 July 2030" in before.sentence
    on_day = statement_for("EE", date(2030, 7, 10))
    assert "a change is announced" not in on_day.sentence  # the date has passed; the table must be updated

    restricted = _fixture(
        name="e-Business Register", access="legitimate_interest", access_since=date(2030, 7, 10)
    )
    monkeypatch.setitem(JURISDICTIONS, "EE", restricted)
    after = statement_for("EE", date(2030, 8, 1))
    assert (
        "accessible to authorities and obliged entities, and to others on legitimate interest, "
        "since 10 July 2030"
    ) in after.sentence


def test_an_announced_change_survives_a_long_register_name(monkeypatch) -> None:
    """Poland's shape: the register's name and date fill the 140-character
    sentence, so the announced change gets a sentence of its own."""
    poland = _fixture(
        name="Centralny Rejestr Beneficjentów Rzeczywistych (CRBR)",
        access="public",
        access_since=date(2019, 10, 13),
        next_change_expected=date(2027, 10, 1),
    )
    monkeypatch.setitem(JURISDICTIONS, "EE", poland)
    before = statement_for("EE", date(2027, 9, 30)).sentence
    assert (
        "(current arrangement since 13 Oct 2019). A change is announced for 1 Oct 2027."
    ) in before
    assert "change is announced" not in statement_for("EE", date(2027, 10, 1)).sentence


def test_every_announced_change_is_stated_once() -> None:
    """No row of the table loses its announced date, or says it twice."""
    for code, j in JURISDICTIONS.items():
        nxt = j.bo_register.next_change_expected
        if nxt is None or j.bo_register.access is None:
            continue
        sentence = statement_for(code, nxt - timedelta(days=1)).sentence
        assert sentence.lower().count("a change is announced for") == 1, code


def test_lower_rungs_name_the_amld_floor(monkeypatch) -> None:
    """Every tier below public says that authorities and obliged entities can
    see the register — the ladder agreed 18 Sept 2026 — so "legitimate
    interest" is never read as "banks are locked out too". Sweden's shape
    (LIA in law, no route yet) is said in those words, not as "closed"."""
    monkeypatch.setitem(
        JURISDICTIONS, "SE", _fixture(name="BO register", access="restricted_no_lia_route_yet")
    )
    se = statement_for("SE", _TODAY).sentence
    assert "accessible to authorities and obliged entities" in se
    assert "legitimate-interest route is provided for in law but is not yet open" in se
    assert "closed" not in se

    ie_fixture = _fixture(
        access="authorities_and_obliged_entities_only", next_change_expected=date(2026, 11, 10)
    )
    monkeypatch.setitem(JURISDICTIONS, "IE", ie_fixture)
    ie = statement_for("IE", date(2026, 9, 18)).sentence
    assert "open to authorities and obliged entities only" in ie
    assert "a change is announced for 10 Nov 2026" in ie


def test_authorities_only_says_obliged_entities_are_left_out(monkeypatch) -> None:
    """Argentina's shape: banks get the owners from the customer, not the register."""
    from opencheck.ownership_paths import _country_limit

    monkeypatch.setitem(JURISDICTIONS, "AR", _fixture(name="BO register", access="authorities_only"))
    ar = statement_for("AR", _TODAY).sentence
    assert "open to authorities only. Obliged entities have no direct access." in ar
    assert _country_limit("AR") == "The beneficial ownership register in Argentina is not open to the public."


@pytest.mark.parametrize("access", ACCESS_STATUSES)
def test_every_access_status_has_a_sentence(access: str, monkeypatch) -> None:
    monkeypatch.setitem(JURISDICTIONS, "EE", _fixture(name="Register", access=access))
    st = statement_for("EE", _TODAY)
    assert st.sentences[0].endswith(".")
    assert _BANNED_RE.search(st.sentence) is None


def test_unrecorded_access_is_said_to_be_unrecorded(monkeypatch) -> None:
    monkeypatch.setitem(JURISDICTIONS, "EE", _fixture())
    st = statement_for("EE", _TODAY)
    assert st.access is None
    assert "is not yet recorded here" in st.sentence


def test_recorded_sentence_reads_the_fields(monkeypatch) -> None:
    monkeypatch.setitem(
        JURISDICTIONS,
        "EE",
        _fixture(
            name="Register",
            access="public",
            threshold_wording="more than 25 %",
            fields_published=["names", "percentage_bands"],
            reporting_basis="first_qualifying_link",
            verification="identity_verified",
        ),
    )
    st = statement_for("EE", _TODAY)
    s2 = " ".join(st.sentences[1:3])
    assert "holders of more than 25 %" in s2
    assert "in percentage bands" in s2
    assert "first qualifying link" in s2
    assert "Identities are verified but the holdings claimed are not." in s2


def test_no_register_has_no_recorded_sentence(monkeypatch) -> None:
    monkeypatch.setitem(JURISDICTIONS, "EE", _fixture(access="no_register", threshold_wording="25 %"))
    st = statement_for("EE", _TODAY)
    assert len(st.sentences) == 2  # access + reads; nothing is "recorded" by a register that does not exist


def test_statements_for_dedupes_and_keeps_order() -> None:
    sts = statements_for(["gb", "KY", "GB", "", "ky"], _TODAY)
    assert [s.code for s in sts] == ["GB", "KY"]


# ----------------------------------------------------------------------
# Parity with the source-keyed registries
# ----------------------------------------------------------------------
def test_thresholds_agree_with_bo_regimes_where_both_are_recorded() -> None:
    """A source-level regime and the jurisdiction row must not quote two
    different thresholds for the same register."""
    for regime in REGIMES.values():
        if not regime.jurisdiction_code or not regime.threshold_wording:
            continue
        j = JURISDICTIONS.get(regime.jurisdiction_code)
        if j is None or not j.bo_register.threshold_wording:
            continue
        assert _norm(j.bo_register.threshold_wording) == _norm(regime.threshold_wording), (
            regime.source_id,
            j.bo_register.threshold_wording,
            regime.threshold_wording,
        )


def _norm(s: str) -> str:
    return re.sub(r"\s+", "", s.lower().replace("%", "").replace("percent", ""))


def test_bo_access_is_a_view_over_the_same_data() -> None:
    from opencheck.bo_access import BO_ACCESS, notice_for

    for code, entry in BO_ACCESS.items():
        j = JURISDICTIONS[code]
        assert j.eu_eea
        access = j.bo_register.access
        if access in {"legitimate_interest", "restricted_no_lia_route_yet", "authorities_and_obliged_entities_only", "authorities_only"}:
            assert entry.restricted_from == j.bo_register.access_since
            assert notice_for(code, _TODAY) is not None
        else:
            assert access in {"public", "public_with_registration_or_justification"}
            assert entry.restricted_from == j.bo_register.next_change_expected
    # A public register with no announced change has no footnote.
    for code, j in JURISDICTIONS.items():
        if j.eu_eea and j.bo_register.access == "public" and j.bo_register.next_change_expected is None:
            assert notice_for(code, _TODAY) is None, code


# ----------------------------------------------------------------------
# Chain helper (Phase C wires it; the walk ships now)
# ----------------------------------------------------------------------
def _entity(sid: str, code: str) -> dict:
    return {
        "statementId": sid,
        "recordId": sid,
        "recordType": "entity",
        "recordDetails": {"entityType": {"type": "registeredEntity"}, "jurisdiction": {"code": code}},
    }


def _rel(sid: str, subject: str, party: str, *, ended: bool = False) -> dict:
    return {
        "statementId": sid,
        "recordId": sid,
        "recordType": "relationship",
        "recordStatus": "closed" if ended else "new",
        "recordDetails": {
            "subject": subject,
            "interestedParty": party,
            "interests": [{"type": "shareholding"}],
        },
    }


def test_chain_jurisdictions_walks_upwards_subject_first_including_ended_links() -> None:
    bods = [
        _entity("subj", "GB"),
        _entity("hold", "KY"),
        _entity("top", "BM"),
        _entity("former", "VG"),
        _entity("sub", "FR"),  # a subsidiary — below the subject, never on the path
        _rel("r1", "subj", "hold"),
        _rel("r2", "hold", "top"),
        _rel("r3", "subj", "former", ended=True),
        _rel("r4", "sub", "subj"),
    ]
    codes = chain_jurisdictions(bods, "subj")
    assert codes[0] == "GB"
    assert set(codes) == {"GB", "KY", "BM", "VG"}
    assert "FR" not in codes


def test_chain_jurisdictions_without_a_subject_is_empty() -> None:
    assert chain_jurisdictions([_entity("a", "GB")], None) == []
    assert chain_jurisdictions([_entity("a", "GB")], "nope") == []


# ----------------------------------------------------------------------
# The endpoint
# ----------------------------------------------------------------------
@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def test_endpoint_answers_known_and_unknown_codes_alike(client: TestClient) -> None:
    r = client.get("/knowability", params={"jurisdictions": "gb,KY,XX"})
    assert r.status_code == 200
    body = r.json()
    codes = [s["code"] for s in body["statements"]]
    assert codes == ["GB", "KY", "XX"]
    assert body["statements"][2]["stated_absence"] is True
    assert "GB" in body["known_codes"]
    assert body["as_of"]
    assert "max-age" in r.headers.get("cache-control", "")
    KnowabilityStatement.model_validate(body["statements"][0])


def test_endpoint_requires_a_code(client: TestClient) -> None:
    assert client.get("/knowability").status_code == 422


# ----------------------------------------------------------------------
# The review document is generated — a stale copy fails the build
# ----------------------------------------------------------------------
def test_docs_knowability_md_is_in_sync_with_the_data() -> None:
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "generate_knowability_doc",
        Path(__file__).resolve().parents[1] / "scripts" / "generate_knowability_doc.py",
    )
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    current = mod.OUT_PATH.read_text(encoding="utf-8")
    assert mod._strip_dates(current) == mod._strip_dates(mod.render()), (
        "docs/knowability.md is stale — run python3 backend/scripts/generate_knowability_doc.py"
    )


# ----------------------------------------------------------------------
# Phase 224 — the ``knowability`` lookup event and its fold
# ----------------------------------------------------------------------
def test_knowability_event_payload_is_the_statement_plus_as_of() -> None:
    from opencheck.routers.lookup import _knowability_payload

    day = date(2026, 9, 18)
    payload = _knowability_payload("GB", day)
    assert payload["as_of"] == "2026-09-18"
    assert payload["code"] == "GB"
    # Round-trips through the JSON a saved report stores, and validates
    # back into the model (``as_of`` is an extra the event adds).
    again = json.loads(json.dumps(payload))
    again.pop("as_of")
    assert KnowabilityStatement.model_validate(again).sentence == payload["sentence"]


def test_knowability_event_falls_back_from_a_us_state_to_the_country() -> None:
    from opencheck.routers.lookup import _knowability_payload

    assert _knowability_payload("US-DE", _TODAY)["code"] == "US"


def test_fold_carries_the_knowability_event_as_recorded(monkeypatch) -> None:
    """A saved report replays the sentence that was true on the day it ran:
    the fold copies the event payload and never re-renders it from today's
    table or today's clock (Phase 218's no-clock rule)."""
    from opencheck import lookup_replay
    from opencheck.routers import lookup as lookup_mod

    frozen = lookup_mod._knowability_payload("EE", date(2026, 1, 1))
    frozen["sentence"] = "Frozen sentence from the day of the run."

    def _boom(*_a, **_k):  # pragma: no cover - the assertion is that it is not called
        raise AssertionError("fold must not re-render the knowability statement")

    monkeypatch.setattr(lookup_replay, "knowability_statement_for", _boom)
    events = [
        ("gleif_done", {"lei": "X", "legal_name": "Co", "jurisdiction": "EE", "derived_identifiers": {}}),
        ("knowability", frozen),
        ("risk_signals", {"signals": [], "degraded_sources": [], "verdict": None}),
        ("done", {"bods_issues": [], "license_notices": [], "run_completed_at": "2026-01-01T00:00:00Z"}),
    ]
    folded = lookup_mod.fold_lookup_events("X", events)
    assert folded.knowability == frozen
    assert folded.knowability["sentence"] == "Frozen sentence from the day of the run."


def test_fold_without_the_event_leaves_the_field_none() -> None:
    """Payloads recorded before Phase 224 still validate, with no statement."""
    from opencheck.routers.lookup import fold_lookup_events

    folded = fold_lookup_events(
        "X",
        [
            ("gleif_done", {"lei": "X", "legal_name": None, "jurisdiction": None, "derived_identifiers": {}}),
            ("done", {"bods_issues": [], "license_notices": []}),
        ],
    )
    assert folded.knowability is None


# ----------------------------------------------------------------------
# Phase 226 — the chain in path order, keyed on the LEI, read back frozen
# ----------------------------------------------------------------------
def test_chain_jurisdictions_is_in_path_order_not_statement_id_order() -> None:
    from opencheck.knowability import chain_jurisdictions

    # Statement ids chosen so alphabetical order would put the top first.
    bods = [
        _entity("subj", "GB"),
        _entity("z-mid", "KY"),
        _entity("a-top", "BM"),
        _rel("r1", "subj", "z-mid"),
        _rel("r2", "z-mid", "a-top"),
    ]
    assert chain_jurisdictions(bods, "subj") == ["GB", "KY", "BM"]


def test_chain_for_lei_starts_from_every_statement_carrying_the_lei() -> None:
    from opencheck.knowability import chain_for_lei

    lei = "213800LH1BZH3DI6G760"
    gleif = _entity("g", "GB")
    gleif["recordDetails"]["identifiers"] = [{"scheme": "XI-LEI", "id": lei}]
    coh = _entity("c", "GB")
    coh["recordDetails"]["identifiers"] = [{"scheme": "XI-LEI", "id": lei}, {"scheme": "GB-COH", "id": "1"}]
    bods = [gleif, coh, _entity("hold", "KY"), _rel("r1", "c", "hold")]  # only the CH statement has the owner edge
    payload = chain_for_lei(lei, bods, date(2026, 9, 18))
    assert payload["subject"] == "GB"
    assert payload["codes"] == ["GB", "KY"]
    assert [st["code"] for st in payload["statements"]] == ["GB", "KY"]
    assert payload["as_of"] == "2026-09-18"
    json.dumps(payload)  # JSON-shaped, as a saved report needs


def test_chain_for_lei_without_a_subject_statement_is_empty_not_an_error() -> None:
    from opencheck.knowability import chain_for_lei

    payload = chain_for_lei("529900T8BM49AURSDO55", [], date(2026, 9, 18))
    assert payload == {"subject": None, "codes": [], "statements": [], "as_of": "2026-09-18"}


def test_report_statements_reads_only_the_frozen_fields(monkeypatch) -> None:
    import opencheck.knowability as know

    monkeypatch.setattr(know, "statement_for", lambda *a, **k: (_ for _ in ()).throw(AssertionError("re-rendered")))
    subj = {"code": "GB", "name": "United Kingdom", "sentence": "S", "as_of": "2026-01-01"}
    ky = {"code": "KY", "name": "Cayman Islands", "sentence": "K"}
    out = know.report_statements({
        "knowability": subj,
        "knowability_chain": {"subject": "GB", "codes": ["GB", "KY", "KY"], "statements": [dict(subj), ky, ky]},
    })
    assert out["subject"] == subj
    assert out["chain"] == [ky]  # subject not repeated, duplicates dropped
    assert out["as_of"] == "2026-01-01"
    assert know.report_statements({}) == {"subject": None, "chain": [], "as_of": None}


# --- The threshold sits mid-sentence (the Indonesia capital-letter ticket) --

from opencheck import knowability as _kn  # noqa: E402


def test_a_capitalised_threshold_is_lower_cased_mid_sentence():
    assert _kn.threshold_clause("More than 25% of shares") == (
        "it records holders of more than 25% of shares"
    )
    assert _kn.threshold_clause('"At least 10% of the capital"') == (
        'it records holders of "at least 10% of the capital"'
    )


def test_an_acronym_or_a_figure_keeps_its_case():
    assert _kn.threshold_clause("UBO holdings over 25%") == (
        "it records holders of UBO holdings over 25%"
    )
    assert _kn.threshold_clause("25% or more") == "it records holders of 25% or more"


def test_a_wording_that_names_the_person_is_not_holders_of_a_person():
    assert _kn.threshold_clause("A natural person who holds 25%") == (
        "it records a natural person who holds 25%"
    )


def test_a_quoted_sentence_of_law_is_not_holders_of_a_sentence():
    assert _kn.threshold_clause('"A shareholding of 5% shall be an indication"; or control') == (
        'the law says "a shareholding of 5% shall be an indication"; or control'
    )


def test_tanzania_reads_as_a_sentence_and_dates_its_access():
    st = statement_for("TZ", date(2026, 12, 24))
    assert "open to authorities and obliged entities only, since 2 Oct 2026" in st.sentence
    assert 'The law says "a shareholding of five percent or more' in st.sentence


def test_no_row_puts_a_capital_or_a_person_after_holders_of():
    """Every row of the synced table, whatever its access status today."""
    import re

    rows = [j for j in _kn.JURISDICTIONS.values() if j.bo_register.threshold_wording]
    assert rows
    for j in rows:
        clause = _kn.threshold_clause(j.bo_register.threshold_wording)
        rest = clause.removeprefix("it records holders of ").lstrip("\"'“‘(")
        first = rest.split(" ", 1)[0]
        assert not (first[:1].isupper() and not first.isupper()), (j.code, clause)
        assert not re.match(r"it records holders of (a|an|any|the) ", clause), (j.code, clause)


def test_australia_reads_the_abr_for_the_record_only() -> None:
    """ABN Lookup publishes no officers or holders; the sentence said it did
    (weekly production explorer, 30 Nov 2026, EIGHTCAP GROUP PTY LTD)."""
    st = statement_for("AU", date(2026, 11, 30))
    assert "officers and registered holdings" not in st.sentence
    assert "for the register record only" in st.sentence
    abr = [s for s in st.opencheck_reads if s.source_id == "abr_australia"]
    assert abr and abr[0].reads_people is False


def test_denmark_names_the_partners_cvr_is_read_for() -> None:
    """The CVR card lists a partnership's fully liable partners; the sentence
    said CVR was read "for the register record only, not officers or owners"
    (weekly production explorer, 14 Dec 2026, Marslund I/S). Partners are
    never shareholders, so the sentence must not credit CVR with holdings."""
    st = statement_for("DK", date(2026, 12, 14))
    cvr = [s for s in st.opencheck_reads if s.source_id == "cvr_denmark"]
    assert cvr and cvr[0].reads_people is False
    assert "for the register record only" not in st.sentence
    assert "for the register record and a partnership's partners" in st.sentence
    assert "officers and registered holdings" not in st.sentence
    assert "shareholders" not in st.sentence.replace("not shareholders", "")


def test_a_record_only_source_beside_a_people_source_is_not_named_for_officers() -> None:
    """Romania: ONRC draws officers and holders, ANAF only the record. The
    officers sentence names the source that reads them, not both."""
    st = statement_for("RO", date(2026, 11, 30))
    names = {s.source_id: s for s in st.opencheck_reads}
    assert names["anaf_romania"].reads_people is False
    if "officers and registered holdings" in st.sentence:
        assert names["anaf_romania"].name not in st.sentence


def test_no_published_threshold_is_marked_unconfirmed() -> None:
    """The sync leaves out a threshold the Notion table marks "legal wording
    to confirm" (read off a comparison chart, not the law)."""
    for code, j in JURISDICTIONS.items():
        assert "to confirm" not in (j.bo_register.threshold_wording or "").lower(), code


#: Long enough for the longest real name in use (Paraguay's, 119 characters).
_MAX_REGISTER_NAME = 120


def test_a_register_name_that_opens_a_sentence_is_a_name() -> None:
    """Once a row has an access status, its "National BO register" value opens
    the "What can be known" sentence ("<register> is open to the public"). A
    description there garbles it: Mongolia's read "…; ultimate owners published
    on its open data portal is open to the public", and Namibia's ran three
    sentences before "is open to the public after registration". A description
    belongs in Notes; the column holds a name, at most one bracketed aside."""
    for code, j in JURISDICTIONS.items():
        name = j.bo_register.name
        if not j.bo_register.access or not name:
            continue
        assert ";" not in name, f"{code}: {name!r}"
        assert not re.search(r"\.\s+[A-Z]", name), f"{code}: {name!r}"
        assert len(name) <= _MAX_REGISTER_NAME, f"{code}: {len(name)} characters"


def test_mongolia_and_namibia_sentences_read_as_sentences() -> None:
    today = date(2026, 12, 17)
    mn = statement_for("MN", today).sentence
    na = statement_for("NA", today).sentence
    assert mn.startswith(
        "State Registry of Legal Entities (General Authority for State Registration) "
        "is open to the public (current arrangement since 1 May 2022)."
    ), mn
    assert na.startswith(
        "Register of beneficial owners (Registrar of Companies and Close Corporations, BIPA) "
        "is open to the public after registration or a stated reason, since 21 July 2023."
    ), na



@pytest.mark.parametrize(
    "wording",
    [
        "25% shareholding (chart value; legal wording to confirm)",
        "25% shareholding (per FATF MER 2026 para 128; statutory wording still to confirm)",
    ],
)
def test_sync_leaves_out_any_threshold_still_to_confirm(wording: str) -> None:
    """A threshold read off a chart and one taken from an assessment report
    both say they are not yet the law's words; neither is published."""
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
    import sync_jurisdictions as sync

    row = {prop: None for prop in sync._COLUMNS}
    row.update({"Country": "Mexico", "ISO code": "MX", "Threshold wording": wording})
    assert sync.transform([row])[0]["bo_register"]["threshold_wording"] is None

# ----------------------------------------------------------------------
# The path panel's words (the BO-registers wording ticket, 1 Dec 2026)
# ----------------------------------------------------------------------
_CHAIN_TS = Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib" / "knowabilityChain.ts"


def _ts_const(name: str) -> str:
    import re as _re

    m = _re.search(rf'export const {name} = "([^"]*)";', _CHAIN_TS.read_text(encoding="utf-8"))
    assert m, f"{name} not found in knowabilityChain.ts"
    return m.group(1)


@pytest.mark.parametrize(
    "name", ["CHAIN_HEADING", "CHAIN_NOTE", "CHAIN_ROW_LABEL", "BY_COUNTRY_LEAD", "BY_COUNTRY_LINK"]
)
def test_the_panel_words_match_the_frontend(name: str) -> None:
    """The FullCheck panel, the PDF/Markdown section and the MCP block say the
    same words: the backend constants are parsed against the TypeScript."""
    assert getattr(know, name) == _ts_const(name)


def test_the_panel_words_name_the_beneficial_ownership_register() -> None:
    """The panel is about each country's BO register; nothing in its words
    judges the company."""
    for text in (know.CHAIN_HEADING, know.CHAIN_NOTE, know.CHAIN_ROW_LABEL):
        assert "beneficial ownership register" in text.lower()
        assert not any(w in text.lower().split() for w in know.BANNED_VOCABULARY)


def test_by_country_url_opens_on_the_country_and_refuses_anything_else() -> None:
    assert know.by_country_url("GB") == "https://opencheck.world/sources?country=GB#by-country"
    assert know.by_country_url("us-ny") == "https://opencheck.world/sources?country=US-NY#by-country"
    assert know.by_country_url(None) == know.BY_COUNTRY_URL
    assert know.by_country_url("<script>") == know.BY_COUNTRY_URL


# ----------------------------------------------------------------------
# "the" before country names (the "in Bahamas" ticket, 2 Dec 2026)


def test_names_that_take_the_read_with_it_in_every_sentence() -> None:
    """No sentence puts a name from ``ARTICLE_CODES`` bare after "in",
    "for" or "what", and the attributive "no Bahamas register" stays bare."""
    today = date(2026, 12, 2)
    checked = 0
    for code in sorted(know.ARTICLE_CODES):
        st = know.statement_for(code, today)
        bare = st.name
        if bare.lower().startswith("the ") or "," in bare:
            continue
        for word in ("in", "for", "what"):
            assert f" {word} {bare}" not in st.sentence, (code, st.sentence)
        assert f"no the {bare}" not in st.sentence
        assert f"the the {bare}" not in st.sentence
        checked += 1
    assert checked >= 20


def test_the_bahamas_sentence_reads_as_english() -> None:
    st = know.statement_for("BS", date(2026, 12, 2))
    if st.access is None and not st.opencheck_reads:
        assert "companies in the Bahamas is not yet recorded" in st.sentence
        assert "OpenCheck reads no Bahamas register" in st.sentence
        assert "what the Bahamas holds" in st.sentence


@pytest.mark.parametrize(
    ("code", "name", "expected"),
    [
        ("BS", "Bahamas", "the Bahamas"),
        ("PH", "Philippines", "the Philippines"),
        ("us", "United States", "the United States"),
        ("US-DE", "United States", "the United States"),
        ("NL", "Netherlands, Kingdom of the", "Netherlands, Kingdom of the"),
        ("GM", "The Gambia", "The Gambia"),
        ("FM", "Micronesia (Federated States of)", "Micronesia (Federated States of)"),
        ("FR", "France", "France"),
    ],
)
def test_with_article(code: str, name: str, expected: str) -> None:
    assert know.with_article(code, name) == expected


def test_a_sentence_that_opens_with_the_name_is_capitalised() -> None:
    j = know.get_jurisdiction("BS")
    assert j is not None
    rung = j.model_copy(
        update={"bo_register": j.bo_register.model_copy(update={"access": "no_register"})}
    )
    (sentence,) = know._access_sentences(rung, date(2026, 12, 2))
    assert sentence.startswith("The Bahamas keeps no central register")


# ----------------------------------------------------------------------
# Trust registers (the NFIU trust register ticket, 15 Dec 2026)
# ----------------------------------------------------------------------
def test_sync_maps_the_trust_register_columns() -> None:
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
    import sync_jurisdictions as sync

    row = {prop: None for prop in sync._COLUMNS}
    row.update(
        {
            "Country": "Nigeria",
            "ISO code": "NG",
            "Trust register name": "Trust Registration Portal",
            "Trust register URL": "https://apps.nfiu.gov.ng/boi/login",
            "Trust register held by": "fiu",
            "Trust register access since": "2026-11-01",
            "Trust register covers": '["express_trusts", "other_legal_arrangements"]',
        }
    )
    t = sync.transform([row])[0]["trust_register"]
    assert t["name"] == "Trust Registration Portal"
    assert t["held_by"] == "fiu"
    assert t["access_since"] == "2026-11-01"
    assert t["covers"] == ["express_trusts", "other_legal_arrangements"]


def test_every_row_carries_a_trust_register_block_and_nigeria_names_the_nfiu() -> None:
    raw = json.loads(
        (Path(__file__).resolve().parents[1] / "opencheck" / "data" / "jurisdictions.json").read_text()
    )
    assert all("trust_register" in r for r in raw["jurisdictions"])
    ng = _kn.JURISDICTIONS["NG"].trust_register
    assert ng.held_by == "fiu"
    assert ng.url == "https://apps.nfiu.gov.ng/boi/login"
    # Access is set only on a primary source that states it; the NFIU's does not.
    assert ng.access is None
    for j in _kn.JURISDICTIONS.values():
        if j.trust_register.access is not None:
            assert j.trust_register.access in ACCESS_STATUSES, j.code
