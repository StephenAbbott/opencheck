"""Phase 316 — the weekly BODS quality sweep, and the defects its first run found.

The sweep (``opencheck/bods_quality.py``, ``scripts/bods_quality.py``,
``.github/workflows/bods-quality.yml``) reads production and checks every
statement. Its first run against production on 9 Oct 2026 found four live
defects, fixed in this phase and pinned at the bottom of this file:
``country`` as a bare code on ANAF and Firmenbuch addresses, Firmenbuch
dates of birth as ``YYYYMMDD``, ΓΕΜΗ's future term expiries published as
``endDate``, and EITI SOE asserting beneficial ownership by a state body.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import pytest

import opencheck.bods as bods_pkg
from opencheck import bods_quality as bq
from opencheck import provenance
from opencheck.bods.statements import OFFICIAL_REGISTER_SOURCES
from opencheck.provenance import Provenance

TODAY = "2026-10-09"


def _stmt(**over: Any) -> dict[str, Any]:
    st: dict[str, Any] = {
        "statementId": "s1",
        "recordId": "s1",
        "declarationSubject": "s1",  # the subject of its own network
        "recordType": "entity",
        "statementDate": "2026-09-01",
        "publicationDetails": {"publicationDate": TODAY, "publisher": {"name": "OpenCheck"}},
        "source": {
            "type": ["officialRegister"],
            "opencheckSourceId": "companies_house",
            "retrievedAt": "2026-10-09T08:00:00Z",
        },
        "recordDetails": {},
    }
    st.update(over)
    return st


def _checks(findings: list[bq.Finding]) -> list[str]:
    return sorted(f.check for f in findings)


def _run(statements: list[dict[str, Any]], **kw: Any) -> list[bq.Finding]:
    kw.setdefault("official_registers", OFFICIAL_REGISTER_SOURCES)
    return bq.check_statements(statements, today=TODAY, **kw)


# ---------------------------------------------------------------------------
# The rules
# ---------------------------------------------------------------------------


class TestDateRules:
    def test_a_clean_statement_has_no_findings(self):
        assert _run([_stmt()], liveness={"companies_house": "live"}) == []

    def test_dates_after_the_run_fail(self):
        st = _stmt(statementDate="2026-10-10", recordDetails={
            "foundingDate": "2027-01-01",
            "interests": [{"type": "shareholding", "endDate": "2028-10-27"}],
        })
        found = _run([st])
        assert _checks(found).count("date_in_future") == 3
        assert all(f.severity == bq.FAIL for f in found if f.check == "date_in_future")

    def test_claim_or_download_after_publication_fails(self):
        st = _stmt(
            statementDate="2026-10-09",
            publicationDetails={"publicationDate": "2026-10-08"},
            source={"type": ["officialRegister"], "opencheckSourceId": "companies_house",
                    "retrievedAt": "2026-10-09T01:00:00Z"},
        )
        checks = _checks(_run([st]))
        assert "statement_after_publication" in checks
        assert "retrieved_after_publication" in checks

    def test_an_interest_ending_before_it_starts_fails(self):
        st = _stmt(recordType="relationship", recordStatus="closed", recordDetails={
            "interests": [{"type": "shareholding", "startDate": "2020-01-01", "endDate": "2019-01-01"}],
        })
        assert "start_after_end" in _checks(_run([st]))

    def test_a_bulk_source_dated_today_fails_only_under_bulk_liveness(self):
        # No retrievedAt: nothing was declared, so today is the tier-4 fallback.
        st = _stmt(statementDate=TODAY, source={
            "type": ["officialRegister"], "opencheckSourceId": "companies_house"})
        assert "bulk_dated_today" in _checks(_run([st], liveness={"companies_house": "snapshot"}))
        assert "bulk_dated_today" in _checks(_run([st], liveness={"companies_house": "curated"}))
        assert "bulk_dated_today" not in _checks(_run([st], liveness={"companies_house": "live"}))

    def test_a_cut_published_today_is_not_bulk_dated_today(self):
        # Phase 324: ASP Moldova published its 12 Oct 2026 export that morning;
        # the sweep ran the same Monday and flagged nine correctly dated
        # statements. A retrievedAt means a clock was declared, and with no
        # word that the cut is missing, today may be the register's own date.
        st = _stmt(statementDate=TODAY, source={
            "type": ["officialRegister"], "opencheckSourceId": "companies_house",
            "retrievedAt": f"{TODAY}T22:01:18Z"})
        assert "bulk_dated_today" not in _checks(_run([st], liveness={"companies_house": "snapshot"}))

    def test_a_lookup_source_without_a_cut_dated_today_by_its_build_fails(self):
        st = _stmt(statementDate=TODAY)  # retrievedAt today, from the build
        found = _run([st], liveness={"companies_house": "snapshot"},
                     no_cut=frozenset({"companies_house"}))
        assert [f.message for f in found if f.check == "bulk_dated_today"] == [
            "a snapshot source dated today by its build — it declared no cut"
        ]


class TestProvenanceRules:
    def test_cut_as_retrieval_needs_a_snapshot_with_no_declared_cut(self):
        st = _stmt(statementDate="2026-09-02", source={
            "type": ["officialRegister"], "opencheckSourceId": "companies_house",
            "retrievedAt": "2026-09-02T00:00:00Z",
        })
        live = {"companies_house": "snapshot"}
        assert "cut_as_retrieval" in _checks(_run([st], liveness=live, no_cut=frozenset({"companies_house"})))
        # A date-only build beside a separately declared cut is not the defect.
        assert "cut_as_retrieval" not in _checks(_run([st], liveness=live))

    def test_a_read_source_without_retrieved_at_warns(self):
        st = _stmt(source={"type": ["officialRegister"], "opencheckSourceId": "companies_house"})
        found = _run([st], liveness={"companies_house": "live"})
        assert _checks(found) == ["no_retrieved_at"]
        assert found[0].severity == bq.WARN
        # A stub claims no read, so nothing is owed.
        assert _run([st], liveness={"companies_house": "stub"}) == []

    def test_the_publisher_verbatim_source_is_exempt(self):
        st = _stmt(source={"type": ["thirdParty"], "opencheckSourceId": "meip"})
        assert _run([st], liveness={"meip": "snapshot"}) == []

    def test_another_publishers_verbatim_statement_keeps_its_own_block(self):
        """Open Ownership's stored bundles: BODS statements are immutable, so
        their source block is OO's, not OpenCheck's to patch (Phase 317)."""
        st = _stmt(
            publicationDetails={"publicationDate": TODAY,
                                "publisher": {"name": "Open Ownership"}},
            source={"type": ["officialRegister"], "description": "GLEIF"},
        )
        assert _run([st], liveness={"gleif": "snapshot"}) == []
        # The date rules still apply to everything published.
        st["statementDate"] = "2027-01-01"
        assert "date_in_future" in _checks(_run([st]))

    def test_a_source_block_without_an_opencheck_id_warns(self):
        st = _stmt(source={"type": ["officialRegister"], "description": "GLEIF",
                           "retrievedAt": "2026-10-09T08:00:00Z"})
        assert _checks(_run([st])) == ["no_source_id"]

    def test_source_type_must_match_the_official_register_set(self):
        st = _stmt(source={"type": ["officialRegister"], "opencheckSourceId": "opencorporates",
                           "retrievedAt": "2026-10-09T08:00:00Z"})
        assert _checks(_run([st])) == ["source_type"]
        st["source"]["type"] = ["thirdParty"]
        assert _run([st]) == []

    def test_an_ended_relationship_left_open_warns(self):
        subject = _stmt()  # the relationship names it as the network's subject
        st = _stmt(statementId="r1", recordId="r1", recordType="relationship",
                   recordStatus="new", recordDetails={
            "interests": [{"type": "shareholding", "endDate": "2026-03-13"}],
        })
        assert _checks(_run([subject, st])) == ["ended_not_closed"]
        st["recordStatus"] = "closed"
        assert _run([subject, st]) == []
        # One interest still running: the relationship has not ended.
        st["recordStatus"] = "new"
        st["recordDetails"]["interests"].append({"type": "votingRights"})
        assert _run([subject, st]) == []


class TestSchema:
    def test_lib_cove_bods_errors_are_failures_named_by_source(self):
        pytest.importorskip("libcovebods")
        bad = _stmt(recordDetails={
            "isComponent": False, "entityType": {"type": "registeredEntity"},
            "name": "X", "addresses": [{"type": "registered", "address": "A", "country": "RO"}],
        })
        bad["source"]["opencheckSourceId"] = "anaf_romania"
        found = bq.validate_schema([bad])
        assert found and all(f.severity == bq.FAIL for f in found)
        assert any(f.check == "schema" and f.source_id == "anaf_romania" for f in found)

    def test_nothing_to_validate_is_no_finding(self):
        assert bq.validate_schema([]) == []


class TestProfile:
    def test_dating_shape_per_source(self):
        a = _stmt(statementDate="2026-10-09")  # dated by its retrieval day
        b = _stmt(statementId="s2", statementDate="2026-09-01")
        c = _stmt(statementId="s3", source={"opencheckSourceId": "zefix"})
        prof = bq.dating_profile([a, b, c])
        assert prof["companies_house"] == {
            "statements": 2, "with_retrieved_at": 2, "dated_by_retrieval": 1,
            "distinct_statement_dates": 2,
        }
        assert prof["zefix"]["with_retrieved_at"] == 0
        merged = bq.merge_profiles([prof, prof])
        assert merged["companies_house"]["statements"] == 4


# ---------------------------------------------------------------------------
# Subjects, the run, the diff
# ---------------------------------------------------------------------------


def test_deepen_subjects_take_only_what_deepen_can_address():
    from opencheck.sources.probes import PROBES

    subjects = {s.source_id: s for s in bq.deepen_subjects(PROBES)}
    assert subjects["prh"].hit_id == "1852302-9"
    assert subjects["eiti_assessment"].hit_id == "21380068P1DRHMJ8KU70"  # fetch_by_lei
    assert "mca_india" not in subjects  # inactive until it has an API key (Phase 328)
    assert "openaleph" not in subjects  # its fetch takes an entity id, not the LEI
    assert "opensanctions" not in subjects  # a search probe
    assert subjects["asp_moldova"].expect_liveness == frozenset({"snapshot"})


def test_deepen_subjects_reach_the_procurement_sources():
    """Their probes call ``fetch_by_identifiers``, which ``/deepen`` cannot
    send: the sweep of 21 Dec 2026 read clean with no statement from any."""
    from opencheck.sources.probes import PROBES

    subjects = {s.source_id: s for s in bq.deepen_subjects(PROBES)}
    expected = {
        "austender": "64086174781",  # the ABN: fetch refuses the probe's ACN
        "bg_ppa": "103267194",
        "chilecompra": "76481921-7",
        "compras_gov_br": "00.000.000/0001-91",
        "dgcp_dominican": "1-01-00157-7",
        "find_tender_uk": "02174990",
        "mtender_moldova": "1016600004811",
        "prozorro_ukraine": "32490244",
        "seao_quebec": "8811141181",
        "ted_eu": "OW6OFBNCKXC4US5C7523|923 609 016|923609016|no/923609016",
    }
    assert {sid: subjects[sid].hit_id for sid in expected} == expected
    # The indexes that store no supplier name take it from the probe.
    assert all(subjects[sid].legal_name for sid in expected)
    assert subjects["austender"].expect_liveness == frozenset({"snapshot"})


#: Sources with a BODS mapper that the sweep's deepens do not read, and why.
#: A new source belongs here only with a reason; otherwise give its probe a
#: ``deepen_id``.
NOT_DEEPENED = {
    "everypolitician": "a person search with no company; no statement is checked",
    "mca_india": "inactive until it has an API key (Phase 328)",
    "openaleph": "its fetch takes an entity id; the golden-set lookups read it",
    "opensanctions": "a search probe; the golden-set lookups read it",
}


def test_every_mapped_source_has_a_sweep_subject_or_a_reason():
    from opencheck.sources.probes import PROBES

    read = {s.source_id for s in bq.deepen_subjects(PROBES)}
    unread = {sid for sid, p in PROBES.items() if p.bods_mapper and sid not in read}
    assert unread == set(NOT_DEEPENED)


class _Resp:
    def __init__(self, status: int, payload: Any = None, headers: dict | None = None):
        self.status_code = status
        self._payload = payload
        self.headers = headers or {}

    def json(self):
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


class _Client:
    def __init__(self, routes: dict[str, list[_Resp]]):
        self.routes = routes
        self.calls: list[tuple[str, dict]] = []

    def get(self, url: str, params: dict | None = None):
        self.calls.append((url, dict(params or {})))
        key = url.rsplit("/", 1)[-1]
        return self.routes[key].pop(0)


def test_the_run_reads_lookups_and_deepens_and_reports(monkeypatch):
    monkeypatch.setattr(bq, "validate_schema", lambda statements: [])
    lookup_payload = {
        "bods": [_stmt(statementDate=TODAY, source={
            "type": ["officialRegister"], "opencheckSourceId": "onrc_romania",
            "retrievedAt": "2026-10-09T05:00:00Z"})],
        "source_liveness": {"onrc_romania": {"liveness": "snapshot", "source_as_of": None}},
    }
    client = _Client({
        "lookup": [_Resp(429, headers={"Retry-After": "2"}), _Resp(200, lookup_payload)],
        "deepen": [_Resp(500, {"detail": "Internal server error: 'str' object has no attribute 'get'"})],
    })
    waits: list[float] = []
    report = bq.run(
        client=client, base_url="https://api.example",
        lookup_subjects=[{"lei": "LEI1", "name": "Subject"}],
        deepen=[bq.DeepenSubject("prh", "1852302-9", "Neste", frozenset(),
                                 legal_name="Neste Oyj")],
        official_registers=OFFICIAL_REGISTER_SOURCES,
        sleep=waits.append, today=TODAY, now=lambda: "2026-10-12T10:00:00Z",
    )
    assert waits == [2.0]  # honoured Retry-After, then retried
    assert client.calls[0][1] == {"lei": "LEI1", "refresh": "true"}
    assert client.calls[-1][1] == {
        "source": "prh", "hit_id": "1852302-9", "legal_name": "Neste Oyj"
    }
    t = report["totals"]
    assert t["by_check"] == {"bulk_dated_today": 1, "deepen_failed": 1}
    assert bq.failed(report)
    deepen = report["subjects"][1]
    assert "object has no attribute" in deepen["error"]
    md = bq.render_markdown(report)
    assert "`deepen_failed` | `prh`" in md
    assert "No comparison available" in md


def test_an_upstream_timeout_is_asked_once_more_and_a_500_is_not():
    """7 Dec 2026: dlcp_dc's /deepen answered 502 (ReadTimeout) once and the
    sweep failed on it; a second ask is the fix. A 500 is OpenCheck's own."""
    ok = _Resp(200, {"bods": []})
    client = _Client({"deepen": [_Resp(502, {"detail": "dlcp_dc did not answer"}), ok]})
    waits: list[float] = []
    got = bq.fetch_json(client, "https://api.example/deepen", {}, sleep=waits.append)
    assert got.error is None and got.attempts == 2 and waits == [30.0]

    client = _Client({"deepen": [_Resp(504), _Resp(504)]})
    got = bq.fetch_json(client, "https://api.example/deepen", {}, sleep=lambda s: None)
    assert got.error == "HTTP 504" and got.attempts == 2

    client = _Client({"deepen": [_Resp(500, {"detail": "boom"}), ok]})
    got = bq.fetch_json(client, "https://api.example/deepen", {}, sleep=lambda s: None)
    assert got.error == "HTTP 500: boom" and got.attempts == 1


def test_the_diff_is_per_check_and_source_against_the_published_report():
    prev = {"generated_at": "2026-10-05T16:00:00Z", "totals": {"by_check_source": {
        "schema|anaf_romania": 2, "ended_not_closed|nz_companies": 40}}}
    report = {"subjects": [{"name": "x", "findings": [
        {"check": "ended_not_closed", "severity": "warn", "source_id": "nz_companies", "message": "m"},
        {"check": "deepen_failed", "severity": "fail", "source_id": "cro", "message": "m"},
    ]}]}
    d = bq.diff(report, prev)
    assert d["new"] == {"deepen_failed|cro": 1}
    assert d["resolved"] == {"schema|anaf_romania": 2}
    assert d["changed"] == {"ended_not_closed|nz_companies": [40, 1]}
    assert bq.diff(report, None) == {"available": False}


def test_the_diff_names_sources_whose_retrieval_dated_share_moved():
    prev = {"generated_at": "2026-11-30T23:00:00Z", "totals": {"by_check_source": {}}, "dating": {
        "ny_dos": {"statements": 10, "dated_by_retrieval": 0},
        "brreg": {"statements": 50, "dated_by_retrieval": 40},
        "gleif": {"statements": 400, "dated_by_retrieval": 0},
        "kvk": {"statements": 1, "dated_by_retrieval": 1},
    }}
    report = {"subjects": [], "dating": {
        "ny_dos": {"statements": 10, "dated_by_retrieval": 10},
        "brreg": {"statements": 54, "dated_by_retrieval": 2},
        "gleif": {"statements": 445, "dated_by_retrieval": 4},
        "ccni": {"statements": 71, "dated_by_retrieval": 71},
    }}
    dm = bq.diff(report, prev)["dating"]
    assert dm["rose"] == {"ny_dos": ["0/10", "10/10"]}
    assert dm["fell"] == {"brreg": ["40/50", "2/54"]}
    assert "gleif" not in dm["rose"]  # under a point: noise, not a movement
    assert dm["new_sources"] == ["ccni"] and dm["gone_sources"] == ["kvk"]
    md = bq.render_markdown({
        "generated_at": "2026-12-07T23:00:00Z", "base_url": "x", "subjects": [],
        "dating": report["dating"], "diff": bq.diff(report, prev),
    })
    assert "`ny_dos` 0/10→10/10" in md and "Sources absent this run: `kvk`" in md


def test_the_history_keeps_each_runs_dating_table():
    report = {"generated_at": "2026-12-07T23:19:46Z", "commit": "26fad07", "subjects": [],
              "dating": {"gleif": {"statements": 445, "dated_by_retrieval": 0}}}
    old = {"runs": [{"generated_at": f"2026-0{i % 9 + 1}-01T00:00:00Z"} for i in range(30)]
           + [{"generated_at": "2026-12-07T23:19:46Z", "fail": 9}]}
    out = bq.append_history(old, report)
    assert len(out["runs"]) == 26
    last = out["runs"][-1]
    assert last["dating"] == report["dating"] and last["fail"] == 0 and last["commit"] == "26fad07"
    assert sum(r["generated_at"] == report["generated_at"] for r in out["runs"]) == 1


# ---------------------------------------------------------------------------
# The defects the first production run found
# ---------------------------------------------------------------------------


def _map(mapper: Any, bundle: dict[str, Any]) -> list[dict[str, Any]]:
    with provenance.mapping_provenance(
        Provenance(liveness="live", retrieved_at=dt.datetime.now(dt.timezone.utc))
    ):
        return list(mapper(bundle))


def test_anaf_addresses_carry_a_country_object():
    out = _map(bods_pkg.map_anaf_romania, {"cui": "14399840", "record": {
        "date_generale": {"cui": 14399840, "denumire": "OMV PETROM SA", "data": "2026-10-01"},
        "adresa_sediu_social": {"sdenumire_Strada": "Str. Coralilor", "snumar_Strada": "22",
                                "sdenumire_Localitate": "Bucuresti"},
    }})
    for address in out[0]["recordDetails"].get("addresses") or []:
        assert address["country"] == {"name": "Romania", "code": "RO"}


def test_firmenbuch_country_object_and_compact_birth_dates():
    from tests.test_bods_firmenbuch import _bundle

    bundle = _bundle()
    for officer in bundle["extract"].get("officers") or []:
        officer["dob"] = "19700301"
    out = _map(bods_pkg.map_firmenbuch, bundle)
    entity = next(s for s in out if s["recordType"] == "entity")
    for address in entity["recordDetails"].get("addresses") or []:
        assert address["country"] == {"name": "Austria", "code": "AT"}
    births = {s["recordDetails"].get("birthDate") for s in out if s["recordType"] == "person"}
    assert births - {None} == {"1970-03-01"}
    pytest.importorskip("libcovebods")
    assert bq.validate_schema(out) == []


def test_gemi_future_term_expiry_is_not_an_end_date():
    from tests.test_gemi_greece import _FIXTURES, _bundle, _split

    _, _, rels = _split(_map(bods_pkg.map_gemi_greece, _bundle("ae_board")))
    expiries = {r["dtTo"][:10] for r in _FIXTURES["ae_board"]["persons"]}
    for rel in rels:
        for interest in rel["recordDetails"]["interests"]:
            assert "endDate" not in interest
            assert "term runs to" in interest.get("details", "")
    assert any(e in i.get("details", "") for r in rels
               for i in r["recordDetails"]["interests"] for e in expiries)


async def test_eiti_soe_state_control_asserts_no_beneficial_ownership(monkeypatch):
    from opencheck.sources import eiti_soe
    from tests import test_eiti_soe as soe_tests

    # The in-memory index test_eiti_soe.py points the adapter at.
    monkeypatch.setattr(eiti_soe, "_index", dict(soe_tests._FIXTURE))
    monkeypatch.setattr(eiti_soe, "get_settings", lambda: type("S", (), {"allow_live": False})())
    try:
        bundle = await eiti_soe.EitiSoeAdapter().fetch_by_lei(soe_tests._LEI_MATCH)
    finally:
        eiti_soe._reset_index_for_tests()
    out = _map(bods_pkg.map_eiti_soe, bundle)
    (rel,) = [s for s in out if s["recordType"] == "relationship"]
    assert rel["recordDetails"]["interests"][0]["beneficialOwnershipOrControl"] is False
    pytest.importorskip("libcovebods")
    assert bq.validate_schema(out) == []


def test_the_workflow_runs_the_sweep_and_publishes_the_data_slot():
    """The weekly Claude check reads the release this job publishes; if the
    asset names drift, it reads last week's report and says nothing."""
    from pathlib import Path

    wf = (Path(__file__).resolve().parents[2] / ".github/workflows/bods-quality.yml").read_text()
    assert "scripts/bods_quality.py" in wf
    assert "TAG=bods-quality-latest" in wf
    assert "bods-quality.json bods-quality.md bods-quality-history.json" in wf
    assert "continue-on-error: true" in wf  # report first, fail last
    assert "append_history" in wf  # the history carries the dating table
    for line in wf.splitlines():
        if line.strip().startswith("- uses:"):
            ref = line.split("@", 1)[1].split()[0]
            assert len(ref) == 40, f"action not pinned to a commit: {line.strip()}"


# ---------------------------------------------------------------------------
# Phase 327: an empty /deepen is a warning, never a clean subject
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "fragment"),
    [
        ({"is_stub": True}, "not read (raw.is_stub)"),
        ({"is_stub": False, "name_mismatch": True}, "dropped by the name check"),
        ({"is_stub": False, "not_found": True}, "holds no such record"),
        ({"is_stub": False, "company": None, "coverage_note": "not in the open set"},
         "holds no such record"),
        ({"is_stub": False, "company": {"actief": "J"}, "legal_name": ""},
         "answered but its record mapped to no statement"),
        (None, "no raw payload"),
    ],
)
def test_empty_deepen_reason_says_why(raw, fragment):
    assert fragment in bq.empty_deepen_reason(raw)


def test_an_empty_deepen_is_a_warning_and_does_not_fail_the_run(monkeypatch):
    monkeypatch.setattr(bq, "validate_schema", lambda statements: [])
    client = _Client({
        "deepen": [
            _Resp(200, {"bods": [], "raw": {"source_id": "mca_india", "is_stub": True}}),
            _Resp(200, {"bods": [_stmt()], "raw": {"is_stub": False}}),
        ],
    })
    report = bq.run(
        client=client, base_url="https://api.example",
        lookup_subjects=[],
        deepen=[
            bq.DeepenSubject("mca_india", "L85110KA1981PLC013115", "Infosys", frozenset()),
            bq.DeepenSubject("companies_house", "00102498", "BP", frozenset()),
        ],
        official_registers=OFFICIAL_REGISTER_SOURCES,
        sleep=lambda s: None, today=TODAY, now=lambda: "2026-10-13T08:00:00Z",
    )
    empty, full = report["subjects"]
    assert empty["statements"] == 0
    assert [(f["check"], f["severity"], f["source_id"]) for f in empty["findings"]] == [
        ("deepen_empty", "warn", "mca_india")
    ]
    assert "raw.is_stub" in empty["findings"][0]["message"]
    assert not any(f["check"] == "deepen_empty" for f in full["findings"])
    assert report["totals"]["by_check"].get("deepen_empty") == 1
    assert not bq.failed(report)


def test_a_stale_statement_id_is_a_finding() -> None:
    """The content-addressed statementId phase: a statement edited after the
    mapper without ``refresh_statement_id`` fails the sweep."""
    from opencheck.bods.statements import make_entity_statement, refresh_statement_id

    with provenance.recording() as rec:
        provenance.record_live("companies_house")
    with provenance.mapping_provenance(rec.resolve(is_stub=False)):
        stmt = make_entity_statement(
            source_id="companies_house", local_id="1", name="ACME LIMITED"
        )
    today = dt.date.today().isoformat()
    assert [f.check for f in bq.check_statements([stmt], today=today)] == []
    stmt["recordDetails"]["name"] = "ACME PLC"
    assert "stale_statement_id" in {f.check for f in bq.check_statements([stmt], today=today)}
    refresh_statement_id(stmt)
    assert [f.check for f in bq.check_statements([stmt], today=today)] == []


def test_an_annotation_pointing_at_nothing_is_a_finding() -> None:
    """The ЄДР percentage-note fix: a sentence in ``statementPointerTarget``
    fails the sweep on a relationship statement, which lib-cove-bods does not
    check, as well as on an entity."""
    from opencheck.bods.statements import make_entity_statement

    with provenance.recording() as rec:
        provenance.record_live("companies_house")
    with provenance.mapping_provenance(rec.resolve(is_stub=False)):
        stmt = make_entity_statement(
            source_id="companies_house", local_id="1", name="ACME LIMITED"
        )
    today = dt.date.today().isoformat()
    stmt["annotations"] = [{
        "statementPointerTarget": "/recordDetails/name",
        "motivation": "commenting",
        "description": "fine",
    }]
    assert [f.check for f in bq.check_statements([stmt], today=today)] == []
    for bad in ("Share percentage derived by OpenCheck", "/", "/recordDetails/nope"):
        stmt["annotations"][0]["statementPointerTarget"] = bad
        found = [f for f in bq.check_statements([stmt], today=today)]
        assert [f.check for f in found] == ["annotation_pointer_invalid"], bad
        assert found[0].severity == bq.FAIL
