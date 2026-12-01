"""A company with no LEI keeps its report (the no-LEI search ticket, step 3).

The register-anchored run (Phase 290) is saved, exported and rendered exactly
as an LEI run is, keyed on ``scheme`` + ``id``. The reports say what the
subject is anchored on — never "Name match — unconfirmed" — and nothing calls
a register number an LEI.
"""

from __future__ import annotations

import time

import pytest
from fastapi.testclient import TestClient

from opencheck import saved_reports as sr
from opencheck.reporting import build_report_markdown
from opencheck.reporting.subject import identity_line, live_query, register_anchor, subject_id
from opencheck.routers import export as export_mod
from opencheck.routers import lookup as lookup_mod
from opencheck.routers.lookup import fold_register_lookup_events
from opencheck.sources.base import SearchKind, SourceHit
from tests.test_saved_reports import RUN_AT, client, env  # noqa: F401 — fixtures

SCHEME, NUMBER = "GB-COH", "OC346224"
SUBJECT = f"{SCHEME}:{NUMBER}"
NAME = "METASTAR INVEST LLP"


def _events(run_at: str = RUN_AT) -> list[tuple[str, object]]:
    hit = SourceHit(
        source_id="companies_house", hit_id=NUMBER, kind=SearchKind.ENTITY, name=NAME,
        summary="GB · active", is_stub=False,
    )
    return [
        ("register_done", {"scheme": SCHEME, "id": NUMBER, "legal_name": NAME, "jurisdiction": "GB",
                           "derived_identifiers": {"gb_coh": NUMBER}}),
        ("sources_applicable", {"source_ids": ["companies_house"]}),
        ("source_started", {"source_id": "companies_house"}),
        ("hit", hit),
        ("source_completed", {"source_id": "companies_house"}),
        ("deepen_result", {"source_id": "companies_house", "bods": [{
            "statementId": "e-subject", "recordId": "e-subject", "recordType": "entity",
            "recordDetails": {"name": NAME, "identifiers": [{"id": NUMBER, "scheme": SCHEME}]},
        }]}),
        ("risk_signals", {"signals": [], "degraded_sources": [], "verdict": "Nothing found.",
                          "source_liveness": {}}),
        ("done", {"lei": None, "bods_issues": [], "license_notices": [], "run_completed_at": run_at}),
    ]


def _hold_register_run(run_at: str = RUN_AT) -> None:
    lookup_mod._REPLAY_CACHE[f"{SUBJECT}:5"] = lookup_mod._ReplayEntry(
        stored=time.monotonic(), fetched_at=run_at, events=_events(run_at)
    )


def _save(client: TestClient, **body) -> dict:
    _hold_register_run()
    r = client.post(
        "/saved-reports", json={"scheme": SCHEME, "id": NUMBER, "run_completed_at": RUN_AT, **body}
    )
    assert r.status_code == 201, r.text
    return r.json()


@pytest.fixture
def no_new_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    async def boom(*a, **k):  # pragma: no cover — reaching it is the failure
        raise AssertionError("a saved-report export ran the check again")

    monkeypatch.setattr(export_mod, "_lookup_impl", boom)
    monkeypatch.setattr(lookup_mod, "_register_lookup_impl", boom)


# ---- the subject helpers ---------------------------------------------------------


def test_the_subject_helpers_tell_an_lei_from_a_register_number() -> None:
    lei_report = {"lei": "213800LH1BZH3DI6G760"}
    reg_report = {"lei": None, "scheme": SCHEME, "id": NUMBER}
    assert identity_line(lei_report) == "Identity confirmed by LEI"
    assert identity_line(reg_report) == f"Anchored on register number {SCHEME} {NUMBER}; no LEI"
    assert identity_line({"lei": None}) == "Name match — unconfirmed"
    assert register_anchor(lei_report) is None
    assert subject_id(reg_report) == NUMBER
    assert live_query(lei_report) == "lei=213800LH1BZH3DI6G760"
    assert live_query(reg_report) == f"scheme={SCHEME}&id={NUMBER}"


def test_a_register_run_does_not_count_gleif_as_a_source() -> None:
    """GLEIF was never asked for a company with no LEI, so coverage must not
    count it: the post-deploy check of 1 Dec 2026 read "4 of 4 sources
    answered" for a three-source register check."""
    from opencheck.coverage import report_coverage
    from opencheck.mcp.shaping import _coverage

    response = fold_register_lookup_events(SCHEME, NUMBER, _events())
    cov = report_coverage(response.model_dump())
    assert cov["applicable_ids"] == ["companies_house"]
    assert _coverage(response)["applicable_ids"] == ["companies_house"]
    lei_cov = report_coverage({"lei": "213800LH1BZH3DI6G760", "legal_name": "X", "hits": []})
    assert "gleif" in lei_cov["applicable_ids"]


def test_a_register_report_says_what_it_is_anchored_on() -> None:
    report = fold_register_lookup_events(SCHEME, NUMBER, _events()).model_dump()
    md = build_report_markdown(report)
    assert "Name match — unconfirmed" not in md
    assert f"Anchored on register number {SCHEME} {NUMBER}; no LEI" in md
    assert f"| Register number (no LEI) | `{SCHEME} {NUMBER}` |" in md
    assert f"opencheck.world/?scheme={SCHEME}&id={NUMBER}" in md
    assert "Legal Entity Identifier (LEI)" not in md


# ---- saving ------------------------------------------------------------------------


def test_a_register_run_is_saved_under_its_scheme_and_number(client: TestClient) -> None:
    meta = _save(client)
    assert meta["lei"] is None
    assert (meta["scheme"], meta["id"]) == (SCHEME, NUMBER)
    assert meta["legal_name"] == NAME
    got = client.get(f"/saved-reports/{meta['report_id']}").json()
    assert got["lei"] is None and got["scheme"] == SCHEME
    payload = client.get(f"/saved-reports/{meta['report_id']}.json")
    assert payload.status_code == 200
    assert f"opencheck-saved-{SCHEME}-{NUMBER}-" in payload.headers["content-disposition"]
    body = payload.json()
    assert body["lei"] is None and (body["scheme"], body["id"]) == (SCHEME, NUMBER)


def test_the_number_is_canonicalised_as_the_pipeline_keys_it(client: TestClient) -> None:
    _hold_register_run()
    r = client.post(
        "/saved-reports",
        json={"scheme": "gb-coh", "id": " oc346224 ", "run_completed_at": RUN_AT},
    )
    assert r.status_code == 201, r.text


def test_a_register_run_not_held_is_409(client: TestClient) -> None:
    r = client.post(
        "/saved-reports", json={"scheme": SCHEME, "id": NUMBER, "run_completed_at": RUN_AT}
    )
    assert r.status_code == 409


def test_a_save_must_name_a_subject(client: TestClient) -> None:
    r = client.post("/saved-reports", json={"run_completed_at": RUN_AT})
    assert r.status_code == 400


def test_a_register_save_takes_no_summary(client: TestClient) -> None:
    _hold_register_run()
    r = client.post(
        "/saved-reports",
        json={"scheme": SCHEME, "id": NUMBER, "run_completed_at": RUN_AT, "narrative_run_id": "0123456789abcdef"},
    )
    assert r.status_code == 409


def test_the_store_reads_the_subject_back() -> None:
    assert sr.subject_parts(SUBJECT) == {"lei": None, "scheme": SCHEME, "id": NUMBER}
    assert sr.subject_parts("213800LH1BZH3DI6G760")["lei"] == "213800LH1BZH3DI6G760"


# ---- exports -----------------------------------------------------------------------


def test_a_saved_register_report_renders_without_running_again(client: TestClient, no_new_runs) -> None:
    meta = _save(client)
    r = client.post("/export/markdown", json={"saved_report_id": meta["report_id"]})
    assert r.status_code == 200, r.text
    assert f"Anchored on register number {SCHEME} {NUMBER}; no LEI" in r.text
    assert meta["content_hash"] in r.text
    j = client.get("/export", params={"saved_report_id": meta["report_id"], "format": "json"})
    assert j.status_code == 200, j.text
    assert f"opencheck-{SCHEME.lower()}-{NUMBER.lower()}" in j.headers["content-disposition"].lower()


def test_a_live_register_export_runs_the_register_pipeline(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[str, str, int]] = []

    async def fake(scheme: str, ident: str, deepen_top: int = 5, **_):
        calls.append((scheme, ident, deepen_top))
        return fold_register_lookup_events(SCHEME, NUMBER, _events())

    monkeypatch.setattr(lookup_mod, "_register_lookup_impl", fake)

    async def boom(*a, **k):  # pragma: no cover
        raise AssertionError("an LEI lookup ran for a register subject")

    monkeypatch.setattr(export_mod, "_lookup_impl", boom)
    r = client.get("/export", params={"scheme": SCHEME, "id": NUMBER, "format": "json"})
    assert r.status_code == 200, r.text
    assert r.json()[0]["statementId"] == "e-subject"
    md = client.post("/export/markdown", json={"scheme": SCHEME, "id": NUMBER})
    assert md.status_code == 200, md.text
    assert NAME in md.text
    assert calls == [(SCHEME, NUMBER, 5), (SCHEME, NUMBER, 5)]


def test_a_register_export_refuses_the_subsidiary_network_and_a_summary(client: TestClient) -> None:
    r = client.get("/export", params={"scheme": SCHEME, "id": NUMBER, "subsidiaries": "true"})
    assert r.status_code == 400
    r = client.post(
        "/export/markdown", json={"scheme": SCHEME, "id": NUMBER, "narrative": {"summary": "x"}}
    )
    assert r.status_code == 400


def test_the_card_prints_the_register_number_never_lei(monkeypatch: pytest.MonkeyPatch) -> None:
    from opencheck import og_image

    seen: list[str] = []
    real = og_image.ImageDraw.ImageDraw.text

    def spy(self, xy, text, *a, **k):
        seen.append(text)
        return real(self, xy, text, *a, **k)

    monkeypatch.setattr(og_image.ImageDraw.ImageDraw, "text", spy)
    og_image.render_share_card(NAME, SUBJECT, [], saved_at="2026-12-01T10:00:00+00:00")
    assert f"{SCHEME} {NUMBER} · no LEI" in seen
    assert not any(t.startswith("LEI ") for t in seen)


# ---- the National ID tab's "check it on the register" -------------------------


def test_every_national_id_country_but_the_excluded_has_one_register() -> None:
    """``registerCheckRef`` in ``registerSubject.ts`` sends ``REG-<country>``:
    every picker country it does not exclude must have exactly one register
    hop, or the button would open a 400."""
    import re
    from pathlib import Path

    from opencheck.ra_codes import RA_BY_COUNTRY
    from opencheck.register_hops import hop_for
    from opencheck.routers.lookup import _register_anchor

    ts = (Path(__file__).resolve().parents[2] / "frontend/src/lib/registerSubject.ts").read_text()
    m = re.search(r"NO_REGISTER_CHECK[^=]*=\s*new Set\(\[([^\]]*)\]\)", ts)
    assert m, "NO_REGISTER_CHECK not found"
    excluded = set(re.findall(r'"([A-Z]{2})"', m.group(1)))
    assert excluded == {"CA", "NL"}
    for country in sorted(set(RA_BY_COUNTRY) - excluded):
        assert hop_for(f"REG-{country}") is not None, country
    hop, number = _register_anchor("REG-GB", "OC346224")
    assert (hop.scheme, number) == ("GB-COH", "OC346224")
