"""Step 5 of the "OpenCheck Out" ticket: a proprietary source stays out of
every copy that leaves the instance (``opencheck/proprietary.py``).

Pins the setting (``OPENCHECK_SHARE_PROPRIETARY``), the licence class, what
``withhold_events`` drops and what it works out again, and the surfaces:
the instance's own ``/lookup`` keeps the source, ``/export`` (zip and single
files), ``/export-network``, the Markdown report and a saved report do not.
OpenSanctions stands in for a provider's source, because a statement must
name a source id OpenCheck knows; which source it is does not matter here.
"""

from __future__ import annotations

import io
import json
import time
import zipfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from opencheck import proprietary as prop
from opencheck import saved_reports as sr
from opencheck.app import app
from opencheck.config import get_settings
from opencheck.licensing import source_licensing
from opencheck.routers import lookup as lookup_mod
from opencheck.sources import REGISTRY, SearchKind, SourceHit

LEI = "213800LH1BZH3DI6G760"
RUN_AT = "2026-12-10T21:00:00+00:00"
PROVIDER = "opensanctions"
WITHHELD = frozenset({PROVIDER})
BROWSER_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/128 Safari/537.36"


# ---- the setting -------------------------------------------------------------


class _Adapter:
    def __init__(self, proprietary: bool) -> None:
        self.proprietary = proprietary


SOURCES = {"gleif": _Adapter(False), "acme": _Adapter(True), "beta": _Adapter(True)}


def test_every_proprietary_source_is_withheld_by_default() -> None:
    assert prop.select_withheld(SOURCES, "") == {"acme", "beta"}


def test_the_provider_opts_a_source_in_by_name_or_all() -> None:
    assert prop.select_withheld(SOURCES, "acme") == {"beta"}
    assert prop.select_withheld(SOURCES, " acme , beta ") == frozenset()
    assert prop.select_withheld(SOURCES, "all") == frozenset()
    assert prop.select_withheld(SOURCES, "ALL") == frozenset()


@pytest.mark.parametrize("value", ["gleif", "nosuch", "acme,nosuch"])
def test_a_wrong_id_is_refused_not_ignored(value: str) -> None:
    with pytest.raises(prop.ProprietarySettingError, match="OPENCHECK_SHARE_PROPRIETARY"):
        prop.select_withheld(SOURCES, value)


def test_nothing_is_withheld_on_opencheck_world() -> None:
    """No source of OpenCheck's own is proprietary, so production is unchanged."""
    assert not [sid for sid, a in REGISTRY.items() if prop.is_proprietary(a)]
    assert prop.withheld() == frozenset()


def test_a_proprietary_adapter_reads_as_proprietary_in_the_licence_matrix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(type(REGISTRY["gleif"]), "proprietary", True, raising=False)
    terms = source_licensing("gleif")
    assert terms is not None
    assert terms.terms.redistribution == "no"
    assert terms.terms.name.startswith("Proprietary")


def test_the_scaffold_and_the_example_plugin_are_proprietary() -> None:
    root = Path(__file__).resolve().parents[2]
    template = (root / "backend/scripts/source_template/adapter.py.tmpl").read_text()
    plugin = (root / "docs/examples/opencheck-acme-plugin/opencheck_acme/adapter.py").read_text()
    assert "    proprietary = True\n" in template
    assert "    proprietary = True\n" in plugin


# ---- the run's events --------------------------------------------------------


def _source(sid: str) -> dict[str, Any]:
    return {"type": ["thirdParty"], "description": sid, "opencheckSourceId": sid}


SUBJECT = {
    "statementId": "s-subject", "recordId": "s-subject", "recordType": "entity",
    "recordDetails": {"name": "Subject Co", "identifiers": [{"id": LEI, "scheme": "XI-LEI"}],
                      "jurisdiction": {"name": "United Kingdom", "code": "GB"}},
    "source": _source("gleif"),
}
PARENT = {
    "statementId": "s-parent", "recordId": "s-parent", "recordType": "entity",
    "recordDetails": {"name": "Gleif Parent", "jurisdiction": {"name": "Ireland", "code": "IE"}},
    "source": _source("gleif"),
}
GLEIF_REL = {
    "statementId": "r-gleif", "recordId": "r-gleif", "recordType": "relationship",
    "recordDetails": {"subject": "s-subject", "interestedParty": "s-parent",
                      "interests": [{"type": "otherInfluenceOrControl"}]},
    "source": _source("gleif"),
}
SECRET_OWNER = {
    "statementId": "p-secret", "recordId": "p-secret", "recordType": "person",
    "recordDetails": {"names": [{"fullName": "Secret Owner"}]},
    "source": _source(PROVIDER),
}
SECRET_REL = {
    "statementId": "r-secret", "recordId": "r-secret", "recordType": "relationship",
    "recordDetails": {"subject": "s-subject", "interestedParty": "p-secret",
                      "interests": [{"type": "shareholding", "share": {"exact": 60}}]},
    "source": _source(PROVIDER),
}
# A kept source's relationship that names a party only the provider supplied.
DANGLING_REL = {
    "statementId": "r-dangling", "recordId": "r-dangling", "recordType": "relationship",
    "recordDetails": {"subject": "s-subject", "interestedParty": "p-secret",
                      "interests": [{"type": "otherInfluenceOrControl"}]},
    "source": _source("gleif"),
}

KEPT_SIGNAL = {"code": "NON_EU_JURISDICTION", "kind": "context", "confidence": "high",
               "summary": "kept", "source_id": "gleif", "hit_id": LEI, "evidence": {}}
PROVIDER_SIGNAL = {"code": "SANCTIONED", "kind": "risk", "confidence": "high",
                   "summary": "Secret Owner is sanctioned", "source_id": PROVIDER,
                   "hit_id": "NK-1", "evidence": {}}
POINTING_SIGNAL = {"code": "RELATED_PEP", "kind": "risk", "confidence": "medium",
                   "summary": "related", "source_id": "everypolitician", "hit_id": "Q1",
                   "evidence": {"subject_statement_ids": ["p-secret"]}}


def _events(run_at: str = RUN_AT) -> list[tuple[str, Any]]:
    gleif_hit = SourceHit(source_id="gleif", hit_id=LEI, kind=SearchKind.ENTITY,
                          name="Subject Co", summary="GB · LEI", is_stub=False)
    provider_hit = SourceHit(source_id=PROVIDER, hit_id="NK-1", kind=SearchKind.ENTITY,
                             name="Subject Co", summary="provider record", is_stub=False)
    return [
        ("gleif_done", {"lei": LEI, "legal_name": "Subject Co", "jurisdiction": "GB",
                        "derived_identifiers": {}}),
        ("sources_applicable", {"source_ids": [PROVIDER, "companies_house"]}),
        ("source_started", {"source_id": "gleif"}),
        ("hit", gleif_hit),
        ("source_completed", {"source_id": "gleif"}),
        ("source_started", {"source_id": PROVIDER}),
        ("hit", provider_hit),
        ("source_completed", {"source_id": PROVIDER}),
        ("deepen_result", {"source_id": "gleif", "hit_id": LEI,
                           "bods": [SUBJECT, PARENT, GLEIF_REL, DANGLING_REL],
                           "bods_issues": [], "risk_signals": [], "license": "CC0-1.0"}),
        ("deepen_result", {"source_id": PROVIDER, "hit_id": "NK-1",
                           "bods": [SECRET_OWNER, SECRET_REL], "bods_issues": [],
                           "risk_signals": [PROVIDER_SIGNAL], "license": "Proprietary"}),
        ("bods_counts", {"counts": {f"gleif:{LEI}": 4, f"{PROVIDER}:NK-1": 2},
                         "breakdown": {}}),
        ("cross_source_links", {"links": [{
            "key": "lei", "key_value": LEI, "confidence": "strong", "independent_source_count": 2,
            "hits": [{"source_id": "gleif", "hit_id": LEI, "name": "Subject Co"},
                     {"source_id": PROVIDER, "hit_id": "NK-1", "name": "Subject Co"}]}]}),
        ("subject_profile", {"profile": None}),
        ("integrated_ownership", {"as_of": "2026-12-10", "holders": [{"name": "Secret Owner"}]}),
        ("disclosure_status", {"sources": {"gleif": {"status": "x"}, PROVIDER: {"status": "y"}},
                               "subject_ids": ["s-subject"]}),
        ("ownership_answer", {"sentence": "Secret Owner owns 100% of it."}),
        ("risk_signals", {
            "signals": [KEPT_SIGNAL, PROVIDER_SIGNAL, POINTING_SIGNAL],
            "degraded_sources": [{"source_id": PROVIDER, "check": "x", "reason": "timeout"}],
            "verdict": "Secret Owner is sanctioned.",
            "parties_not_screened": [{"check": "cross_source_names", "source_id": "opencheck", "parties": [
                {"statement_ids": ["p-secret"], "former": False},
                {"statement_ids": ["s-parent"], "former": False}]}],
            "source_liveness": {"gleif": {"liveness": "live"}, PROVIDER: {"liveness": "live"}},
            "graph_shape": {"nodes": 99},
        }),
        ("done", {"lei": LEI, "bods_issues": [], "run_completed_at": run_at,
                  "license_notices": [{"source_id": PROVIDER, "hit_id": "NK-1", "notice": "theirs"},
                                      {"source_id": "gleif", "hit_id": LEI, "notice": "ours"}]}),
    ]


def _fold(events: list[tuple[str, Any]]) -> dict[str, Any]:
    return lookup_mod.fold_lookup_events(LEI, events).model_dump(mode="json")


def test_nothing_changes_when_nothing_is_withheld() -> None:
    events = _events()
    assert prop.withhold_events(LEI, events, frozenset()) == events
    assert prop.withhold_events(LEI, events, frozenset({"acme_absent"})) == events


def test_withheld_events_leave_the_source_out_of_the_folded_response() -> None:
    folded = _fold(prop.withhold_events(LEI, _events(), WITHHELD))
    text = json.dumps(folded)
    assert "Secret Owner" not in text
    assert "p-secret" not in text
    assert folded["withheld_sources"] == [PROVIDER]
    assert [h["source_id"] for h in folded["hits"]] == ["gleif"]
    ids = {s["statementId"] for s in folded["bods"]}
    assert ids == {"s-subject", "s-parent", "r-gleif"}  # the dangling one went too
    assert [s["code"] for s in folded["risk_signals"]] == ["NON_EU_JURISDICTION"]
    assert folded["cross_source_links"] == []  # one hit left is no link
    assert folded["degraded_sources"] == []
    # Still counted, with nothing left to name it by.
    assert [p["statement_ids"] for p in folded["parties_not_screened"][0]["parties"]] == [[], ["s-parent"]]
    assert set(folded["source_liveness"]) == {"gleif"}
    assert [n["source_id"] for n in folded["license_notices"]] == ["gleif"]
    assert set(folded["disclosure_status"]["sources"]) == {"gleif"}
    assert folded["sources_applicable"] == ["companies_house"]
    # Worked out again from what is left, never carried over.
    assert folded["verdict"] != "Secret Owner is sanctioned."
    assert folded["graph_shape"] != {"nodes": 99}
    assert "Secret Owner" not in json.dumps(folded["integrated_ownership"])
    assert folded["ownership_answer"]["sentence"]
    assert "Secret Owner" not in json.dumps(folded["ownership_answer"])


def test_the_unwithheld_fold_still_carries_everything() -> None:
    folded = _fold(_events())
    assert "Secret Owner" in json.dumps(folded)
    assert folded["withheld_sources"] == []


def test_a_posted_network_loses_the_provider_statements() -> None:
    kept, present = prop.withhold_statements(
        [SUBJECT, PARENT, GLEIF_REL, SECRET_OWNER, SECRET_REL, DANGLING_REL], WITHHELD
    )
    assert present == [PROVIDER]
    assert {s["statementId"] for s in kept} == {"s-subject", "s-parent", "r-gleif"}


# ---- the surfaces ------------------------------------------------------------


@pytest.fixture(autouse=True)
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("OPENCHECK_SAVED_REPORTS_DB_FILE", str(tmp_path / "saved.sqlite"))
    monkeypatch.setenv("OPENCHECK_SAVED_REPORTS_PRUNE_INTERVAL_S", "0")
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path / "data"))
    get_settings.cache_clear()
    sr.reset_for_tests()
    lookup_mod._REPLAY_CACHE.clear()
    yield
    lookup_mod._REPLAY_CACHE.clear()
    sr.reset_for_tests()
    get_settings.cache_clear()


@pytest.fixture
def provider_instance(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    """An instance where the stand-in source is proprietary and not shared,
    with a run held in the replay cache."""
    monkeypatch.setattr(prop, "withheld", lambda: WITHHELD)
    for deepen_top in (5,):
        lookup_mod._REPLAY_CACHE[f"{LEI}:{deepen_top}"] = lookup_mod._ReplayEntry(
            stored=time.monotonic(), fetched_at=RUN_AT, events=_events()
        )
    return TestClient(app, headers={"User-Agent": BROWSER_UA})


def test_the_instance_own_answer_keeps_the_source(provider_instance: TestClient) -> None:
    body = provider_instance.get("/lookup", params={"lei": LEI}).json()
    assert "Secret Owner" in json.dumps(body)
    assert body["withheld_sources"] == []


def test_a_single_file_export_leaves_it_out_and_says_so(provider_instance: TestClient) -> None:
    r = provider_instance.get("/export", params={"lei": LEI, "format": "json"})
    assert r.status_code == 200, r.text
    assert "Secret Owner" not in r.text
    assert r.headers[prop.WITHHELD_HEADER] == PROVIDER


def test_a_zip_export_names_what_it_left_out(provider_instance: TestClient) -> None:
    r = provider_instance.get("/export", params={"lei": LEI, "format": "zip"})
    assert r.status_code == 200, r.text
    with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
        names = zf.namelist()
        manifest = json.loads(zf.read(next(n for n in names if n.endswith("manifest.json"))))
        licences = zf.read(next(n for n in names if n.endswith("LICENSES.md"))).decode()
        everything = "".join(zf.read(n).decode("utf-8", "replace") for n in names)
    assert manifest["withheld_sources"]["source_ids"] == [PROVIDER]
    assert "Left out of this copy" in licences
    assert "Secret Owner" not in everything


def test_the_markdown_report_leaves_it_out(provider_instance: TestClient) -> None:
    r = provider_instance.post("/export/markdown", json={"lei": LEI})
    assert r.status_code == 200, r.text
    assert "Secret Owner" not in r.text


def test_an_exported_network_leaves_it_out(provider_instance: TestClient) -> None:
    r = provider_instance.post(
        "/export-network",
        json={"bods": [SUBJECT, PARENT, GLEIF_REL, SECRET_OWNER, SECRET_REL], "format": "json"},
    )
    assert r.status_code == 200, r.text
    assert "Secret Owner" not in r.text
    assert r.headers[prop.WITHHELD_HEADER] == PROVIDER


def test_a_saved_report_is_frozen_without_it(provider_instance: TestClient) -> None:
    r = provider_instance.post("/saved-reports", json={"lei": LEI, "run_completed_at": RUN_AT})
    assert r.status_code == 201, r.text
    report_id = r.json()["report_id"]
    raw = provider_instance.get(f"/saved-reports/{report_id}.json")
    assert raw.status_code == 200
    assert "Secret Owner" not in raw.text
    assert "p-secret" not in raw.text
    # The held run itself is untouched: the instance still shows it.
    assert "Secret Owner" in json.dumps(
        provider_instance.get("/lookup", params={"lei": LEI}).json()
    )


def test_instance_lists_proprietary_sources(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(type(REGISTRY["opensanctions"]), "proprietary", True, raising=False)
    client = TestClient(app, headers={"User-Agent": BROWSER_UA})
    body = client.get("/instance").json()
    assert body["proprietary_sources"] == [
        {"id": "opensanctions", "name": REGISTRY["opensanctions"].info.name, "in_exports": False}
    ]
    monkeypatch.setenv("OPENCHECK_SHARE_PROPRIETARY", "opensanctions")
    get_settings.cache_clear()
    body = client.get("/instance").json()
    assert body["proprietary_sources"][0]["in_exports"] is True
