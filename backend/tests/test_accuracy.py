"""The weekly accuracy test's files and judging, offline.

The run itself reads production weekly (``.github/workflows/accuracy-test.yml``).
These pin what must not drift silently: the 40 company files, how each kind of
fact is judged, what an outage does to the score, and what counts as a drop.
"""

from __future__ import annotations

import copy
import functools
import json
import runpy
from pathlib import Path
from typing import Any

import httpx
import pytest

from opencheck import accuracy as ac

LEI = "5493001KJTIIGC8Y1R12"
LINK = "https://register.example/1"
_CLIENT = httpx.Client
SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "accuracy_test.py"


# --- fixtures ------------------------------------------------------------------


def _company(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "lei": LEI,
        "name": "Example Ltd",
        "country": "GB",
        "why": "fixture",
        "checked_on": "2026-12-26",
        "owners": [{"fact": "holds", "name": "Bank Mellat", "share": [50, 75], "source": LINK}],
        "directors": [
            {"fact": "current", "name": "Wael Sawan", "source": LINK},
            {"fact": "former", "name": "Gerrit Zalm", "left": "2022-05-24", "source": LINK},
        ],
        "claims": [{"fact": "never_says", "pattern": "export.control", "source": LINK}],
    }
    base.update(over)
    return base


def _role(person: str, name: str, **interest: Any) -> list[dict[str, Any]]:
    return [
        {
            "statementId": person,
            "recordId": person,
            "recordType": "person",
            "recordDetails": {"names": [{"fullName": name}]},
        },
        {
            "statementId": f"r-{person}",
            "recordId": f"r-{person}",
            "recordType": "relationship",
            "recordStatus": "new",
            "source": {"opencheckSourceId": "companies_house"},
            "recordDetails": {
                "subject": "s",
                "interestedParty": person,
                "interests": [{"type": "seniorManagingOfficial", **interest}],
            },
        },
    ]


def _payload(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "lei": LEI,
        "verdict": "No risk signals surfaced across the sources that answered.",
        "risk_signals": [],
        "degraded_sources": [],
        "integrated_ownership": {"subject_ids": ["s"]},
        "ownership_answer": {
            "sentence": "Bank Mellat owns 50–75% of it.",
            "holders": [
                {"name": "Bank Mellat PJSC", "text": "50–75%", "minimum": 50.0, "maximum": 75.0}
            ],
        },
        "bods": [
            {"statementId": "s", "recordId": "s", "recordType": "entity", "recordDetails": {}},
            *_role("p1", "SAWAN, Wael"),
        ],
    }
    base.update(over)
    return base


def _results(company: dict[str, Any], payload: dict[str, Any] | None) -> dict[str, str]:
    return {f["id"]: f["result"] for f in ac.judge(company, payload)}


def _one(group: str, fact: dict[str, Any], payload: dict[str, Any]) -> str:
    company = _company(owners=[], directors=[], claims=[])
    company[group] = [{**fact, "source": LINK}]
    ac.validate_company(company)
    return ac.judge(company, payload)[0]["result"]


# --- the 40 files ----------------------------------------------------------------


def test_the_set_is_about_forty_companies_in_twenty_countries() -> None:
    companies = ac.load_companies()
    assert len(companies) >= 40
    assert len({c["country"] for c in companies}) >= 20


def test_the_three_answers_the_ticket_names_are_in_the_set() -> None:
    facts = {
        (c["name"], ac.fact_id(group, f))
        for c in ac.load_companies()
        for group in ac.GROUPS
        for f in c[group]
    }
    assert ("Shell plc", "directors/former/Gerrit Zalm") in facts
    assert ("Volkswagen AG", "claims/never_says/export.control") in facts
    assert ("Persia International Bank PLC", "owners/holds/Bank Mellat") in facts


def test_no_file_links_to_opencheck_or_to_a_licensed_dataset() -> None:
    """A fact read on OpenCheck proves nothing, and the set holds no
    OpenSanctions or OpenCorporates record."""
    for path in sorted(ac.ACCURACY_DIR.glob("*.json")):
        text = path.read_text(encoding="utf-8")
        for host in ("opencheck.world", "opensanctions.org", "opencorporates.com"):
            assert host not in text, f"{path.name}: {host}"


@pytest.mark.parametrize(
    "change",
    [
        {"lei": "NOPE"},
        {"country": "UK plc"},
        {"checked_on": "26 Dec 2026"},
        {"owners": [], "directors": [], "claims": []},
        {"owners": [{"fact": "holds", "name": "A"}]},
        {"owners": [{"fact": "holds", "name": "A", "source": "http://plain.example"}]},
        {"owners": [{"fact": "holds", "name": "A", "share": [75, 50], "source": LINK}]},
        {"directors": [{"fact": "former", "name": "A", "source": LINK}]},
        {"claims": [{"fact": "says", "pattern": "(", "source": LINK}]},
        {"claims": [{"fact": "sings", "source": LINK}]},
        {"directors": [{"fact": "current", "name": "A", "source": LINK}] * 2},
    ],
)
def test_a_bad_file_is_refused(change: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        ac.validate_company(_company(**change), "x.json")


# --- owners ------------------------------------------------------------------------


def test_every_fact_right() -> None:
    assert set(_results(_company(), _payload()).values()) == {ac.RIGHT}


def test_a_named_owner_with_another_share_is_wrong() -> None:
    assert (
        _one("owners", {"fact": "holds", "name": "Bank Mellat", "share": [10, 10]}, _payload())
        == ac.WRONG
    )


def test_an_owner_the_panel_does_not_name_is_wrong() -> None:
    assert _one("owners", {"fact": "holds", "name": "Bank Tejarat"}, _payload()) == ac.WRONG


def test_a_person_who_is_not_an_owner_must_not_be_named() -> None:
    fact = {"fact": "not_holder", "name": "Bank Mellat"}
    assert _one("owners", fact, _payload()) == ac.WRONG
    assert _one("owners", {**fact, "name": "Somebody Else"}, _payload()) == ac.RIGHT


def test_a_parent_named_only_in_the_sentence_counts_as_named() -> None:
    answer = {
        "sentence": "FUNDACIÓN MAPFRE is its ultimate parent, according to GLEIF.",
        "holders": [],
    }
    fact = {"fact": "holds", "name": "Fundación MAPFRE", "share": [69.7, 69.7]}
    assert _one("owners", fact, _payload(ownership_answer=answer)) == ac.RIGHT


def test_no_owner_is_broken_by_a_quarter_but_not_by_a_nominee() -> None:
    holder = {"name": "Guaranty Nominees Ltd", "text": "26%", "minimum": 26.0, "maximum": 26.0}
    answer = {"sentence": "x", "holders": [holder]}
    assert _one("owners", {"fact": "no_owner"}, _payload(ownership_answer=answer)) == ac.WRONG
    holder["nominee"] = "its name suggests a nominee"
    assert _one("owners", {"fact": "no_owner"}, _payload(ownership_answer=answer)) == ac.RIGHT


# --- directors --------------------------------------------------------------------


def test_a_departed_director_shown_as_current_is_wrong() -> None:
    fact = {"fact": "former", "name": "Gerrit Zalm", "left": "2022-05-24"}
    bods = _payload()["bods"]
    assert _one("directors", fact, _payload()) == ac.RIGHT
    ended = _role("p2", "ZALM, Gerrit", endDate="2022-05-24")
    assert _one("directors", fact, _payload(bods=bods + ended)) == ac.RIGHT
    shown = _role("p2", "ZALM, Gerrit")
    assert _one("directors", fact, _payload(bods=bods + shown)) == ac.WRONG


def test_a_person_wikidata_never_dated_is_no_claim_either_way() -> None:
    """The caveat must not score: it falls on people who left and people who serve."""
    [person, role] = _role("p2", "Andy Penn")
    role["annotations"] = [{
        "statementPointerTarget": "/recordDetails/interests/0",
        "motivation": "commenting",
        "description": "Wikidata records no end date for this role.",
    }]
    out = _payload(bods=[*_payload()["bods"], person, role])
    former = {"fact": "former", "name": "Andy Penn", "left": "2022-09-01"}
    assert _one("directors", former, out) == ac.NOT_TESTED
    assert _one("directors", {"fact": "current", "name": "Andy Penn"}, out) == ac.NOT_TESTED
    # Every source answered, so a second lookup would change nothing.
    client = _Client(out)
    company = _company(directors=[{**former, "source": LINK}])
    report = ac.run([company], client=client, base_url="https://api.example", sleep=lambda _s: None)
    assert client.calls == 1
    assert report["score"]["directors"]["not_tested"] == 1


def test_a_shareholder_is_not_a_director() -> None:
    bods = _payload()["bods"] + _role("p2", "Jane Roe", type="shareholding")
    assert (
        _one("directors", {"fact": "current", "name": "Jane Roe"}, _payload(bods=bods)) == ac.WRONG
    )


# --- claims -----------------------------------------------------------------------


def _signal(**over: Any) -> dict[str, Any]:
    return {
        "code": "RELATED_PEP",
        "kind": "risk",
        "confidence": "medium",
        "source_id": "opensanctions",
        "summary": "Thomas Ahrens may be a politically exposed person.",
        **over,
    }


def test_a_headline_that_says_a_forbidden_thing_is_wrong() -> None:
    fact = {"fact": "never_says", "pattern": "export.control"}
    said = _payload(verdict="The records show export-control findings on the company itself.")
    assert _one("claims", fact, said) == ac.WRONG


def test_a_signal_is_read_by_kind_and_party_and_a_lead_is_not_a_claim() -> None:
    fact = {"fact": "no_signal", "code": "RELATED_PEP", "kind": "risk", "party": "Thomas Ahrens"}
    assert _one("claims", fact, _payload(risk_signals=[_signal()])) == ac.WRONG
    assert _one("claims", fact, _payload(risk_signals=[_signal(confidence="low")])) == ac.RIGHT
    assert _one("claims", fact, _payload(risk_signals=[_signal(kind="context")])) == ac.RIGHT
    other = _signal(summary="Dirk Becker may be a politically exposed person.")
    assert _one("claims", fact, _payload(risk_signals=[other])) == ac.RIGHT


def test_the_report_never_quotes_a_signal_sentence() -> None:
    company = _company(claims=[{"fact": "no_signal", "code": "RELATED_PEP", "source": LINK}])
    row = ac.judge(company, _payload(risk_signals=[_signal()]))[-1]
    assert row["said"] == "raised: medium, opensanctions"


# --- outages, the score and drops ---------------------------------------------------


def _silent(source: str) -> list[dict[str, Any]]:
    return [{"source_id": source, "check": "source_fetch", "reason": "timeout"}]


def test_a_source_that_did_not_answer_leaves_its_facts_untested() -> None:
    company = _company(
        owners=[{"fact": "holds", "name": "X", "from": ["companies_house"], "source": LINK}]
    )
    out = _payload(degraded_sources=_silent("companies_house"))
    assert _results(company, out)["owners/holds/X"] == ac.NOT_TESTED
    other = _payload(degraded_sources=_silent("wikidata"))
    assert _results(company, other)["owners/holds/X"] == ac.WRONG


class _Client:
    """Serves payloads in turn; the last one repeats."""

    def __init__(self, *payloads: dict[str, Any] | int) -> None:
        self.payloads = list(payloads)
        self.calls = 0

    def get(self, url: str, params: Any = None, **_kw: Any) -> httpx.Response:
        self.calls += 1
        item = self.payloads.pop(0) if len(self.payloads) > 1 else self.payloads[0]
        request = httpx.Request("GET", url)
        if isinstance(item, int):
            return httpx.Response(item, request=request)
        return httpx.Response(200, json=item, request=request)


def _run(client: Any, previous: dict[str, Any] | None = None) -> dict[str, Any]:
    return ac.run(
        [_company()],
        client=client,
        base_url="https://api.example",
        sleep=lambda _s: None,
        previous=previous,
        now=lambda: "2026-12-30T09:30:00Z",
    )


def test_the_three_numbers() -> None:
    bad = _payload(ownership_answer={"sentence": "No source read names an owner.", "holders": []})
    report = _run(_Client(bad))
    assert report["score"]["owners"] == {"right": 0, "tested": 1, "not_tested": 0, "percent": 0.0}
    assert report["score"]["directors"]["percent"] == 100.0
    assert report["score"]["claims"]["percent"] == 100.0
    page = ac.render_markdown(report)
    assert "| Owners right | **0%** (0 of 1)" in page
    assert LINK in page


def test_a_failed_lookup_is_not_scored() -> None:
    report = _run(_Client(500))
    assert report["score"]["owners"]["tested"] == 0
    assert report["score"]["owners"]["percent"] is None
    assert "none" in ac.render_markdown(report)


def test_a_wrong_fact_beside_an_outage_is_looked_up_again() -> None:
    first = _payload(ownership_answer={}, degraded_sources=_silent("wikidata"))
    client = _Client(first, _payload())
    report = _run(client)
    assert client.calls == 2
    assert report["companies"][0]["looked_up_twice"] is True
    assert report["score"]["owners"]["percent"] == 100.0


def test_a_drop_is_a_fact_that_was_right_even_across_an_outage() -> None:
    bad = _payload(ownership_answer={"sentence": "Nobody.", "holders": []})
    week1 = _run(_Client(_payload()))
    assert week1["dropped"] == []
    week2 = _run(_Client(500), previous=json.loads(json.dumps(week1)))
    assert week2["dropped"] == []
    week3 = _run(_Client(bad), previous=json.loads(json.dumps(week2)))
    assert [d["id"] for d in week3["dropped"]] == ["owners/holds/Bank Mellat"]
    ticket = ac.render_drop(week3)
    assert "Example Ltd" in ticket and LINK in ticket and "owners right 0%" in ticket
    week4 = _run(_Client(bad), previous=json.loads(json.dumps(week3)))
    assert week4["dropped"] == [], "still wrong is not a new drop"
    week5 = _run(_Client(_payload()), previous=json.loads(json.dumps(week4)))
    assert [m["id"] for m in week5["mended"]] == ["owners/holds/Bank Mellat"]


def test_a_new_company_we_get_wrong_is_not_a_drop() -> None:
    previous = _run(_Client(_payload()))
    renamed = copy.deepcopy(previous)
    renamed["companies"][0]["lei"] = "213800HTIY6D1KMBG757"
    bad = _payload(ownership_answer={})
    assert _run(_Client(bad), previous=renamed)["dropped"] == []


# --- the script ---------------------------------------------------------------------


def _main(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, payload: Any, *args: str) -> int:
    folder = tmp_path / "set"
    folder.mkdir(exist_ok=True)
    (folder / "example.json").write_text(json.dumps(_company()), encoding="utf-8")
    script = runpy.run_path(str(SCRIPT))

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload) if payload else httpx.Response(404)

    monkeypatch.setattr(
        httpx, "Client", lambda **_kw: _CLIENT(transport=httpx.MockTransport(handler))
    )
    monkeypatch.setattr(ac, "run", functools.partial(ac.run, sleep=lambda _s: None))
    argv = ["--companies", str(folder), "--out", str(tmp_path / "accuracy-test"), "--pace", "0"]
    code = script["main"]([*argv, *args])
    assert isinstance(code, int)
    return code


def test_the_script_writes_a_ticket_only_for_a_drop(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    report, ticket = tmp_path / "accuracy-test.json", tmp_path / "accuracy-test-drop.md"
    assert _main(monkeypatch, tmp_path, _payload()) == 0
    assert report.is_file() and not ticket.exists()
    previous = tmp_path / "previous.json"
    report.rename(previous)
    bad = _payload(verdict="Export-control findings on the company itself.")
    assert _main(monkeypatch, tmp_path, bad, "--previous", str(previous)) == 1
    assert "never says" in ticket.read_text(encoding="utf-8")


def test_the_script_publishes_nothing_when_opencheck_is_down(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    assert _main(monkeypatch, tmp_path, None) == 2
    assert not (tmp_path / "accuracy-test.json").exists()
