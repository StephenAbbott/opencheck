"""The HATVP lobbying wiring (1 Dec 2026) — France's register of interest
representatives, read from an index of the HATVP's daily open data file.

Every index here is built by the **real builder**
(``scripts/build_hatvp_lobbying_index.py``) from publications in the file's
exact shape (``publications`` → ``exercices[].publicationCourante``, day-first
dates, the register's spend bands, contact details and people present) and
read back through the **real adapter**. Names of people are placeholders.
Stephen's decisions 1–7 are pinned by name.
"""

from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from opencheck import provenance
from opencheck.bods.mapper import map_hatvp_lobbying
from opencheck.config import get_settings
from opencheck.findings import MAX_FINDING_CHARS, finding_hatvp_lobbying
from opencheck.routers.lookup import (
    _build_derived,
    _build_result_hit,
    _dispatch,
    _LookupCtx,
)
from opencheck.sources import REGISTRY, hatvp_lobbying
from opencheck.sources.hatvp_lobbying import latest_report, parse_day, spend_words

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build_hatvp_lobbying_index.py"


def _load_builder():
    spec = importlib.util.spec_from_file_location("_build_hatvp_lobbying_index", _SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


builder = _load_builder()

CUT = "2026-11-30"
REGISTRANT = "542051180"   # on the register, 2025 report filed, and a client
CEASED = "881455091"       # left the register
CLIENT_ONLY = "314119504"  # named as a client only
NOT_FILED = "552032534"    # 2025 report recorded as not filed
ABSENT = "123456789"
LEI = "529900S21EQ1BO4ESM68"


def _exercise(start: str, end: str, **kw: Any) -> dict[str, Any]:
    pc = {
        "dateDebut": start, "dateFin": end, "exerciceId": 1,
        "noActivite": False, "nombreActivite": 0, "dispenseDeclaration": False,
        "activitesRIE": False, "defautDeclaration": False,
    }
    pc.update(kw)
    return {"publicationCourante": pc}


def _person(i: int) -> dict[str, str]:
    return {"civilite": "M", "nom": f"NOM{i}", "prenom": f"Prénom{i}", "fonction": "Directeur"}


def _pub(siren: str, name: str, **kw: Any) -> dict[str, Any]:
    pub = {
        "typeIdentifiantNational": "SIREN",
        "identifiantNational": siren,
        "denomination": name,
        "categorieOrganisation": {"code": "SCOMCIV", "label": "Société commerciale et civile"},
        "adresse": "1 RUE EXEMPLE",
        "codePostal": "75001",
        "ville": "PARIS",
        "emailDeContact": "contact@example.org",
        "telephoneDeContact": "+33100000000",
        "dirigeants": [_person(0)],
        "collaborateurs": [_person(1), _person(2), _person(3)],
        "clients": [],
        "affiliations": [],
        "activites": [],
        "exercices": [],
        "datePremierePublication": "30/10/2017 17:33:53",
    }
    pub.update(kw)
    return pub


def _publications() -> list[dict[str, Any]]:
    return [
        _pub(
            REGISTRANT, "TOTALENERGIES SE",
            exercices=[
                _exercise("01-01-2024", "31-12-2024", publicationDate="20/03/2025 à 10:00:00",
                          montantDepense="> = 1 000 000 euros et < 1 250 000 euros", nombreActivite=20,
                          activites=[{"objet": "an activity sheet"}]),
                _exercise("01-01-2025", "31-12-2025", publicationDate="27/03/2026 à 09:24:58",
                          montantDepense="> = 1 250 000 euros et < 1 500 000 euros", nombreActivite=24),
                # Not yet due: skipped.
                _exercise("01-01-2026", "31-12-2026"),
            ],
        ),
        _pub(
            CEASED, "CONVICTIONS AFFAIRES PUBLIQUES",
            categorieOrganisation={"code": "CABCON", "label": "Cabinet de conseil"},
            dateCessation="01/04/2024", motifDesinscription="CESSATION",
            # A ceased registrant's clients are not counted (decision 2).
            clients=[{"denomination": "AIR LIQUIDE", "identifiantNational": CLIENT_ONLY,
                      "typeIdentifiantNational": "SIREN", "ancienClient": False}],
            exercices=[_exercise("01-01-2024", "01-04-2024", noActivite=True)],
        ),
        _pub(
            "775606361", "UN CABINET DE CONSEIL",
            categorieOrganisation={"code": "CABCON", "label": "Cabinet de conseil"},
            clients=[
                {"denomination": "AIR LIQUIDE", "identifiantNational": CLIENT_ONLY,
                 "typeIdentifiantNational": "SIREN", "ancienClient": False},
                {"denomination": "TOTALENERGIES", "identifiantNational": "542 051 180",
                 "typeIdentifiantNational": "SIREN", "ancienClient": False},
                # A former client is not counted.
                {"denomination": "DANONE", "identifiantNational": NOT_FILED,
                 "typeIdentifiantNational": "SIREN", "ancienClient": True},
            ],
        ),
        # An HATVP-numbered registrant's clients count too.
        _pub(
            "H123", "UNE ASSOCIATION", typeIdentifiantNational="HATVP",
            clients=[{"denomination": "AIR LIQUIDE", "identifiantNational": CLIENT_ONLY,
                      "typeIdentifiantNational": "SIREN", "ancienClient": False}],
        ),
        _pub(
            NOT_FILED, "DANONE",
            exercices=[_exercise("01-01-2025", "31-12-2025", defautDeclaration=True)],
        ),
        # A natural person: in the index, never in name search.
        _pub("900000001", "DUPONT CONSEIL", categorieOrganisation={"code": "TRAIND", "label": "Travailleur indépendant"}),
    ]


def _build(tmp_path: Path, publications=None) -> tuple[Path, dict]:
    out = tmp_path / "data" / "hatvp_lobbying.sqlite"
    out.parent.mkdir(exist_ok=True)
    body = json.dumps({"publications": publications or _publications()}).encode()
    stats = builder.build(builder.read_publications(body), out, CUT, min_registrants=1)
    return out, stats


def _point_at(path: Path | None) -> None:
    if path is None:
        os.environ.pop("HATVP_LOBBYING_DB_FILE", None)
    else:
        os.environ["HATVP_LOBBYING_DB_FILE"] = str(path)
    get_settings.cache_clear()
    hatvp_lobbying.reset_connection()


@pytest.fixture()
def index(tmp_path: Path):
    out, stats = _build(tmp_path)
    _point_at(out)
    yield out, stats
    _point_at(None)


@pytest.fixture()
def no_index(tmp_path: Path):
    previous_root = os.environ.get("OPENCHECK_DATA_ROOT")
    os.environ["OPENCHECK_DATA_ROOT"] = str(tmp_path / "empty-data-root")
    _point_at(None)
    yield
    if previous_root is None:
        os.environ.pop("OPENCHECK_DATA_ROOT", None)
    else:
        os.environ["OPENCHECK_DATA_ROOT"] = previous_root
    _point_at(None)


async def _fetch(siren: str, legal_name: str = "") -> dict[str, Any]:
    return await REGISTRY["hatvp_lobbying"].fetch(siren, legal_name=legal_name)


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------


def test_spend_words():
    assert spend_words("> = 1 250 000 euros et < 1 500 000 euros") == "€1,250,000 to €1,500,000"
    assert spend_words("< 10 000 euros") == "under €10,000"
    assert spend_words("> = 10 000 000 euros") == "€10,000,000 or more"
    assert spend_words("autre chose") == "autre chose"
    assert spend_words(None) is None


def test_parse_day():
    assert parse_day("30/10/2017 17:33:53") == "2017-10-30"
    assert parse_day("01-01-2025") == "2025-01-01"
    assert parse_day("27/03/2026 à 09:24:58") == "2026-03-27"
    assert parse_day("") is None


def test_latest_report_steps_back_over_a_year_not_yet_due():
    exercises = _publications()[0]["exercices"]
    latest = latest_report(exercises, CUT)
    assert latest is not None
    assert latest["year"] == 2025 and latest["state"] == "filed"
    assert latest["activities"] == 24 and latest["filed_on"] == "2026-03-27"


def test_a_year_that_has_not_ended_is_not_read():
    exercises = [_exercise("01-01-2026", "31-12-2026", publicationDate="01/06/2026 à 10:00:00")]
    assert latest_report(exercises, CUT) is None


# ---------------------------------------------------------------------------
# The builder (decisions 4, 5, 7)
# ---------------------------------------------------------------------------


def test_the_builder_keeps_no_person_contact_or_activity_sheet(index):
    out, stats = index
    conn = sqlite3.connect(out)
    dump = "\n".join(conn.iterdump())
    for leaked in ("NOM1", "Prénom1", "contact@example.org", "+33100000000",
                   "1 RUE EXEMPLE", "an activity sheet"):
        assert leaked not in dump
    row = conn.execute(
        "SELECT people_count, reports_filed FROM registrant WHERE siren = ?", (REGISTRANT,)
    ).fetchone()
    assert row == (3, 2)
    assert stats["registrant"] == 5  # the HATVP-numbered registrant is not a row


def test_the_builder_refuses_a_file_that_is_not_the_register(tmp_path: Path):
    with pytest.raises(builder.RefusedInput):
        builder.read_publications(b'{"something": []}')
    with pytest.raises(builder.RefusedInput):
        builder.build(_publications(), tmp_path / "x.sqlite", CUT)  # too few


def _http_error(code: int, retry_after: str | None = None):
    import email.message
    import urllib.error

    headers = email.message.Message()
    if retry_after:
        headers["Retry-After"] = retry_after
    return urllib.error.HTTPError(builder.DATA_URL, code, "x", headers, None)


def test_a_site_in_maintenance_is_unavailable_not_a_crash(monkeypatch, tmp_path: Path):
    """hatvp.fr answered 503 with Retry-After: 300 all day on 20 Dec 2026.
    The builder waits as asked (capped), then exits 75 and writes nothing."""
    calls: list[int] = []
    waits: list[float] = []

    def refuse(request, timeout):
        calls.append(1)
        raise _http_error(503, "300")

    monkeypatch.setattr(builder.urllib.request, "urlopen", refuse)
    monkeypatch.setattr(builder.time, "sleep", waits.append)
    out = tmp_path / "hatvp.sqlite"
    assert builder.main(["--download", "--out", str(out)]) == builder.EXIT_UNAVAILABLE
    assert len(calls) == builder.ATTEMPTS
    assert waits == [300] * (builder.ATTEMPTS - 1)
    assert not out.exists()


def test_a_client_error_is_not_retried(monkeypatch):
    """A 404 means the address changed: raised at once, never read as an outage."""
    calls: list[int] = []

    def gone(request, timeout):
        calls.append(1)
        raise _http_error(404)

    monkeypatch.setattr(builder.urllib.request, "urlopen", gone)
    monkeypatch.setattr(builder.time, "sleep", lambda s: None)
    with pytest.raises(builder.urllib.error.HTTPError):
        builder.download()
    assert len(calls) == 1


def test_the_wait_without_retry_after_grows_and_is_capped():
    assert builder._wait(OSError("reset"), 0) == 30
    assert builder._wait(_http_error(502, "9999"), 0) == builder.MAX_WAIT
    assert builder._wait(OSError("reset"), 20) == builder.MAX_WAIT


def test_two_registrations_of_one_siren_keep_the_one_on_the_register(tmp_path: Path):
    pubs = [
        _pub(REGISTRANT, "OLD NAME", dateCessation="01/01/2020", motifDesinscription="ABANDON"),
        _pub(REGISTRANT, "CURRENT NAME"),
    ]
    out, stats = _build(tmp_path, pubs)
    assert stats["repeated_siren"] == 1
    name = sqlite3.connect(out).execute("SELECT name FROM registrant").fetchone()[0]
    assert name == "CURRENT NAME"


# ---------------------------------------------------------------------------
# The adapter (decisions 2, 6)
# ---------------------------------------------------------------------------


async def test_a_registrant(index):
    with provenance.recording() as rec:
        bundle = await _fetch(REGISTRANT, "TotalEnergies SE")
    assert rec.resolve(is_stub=False).liveness == "snapshot"
    assert bundle["is_stub"] is False
    reg = bundle["registrant"]
    assert reg["people_count"] == 3 and reg["ceased_on"] is None
    assert reg["latest"]["spend_words"] == "€1,250,000 to €1,500,000"
    assert bundle["client_of"] == 1  # the spaced SIREN is read too
    assert bundle["link"].endswith(f"organisation={REGISTRANT}")
    assert "collaborateurs" not in bundle and "dirigeants" not in reg


async def test_clients_are_counted_from_registrants_still_on_the_register(index):
    bundle = await _fetch(CLIENT_ONLY, "AIR LIQUIDE")
    assert bundle["registrant"] is None
    # The consultancy and the HATVP-numbered association; not the ceased one.
    assert bundle["client_of"] == 2


async def test_a_former_client_is_not_counted(index):
    bundle = await _fetch(NOT_FILED, "DANONE")
    assert bundle["client_of"] == 0
    assert bundle["registrant"]["latest"]["state"] == "not_filed"


async def test_a_siren_on_no_list_is_answered_with_no_record(index):
    bundle = await _fetch(ABSENT, "GHOST SA")
    assert bundle["is_stub"] is True
    assert finding_hatvp_lobbying(bundle) is None


async def test_no_index_is_a_stub(no_index):
    assert (await _fetch(REGISTRANT))["is_stub"] is True
    assert REGISTRY["hatvp_lobbying"].covers_lei(LEI) is False


async def test_search_offers_organisations_only(index):
    from opencheck.sources.base import SearchKind

    adapter = REGISTRY["hatvp_lobbying"]
    hits = await adapter.search("TOTAL", SearchKind.ENTITY)
    assert [h.hit_id for h in hits] == [REGISTRANT]
    assert hits[0].liveness == "snapshot"
    assert await adapter.search("DUPONT", SearchKind.ENTITY) == []


# ---------------------------------------------------------------------------
# What is said (decision 3: context only)
# ---------------------------------------------------------------------------


async def test_the_finding(index):
    text = finding_hatvp_lobbying(await _fetch(REGISTRANT))
    assert text == (
        "Registered lobbyist since 30 October 2017, 2025 report: 24 activities, "
        "spend €1,250,000 to €1,500,000, client of 1 other registrant."
    )
    assert len(text) <= MAX_FINDING_CHARS
    ceased = finding_hatvp_lobbying(await _fetch(CEASED))
    assert ceased.startswith("Left the lobbying register on 1 April 2024")
    client = finding_hatvp_lobbying(await _fetch(CLIENT_ONLY))
    assert client == "Named as a client by 2 registered lobbyists."
    assert finding_hatvp_lobbying(await _fetch(NOT_FILED)).startswith(
        "Registered lobbyist since 30 October 2017, 2025 report not filed"
    )


async def test_the_mapper_draws_one_entity_and_no_party(index):
    with provenance.recording():
        bundle = await _fetch(REGISTRANT)
        statements = list(map_hatvp_lobbying(bundle))
    assert [s["recordType"] for s in statements] == ["entity"]
    entity = statements[0]
    rd = entity["recordDetails"]
    assert rd["identifiers"] == [{"id": REGISTRANT, "scheme": "FR-INSEE", "schemeName": "SIREN (INSEE)"}]
    assert rd["jurisdiction"]["code"] == "FR"
    notes = " ".join(a["description"] for a in entity.get("annotations") or [])
    assert "not a finding against it" in notes
    assert "3 people declared as lobbying for it" in notes
    assert "24 activities" in notes and "€1,250,000 to €1,500,000" in notes
    assert "Named as a current client by 1 interest representative" in notes
    assert "HATVP open data file of 30 November 2026" in notes
    assert "NOM1" not in json.dumps(statements)
    assert entity["statementDate"] == "2026-03-27"


async def test_the_mapper_draws_nothing_for_a_stub(index):
    assert list(map_hatvp_lobbying(await _fetch(ABSENT))) == []


async def test_the_hit_builder(index):
    from opencheck.routers.hit_builders import _bh_hatvp_lobbying

    ctx = _LookupCtx(lei=LEI, legal_name="TotalEnergies SE")
    hit = _bh_hatvp_lobbying(await _fetch(REGISTRANT), REGISTRANT, ctx)
    assert hit.identifiers == {"siren": REGISTRANT}
    assert hit.summary == f"FR-SIREN {REGISTRANT} · registered lobbyist · client of 1"
    client = _bh_hatvp_lobbying(await _fetch(CLIENT_ONLY), CLIENT_ONLY, ctx)
    # The SIREN was written by the registrants, not filed by the company.
    assert client.identifiers == {}


# ---------------------------------------------------------------------------
# The lookup
# ---------------------------------------------------------------------------


def _dispatched(ctx: _LookupCtx, only: str) -> set[str]:
    tasks = _dispatch(ctx, only=only)
    for _, awaitable in tasks:
        close = getattr(awaitable, "close", None)
        if close:
            close()
    return {sid for sid, _ in tasks}


@pytest.mark.parametrize("ra", ["RA000189", "RA000192", "RA001129"])
def test_a_french_siren_reaches_the_register(index, ra):
    ctx = _LookupCtx(lei=LEI, jurisdiction="FR", registered_as="542 051 180")
    _build_derived(ctx, ra)
    assert _dispatched(ctx, "hatvp_lobbying") == {"hatvp_lobbying"}


def test_not_dispatched_without_an_index(no_index):
    ctx = _LookupCtx(lei=LEI, jurisdiction="FR", registered_as=REGISTRANT)
    _build_derived(ctx, "RA000189")
    assert _dispatched(ctx, "hatvp_lobbying") == set()


async def test_a_siren_on_no_list_gets_no_card(index):
    ctx = _LookupCtx(lei=LEI, legal_name="GHOST", jurisdiction="FR", registered_as=ABSENT)
    _build_derived(ctx, "RA000189")
    assert _build_result_hit("hatvp_lobbying", await _fetch(ABSENT, "GHOST"), ctx) is None


def test_no_signal_verdict_or_narrative_module_reads_the_source():
    root = Path(__file__).resolve().parents[1] / "opencheck"
    for rel in ("risk.py", "verdict.py", "cross_check.py"):
        assert "hatvp" not in (root / rel).read_text(encoding="utf-8")
