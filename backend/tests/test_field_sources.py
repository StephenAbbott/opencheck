"""Which source supplies which field, per country (the field-sources ticket).

The declarations on each adapter (``supplies``, ``countries``,
``subdivision``, ``everywhere``) are the table's only input, so the checks
here are what keep the table true: a declaration must match what the
source's mapper draws across the whole suite (both directions, the
``RECORD_ONLY_SOURCES`` arrangement), and ``history`` must match the
timeline emitters.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import pytest

from opencheck import field_sources as fs
from opencheck.disclosure import DISCLOSES
from opencheck.knowability import BANNED_VOCABULARY, record_only_sources
from opencheck.sources import REGISTRY
from tests import _entity_subtype_guard as guard

_REPO = Path(__file__).resolve().parents[2]


def _full_run(request: pytest.FixtureRequest) -> bool:
    config = request.config
    return not (
        bool(config.option.keyword)
        or bool(config.option.markexpr)
        or any("::" in arg or arg.endswith(".py") for arg in config.args)
    )


def test_every_source_supplies_what_its_mapper_draws(request: pytest.FixtureRequest) -> None:
    """Moved to the end of the session by ``conftest.py``; meaningful only on
    a full run, when every mapper test has gone through the guard."""
    dump = os.environ.get("FIELDS_DUMP")
    if dump:
        Path(dump).write_text(
            json.dumps({k: sorted(v) for k, v in guard.FIELDS_SEEN.items()}, indent=1, sort_keys=True)
        )
    if not _full_run(request):
        pytest.skip("partial run — the declared-vs-drawn check needs the whole suite")
    wrong: list[str] = []
    for source_id, adapter in sorted(REGISTRY.items()):
        mapper = f"map_{source_id}"
        if mapper not in guard.EXERCISED:
            continue  # test_every_registered_source_mapper_was_checked says so
        seen = guard.FIELDS_SEEN.get(mapper, set())
        declared = set(adapter.supplies)
        if seen != declared:
            wrong.append(
                f"{source_id}: declares {sorted(declared)}, its mapper drew {sorted(seen)}"
            )
    assert wrong == [], (
        "a source's `supplies` must name exactly the fields its mapper draws "
        "(opencheck.field_sources.statement_fields):\n" + "\n".join(wrong)
    )


def test_supplies_names_only_known_fields_and_never_history() -> None:
    for source_id, adapter in REGISTRY.items():
        unknown = set(adapter.supplies) - set(fs.FIELDS)
        assert not unknown, f"{source_id}: unknown fields {unknown}"
        assert "history" not in adapter.supplies, (
            f"{source_id}: history comes from the timeline emitters, not a declaration"
        )


def test_history_is_the_timeline_emitters() -> None:
    """Every History emitter is a registered source or a named timeline
    reader, so each has a place in the table."""
    emitters = fs.timeline_sources()
    assert emitters, "no timeline emitters found"
    orphans = sorted(emitters - set(REGISTRY) - set(fs.HISTORY_READERS))
    assert orphans == [], f"timeline emitters with no source or reader entry: {orphans}"
    assert set(fs.HISTORY_READERS) <= emitters


def test_history_sources_match_the_frontend_list() -> None:
    text = (_REPO / "frontend/src/lib/historyMode.ts").read_text(encoding="utf-8")
    block = re.search(r"HISTORY_SOURCES = \[(.*?)\]", text, re.S)
    assert block
    frontend = set(re.findall(r'"([a-z_]+)"', block.group(1)))
    assert frontend == set(fs.timeline_sources())


def test_placement_declarations_are_well_formed() -> None:
    for source_id, adapter in REGISTRY.items():
        for code in adapter.countries:
            assert re.fullmatch(r"[A-Z]{2}", code), f"{source_id}: {code}"
        if adapter.subdivision:
            assert re.fullmatch(r"[A-Z]{2}-[A-Z0-9]{1,3}", adapter.subdivision)
            assert adapter.info.country == adapter.subdivision[:2], source_id
        assert not (adapter.everywhere and (adapter.info.country or adapter.countries)), (
            f"{source_id}: an every-country source is not also placed in a country"
        )


def test_every_registered_source_is_placed_or_everywhere_or_has_no_field() -> None:
    """A source supplying a field is in the table somewhere, or is a screen
    (sanctions, PEP, procurement, ESG) that the table leaves out by design."""
    screens = {
        sid
        for sid, a in REGISTRY.items()
        if a.supplies and not fs.placement(sid) and not a.everywhere
    }
    assert screens == fs.NOT_IN_TABLE, (
        "update field_sources.NOT_IN_TABLE (sources that supply a field but are "
        f"listed in no country): {sorted(screens ^ fs.NOT_IN_TABLE)}"
    )


def test_us_state_registers_have_their_own_tables() -> None:
    us = fs.field_sources("US")
    assert set(us.subdivisions) == {"US-CT", "US-DC", "US-FL", "US-NY", "US-PA"}
    ny = fs.field_sources("US-NY")
    officers = next(r for r in ny.rows if r.field == "officers")
    assert [s.source_id for s in officers.sources] == ["ny_dos"]
    assert any(r.field == "history" and r.sources for r in ny.rows)


def test_sec_edgar_is_us_shareholders_never_beneficial_owners() -> None:
    us = {r.field: r for r in fs.field_sources("US").rows}
    assert "sec_edgar" in [s.source_id for s in us["shareholders"].sources]
    assert "sec_edgar" not in [s.source_id for s in us["beneficial_owners"].sources]


def test_an_unknown_code_is_answered_with_empty_rows() -> None:
    table = fs.field_sources("ZZ")
    assert table.no_country_source is True
    assert [r.field for r in table.rows] == list(fs.FIELDS)
    assert all(r.sources == [] for r in table.rows)


def test_the_every_country_block_is_listed_once() -> None:
    every = {s.source_id for r in fs.everywhere() for s in r.sources}
    assert {"gleif", "opencorporates"} <= every
    gb = {s.source_id for r in fs.field_sources("GB").rows for s in r.sources}
    assert not (gb & every)
    parent = next(r for r in fs.everywhere() if r.field == "parent")
    assert [s.source_id for s in parent.sources] == ["gleif"]


def test_tiers_come_from_the_probes() -> None:
    ee = fs.field_sources("EE")
    ari = next(s for r in ee.rows for s in r.sources if s.source_id == "ariregister")
    assert ari.tiers == ["index", "live"]


def test_record_only_sources_are_the_national_registers_supplying_no_people() -> None:
    derived = {
        sid
        for sid, a in REGISTRY.items()
        if a.info.country and not (set(a.supplies) & fs.PEOPLE_FIELDS)
    }
    assert record_only_sources() == frozenset(derived)


def test_disclosure_sources_supply_the_matching_field() -> None:
    """``DISCLOSES`` stays its own table (D6), but cannot name a field the
    source does not supply."""
    for source_id, covers in DISCLOSES.items():
        supplies = set(REGISTRY[source_id].supplies)
        for cover in covers:
            assert cover in supplies, f"{source_id}: DISCLOSES says {cover}, supplies {sorted(supplies)}"


def test_field_words_say_nothing_the_knowability_rules_forbid() -> None:
    text = " ".join(list(fs.FIELD_WORDS.values()) + list(fs.FIELD_NOTES.values())).lower()
    for word in BANNED_VOCABULARY:
        assert not re.search(rf"\b{re.escape(word)}\b", text), word
    assert "own" not in fs.FIELD_WORDS["parent"].lower()


def test_generated_page_is_current() -> None:
    page = (_REPO / fs.DOC_PATH).read_text(encoding="utf-8")
    assert page == fs.render_markdown(), (
        "docs/sources-by-country.md is stale: run "
        "`uv run python scripts/generate_field_sources_doc.py` from backend/"
    )


def test_the_endpoint_answers() -> None:
    from fastapi.testclient import TestClient

    from opencheck.app import app

    resp = TestClient(app).get("/field-sources", params={"jurisdictions": "NO,ZZ"})
    assert resp.status_code == 200
    body = resp.json()
    assert [t["code"] for t in body["jurisdictions"]] == ["NO", "ZZ"]
    no = {r["field"]: r for r in body["jurisdictions"][0]["rows"]}
    assert [s["source_id"] for s in no["officers"]["sources"]] == ["brreg"]
    assert "NO" in body["covered_codes"]
    assert resp.headers["cache-control"] == "public, max-age=3600"


async def test_the_mcp_preflight_carries_the_table() -> None:
    from opencheck.mcp.server import mcp
    from tests.test_mcp import _tool_json

    out = _tool_json(
        await mcp.call_tool("opencheck_knowability", {"jurisdictions": ["no", "NO"]})
    )
    tables = out["field_sources"]["by_jurisdiction"]
    assert [t["code"] for t in tables] == ["NO"]
    officers = {r["field"]: r for r in tables[0]["rows"]}["officers"]
    assert [s["source_id"] for s in officers["sources"]] == ["brreg"]
    assert any(r["field"] == "parent" for r in out["field_sources"]["everywhere"])


def test_a_table_names_its_place_and_people_no_field_describes() -> None:
    assert fs.field_sources("NO").name == "Norway"
    assert fs.field_sources("US-NY").name == "New York, United States"
    assert fs.field_sources("ZZ").name == "ZZ"
    dk = fs.field_sources("DK")
    assert len(dk.also_names) == 1 and "fully liable partners" in dk.also_names[0]
    assert fs.field_sources("NO").also_names == []


def test_every_people_in_no_field_source_has_a_short_phrase() -> None:
    """The knowability sentence names these people too (CVR's partners), so
    the two tables must cover the same sources."""
    assert set(fs.PEOPLE_IN_NO_FIELD_SHORT) == set(fs.PEOPLE_IN_NO_FIELD)


def test_the_endpoint_names_every_covered_code() -> None:
    from fastapi.testclient import TestClient

    from opencheck.app import app

    body = TestClient(app).get("/field-sources", params={"jurisdictions": "NO"}).json()
    assert set(body["place_names"]) == set(body["covered_codes"])
    assert body["place_names"]["NO"] == "Norway"
    assert body["jurisdictions"][0]["name"] == "Norway"


def test_the_sources_page_words_a_cell_as_the_generated_page_does() -> None:
    """``lib/fieldSources.ts`` mirrors ``_cell``'s notes; a change to one alone fails."""
    ts = (_REPO / "frontend/src/lib/fieldSources.ts").read_text(encoding="utf-8")
    src = (_REPO / "backend/opencheck/field_sources.py").read_text(encoding="utf-8")
    for words in (
        "non-commercial",
        "commercial use on conditions",
        "share-alike",
        "needs an API key",
        "republishes registers",
    ):
        assert f'"{words}"' in ts, words
        assert f'"{words}"' in src, words
