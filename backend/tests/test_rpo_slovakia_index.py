"""The index of the Slovak register's bulk export: the builder, the name search
and the lookup (the Slovak name search ticket, 30 Dec 2026)."""

from __future__ import annotations

import gzip
import importlib.util
import json
from pathlib import Path
from typing import Any

import pytest

from opencheck import provenance, register_search
from opencheck.config import get_settings
from opencheck.sources import rpo_slovakia as rpo
from opencheck.sources.base import SearchKind
from tests.test_rpo_slovakia import FUTURE, IMAFEX, NO_ICO, SLOVNAFT, VUB, _entry, _OR

_PATH = Path(__file__).resolve().parents[1] / "scripts" / "build_rpo_slovakia_index.py"
_spec = importlib.util.spec_from_file_location("build_rpo_slovakia_index", _PATH)
assert _spec and _spec.loader
builder = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(builder)


def _form(code: str, value: str) -> list[dict[str, Any]]:
    return [{"value": {"codelistCode": "CL000056", "code": code, "value": value}, "validFrom": "2000-01-01"}]


SOLE_TRADER: dict[str, Any] = {
    "id": 9, "identifiers": [_entry("56263686", "2024-05-07")],
    "fullNames": [_entry("Slovnaft Example - sole trader", "2024-05-07")],
    "legalForms": _form("101", "Podnikateľ-fyzická osoba-nezapísaný v obchodnom registri"),
    "establishment": "2024-05-07",
}
TELEKOM: dict[str, Any] = {
    "id": 77, "identifiers": [_entry("35763469", "1999-04-01")],
    "fullNames": [
        _entry("Slovenské telekomunikácie, a.s.", "1999-04-01", "2004-01-14"),
        _entry("Slovak Telecom, a.s.", "2004-01-15", "2006-03-07"),
        _entry("Slovak Telekom, a.s.", "2006-03-08"),
    ],
    "legalForms": _form("121", "Akciová spoločnosť"),
    "establishment": "1999-04-01", "sourceRegister": {"value": _OR},
}


def _write(path: Path, *items: dict[str, Any]) -> Path:
    """One file as the register writes it: a record a line, some commas in front."""
    lines = [json.dumps(i, ensure_ascii=False) for i in items]
    body = '{"exportDate":"2026-12-05","results":[\n' + "\n,".join(lines) + "\n]}\n"
    path.write_bytes(gzip.compress(body.encode()))
    return path


def _build(folder: Path, *items: dict[str, Any], cut: str = "2026-12-29") -> Path:
    out = folder / "rpo_slovakia.sqlite"
    builder.build([_write(folder / "init.json.gz", *items)], out, cut, min_rows=1, workers=1)
    return out


@pytest.fixture
def index(monkeypatch, tmp_path):
    """An index, with live mode off: nothing may ask the API."""
    path = _build(tmp_path, *VUB, SLOVNAFT, IMAFEX, TELEKOM, SOLE_TRADER, NO_ICO, FUTURE)
    monkeypatch.setenv("RPO_SLOVAKIA_DB_FILE", str(path))
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")
    get_settings.cache_clear()
    rpo.reset_connection()
    yield path
    rpo.reset_connection()
    get_settings.cache_clear()


async def _names(query: str) -> list[str]:
    return [h.name for h in await rpo.RpoSlovakiaAdapter().search(query, SearchKind.ENTITY)]


async def test_a_name_search_reads_the_index_and_shows_no_sole_trader(index):
    hits = await rpo.RpoSlovakiaAdapter().search("slovnaft", SearchKind.ENTITY)
    assert [h.name for h in hits] == ["SLOVNAFT, a.s."]
    assert hits[0].liveness == "snapshot"
    rows = register_search.shape_rows("slovnaft", hits)
    assert [r["register"]["id"] for r in rows] == ["31322832"]


async def test_the_live_company_comes_before_its_dissolved_branches(index):
    names = await _names("vseobecna uverova banka")
    assert names[0] == "Všeobecná úverová banka, a.s.; skrátený názov: VÚB, a.s."
    assert len(names) == 3


async def test_a_company_is_found_by_a_former_name(index):
    hits = await rpo.RpoSlovakiaAdapter().search("Slovenské telekomunikácie", SearchKind.ENTITY)
    [row] = register_search.shape_rows("Slovenské telekomunikácie", hits)
    assert row["name"] == "Slovak Telekom, a.s."
    assert row["matched_former_name"] == "Slovenské telekomunikácie, a.s."


@pytest.mark.parametrize("typed", [
    "Slovnaft a.s.", "SLOVNAFT, a. s.", "Slovnaft as", "Slovnaft s.r.o.", "Slovnaft spol. s r.o.",
])
async def test_the_legal_form_typed_after_a_name_is_not_searched(index, typed):
    assert await _names(typed) == ["SLOVNAFT, a.s."]


@pytest.mark.parametrize("typed", ['"', "slovnaft OR banka", "listed_first : y", "s.r.o.", " "])
async def test_an_odd_query_is_a_plain_miss_or_match(index, typed):
    await _names(typed)


async def test_a_lookup_reads_the_index_and_says_so(index):
    with provenance.recording() as recorder:
        bundle = await rpo.RpoSlovakiaAdapter().fetch("31320155")
    assert (bundle["status"], bundle["registration_numbers"]) == ("active", ["Sa/341/B"])
    prov = recorder.resolve()
    assert prov.liveness == "snapshot"
    assert prov.source_as_of is not None and prov.source_as_of.date().isoformat() == "2026-12-29"


async def test_a_number_the_index_lacks_is_asked_of_the_api(index, monkeypatch):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    get_settings.cache_clear()
    asked: list[str] = []

    async def _get_list(self, url, *, cache_key):
        asked.append(url)
        return [SOLE_TRADER]

    monkeypatch.setattr(rpo.RpoSlovakiaAdapter, "_get_list", _get_list)
    bundle = await rpo.RpoSlovakiaAdapter().fetch("56263686")
    assert bundle["name"] == "Slovnaft Example - sole trader"
    assert len(asked) == 1


# ---------------------------------------------------------------------------
# The builder
# ---------------------------------------------------------------------------


async def test_a_daily_file_replaces_a_record_and_keeps_the_rest(index, tmp_path, monkeypatch):
    renamed = {**SLOVNAFT, "fullNames": [
        _entry("SLOVNAFT, a.s.", "2008-05-30", "2026-12-29"), _entry("MOL Slovensko, a.s.", "2026-12-30"),
    ]}
    out = tmp_path / "next.sqlite"
    stats = builder.build(
        [_write(tmp_path / "day.json.gz", renamed)], out, "2026-12-30", base=index, min_rows=1, workers=1
    )
    assert stats["rows"] == 6
    monkeypatch.setenv("RPO_SLOVAKIA_DB_FILE", str(out))
    get_settings.cache_clear()
    rpo.reset_connection()
    assert await _names("MOL Slovensko") == ["MOL Slovensko, a.s."]
    assert await _names("Slovnaft") == ["MOL Slovensko, a.s."]
    assert rpo.read_meta()["cut"] == "2026-12-30"
    assert builder.base_cut(out) == "2026-12-30"


def test_a_short_or_unreadable_file_writes_nothing(tmp_path):
    out = tmp_path / "x.sqlite"
    with pytest.raises(builder.BuildRefused, match="not the register"):
        builder.build([_write(tmp_path / "a.json.gz", SLOVNAFT)], out, "2026-12-29", workers=1)
    bad = tmp_path / "b.json.gz"
    bad.write_bytes(gzip.compress(json.dumps(SLOVNAFT).encode() + b'\n{"id":1' * 60))
    with pytest.raises(builder.BuildRefused, match="format has changed"):
        builder.build([bad], out, "2026-12-29", min_rows=1, workers=1)
    assert not out.exists() and not list(tmp_path.glob("*.building"))


FULL = [f"batch-init/init_2026-12-05_{n:03d}.json.gz" for n in (1, 2)]
LIST = "batch-init/init_2026-12-05_list.txt"


def _daily(*days: str) -> list[str]:
    return [f"batch-daily/actual_2026-{d}.json.gz" for d in days]


def test_an_ordinary_day_reads_only_the_days_after_the_base():
    keys = [*FULL, LIST, *_daily("12-27", "12-28", "12-29")]
    assert builder.plan(keys, "2026-12-27") == ([], _daily("12-28", "12-29"), "2026-12-29")
    assert builder.plan(keys, "2026-12-29") == ([], [], "2026-12-29")


@pytest.mark.parametrize("base", [None, "2026-12-01", "2026-12-26"], ids=["none", "new-set", "gap"])
def test_the_full_set_is_read_when_the_base_cannot_be_used(base):
    keys = [*FULL, LIST, *_daily("12-04", "12-28", "12-29")]
    assert builder.plan(keys, base) == (FULL, _daily("12-28", "12-29"), "2026-12-29")


def test_an_incomplete_or_doubled_full_set_is_refused():
    with pytest.raises(builder.BuildRefused, match="parts"):
        builder.plan(FULL[1:], None)
    with pytest.raises(builder.BuildRefused, match="both"):
        builder.plan([*FULL, "batch-init/init_2027-01-02_001.json.gz"], None)
