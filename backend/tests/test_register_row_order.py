"""The no-LEI register search orders its rows in one way on both sides.

``register_search.order_rows`` orders the whole answer of
``/search/registers``; ``frontend/src/lib/registerSearch.ts``
``mergeRegisterRows`` re-sorts the streamed rows as each source answers. Both
run the shared case table ``registerRowOrderCases.json``, and this file also
reads the TypeScript comparator's fields so that a change to either side alone
fails here (the ``test_frontend_parity.py`` pattern; the codebase audit of
7 Dec 2026, finding 3).
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from opencheck.register_search import ROW_ORDER_FIELDS, order_rows

_LIB = Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib"

pytestmark = pytest.mark.skipif(
    not _LIB.is_dir(), reason="frontend sources not present (backend-only checkout)"
)


def _cases() -> list[dict]:
    return json.loads((_LIB / "registerRowOrderCases.json").read_text(encoding="utf-8"))["cases"]


def _row(spec: dict) -> dict:
    return {
        "name": f"Company {spec['id']}",
        "register": {"scheme": "GB-COH", "id": spec["id"]},
        "match_rank": spec["match_rank"],
        "status_rank": spec["status_rank"],
        "lei": spec["lei"],
    }


@pytest.mark.parametrize("case", _cases(), ids=lambda c: c["name"])
def test_order_rows_runs_the_shared_case_table(case: dict) -> None:
    rows = [_row(spec) for batch in case["batches"] for spec in batch]
    assert [r["register"]["id"] for r in order_rows(rows)] == case["expected"]


def _value(spec: dict, field: str) -> object:
    return bool(spec[field]) if field == "lei" else spec[field]


def test_the_case_table_exercises_every_field() -> None:
    """Every ordering field decides at least one pair, so dropping one from
    either side changes some case's answer."""
    for i, field in enumerate(ROW_ORDER_FIELDS):
        earlier = ROW_ORDER_FIELDS[:i]
        rows_per_case = [[s for batch in case["batches"] for s in batch] for case in _cases()]
        decided = any(
            all(_value(a, f) == _value(b, f) for f in earlier) and _value(a, field) != _value(b, field)
            for rows in rows_per_case
            for a in rows
            for b in rows
        )
        assert decided, f"no case decides on {field}"


def _ts_comparator_fields() -> list[str]:
    src = (_LIB / "registerSearch.ts").read_text(encoding="utf-8")
    m = re.search(r"export function mergeRegisterRows\(.*?\n}\n", src, flags=re.S)
    assert m, "mergeRegisterRows not found in registerSearch.ts"
    body = m.group(0)
    sort = re.search(r"\.sort\((.*?)\);", body, flags=re.S)
    assert sort, "mergeRegisterRows no longer sorts"
    fields: list[str] = []
    for name in re.findall(r"\ba\.(\w+)", sort.group(1)):
        if name not in fields:
            fields.append(name)
    return fields


def test_the_frontend_comparator_reads_the_backend_fields_in_order() -> None:
    assert tuple(_ts_comparator_fields()) == ROW_ORDER_FIELDS


def test_the_frontend_runs_the_case_table() -> None:
    test_src = (_LIB / "registerSearch.test.ts").read_text(encoding="utf-8")
    assert "registerRowOrderCases.json" in test_src
