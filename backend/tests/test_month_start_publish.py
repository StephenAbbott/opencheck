"""The monthly mirror rebuild reads the month's first Golden Copy publish, not
the latest (the December 2026 BODS series edition was refused because GitHub
started the 1 December rebuild on the 2nd and it read the 2 December publish)."""

from __future__ import annotations

import pytest

from opencheck.mirror_build import MONTH_START_MAX_PAGES, month_start_publish

# GLEIF's publish list as it stood on 3 Dec 2026: newest first, ten a page,
# three publishes a day.
_DATES = [
    f"2026-{m:02d}-{d:02d} {h:02d}:00:00"
    for (m, d) in [(12, 3), (12, 2), (12, 1), (11, 30), (11, 29), (11, 28), (11, 27)]
    for h in (16, 8, 0)
][2:]  # the 3rd's 08:00 and 16:00 have not happened yet


def _pages(dates: list[str]):
    calls: list[int] = []

    def get(page: int) -> dict:
        calls.append(page)
        chunk = dates[(page - 1) * 10 : page * 10]
        return {"data": [{"publish_date": d} for d in chunk]}

    return get, calls


def test_it_takes_the_first_publish_of_the_first():
    get, calls = _pages(_DATES)
    assert month_start_publish("2026-12", get=get)["publish_date"] == "2026-12-01 00:00:00"
    assert calls == [1]


def test_it_reads_on_across_pages_until_it_passes_the_first():
    # A run as late as the 5th: the 1st's publishes are on the second page.
    get, calls = _pages(["2026-12-05 00:00:00"] * 8 + _DATES)
    assert month_start_publish("2026-12", get=get)["publish_date"] == "2026-12-01 00:00:00"
    assert calls == [1, 2]


def test_a_month_with_no_publish_on_the_first_is_refused():
    get, _ = _pages([d for d in _DATES if not d.startswith("2026-12-01")])
    with pytest.raises(SystemExit, match="2026-12-01"):
        month_start_publish("2026-12", get=get)


def test_the_search_is_bounded():
    get, calls = _pages(["2026-12-20 00:00:00"] * 1000)
    with pytest.raises(SystemExit, match="pages"):
        month_start_publish("2026-12", get=get)
    assert len(calls) == MONTH_START_MAX_PAGES


def test_a_malformed_month_is_refused():
    get, _ = _pages(_DATES)
    with pytest.raises(ValueError):
        month_start_publish("December", get=get)
