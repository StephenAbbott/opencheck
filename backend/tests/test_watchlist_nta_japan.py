"""The Japan watchlist tier: the National Tax Agency's daily diff files.

The Japan watchlist ticket (2 Dec 2026). Stephen chose the public daily diff
files over the Web-API's ``/4/diff``: keyless, the same rows. Every page and
zip here is built by the test, in the NTA's own shapes: the download page's
``id="csv-unicode"`` section with ``令和`` dates and ``doDownload(N)``, and a
zip holding one ``diff_YYYYMMDD.csv`` in the nationwide file's columns.
"""

from __future__ import annotations

import csv
import io
import json
import re
import zipfile
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from opencheck import watchlist as wl
from opencheck import watchlist_materiality as m
from opencheck import watchlist_psc as psc
from opencheck.identifiers import jcn_check_digit
from opencheck.sources import nta_japan_diff as diff
from opencheck.sources.nta_japan import COLUMNS
from opencheck.timeline import nta_japan as tl
from tests.test_watchlist import EASY, _watch, client, env  # noqa: F401 — fixtures

ROOT = Path(__file__).resolve().parents[2]
NUMBER = f"{jcn_check_digit('020001008662')}020001008662"
OTHER = f"{jcn_check_digit('010401006361')}010401006361"
SUCCESSOR = f"{jcn_check_digit('080001019620')}080001019620"
TOKEN = "abc123token"


def _row(number: str, *, process: str = "11", correct: str = "0", update: str = "2026-12-01",
         change: str = "2026-11-28", name: str = "アンリツ株式会社", kind: str = "301",
         pref: str = "神奈川県", city: str = "厚木市", street: str = "恩名５丁目１番１号",
         close_date: str = "", close_cause: str = "", successor: str = "") -> list[str]:
    values = {
        "sequenceNumber": "1", "corporateNumber": number, "process": process,
        "correct": correct, "updateDate": update, "changeDate": change, "name": name,
        "kind": kind, "prefectureName": pref, "cityName": city, "streetNumber": street,
        "closeDate": close_date, "closeCause": close_cause,
        "successorCorporateNumber": successor, "assignmentDate": "2015-10-05", "latest": "1",
    }
    return [values.get(c, "") for c in COLUMNS]


def _filler(n: int = 60) -> list[list[str]]:
    """Rows for bodies nobody watches, so a file passes the size floor."""
    return [_row(OTHER, name=f"株式会社例示{i}") for i in range(n)]


def _zip(day: str, rows: list[list[str]], *, name: str | None = None) -> bytes:
    text = io.StringIO()
    csv.writer(text, lineterminator="\n").writerows(rows)
    buf = io.BytesIO()
    compact = day.replace("-", "")
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(name or f"diff_{compact}.csv", text.getvalue().encode("utf-8"))
        zf.writestr(f"diff_{compact}.asc", b"-----BEGIN PGP SIGNATURE-----\n")
    return buf.getvalue()


def _reiwa(day: str) -> str:
    y, mth, d = (int(x) for x in day.split("-"))
    return f"令和{y - 2018}年{mth}月{d}日"


def _page(files: list[tuple[str, int]]) -> str:
    """The download page: Shift-JIS first (other numbers), then Unicode."""
    def _section(anchor: str, offset: int) -> str:
        rows = "".join(
            f'<tr><th scope="row">{_reiwa(day)}</th>'
            f'<td><a href="#" onclick="return doDownload({n + offset});">diff_{day.replace("-", "")}.zip</a></td></tr>'
            for day, n in files
        )
        return f'<h2 id="{anchor}">CSV</h2><table>{rows}</table>'

    return (
        "<html><body><form>"
        f'<input type="hidden" name="{diff.TOKEN_FIELD}" value="{TOKEN}">'
        + _section("csv-sjis", 50000)
        + _section("csv-unicode", 0)
        + _section("xml-unicode", 90000)
        + "</form></body></html>"
    )


# ---- reading the page and the file -------------------------------------------


@pytest.mark.parametrize(("text", "day"), [
    ("令和8年12月2日", "2026-12-02"),
    ("令和 7 年 1 月 31 日", "2025-01-31"),
    ("令和元年5月1日", "2019-05-01"),
    ("令和8年2月30日", None),
    ("2026-12-02", None),
])
def test_reiwa_dates_are_read(text: str, day: str | None) -> None:
    assert diff.reiwa_day(text) == day


def test_the_page_gives_the_token_and_the_unicode_csv_files_oldest_first() -> None:
    token, files = diff.page_listing(_page([("2026-12-02", 28735), ("2026-12-01", 28731)]))
    assert token == TOKEN
    # The Unicode CSV's numbers, never the Shift-JIS or XML ones.
    assert files == [("2026-12-01", "28731"), ("2026-12-02", "28735")]


def test_a_page_without_a_token_or_a_list_is_unavailable() -> None:
    with pytest.raises(diff.NtaDiffUnavailable):
        diff.page_listing("<html>メンテナンス中</html>")
    with pytest.raises(diff.NtaDiffUnavailable):
        diff.page_listing(f'<input name="{diff.TOKEN_FIELD}" value="x"><h2 id="csv-unicode"></h2>')


def test_a_days_file_is_read_with_its_correction_flag() -> None:
    rows = diff.parse_diff(_zip("2026-12-01", [_row(NUMBER, correct="1"), *_filler()]), "2026-12-01")
    assert len(rows) == 61
    assert rows[0]["number"] == NUMBER and rows[0]["correct"] is True
    assert rows[1]["correct"] is False


def test_a_file_that_is_not_the_days_diff_is_refused() -> None:
    with pytest.raises(diff.NtaDiffUnavailable, match="not that day's diff"):
        diff.parse_diff(_zip("2026-12-01", _filler()), "2026-12-02")
    with pytest.raises(diff.NtaDiffUnavailable, match="not a zip"):
        diff.parse_diff(b"<html>error</html>", "2026-12-01")
    with pytest.raises(diff.NtaDiffUnavailable, match="too few rows"):
        diff.parse_diff(_zip("2026-12-01", _filler(3)), "2026-12-01")


def test_only_material_processes_that_are_not_corrections_are_reported() -> None:
    def _r(**kw: Any) -> dict[str, Any]:
        row = diff.row_from_csv(_row(NUMBER, **kw))
        assert row is not None
        row["correct"] = kw.get("correct") == "1"
        return row

    assert diff.material(_r(process="11"))
    assert not diff.material(_r(process="11", correct="1"))
    assert not diff.material(_r(process="01"))  # a new body, never news about a watched one
    for process in diff.MATERIAL_PROCESSES:
        assert diff.material(_r(process=process))


def test_every_material_process_has_a_tier() -> None:
    assert set(m.NTA_PROCESS_TIER) == set(diff.MATERIAL_PROCESSES)


# ---- the History tab's words --------------------------------------------------


def test_a_trigger_item_uses_the_history_tabs_words() -> None:
    renamed = diff.row_from_csv(_row(NUMBER, name="アンリツ・ホールディングス株式会社"))
    assert renamed is not None
    item = diff.trigger_item(renamed)
    assert item == {
        "process": "11",
        "label": tl.NAME_WORDS,
        "value": "アンリツ・ホールディングス株式会社",
        "day": "2026-11-28",
        "basis": "registered",
        "updated": "2026-12-01",
    }
    assert tl.process_words(renamed) == (item["label"], item["value"])

    closed = diff.row_from_csv(_row(NUMBER, process="21", close_date="2026-11-20",
                                    close_cause="11", successor=SUCCESSOR))
    assert closed is not None
    item = diff.trigger_item(closed)
    assert item["day"] == "2026-11-20" and item["successor"] == SUCCESSOR
    assert item["label"] == "Registration record closed"

    withdrawn = diff.row_from_csv(_row(NUMBER, process="99", kind="499"))
    assert withdrawn is not None
    item = diff.trigger_item(withdrawn)
    assert item["basis"] == "recorded" and item["day"] == "2026-12-01"

    moved = diff.row_from_csv(_row(NUMBER, process="12", kind="499", city="横浜市"))
    assert moved is not None
    item = diff.trigger_item(moved)
    assert item["basis"] == "effective" and item["value"] == "神奈川県横浜市恩名５丁目１番１号"


def test_the_feed_says_each_change_in_one_sentence() -> None:
    assert wl.nta_japan_change_lines({"processes": [
        {"process": "11", "label": tl.NAME_WORDS, "value": "新名株式会社",
         "day": "2026-11-28", "basis": "registered"},
        {"process": "21", "label": "Registration record closed", "value": "Registration record closed",
         "day": "2026-11-20", "basis": "registered", "successor": SUCCESSOR},
    ]}) == [
        f"{tl.NAME_WORDS}: 新名株式会社, as registered on 28 Nov 2026.",
        f"Registration record closed: Registration record closed, as registered on 20 Nov 2026; "
        f"successor corporate number {SUCCESSOR}.",
    ]


# ---- which watch is Japanese ---------------------------------------------------


def test_a_watchs_corporate_number_comes_from_gleif_then_the_baseline() -> None:
    assert wl.watch_jp_number({"gleif_facts": {"registered_at": "RA000412",
                                               "registered_as": "0200-01-008662"}}) == NUMBER
    assert wl.watch_jp_number({"gleif_facts": {"registered_at": "RA001075", "registered_as": NUMBER}}) == NUMBER
    assert wl.watch_jp_number({"snapshot": {"identifiers": {"JP-JCN": NUMBER}}}) == NUMBER
    assert wl.watch_jp_number({"gleif_facts": {"registered_at": "RA000585", "registered_as": "00102498"}}) is None
    assert psc.register_tier_of({"gleif_facts": {"registered_at": "RA001075", "registered_as": NUMBER}})["register"] == "nta_japan"


# ---- the tick ------------------------------------------------------------------


@pytest.fixture
def japan(env: Path, client: TestClient, monkeypatch: pytest.MonkeyPatch):  # noqa: F811
    monkeypatch.setenv("OPENCHECK_WATCHLIST_NTA_JAPAN_INTERVAL_S", "21600")
    from opencheck.config import get_settings

    get_settings.cache_clear()
    token = _watch(client, EASY)["token"]
    store = wl.get_store()
    assert store is not None
    with store._conn() as conn:
        conn.execute(
            "UPDATE watches SET gleif_facts_json = ?, added_at = ? WHERE lei = ?",
            (json.dumps({"registered_at": "RA000412", "registered_as": "0200-01-008662"}),
             "2026-11-25T00:00:00Z", EASY),
        )
    yield {"store": store, "token": token}


class _Nta:
    """The NTA's host: the page on GET, a day's zip on POST by file number."""

    def __init__(self, files: dict[str, bytes | int], *, page_status: int = 200) -> None:
        self.files = files
        self.numbers = {day: 28700 + i for i, day in enumerate(sorted(files))}
        self.page_status = page_status
        self.posts: list[dict[str, str]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            listing = [(day, n) for day, n in sorted(self.numbers.items(), reverse=True)]
            return httpx.Response(self.page_status, text=_page(listing))
        form = dict(httpx.QueryParams(request.content.decode()))
        self.posts.append(form)
        assert form[diff.TOKEN_FIELD] == TOKEN and form["event"] == "download"
        day = next(d for d, n in self.numbers.items() if str(n) == form["selDlFileNo"])
        body = self.files[day]
        if isinstance(body, int):
            return httpx.Response(body)
        return httpx.Response(200, content=body)


def _client(nta: _Nta) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(nta))


def test_the_first_tick_starts_at_the_newest_listed_day(japan: dict) -> None:
    nta = _Nta({"2026-11-30": _zip("2026-11-30", _filler()), "2026-12-01": _zip("2026-12-01", _filler())})
    out = wl.nta_japan_tick(_client(nta), force=True, today="2026-12-02")
    assert out["started"] == "2026-12-01" and nta.posts == []
    assert japan["store"].get_meta(wl.NTA_JAPAN_DAY_KEY) == "2026-12-01"


def test_a_material_change_queues_a_rerun_once(japan: dict) -> None:
    store = japan["store"]
    store.set_meta(wl.NTA_JAPAN_DAY_KEY, "2026-11-27")
    nta = _Nta({
        "2026-11-27": _zip("2026-11-27", _filler()),
        "2026-11-30": _zip("2026-11-30", [
            _row(NUMBER, name="新名株式会社"),
            _row(NUMBER, process="12", correct="1"),  # a correction is not news
            *_filler(),
        ]),
        "2026-12-01": _zip("2026-12-01", [_row(NUMBER, process="01"), *_filler()]),
    })
    out = wl.nta_japan_tick(_client(nta), force=True, today="2026-12-02")
    assert out == {"days": 2, "rows": 1, "queued": 1}
    assert len(nta.posts) == 2  # the page read again for each file
    (item,) = store.take_pending(10)
    assert item["lei"] == EASY and item["tier"] == wl.TIER_REGISTER
    trigger = item["trigger"]
    assert trigger["register"] == "nta_japan" and trigger["code"] == NUMBER
    assert trigger["cuts"] == ["2026-11-30"]
    assert [p["process"] for p in trigger["changes"]["processes"]] == ["11"]
    assert wl.register_change_lines_for(trigger) == [
        f"{tl.NAME_WORDS}: 新名株式会社, as registered on 28 Nov 2026."
    ]
    assert m.register_trigger_tier(trigger) == "recheck"
    assert store.get_meta(wl.NTA_JAPAN_DAY_KEY) == "2026-12-01"
    # Read again: the watermark has moved, nothing is queued.
    assert wl.nta_japan_tick(_client(nta), force=True, today="2026-12-02")["queued"] == 0


def test_a_closure_escalates(japan: dict) -> None:
    store = japan["store"]
    store.set_meta(wl.NTA_JAPAN_DAY_KEY, "2026-11-30")
    nta = _Nta({"2026-12-01": _zip("2026-12-01", [
        _row(NUMBER, process="21", close_date="2026-11-26", close_cause="11", successor=SUCCESSOR),
        *_filler(),
    ])})
    assert wl.nta_japan_tick(_client(nta), force=True, today="2026-12-02")["queued"] == 1
    (item,) = store.take_pending(10)
    assert m.register_trigger_tier(item["trigger"]) == "escalate"


def test_a_file_dated_before_the_watch_is_not_news(japan: dict) -> None:
    store = japan["store"]
    store.set_meta(wl.NTA_JAPAN_DAY_KEY, "2026-11-20")
    nta = _Nta({"2026-11-24": _zip("2026-11-24", [_row(NUMBER), *_filler()])})
    out = wl.nta_japan_tick(_client(nta), force=True, today="2026-12-02")
    assert out["queued"] == 0 and out["rows"] == 1


def test_a_file_that_did_not_download_holds_the_watermark(japan: dict) -> None:
    store = japan["store"]
    store.set_meta(wl.NTA_JAPAN_DAY_KEY, "2026-11-27")
    nta = _Nta({
        "2026-11-30": _zip("2026-11-30", _filler()),
        "2026-12-01": 503,
        "2026-12-02": _zip("2026-12-02", [_row(NUMBER), *_filler()]),
    })
    out = wl.nta_japan_tick(_client(nta), force=True, today="2026-12-02")
    assert out["days"] == 1 and out["queued"] == 0
    assert out["error"] == "The National Tax Agency's file for 2026-12-01 answered HTTP 503."
    assert store.get_meta(wl.NTA_JAPAN_DAY_KEY) == "2026-11-30"
    assert wl.state()["jp_last_error"] == out["error"]


def test_an_unreadable_page_reads_nothing(japan: dict) -> None:
    store = japan["store"]
    store.set_meta(wl.NTA_JAPAN_DAY_KEY, "2026-11-27")
    out = wl.nta_japan_tick(_client(_Nta({}, page_status=503)), force=True, today="2026-12-02")
    assert out["error"] == "The National Tax Agency's diff page answered HTTP 503."
    assert store.get_meta(wl.NTA_JAPAN_DAY_KEY) == "2026-11-27"


def test_a_watermark_older_than_the_list_is_a_gap_answered_by_a_catch_up(japan: dict) -> None:
    store = japan["store"]
    store.set_meta(wl.NTA_JAPAN_DAY_KEY, "2026-09-30")
    nta = _Nta({"2026-12-01": _zip("2026-12-01", _filler())})
    out = wl.nta_japan_tick(_client(nta), force=True, today="2026-12-02")
    assert out["gaps"] == 1 and out["catch_up_queued"] == 1
    (item,) = store.take_pending(10)
    assert item["tier"] == wl.TIER_CATCHUP
    assert item["trigger"]["reason"] == "register_gap" and item["trigger"]["register"] == "nta_japan"
    assert wl.nta_japan_gaps(store)


def test_with_no_japanese_watch_nothing_is_downloaded(env: Path, client: TestClient,  # noqa: F811
                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENCHECK_WATCHLIST_NTA_JAPAN_INTERVAL_S", "21600")
    from opencheck.config import get_settings

    get_settings.cache_clear()
    _watch(client, EASY)

    def _never(request: httpx.Request) -> httpx.Response:
        raise AssertionError("the NTA was asked")

    out = wl.nta_japan_tick(httpx.Client(transport=httpx.MockTransport(_never)), force=True, today="2026-12-02")
    assert out == {"days": 0, "rows": 0, "queued": 0}
    assert wl.get_store().get_meta(wl.NTA_JAPAN_DAY_KEY) == "2026-12-01"


def test_the_tier_is_off_without_live_calls(japan: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    from opencheck.config import get_settings

    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")
    get_settings.cache_clear()
    assert wl.nta_japan_tick(force=True)["skipped"] == "disabled"


def test_the_feed_words_a_japanese_trigger(japan: dict) -> None:
    from opencheck.routers import watch as w

    trigger = {"tier": wl.TIER_REGISTER, "register": "nta_japan", "code": NUMBER,
               "cuts": ["2026-11-30"], "changes": {"processes": []}}
    sentence = w.register_sentence(trigger)
    assert "National Tax Agency" in sentence and NUMBER in sentence


# ---- the frontend's copy ----------------------------------------------------------


def _ts_table(name: str) -> dict[str, str]:
    source = (ROOT / "frontend/src/lib/watchlist.ts").read_text()
    block = re.search(rf"const {name}[^=]*= \{{(.*?)\n\}};", source, re.S)
    assert block, name
    return dict(re.findall(r'^\s*"?([\w]+)"?:\s*"([^"]*)",?$', block[1], re.M))


def test_the_frontend_words_dates_as_the_feed_does() -> None:
    assert _ts_table("JP_DATE_WORDS") == wl.JP_DATE_WORDS
