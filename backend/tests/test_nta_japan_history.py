"""The Japan History tab: the NTA Web-API's ``history=1`` read, its emitter
and its place in the History service (the ticket "Japan History tab from the
NTA Web-API", decisions A–E, 2 Dec 2026).

The fixtures are the Web-API's CSV shape. The address change is the spec's
own sample (法人番号システム Web-API 機能仕様書 Ver. 4, number
4111101000007, two corrected rows); the merger is STAR MICRONICS's closure
of 17 Sept 2026, as the nationwide file holds it.
"""

from __future__ import annotations

import csv
import io
import os
import re
from pathlib import Path

import httpx
import pytest
import respx

from opencheck.config import get_settings
from opencheck.sources import nta_japan
from opencheck.sources.nta_japan import API_BASE, COLUMNS, NtaApiUnavailable
from opencheck.timeline import ChangeType, DateBasis, Tier, nta_japan_change_events
from opencheck.timeline import service

SAMPLE = "4111101000007"
STAR = "9080001002327"
STAR_NEW = "8010401194003"
APP_ID = "test-app-id-123456"


def _fields(seq: int, number: str, process: str, *, correct: str = "0", update: str,
            change: str, name: str, kind: str = "301", pref: str = "東京都",
            city: str = "千代田区", street: str = "", outside: str = "",
            close_date: str = "", close_cause: str = "", successor: str = "",
            latest: str = "0") -> list[str]:
    values = {
        "sequenceNumber": str(seq), "corporateNumber": number, "process": process,
        "correct": correct, "updateDate": update, "changeDate": change, "name": name,
        "kind": kind, "prefectureName": pref, "cityName": city, "streetNumber": street,
        "addressOutside": outside, "closeDate": close_date, "closeCause": close_cause,
        "successorCorporateNumber": successor, "assignmentDate": "2015-10-05",
        "latest": latest,
    }
    return [values.get(c, "") for c in COLUMNS]


def _answer(*rows: list[str]) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(["2026-12-01", str(len(rows)), "1", "1"])
    writer.writerows(rows)
    return buf.getvalue()


SAMPLE_ROWS = (
    _fields(1, SAMPLE, "01", correct="1", update="2019-04-03", change="2015-10-05",
            name="株式会社検索対象除外のち所在地変更により検索対象",
            street="（東京市神田区小川町一丁目２０番地）"),
    _fields(2, SAMPLE, "12", correct="1", update="2019-04-05", change="2019-04-04",
            name="株式会社検索対象除外のち所在地変更により検索対象",
            street="神田小川町１丁目２０番地", latest="1"),
)

STAR_ROWS = (
    _fields(1, STAR, "01", update="2015-11-02", change="2015-10-05", name="スター精密株式会社",
            pref="静岡県", city="静岡市駿河区", street="中吉田２０番１０号"),
    _fields(2, STAR, "11", update="2018-03-01", change="2018-02-26", name="スター精密ホールディングス株式会社",
            pref="静岡県", city="静岡市駿河区", street="中吉田２０番１０号"),
    # A correction of the row before (an English name added): not a change.
    _fields(3, STAR, "11", correct="1", update="2018-04-10", change="2018-02-26",
            name="スター精密ホールディングス株式会社", pref="静岡県", city="静岡市駿河区",
            street="中吉田２０番１０号"),
    _fields(4, STAR, "21", update="2026-09-28", change="2026-09-17", name="スター精密ホールディングス株式会社",
            pref="静岡県", city="静岡市駿河区", street="中吉田２０番１０号",
            close_date="2026-09-17", close_cause="11", successor=STAR_NEW, latest="1"),
)


def _rows(*fields: list[str]) -> list[dict]:
    return nta_japan.parse_api_csv(_answer(*fields), history=True)


def _clear_history_cache() -> None:
    from opencheck.cache import Cache

    folder = Cache()._live() / "nta_japan" / "history-v1"
    for path in folder.glob("*.json") if folder.exists() else ():
        path.unlink()


@pytest.fixture()
def api():
    for key, value in (("NTA_JAPAN_APP_ID", APP_ID), ("OPENCHECK_ALLOW_LIVE", "true")):
        os.environ[key] = value
    get_settings.cache_clear()
    nta_japan.reset_api_stats()
    _clear_history_cache()
    yield
    _clear_history_cache()
    for key in ("NTA_JAPAN_APP_ID", "OPENCHECK_ALLOW_LIVE", "NTA_JAPAN_DAILY_BUDGET"):
        os.environ.pop(key, None)
    get_settings.cache_clear()
    nta_japan.reset_api_stats()


# --- the parser -----------------------------------------------------------------


def test_a_history_answer_keeps_sequence_correction_and_latest() -> None:
    rows = _rows(*SAMPLE_ROWS)
    assert [r["sequence"] for r in rows] == [1, 2]
    assert [r["correct"] for r in rows] == [True, True]
    assert [r["latest"] for r in rows] == [False, True]
    assert rows[1]["process"] == "12" and rows[1]["change_date"] == "2019-04-04"
    # The lookup's read is unchanged: no history keys.
    assert "sequence" not in nta_japan.parse_api_csv(_answer(*SAMPLE_ROWS))[0]


# --- the emitter ----------------------------------------------------------------


def test_the_spec_sample_is_an_address_change_after_the_number_was_assigned() -> None:
    events = nta_japan_change_events(SAMPLE, _rows(*SAMPLE_ROWS))
    assert [e.change_type for e in events] == [None, ChangeType.ADDRESS_CHANGE]
    assigned, moved = events
    assert assigned.tier is Tier.ADMIN_NOISE
    assert assigned.raw_change_type == "Corporate number assigned"
    assert assigned.event_date == "2015-10-05"
    assert assigned.date_basis is DateBasis.EFFECTIVE
    assert moved.tier is Tier.IDENTITY_STATUS
    assert moved.value_old == "東京都千代田区（東京市神田区小川町一丁目２０番地）"
    assert moved.value_new == "東京都千代田区神田小川町１丁目２０番地"
    # A registered company: the day the change was registered (decision B).
    assert moved.event_date == "2019-04-04"
    assert moved.date_basis is DateBasis.RECORDED
    assert all(e.source_id == "nta_japan" and e.subject_id == SAMPLE for e in events)


def test_a_rename_a_correction_and_a_merger_closure() -> None:
    events = nta_japan_change_events(STAR, _rows(*STAR_ROWS))
    assert [e.change_type for e in events] == [
        None, ChangeType.LEGAL_NAME_CHANGE, ChangeType.SUCCESSION,
    ]
    renamed, closed = events[1], events[2]
    assert renamed.value_old == "スター精密株式会社"
    assert renamed.value_new == "スター精密ホールディングス株式会社"
    assert renamed.event_date == "2018-02-26"
    assert closed.counterparty == STAR_NEW
    assert closed.event_date == "2026-09-17"
    assert closed.value_new == (
        "Registration record closed: dissolved by merger (登記記録の閉鎖等: 合併による解散等)"
    )


def test_a_closure_by_liquidation_is_a_status_change_not_a_succession() -> None:
    rows = _rows(
        _fields(1, STAR, "21", update="2020-01-10", change="2020-01-06", name="例示株式会社",
                close_date="2020-01-06", close_cause="01", latest="1"),
    )
    [event] = nta_japan_change_events(STAR, rows)
    assert event.change_type is ChangeType.STATUS_CHANGED
    assert event.counterparty is None
    assert "liquidation completed" in event.value_new


def test_status_rows_carry_the_registers_term_and_a_withdrawal_its_update_day() -> None:
    rows = _rows(
        _fields(1, STAR, "81", update="2021-05-01", change="2021-04-28", name="例示商店"),
        _fields(2, STAR, "99", update="2022-02-02", change="", name="", pref="", city=""),
    )
    struck, withdrawn = nta_japan_change_events(STAR, rows)
    assert struck.value_new == "Trade-name registration struck off (商号の登記の抹消)"
    assert withdrawn.event_date == "2022-02-02"
    assert withdrawn.date_basis is DateBasis.RECORDED
    assert "withdrew" in withdrawn.value_new


def test_a_body_not_registered_by_incorporation_is_dated_as_effective() -> None:
    rows = _rows(
        _fields(1, STAR, "11", update="2019-06-01", change="2019-05-20", name="新しい名前",
                kind="499"),
    )
    [event] = nta_japan_change_events(STAR, rows)
    assert event.date_basis is DateBasis.EFFECTIVE
    assert event.value_old is None


def test_nothing_in_nothing_out() -> None:
    assert nta_japan_change_events(STAR, []) == []
    assert nta_japan_change_events("", _rows(*STAR_ROWS)) == []


# --- the client -----------------------------------------------------------------


@respx.mock
async def test_the_history_call_asks_for_history_and_is_cached_a_day(api) -> None:
    route = respx.get(f"{API_BASE}/num").mock(
        return_value=httpx.Response(200, text=_answer(*STAR_ROWS))
    )
    rows = await nta_japan.history_records(STAR)
    assert len(rows) == 4
    params = dict(route.calls.last.request.url.params)
    assert params["history"] == "1" and params["number"] == STAR and params["type"] == "02"
    await nta_japan.history_records(STAR)
    assert route.call_count == 1
    stats = nta_japan.api_stats()
    assert stats["outcomes"] == {"history|answered": 1}
    assert stats["sent_today"] == 1
    # Counters take no number and no ID.
    assert STAR not in repr(stats) and APP_ID not in repr(stats)


@respx.mock
async def test_a_404_is_the_id_refused_never_no_record(api) -> None:
    respx.get(f"{API_BASE}/num").mock(return_value=httpx.Response(404, text="<html/>"))
    with pytest.raises(NtaApiUnavailable) as caught:
        await nta_japan.history_records(STAR)
    assert caught.value.cause == "id_refused"
    assert "application ID" in caught.value.detail
    assert APP_ID not in caught.value.detail
    # A failure is never cached: the next call asks again.
    respx.get(f"{API_BASE}/num").mock(return_value=httpx.Response(200, text=_answer(*STAR_ROWS)))
    assert len(await nta_japan.history_records(STAR)) == 4


@respx.mock
async def test_a_403_is_the_id_rate_limited(api) -> None:
    respx.get(f"{API_BASE}/num").mock(return_value=httpx.Response(403))
    with pytest.raises(NtaApiUnavailable) as caught:
        await nta_japan.api_records(STAR, history=True)
    assert caught.value.reason == "rate_limited"
    assert nta_japan.api_stats()["outcomes"] == {"history|rate_limited": 1}


@respx.mock
async def test_the_daily_budget_refuses_before_sending(api) -> None:
    os.environ["NTA_JAPAN_DAILY_BUDGET"] = "1"
    get_settings.cache_clear()
    route = respx.get(f"{API_BASE}/num").mock(
        return_value=httpx.Response(200, text=_answer(*STAR_ROWS))
    )
    await nta_japan.api_records(STAR, history=True)
    with pytest.raises(NtaApiUnavailable) as caught:
        await nta_japan.api_records(SAMPLE, history=True)
    assert caught.value.cause == "refused_budget"
    assert route.call_count == 1
    assert nta_japan.api_stats()["remaining_today"] == 0


# --- the History service --------------------------------------------------------


def test_registration_numbers_reads_a_japanese_number_from_both_authorities() -> None:
    for ra, filed in (("RA000412", "0800-01-002327"), ("RA000412", "080001002327"),
                      ("RA001075", STAR)):
        payload = {"data": {"attributes": {"entity": {
            "registeredAs": filed, "registeredAt": {"id": ra}, "jurisdiction": "JP",
            "legalName": {"name": "スター精密株式会社"},
        }}}}
        assert service._registration_numbers(payload)[10] == STAR
    fund = {"data": {"attributes": {"entity": {"registeredAs": "080001002327",
                                               "registeredAt": {"id": "RA000413"}}}}}
    assert service._registration_numbers(fund)[10] is None


def _japanese_registration(monkeypatch) -> None:
    async def registration(_client, _lei):
        return (None,) * 7 + ("STAR MICRONICS CO.,LTD.", None, None, STAR)

    async def modifications(_client, _lei):
        return [], []

    monkeypatch.setattr(service, "_gleif_registration", registration)
    monkeypatch.setattr(service, "_gleif_modifications", modifications)


@respx.mock
async def test_the_history_service_reads_the_web_api(api, monkeypatch) -> None:
    _japanese_registration(monkeypatch)
    respx.get(f"{API_BASE}/num").mock(return_value=httpx.Response(200, text=_answer(*STAR_ROWS)))
    timeline = await service.fetch_timeline("353800XBCDF2KUGIUF48")
    jp = [e for e in timeline.events if e.source_id == "nta_japan"]
    assert len(jp) == 3
    assert timeline.registry_numbers["nta_japan"] == STAR
    assert not timeline.registers_unavailable
    kinds = {e.change_type for e in timeline.notable if "nta_japan" in e.sources}
    assert {ChangeType.LEGAL_NAME_CHANGE, ChangeType.SUCCESSION} <= kinds


@respx.mock
async def test_a_refused_id_is_said_on_the_tab(api, monkeypatch) -> None:
    _japanese_registration(monkeypatch)
    respx.get(f"{API_BASE}/num").mock(return_value=httpx.Response(404))
    timeline = await service.fetch_timeline("353800XBCDF2KUGIUF48")
    assert timeline.registers_unavailable == {"nta_japan": "id_refused"}
    assert timeline.registry_numbers["nta_japan"] == STAR


async def test_without_an_application_id_nothing_is_asked(monkeypatch) -> None:
    os.environ["OPENCHECK_ALLOW_LIVE"] = "true"
    os.environ.pop("NTA_JAPAN_APP_ID", None)
    get_settings.cache_clear()
    try:
        _japanese_registration(monkeypatch)

        async def never(*_a, **_k):  # pragma: no cover - must not run
            raise AssertionError("the Web-API was asked without an application ID")

        monkeypatch.setattr(nta_japan, "history_records", never)
        timeline = await service.fetch_timeline("353800XBCDF2KUGIUF48")
        assert not [e for e in timeline.events if e.source_id == "nta_japan"]
        assert not timeline.registers_unavailable
    finally:
        os.environ.pop("OPENCHECK_ALLOW_LIVE", None)
        get_settings.cache_clear()


# --- parity with the frontend ---------------------------------------------------


def test_the_frontend_carries_the_same_api_notice() -> None:
    ts = (Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib" / "historyMode.ts").read_text()
    match = re.search(r'NTA_API_NOTICE\s*=\s*"([^"]+)"', ts)
    assert match, "NTA_API_NOTICE not found in historyMode.ts"
    assert match.group(1) == nta_japan.API_NOTICE
