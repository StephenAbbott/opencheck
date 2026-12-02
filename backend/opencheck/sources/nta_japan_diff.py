"""The National Tax Agency's daily diff files — what the watchlist reads for Japan.

The Japan watchlist ticket (2 Dec 2026; split from the History tab's
decision D). The NTA publishes, keyless, one signed zip per business day of
every corporate-number record updated that day (差分データ, about 2,100
rows and 130 KB; the last 40 files are listed) on the Corporate Number
Publication Site. Stephen chose these files over the Web-API's ``/4/diff``
(2 Dec 2026): the same rows, with no application ID and no question under
the Web-API's terms on bulk volume.

The download page is the monthly builder's: a form POST carrying the
session cookie, the ``CNSFWTokenProcessor`` token and the file number of the
row's ``doDownload(N)``. The page is read again before every file, because
the token belongs to one request. Nothing is cached: a file the watcher read
is a day it never reads again.

Only what the watchlist needs is kept: rows of **material** processes
(:data:`MATERIAL_PROCESSES`) that are not a correction. A correction row
(``correct`` = 1 — an English name, furigana, the "excluded from search"
flag, a fix of the NTA's own copy) is not a change to the company, the
History tab's rule. ``01`` (a number assigned) is a new body, never news
about a watched one. The signature is not checked here: the server image
has no gpg, and the file comes over HTTPS from the NTA's own host.
"""

from __future__ import annotations

import csv
import io
import re
import zipfile
from datetime import date
from typing import Any

from .nta_japan import REGISTERED_KINDS, SITE_URL, row_from_csv

DIFF_URL = SITE_URL + "download/sabun/index.html"
TOKEN_FIELD = "jp.go.nta.houjin_bangou.framework.web.common.CNSFWTokenProcessor.request.token"
USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; watchlist)"

#: 処理区分 the watchlist reads (the Japan watchlist ticket, Stephen's
#: defaults of 2 Dec 2026): a name, an address in Japan or abroad, a record
#: closed or restored, a merger absorbed or annulled, a trade-name
#: registration struck off, a number withdrawn.
MATERIAL_PROCESSES: tuple[str, ...] = ("11", "12", "13", "21", "22", "71", "72", "81", "99")

#: Below this a file is not the day's diff (2,073–2,211 on 1–2 Dec 2026). A
#: holiday-eve file is smaller, so the floor is low; it catches an HTML page
#: or an empty answer, not a quiet day.
MIN_ROWS = 50


class NtaDiffUnavailable(Exception):
    """The diff page or a file could not be read; ``detail`` is a fixed
    sentence, safe to show."""

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


def reiwa_day(text: str) -> str | None:
    """``令和8年12月2日`` → ``2026-12-02`` (Reiwa 1 = 2019)."""
    m = re.search(r"令和\s*(\d+|元)\s*年\s*(\d+)\s*月\s*(\d+)\s*日", text or "")
    if not m:
        return None
    year = 1 if m[1] == "元" else int(m[1])
    try:
        return date(2018 + year, int(m[2]), int(m[3])).isoformat()
    except ValueError:
        return None


def page_listing(page_html: str) -> tuple[str, list[tuple[str, str]]]:
    """The session token and the Unicode CSV files the page lists, as
    ``(day, file number)`` oldest first."""
    token = re.search(rf'name="{re.escape(TOKEN_FIELD)}"\s+value="([^"]+)"', page_html)
    start = page_html.find('id="csv-unicode"')
    if not token or start < 0:
        raise NtaDiffUnavailable("The National Tax Agency's diff page carried no token or no Unicode CSV list.")
    section = page_html[start:]
    end = section.find('<h2', 1)
    if end > 0:
        section = section[:end]
    files: dict[str, str] = {}
    for row in re.findall(r"<tr[^>]*>(.*?)</tr>", section, flags=re.S):
        day = reiwa_day(re.sub(r"<[^>]+>", " ", row))
        number = re.search(r"doDownload\((\d+)\)", row)
        if day and number:
            files.setdefault(day, number[1])
    if not files:
        raise NtaDiffUnavailable("The National Tax Agency's diff page listed no Unicode CSV file.")
    return token[1], sorted(files.items())


def parse_diff(data: bytes, day: str) -> list[dict[str, Any]]:
    """The rows of one day's zip: the nationwide file's columns, each with
    ``correct``. Refuses a zip that is not that day's diff."""
    compact = day.replace("-", "")
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
            if len(names) != 1 or compact not in names[0]:
                raise NtaDiffUnavailable(f"The National Tax Agency's file for {day} is not that day's diff.")
            text = zf.read(names[0]).decode("utf-8-sig")
    except zipfile.BadZipFile:
        raise NtaDiffUnavailable(f"The National Tax Agency's file for {day} is not a zip.") from None
    rows: list[dict[str, Any]] = []
    for fields in csv.reader(io.StringIO(text)):
        row = row_from_csv(fields)
        if row is None:
            continue
        row["correct"] = len(fields) > 3 and fields[3].strip() == "1"
        rows.append(row)
    if len(rows) < MIN_ROWS:
        raise NtaDiffUnavailable(f"The National Tax Agency's file for {day} held too few rows to be a day's diff.")
    return rows


def material(row: dict[str, Any]) -> bool:
    """A row the watchlist reports: a material process, not a correction."""
    return row.get("process") in MATERIAL_PROCESSES and not row.get("correct")


def trigger_item(row: dict[str, Any]) -> dict[str, Any]:
    """What a watchlist trigger keeps of one row: the process in the History
    tab's words, the record's new value, its date and the date's basis. A
    corporate number's record names a body, never a person."""
    from ..timeline.nta_japan import process_words

    process = str(row.get("process") or "")
    label, value = process_words(row)
    day = row.get("change_date")
    basis = "registered" if (row.get("kind") or "") in REGISTERED_KINDS else "effective"
    if process == "21" and row.get("close_date"):
        day = row["close_date"]
    if process == "99":
        day, basis = row.get("update_date"), "recorded"
    item: dict[str, Any] = {
        "process": process,
        "label": label,
        "value": value,
        "day": day or row.get("update_date"),
        "basis": basis,
        "updated": row.get("update_date"),
    }
    if row.get("successor"):
        item["successor"] = row["successor"]
    return item


def fetch_listing(client: Any) -> tuple[str, list[tuple[str, str]]]:
    """GET the diff page: its token and its files. ``client`` is an
    ``httpx.Client`` that keeps cookies."""
    try:
        r = client.get(DIFF_URL, timeout=60.0)
    except Exception:  # noqa: BLE001
        raise NtaDiffUnavailable("The National Tax Agency's diff page did not answer.") from None
    if r.status_code != 200:
        raise NtaDiffUnavailable(f"The National Tax Agency's diff page answered HTTP {r.status_code}.")
    return page_listing(r.text)


def fetch_day(client: Any, day: str) -> list[dict[str, Any]]:
    """One day's rows: the page read again for a fresh token, then the form
    posted for that day's file."""
    token, files = fetch_listing(client)
    number = dict(files).get(day)
    if number is None:
        raise NtaDiffUnavailable(f"The National Tax Agency no longer lists a diff for {day}.")
    try:
        r = client.post(
            DIFF_URL,
            data={TOKEN_FIELD: token, "event": "download", "selDlFileNo": number},
            timeout=120.0,
        )
    except Exception:  # noqa: BLE001
        raise NtaDiffUnavailable(f"The National Tax Agency's file for {day} did not download.") from None
    if r.status_code != 200:
        raise NtaDiffUnavailable(f"The National Tax Agency's file for {day} answered HTTP {r.status_code}.")
    return parse_diff(r.content, day)


__all__ = [
    "DIFF_URL",
    "MATERIAL_PROCESSES",
    "NtaDiffUnavailable",
    "fetch_day",
    "fetch_listing",
    "material",
    "page_listing",
    "parse_diff",
    "reiwa_day",
    "trigger_item",
]
