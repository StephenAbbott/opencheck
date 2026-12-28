#!/usr/bin/env python3
"""Write ``opencheck/data/gleif_ra_names.json``: what GLEIF calls each authority.

One reader's name per code on GLEIF's Registration Authorities List, for the
reports to use where OpenCheck has no name of its own for a register. The
register's name ("Udyam Registration"); where several authorities share one
("Commercial Register", 156 of them), the organisation that keeps it as well
("Commercial Register, Local Court Hagen"); the organisation alone where GLEIF
gives no register name. English first, the local name otherwise.

Generated: never edit it by hand. Run it again when GLEIF adds a code; until
then a new code reads "GLEIF register code RA…".

    python3 backend/scripts/sync_gleif_ra_names.py
"""

from __future__ import annotations

import json
import urllib.request
from collections import Counter
from pathlib import Path
from typing import Any

OUT = Path(__file__).resolve().parents[1] / "opencheck" / "data" / "gleif_ra_names.json"
URL = "https://api.gleif.org/api/v1/registration-authorities?page%5Bnumber%5D={}&page%5Bsize%5D=200"
#: "Temporary code", "for GLEIF's use" and "no Registration Authority
#: available": none of the three is an authority, so none is a name for one.
NOT_AUTHORITIES = {"RA777777", "RA888888", "RA999999"}


def fetch() -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    page = last = 1
    while page <= last:
        with urllib.request.urlopen(URL.format(page), timeout=60) as response:
            body = json.load(response)
        rows += [r["attributes"] for r in body["data"]]
        last = body["meta"]["pagination"]["lastPage"]
        page += 1
    return rows


def names(rows: list[dict[str, Any]]) -> dict[str, str]:
    def text(row: dict[str, Any], *keys: str) -> str:
        return next((" ".join(row[k].split()) for k in keys if (row.get(k) or "").strip()), "")

    parts = {
        r["code"]: (
            text(r, "internationalName", "localName"),
            text(r, "internationalOrganizationName", "localOrganizationName"),
        )
        for r in rows
        if r["code"] not in NOT_AUTHORITIES
    }
    uses = Counter(register for register, _ in parts.values())
    out = {}
    for code, (register, organisation) in sorted(parts.items()):
        name = register or organisation
        if register and organisation and organisation != register and uses[register] > 1:
            name = f"{register}, {organisation}"
        if name:
            out[code] = name
    return out


def main() -> None:
    found = names(fetch())
    OUT.write_text(
        json.dumps({"source": URL.split("?")[0], "names": found}, ensure_ascii=False, indent=1) + "\n",
        encoding="utf-8",
    )
    print(f"{len(found)} names written to {OUT}")


if __name__ == "__main__":
    main()
