"""Build the Chilean SII / RES company index.

Three inputs (see ``opencheck/sources/sii_chile.py``):

* ``PUB_NOMBRES_PJ.zip`` (sii.cl) — every legal person the SII lists, with
  the subtype table ``CODIGO_TIPO_SUBTIPO_.txt``; tab-separated UTF-8.
* ``composicion_sociedades.zip`` (sii.cl) — each company's partners as the
  SII records them; ``;``-separated UTF-8 with a BOM.
* The Registro de Empresas y Sociedades CSVs (datos.gob.cl, CKAN dataset
  ``363edd60-…``) — one per year of constitutions; ``;``-separated UTF-8.

Usage
-----
    python3 scripts/build_sii_chile_index.py --download --out sii_chile.sqlite --gzip
    python3 scripts/build_sii_chile_index.py --names PUB_NOMBRES_PJ.zip \\
        --composition composicion_sociedades.zip --res-dir res/ --out sii_chile.sqlite

What is kept, and what is never kept
------------------------------------
* ``company``: every legal person on the names list except subtypes 311–315
  (entities without legal personality — estates, de facto partnerships,
  building communities — which are named after people), joined by RUT to
  its RES constitution where there is one; and every RES company the names
  list does not hold yet.
* ``partner``: one row per composition row of a kept company. A partner's
  RUT is kept only when it is a legal person's on the names list (and not a
  placeholder); any other partner is kind ``U`` with no RUT. The natural
  persons the SII aggregates are kind ``N``; the company recorded as its own
  partner is kind ``S``.

The builder refuses a changed header, short files or too many malformed
rows, and writes nothing when it refuses.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import logging
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
import urllib.request
import zipfile
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Iterator

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.chilecompra import rut_check_digit  # noqa: E402
from opencheck.sources.sii_chile import (  # noqa: E402
    COMPOSITION_URL,
    INDEX_SCHEMA_VERSION,
    NAMES_URL,
    PERSONAL_SUBTYPES,
    PLACEHOLDER_RUTS,
    RES_DATASET_ID,
)

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_sii_chile_index")

USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; index builder)"
CKAN_PACKAGE = f"https://datos.gob.cl/api/3/action/package_show?id={RES_DATASET_ID}"

NAMES_MEMBER = "PUB_NOMBRES_PJ.txt"
SUBTYPES_MEMBER = "CODIGO_TIPO_SUBTIPO_.txt"
COMPOSITION_MEMBER = "composicion_sociedades.csv"

NAMES_HEADER = ["RUT", "DV", "COD_SUBTIPO", "RAZON_SOCIAL", "FECHA_INICIO_VIG", "FECHA_TG_VIG"]
SUBTYPES_HEADER = ["COD_SUBTIPO", "SUBTIPO", "TIPO"]
COMPOSITION_HEADER = [
    "Rut Sociedad", "DV Sociedad", "Tipo Sociedad", "Subtipo Sociedad",
    "RUT Socio", "DV Socio", "ID Personas Naturales", "Participación",
]
RES_HEADER = [
    "ID", "RUT", "Razon Social", "Fecha de actuacion (1era firma)",
    "Fecha de registro (ultima firma)", "Fecha de aprobacion x SII", "Anio", "Mes",
    "Comuna Tributaria", "Region Tributaria", "Codigo de sociedad", "Tipo de actuacion",
    "Capital", "Comuna Social", "Region Social",
]
NATURAL_PERSONS = "Personas Naturales"

#: 3,373,630 names and 1,976,441 composition rows on the Aug 2026 / Nov 2025
#: lists; 1,645,923 RES rows to Sept 2026.
MIN_NAMES = 2_500_000
MIN_COMPOSITION = 1_500_000
MIN_RES = 1_000_000
MAX_MALFORMED = 20_000


class RefusedInput(Exception):
    """The input is not the file this builder reads."""


# ---------------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------------


def _open(url: str, timeout: int = 900) -> Any:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    return urllib.request.urlopen(req, timeout=timeout)


def _download(url: str, dest: Path) -> None:
    for attempt in range(4):
        try:
            with _open(url) as resp, open(dest, "wb") as fh:
                shutil.copyfileobj(resp, fh, 1 << 20)
            return
        except OSError as exc:
            if attempt == 3:
                raise
            wait = 10 * 2**attempt
            log.warning("download of %s failed (%s); retrying in %ss", url, type(exc).__name__, wait)
            time.sleep(wait)


def res_resources() -> list[dict[str, str]]:
    """The RES dataset's CSV resources, read off datos.gob.cl's CKAN API."""
    with _open(CKAN_PACKAGE, timeout=60) as resp:
        package = json.loads(resp.read().decode("utf-8"))
    resources = (package.get("result") or {}).get("resources") or []
    out = [
        {"url": r["url"], "last_modified": r.get("last_modified") or r.get("created") or ""}
        for r in resources
        if str(r.get("format") or "").lower() == "csv" and r.get("url")
    ]
    if not out:
        raise RefusedInput("the RES dataset lists no CSV resource")
    return out


def current_sources() -> dict[str, Any]:
    """What a download would read: the two SII zips' Last-Modified headers
    and the RES resources' last_modified stamps."""
    stamps: dict[str, Any] = {}
    for key, url in (("names", NAMES_URL), ("composition", COMPOSITION_URL)):
        req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=60) as resp:
            stamps[key] = resp.headers.get("Last-Modified") or ""
    stamps["res"] = sorted(r["last_modified"] for r in res_resources())
    return stamps


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------


def _iso(day: str) -> str | None:
    """``DD-MM-YYYY`` → ISO, or None."""
    day = (day or "").strip()
    m = re.fullmatch(r"(\d{2})-(\d{2})-(\d{4})", day)
    if not m:
        return None
    try:
        return date(int(m.group(3)), int(m.group(2)), int(m.group(1))).isoformat()
    except ValueError:
        return None


def _rut(body: str, dv: str) -> int | None:
    """A RUT body whose check digit agrees, else None."""
    body, dv = (body or "").strip(), (dv or "").strip().upper()
    if not body.isdigit() or not dv:
        return None
    value = int(body)
    if value <= 0 or rut_check_digit(value) != dv:
        return None
    return value


def _member_day(zf: zipfile.ZipFile, name: str) -> str:
    y, m, d, *_ = zf.getinfo(name).date_time
    return date(y, m, d).isoformat()


def _rows(text: io.TextIOBase, delimiter: str, header: list[str], label: str) -> Iterator[list[str]]:
    reader = csv.reader(text, delimiter=delimiter, quoting=csv.QUOTE_NONE)
    first = [h.strip().lstrip("﻿") for h in next(reader, [])]
    if first != header:
        raise RefusedInput(f"{label}: unexpected header {first}")
    for row in reader:
        yield [c.strip() for c in row]


def _share(text: str) -> float | None:
    text = (text or "").strip().replace(",", ".")
    if not text:
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    return value if 0 <= value <= 100 else None


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------


def build(
    names_zip: Path,
    composition_zip: Path,
    res_csvs: list[Path],
    out: Path,
    *,
    sources: dict[str, Any] | None = None,
    min_names: int = MIN_NAMES,
    min_composition: int = MIN_COMPOSITION,
    min_res: int = MIN_RES,
) -> dict[str, Any]:
    started = time.time()
    tmp = out.with_name(out.name + ".building")
    if tmp.exists():
        tmp.unlink()
    conn = sqlite3.connect(tmp)
    conn.executescript(
        """
        PRAGMA journal_mode = OFF;
        PRAGMA synchronous = OFF;
        CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE subtype (code TEXT PRIMARY KEY, label TEXT, tipo TEXT);
        CREATE TABLE company (
            rut INTEGER PRIMARY KEY, dv TEXT NOT NULL, name TEXT, subtype TEXT,
            start TEXT, end_tg TEXT,
            res_id INTEGER, res_name TEXT, res_constituted TEXT, res_registered TEXT,
            res_approved TEXT, res_form TEXT, res_capital INTEGER,
            res_comuna TEXT, res_region TEXT
        );
        CREATE TABLE partner (
            rut INTEGER NOT NULL, seq INTEGER NOT NULL, kind TEXT NOT NULL,
            partner_rut INTEGER, share REAL,
            PRIMARY KEY (rut, seq)
        ) WITHOUT ROWID;
        """
    )
    malformed: Counter[str] = Counter()
    counts: Counter[str] = Counter()

    # --- names list ------------------------------------------------------
    with zipfile.ZipFile(names_zip) as zf:
        names = set(zf.namelist())
        if NAMES_MEMBER not in names or SUBTYPES_MEMBER not in names:
            raise RefusedInput(f"names zip holds {sorted(names)}")
        names_cut = _member_day(zf, NAMES_MEMBER)
        with zf.open(SUBTYPES_MEMBER) as raw:
            text = io.TextIOWrapper(raw, encoding="utf-8-sig", errors="replace", newline="")
            subtypes = [r for r in _rows(text, "\t", SUBTYPES_HEADER, SUBTYPES_MEMBER) if len(r) == 3]
        conn.executemany("INSERT OR REPLACE INTO subtype VALUES (?, ?, ?)", subtypes)
        listed: dict[int, str] = {}  # rut → subtype, for the partner rule
        batch: list[tuple[Any, ...]] = []
        with zf.open(NAMES_MEMBER) as raw:
            text = io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")
            for row in _rows(text, "\t", NAMES_HEADER, NAMES_MEMBER):
                if len(row) != 6:
                    malformed["names"] += 1
                    continue
                body = _rut(row[0], row[1])
                subtype = row[2]
                if body is None or not row[3]:
                    malformed["names"] += 1
                    continue
                counts["names_rows"] += 1
                if subtype in PERSONAL_SUBTYPES:
                    counts["names_personal_dropped"] += 1
                    continue
                if body in PLACEHOLDER_RUTS or body in listed:
                    counts["names_skipped"] += 1
                    continue
                listed[body] = subtype
                batch.append((body, row[1].upper(), " ".join(row[3].split()), subtype,
                              _iso(row[4]), _iso(row[5])))
                if len(batch) >= 100_000:
                    conn.executemany(
                        "INSERT INTO company (rut, dv, name, subtype, start, end_tg) VALUES (?, ?, ?, ?, ?, ?)",
                        batch,
                    )
                    batch.clear()
        if batch:
            conn.executemany(
                "INSERT INTO company (rut, dv, name, subtype, start, end_tg) VALUES (?, ?, ?, ?, ?, ?)",
                batch,
            )
    if counts["names_rows"] < min_names:
        raise RefusedInput(f"names list: only {counts['names_rows']} rows (want ≥ {min_names})")

    # --- RES ---------------------------------------------------------------
    res_cut = ""
    res_seen: set[int] = set()
    for path in res_csvs:
        with open(path, encoding="utf-8-sig", newline="") as fh:
            updates: list[tuple[Any, ...]] = []
            inserts: list[tuple[Any, ...]] = []
            for row in _rows(fh, ";", RES_HEADER, path.name):
                if len(row) != len(RES_HEADER):
                    malformed["res"] += 1
                    continue
                body_text, _, dv = row[1].partition("-")
                body = _rut(body_text, dv)
                if body is None or not row[2]:
                    malformed["res"] += 1
                    continue
                counts["res_rows"] += 1
                if body in res_seen or body in PLACEHOLDER_RUTS:
                    counts["res_repeated"] += 1
                    continue
                res_seen.add(body)
                registered = _iso(row[4])
                if registered and registered > res_cut:
                    res_cut = registered
                try:
                    capital: int | None = int(row[12]) if row[12] else None
                except ValueError:
                    capital = None
                fields = (
                    int(row[0]) if row[0].isdigit() else None, " ".join(row[2].split()),
                    _iso(row[3]), registered, _iso(row[5]), row[10] or None, capital,
                    row[13] or row[8] or None, row[14] or row[9] or None,
                )
                if body in listed:
                    updates.append((*fields, body))
                else:
                    inserts.append((body, dv.upper(), *fields))
            conn.executemany(
                "UPDATE company SET res_id=?, res_name=?, res_constituted=?, res_registered=?, "
                "res_approved=?, res_form=?, res_capital=?, res_comuna=?, res_region=? WHERE rut=?",
                updates,
            )
            conn.executemany(
                "INSERT INTO company (rut, dv, res_id, res_name, res_constituted, res_registered, "
                "res_approved, res_form, res_capital, res_comuna, res_region) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                inserts,
            )
            counts["res_on_names_list"] += len(updates)
            counts["res_only"] += len(inserts)
    if counts["res_rows"] < min_res:
        raise RefusedInput(f"RES: only {counts['res_rows']} rows (want ≥ {min_res})")

    # --- composition -----------------------------------------------------
    kept = set(listed) | res_seen
    with zipfile.ZipFile(composition_zip) as zf:
        if COMPOSITION_MEMBER not in zf.namelist():
            raise RefusedInput(f"composition zip holds {zf.namelist()}")
        composition_cut = _member_day(zf, COMPOSITION_MEMBER)
        seq: Counter[int] = Counter()
        batch = []
        with zf.open(COMPOSITION_MEMBER) as raw:
            text = io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")
            for row in _rows(text, ";", COMPOSITION_HEADER, COMPOSITION_MEMBER):
                if len(row) != len(COMPOSITION_HEADER):
                    malformed["composition"] += 1
                    continue
                body = _rut(row[0], row[1])
                if body is None:
                    malformed["composition"] += 1
                    continue
                counts["composition_rows"] += 1
                if body not in kept:
                    counts["composition_company_not_kept"] += 1
                    continue
                share = _share(row[7])
                if row[6] == NATURAL_PERSONS and not row[4]:
                    kind, partner = "N", None
                elif _rut(row[4], row[5]) == body:
                    # The company as its own partner: a composition the SII
                    # does not break down (most open corporations).
                    kind, partner = "S", None
                else:
                    partner = _rut(row[4], row[5])
                    if (
                        partner is not None
                        and partner in listed
                        and partner not in PLACEHOLDER_RUTS
                        and partner != body
                    ):
                        kind = "E"
                    else:
                        kind, partner = "U", None
                counts[f"partner_{kind}"] += 1
                seq[body] += 1
                batch.append((body, seq[body], kind, partner, share))
                if len(batch) >= 100_000:
                    conn.executemany("INSERT INTO partner VALUES (?, ?, ?, ?, ?)", batch)
                    batch.clear()
        if batch:
            conn.executemany("INSERT INTO partner VALUES (?, ?, ?, ?, ?)", batch)
    if counts["composition_rows"] < min_composition:
        raise RefusedInput(
            f"composition: only {counts['composition_rows']} rows (want ≥ {min_composition})"
        )
    for label, number in malformed.items():
        if number > MAX_MALFORMED:
            raise RefusedInput(f"{label}: {number} malformed rows (allow ≤ {MAX_MALFORMED})")

    conn.execute("CREATE INDEX partner_member ON partner (partner_rut) WHERE partner_rut IS NOT NULL")
    built_at = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    meta = {
        "schema_version": INDEX_SCHEMA_VERSION,
        "names_cut": names_cut,
        "composition_cut": composition_cut,
        "res_cut": res_cut,
        "built_at": built_at,
        "companies": str(len(kept)),
        "counts": json.dumps(dict(counts), sort_keys=True),
        "malformed": json.dumps(dict(malformed), sort_keys=True),
    }
    if sources:
        meta["sources"] = json.dumps(sources, sort_keys=True)
    conn.executemany("INSERT INTO meta VALUES (?, ?)", meta.items())
    conn.commit()
    conn.execute("VACUUM")
    conn.close()
    os.replace(tmp, out)
    return {
        **{k: meta[k] for k in ("names_cut", "composition_cut", "res_cut", "companies")},
        **dict(counts),
        "malformed": dict(malformed),
        "megabytes": int(os.path.getsize(out) / 1e6),
        "seconds": int(time.time() - started),
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--download", action="store_true", help="fetch the three inputs")
    ap.add_argument("--names", type=Path, help="a local PUB_NOMBRES_PJ.zip")
    ap.add_argument("--composition", type=Path, help="a local composicion_sociedades.zip")
    ap.add_argument("--res-dir", type=Path, help="a directory of RES CSVs")
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--gzip", action="store_true", help="also write <out>.gz, the release asset's shape")
    ap.add_argument("--sources-out", type=Path, help="write the inputs' stamps, as JSON")
    ap.add_argument(
        "--skip-if-unchanged", type=Path,
        help="a previous --sources-out file: exit 3 without building when no input changed",
    )
    args = ap.parse_args(argv)

    sources: dict[str, Any] | None = None
    workdir: tempfile.TemporaryDirectory[str] | None = None
    try:
        if args.download:
            sources = current_sources()
            if args.skip_if_unchanged and args.skip_if_unchanged.exists():
                previous = json.loads(args.skip_if_unchanged.read_text(encoding="utf-8"))
                if previous == sources:
                    log.info("inputs unchanged since the last build: %s", sources)
                    return 3
            workdir = tempfile.TemporaryDirectory(prefix="sii-chile-")
            base = Path(workdir.name)
            names_zip, composition_zip = base / "names.zip", base / "composition.zip"
            log.info("downloading %s", NAMES_URL)
            _download(NAMES_URL, names_zip)
            log.info("downloading %s", COMPOSITION_URL)
            _download(COMPOSITION_URL, composition_zip)
            res_csvs = []
            for i, resource in enumerate(res_resources()):
                dest = base / f"res-{i:02d}.csv"
                log.info("downloading %s", resource["url"])
                _download(resource["url"], dest)
                res_csvs.append(dest)
        else:
            if not (args.names and args.composition and args.res_dir):
                ap.error("--names, --composition and --res-dir, or --download")
            names_zip, composition_zip = args.names, args.composition
            res_csvs = sorted(args.res_dir.glob("*.csv"))
        stats = build(names_zip, composition_zip, res_csvs, args.out, sources=sources)
    except (RefusedInput, zipfile.BadZipFile) as exc:
        log.error("refused: %s", exc)
        return 2
    finally:
        if workdir is not None:
            workdir.cleanup()
    log.info("wrote %s", args.out)
    for key, value in stats.items():
        log.info("  %-30s %s", key, value)
    if args.sources_out and sources:
        args.sources_out.write_text(json.dumps(sources, indent=2, sort_keys=True), encoding="utf-8")
    if args.gzip:
        gz_path = args.out.with_name(args.out.name + ".gz")
        with open(args.out, "rb") as src, gzip.open(gz_path, "wb", compresslevel=6) as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        log.info("wrote %s (%s MB)", gz_path, int(os.path.getsize(gz_path) / 1e6))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
