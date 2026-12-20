"""Build the Registro Único de Audiencias de Gestión de Intereses SQLite index.

The Ministerio del Interior publishes Argentina's register of meetings held to
influence a decision of a senior official (Decreto 1172/2003) as one CSV per
year on ``datos.mininterior.gob.ar`` (CC BY 4.0, keyless; 23 files, 2004 to
2025, on 20 Dec 2026). ``.github/workflows/refresh-audiencias-argentina-index.yml``
rebuilds the index monthly and ships it as the ``audiencias-argentina-index``
release asset.

Usage
-----
    python3 scripts/build_audiencias_argentina_index.py --download --out audiencias_argentina.sqlite --gzip
    python3 scripts/build_audiencias_argentina_index.py --dir ./csvs --cut 2025-10-20 --out audiencias_argentina.sqlite

``--download`` reads the resource list from the CKAN API and fetches every
CSV. The cut is the latest resource ``last_modified`` day (``--cut`` for
files read from disk).

What the index keeps
--------------------
One row per (CUIT, meeting): the day, the official's post and body, the
stated reason (cut to 160 characters), the name the company was entered
under, and the file year. **Not kept**: any person's name or document
number (officials, requesters, people present), the place, the synthesis.
Only a legal person's CUIT with a valid check digit is kept; see
``opencheck/sources/audiencias_argentina.py`` for every rule.

Exit codes: 0 written, 2 refused input.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import logging
import shutil
import sqlite3
import sys
import time
import urllib.request
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.audiencias_argentina import (  # noqa: E402
    INDEX_SCHEMA_VERSION,
    OLD_HELD_STATES,
    PACKAGE_API,
    SUBJECT_MAX,
    clean_text,
    entity_cuit,
    parse_day,
)

csv.field_size_limit(1 << 30)
logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_audiencias_argentina_index")

USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; index builder)"

#: The two systems' headers: the columns the reader needs from each.
OLD_COLUMNS = (
    "id_audiencia", "cargo_sujeto_obligado", "dependencia_sujeto_obligado",
    "super_dependencia", "fecha_hora_audiencia", "objeto_audiencia",
    "apellido_descripcion_representado", "numero_documento_representadoo",
    "es_persona_juridica", "estado_audiencia", "estado_cancelada_audiencia",
)
NEW_COLUMNS = (
    "id", "fecha", "motivo", "sujeto_obligado_cargo", "sujeto_obligado_dependencia",
    "persona_juridica_representada_nombre", "persona_juridica_representada_cuit",
)

#: Below these the files are not the register.
MIN_FILES = 15
MIN_MEETINGS = 15_000
MIN_CUITS = 4_000

SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE meeting (
    cuit TEXT NOT NULL,
    day TEXT,
    body TEXT NOT NULL DEFAULT '',
    post TEXT NOT NULL DEFAULT '',
    subject TEXT NOT NULL DEFAULT '',
    represented_name TEXT NOT NULL DEFAULT '',
    meeting_ref TEXT NOT NULL,
    file_name TEXT NOT NULL
);
CREATE UNIQUE INDEX meeting_key ON meeting (cuit, meeting_ref);
CREATE INDEX meeting_cuit ON meeting (cuit, day);
"""


class RefusedInput(ValueError):
    """The files are not the register as this builder knows it."""


def decode(body: bytes) -> str:
    """The files are Windows-1252; a UTF-8 file is read as UTF-8."""
    try:
        return body.decode("utf-8-sig")
    except UnicodeDecodeError:
        return body.decode("cp1252", errors="replace")


def read_rows(text: str, file_name: str) -> Iterator[dict[str, str]]:
    """Meetings with a legal person's CUIT, in one shape, from either system."""
    reader = csv.DictReader(io.StringIO(text), delimiter=";")
    header = set(reader.fieldnames or [])
    if set(NEW_COLUMNS) <= header:
        system = "new"
    elif set(OLD_COLUMNS) <= header:
        system = "old"
    else:
        raise RefusedInput(f"{file_name}: unknown header {sorted(header)[:6]}")
    for row in reader:
        if system == "new":
            cuit = entity_cuit(row.get("persona_juridica_representada_cuit"))
            if not cuit:
                continue
            yield {
                "cuit": cuit,
                "day": parse_day(row.get("fecha")),
                "body": clean_text(row.get("sujeto_obligado_dependencia")),
                "post": clean_text(row.get("sujeto_obligado_cargo")),
                "subject": clean_text(row.get("motivo"), SUBJECT_MAX),
                "represented_name": clean_text(row.get("persona_juridica_representada_nombre")),
                "meeting_ref": f"n:{clean_text(row.get('id'))}",
            }
        else:
            if (row.get("es_persona_juridica") or "").strip() != "1":
                continue
            if clean_text(row.get("estado_audiencia")) not in OLD_HELD_STATES:
                continue
            if clean_text(row.get("estado_cancelada_audiencia")):
                continue
            cuit = entity_cuit(row.get("numero_documento_representadoo"))
            if not cuit:
                continue
            yield {
                "cuit": cuit,
                "day": parse_day(row.get("fecha_hora_audiencia")),
                "body": clean_text(row.get("super_dependencia"))
                or clean_text(row.get("dependencia_sujeto_obligado")),
                "post": clean_text(row.get("cargo_sujeto_obligado")),
                "subject": clean_text(row.get("objeto_audiencia"), SUBJECT_MAX),
                "represented_name": clean_text(row.get("apellido_descripcion_representado")),
                "meeting_ref": f"o:{clean_text(row.get('id_audiencia'))}",
            }


def build(files: Iterable[tuple[str, bytes]], out: Path, cut: str, *, minimums: bool = True) -> dict[str, int]:
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name(out.name + ".tmp")
    tmp.unlink(missing_ok=True)
    conn = sqlite3.connect(tmp)
    conn.executescript(SCHEMA)
    n_files = 0
    latest = ""
    for file_name, body in files:
        n_files += 1
        for row in read_rows(decode(body), file_name):
            conn.execute(
                "INSERT OR IGNORE INTO meeting (cuit, day, body, post, subject,"
                " represented_name, meeting_ref, file_name) VALUES (?,?,?,?,?,?,?,?)",
                (row["cuit"], row["day"], row["body"], row["post"], row["subject"],
                 row["represented_name"], row["meeting_ref"], file_name),
            )
            if row["day"] and row["day"] > latest:
                latest = row["day"]
    meetings = conn.execute("SELECT COUNT(*) FROM meeting").fetchone()[0]
    cuits = conn.execute("SELECT COUNT(DISTINCT cuit) FROM meeting").fetchone()[0]
    if minimums and (n_files < MIN_FILES or meetings < MIN_MEETINGS or cuits < MIN_CUITS):
        conn.close()
        tmp.unlink(missing_ok=True)
        raise RefusedInput(f"{n_files} files, {meetings} meetings, {cuits} CUITs")
    meta = {
        "schema_version": INDEX_SCHEMA_VERSION,
        "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "cut": cut,
        "latest_meeting": latest,
        "files": str(n_files),
        "meetings": str(meetings),
        "cuits": str(cuits),
    }
    conn.executemany("INSERT INTO meta (key, value) VALUES (?, ?)", meta.items())
    conn.commit()
    conn.execute("VACUUM")
    conn.close()
    tmp.replace(out)
    return {"files": n_files, "meetings": meetings, "cuits": cuits}


def _get(url: str, timeout: int = 180) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except OSError as exc:
            if attempt == 3:
                raise
            log.warning("retrying %s (%s)", url, exc)
            time.sleep(5 * (attempt + 1))
    raise AssertionError("unreachable")


def download() -> tuple[list[tuple[str, bytes]], str]:
    """Every CSV resource of the package, and the latest ``last_modified``."""
    package = json.loads(_get(PACKAGE_API, timeout=60))["result"]
    files: list[tuple[str, bytes]] = []
    cut = ""
    for res in package.get("resources") or []:
        url = str(res.get("url") or "")
        if not url.lower().endswith(".csv"):
            continue
        url = url.replace("http://", "https://", 1)
        name = url.rsplit("/", 1)[-1]
        log.info("downloading %s", name)
        files.append((name, _get(url)))
        day = str(res.get("last_modified") or res.get("created") or "")[:10]
        cut = max(cut, day)
    return files, cut or time.strftime("%Y-%m-%d", time.gmtime())


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--download", action="store_true", help="fetch the files now")
    ap.add_argument("--dir", type=Path, help="read the CSVs saved here")
    ap.add_argument("--cut", help="the files' day (YYYY-MM-DD); default the latest last_modified")
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--gzip", action="store_true", help="also write <out>.gz, the release asset's shape")
    args = ap.parse_args(argv)
    try:
        if args.download:
            files, modified = download()
        elif args.dir:
            files = [(p.name, p.read_bytes()) for p in sorted(args.dir.glob("*.csv"))]
            modified = ""
        else:
            ap.error("--download or --dir")
        cut = args.cut or modified or time.strftime("%Y-%m-%d", time.gmtime())
        stats: dict[str, Any] = build(files, args.out, cut)
    except RefusedInput as exc:
        log.error("refused: %s", exc)
        return 2
    log.info("wrote %s (cut %s)", args.out, cut)
    for key, value in stats.items():
        log.info("  %-10s %s", key, f"{value:,}")
    if args.gzip:
        gz_path = args.out.with_name(args.out.name + ".gz")
        with open(args.out, "rb") as src, gzip.open(gz_path, "wb", compresslevel=6) as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        log.info("wrote %s", gz_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
