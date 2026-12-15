"""Build the Registraire des entreprises du Québec SQLite index.

The Registraire des entreprises (REQ) publishes the whole Registre des
entreprises as open data on Données Québec (``registre-des-entreprises``,
CC BY-NC-SA 4.0, keyless): one zip, about 270 MB, published twice a month,
holding six comma-separated UTF-8 files with a byte-order mark. The download
link is the REQ's own (``DOWNLOAD_URL``) and answers a datacentre address, so
``.github/workflows/refresh-req-quebec-index.yml`` rebuilds the index twice a
month and ships it as the ``req-quebec-index`` release asset.

Usage
-----
    python3 scripts/build_req_quebec_index.py --download --out req_quebec.sqlite --gzip
    python3 scripts/build_req_quebec_index.py --zip JeuDonnees.zip --out req_quebec.sqlite
    python3 scripts/build_req_quebec_index.py --dir extracted/ --cut 2026-11-16 --out req_quebec.sqlite
    python3 scripts/build_req_quebec_index.py --download --out req_quebec.sqlite \
        --corporations-canada corporations_canada.sqlite --gzip
    python3 scripts/build_req_quebec_index.py --add-bridge --out req_quebec.sqlite \
        --corporations-canada corporations_canada.sqlite

What the index keeps (measured on the file of 16 Nov 2026)
----------------------------------------------------------
* ``company`` — one row per NEQ, struck-off records included (2,976,049):
  legal form, registration status and its date, registration date, the
  legal regime now and at constitution, constitution date and place, the
  bankruptcy flag, the unanimous-shareholder-agreement flags, the limited
  liability period of a partnership, a planned end of existence, the year of
  the last annual declaration, the two economic activity codes, the employee
  band and the domicile (head office) address.
* ``name`` — current and former names, with the version in another language
  (types M, N, V, A; reserved and future names are left out). **No name of a
  sole proprietorship** (``IND``, 1.02M): the register publishes no legal
  name for them, only the trade names they use, which often carry the
  person's own name (decision 3 on the Notion ticket). Their row in
  ``company`` has no address either: the file carries none.
* ``name_fts`` — a contentless FTS5 index over current names, keyed on the
  ``name`` row (sole proprietorships are never in it).
* ``related`` — the merger, amalgamation, conversion and split partners the
  register names (``FusionScissions``), both directions indexed. Their
  addresses are not kept.
* ``change`` — continuations and transformations
  (``ContinuationsTransformations``).
* ``vocab`` — the register's words for every code (``DomaineValeur``).
* ``federal_bridge`` — with ``--corporations-canada``, OpenCheck's own match
  of federal corporation numbers to the NEQs of their Québec registrations
  (``opencheck/sources/req_quebec_bridge.py``: name plus incorporation date,
  or name plus postcode). Neither register publishes that link. Without the
  option the table is not written and RA000072 LEIs reach no Québec card.
* Not read: ``Etablissements`` (establishments; a sole proprietor's
  establishment can be their home) and the free-text object clause.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import logging
import os
import re
import shutil
import sqlite3
import sys
import time
import urllib.request
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.req_quebec import (  # noqa: E402
    INDEX_SCHEMA_VERSION,
    SOLE_PROPRIETORSHIP_FORM,
    search_text,
)
from opencheck.sources.req_quebec_bridge import build_bridge  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_req_quebec_index")

csv.field_size_limit(min(sys.maxsize, 2**31 - 1))

USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; index builder)"
DOWNLOAD_URL = (
    "https://www.registreentreprises.gouv.qc.ca/RQAnonymeGR/GR/GR03/"
    "GR03A2_22A_PIU_RecupDonnPub_PC/FichierDonneesOuvertes.aspx"
)

FILES = {
    "company": "Entreprise.csv",
    "name": "Nom.csv",
    "related": "FusionScissions.csv",
    "change": "ContinuationsTransformations.csv",
    "vocab": "DomaineValeur.csv",
}

COMPANY_COLUMNS = (
    "NEQ", "IND_FAIL", "DAT_IMMAT", "COD_REGIM_JURI", "COD_INTVAL_EMPLO_QUE",
    "DAT_CESS_PREVU", "COD_STAT_IMMAT", "COD_FORME_JURI", "DAT_STAT_IMMAT",
    "COD_REGIM_JURI_CONSTI", "AN_DECL", "COD_ACT_ECON_CAE", "COD_ACT_ECON_CAE2",
    "NOM_LOCLT_CONSTI", "DAT_CONSTI", "IND_CONVEN_UNMN_ACTNR", "IND_RET_TOUT_POUVR",
    "IND_LIMIT_RESP", "DAT_DEB_RESP", "DAT_FIN_RESP", "ADR_DOMCL_ADR_DISP",
    "ADR_DOMCL_LIGN1_ADR", "ADR_DOMCL_LIGN2_ADR", "ADR_DOMCL_LIGN3_ADR",
    "ADR_DOMCL_LIGN4_ADR",
)
NAME_COLUMNS = (
    "NEQ", "NOM_ASSUJ", "NOM_ASSUJ_LANG_ETRNG", "STAT_NOM", "TYP_NOM_ASSUJ",
    "DAT_INIT_NOM_ASSUJ", "DAT_FIN_NOM_ASSUJ",
)
RELATED_COLUMNS = ("NEQ", "NEQ_ASSUJ_REL", "DENOMN_SOC", "COD_RELA_ASSUJ", "DAT_EFCTVT")
CHANGE_COLUMNS = (
    "NEQ", "COD_TYP_CHANG", "COD_REGIM_JURI", "AUTR_REGIM_JURI", "NOM_LOCLT", "DAT_EFCTVT",
)
VOCAB_COLUMNS = ("TYP_DOM_VAL", "COD_DOM_VAL", "VAL_DOM_FRAN")

#: The name statuses kept: in force and former. Reserved and future names
#: are not names the company bears.
KEPT_NAME_STATUSES = frozenset({"V", "A"})

#: Below these the files are not the register.
MIN_COMPANIES = 2_500_000
MIN_NAMES = 2_000_000
MIN_VOCAB = 500
#: Rows with the wrong number of fields or a malformed NEQ above which the
#: format has changed.
MAX_MALFORMED = 1_000
MAX_DUPLICATE = 100

SCHEMA = """
PRAGMA journal_mode=OFF;
PRAGMA synchronous=OFF;
CREATE TABLE company (
  neq TEXT PRIMARY KEY, form TEXT, status TEXT, status_on TEXT,
  registered_on TEXT, regime TEXT, regime_at_constitution TEXT,
  constituted_on TEXT, constituted_in TEXT, bankrupt INTEGER,
  shareholder_agreement INTEGER, board_powers_withdrawn INTEGER,
  limited_liability INTEGER, liability_from TEXT, liability_to TEXT,
  ends_on TEXT, last_declaration_year TEXT, activity TEXT, activity2 TEXT,
  employees TEXT, address TEXT, address_exempt INTEGER
) WITHOUT ROWID;
CREATE TABLE name (
  neq TEXT NOT NULL, name TEXT NOT NULL, other_language TEXT, status TEXT,
  type TEXT, start_on TEXT, end_on TEXT
);
CREATE VIRTUAL TABLE name_fts USING fts5(
  name, content='', tokenize='unicode61 remove_diacritics 2'
);
CREATE TABLE related (
  neq TEXT NOT NULL, related_neq TEXT, related_name TEXT, code TEXT, effective_on TEXT
);
CREATE TABLE change (
  neq TEXT NOT NULL, kind TEXT, regime TEXT, other_regime TEXT, place TEXT,
  effective_on TEXT
);
CREATE TABLE vocab (domain TEXT NOT NULL, code TEXT NOT NULL, words TEXT,
  PRIMARY KEY (domain, code)) WITHOUT ROWID;
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
"""
INDEXES = """
CREATE INDEX ix_name ON name(neq);
CREATE INDEX ix_related ON related(neq);
CREATE INDEX ix_related_rel ON related(related_neq);
CREATE INDEX ix_change ON change(neq);
"""


class RefusedInput(Exception):
    """The input is not the register as this builder knows it."""


def _clean(value: str | None) -> str:
    return re.sub(r"\s+", " ", (value or "")).strip()


def _day(value: str | None) -> str | None:
    text = _clean(value)[:10]
    return text if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text) else None


def _flag(value: str | None) -> int | None:
    text = _clean(value).upper()
    return 1 if text == "O" else 0 if text == "N" else None


def _neq(value: str | None) -> str | None:
    text = _clean(value)
    return text if re.fullmatch(r"\d{10}", text) else None


# ---------------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------------


def download(work: Path) -> Path:
    """Fetch the zip into ``work``; refuse an answer that is not a zip."""
    target = work / "JeuDonnees.zip"
    req = urllib.request.Request(DOWNLOAD_URL, headers={"User-Agent": USER_AGENT})
    log.info("downloading %s", DOWNLOAD_URL)
    with urllib.request.urlopen(req, timeout=1800) as resp, open(target, "wb") as fh:
        shutil.copyfileobj(resp, fh, 1 << 20)
    with open(target, "rb") as fh:
        if fh.read(2) != b"PK":
            raise RefusedInput("the download is not a zip (the page answered something else)")
    return target


def extract(zip_path: Path, work: Path) -> tuple[Path, str]:
    """Unzip the five files the builder reads; the cut is the day
    ``Entreprise.csv`` was written (the zip member's stamp)."""
    with zipfile.ZipFile(zip_path) as zf:
        members = {Path(m).name: m for m in zf.namelist()}
        missing = [f for f in FILES.values() if f not in members]
        if missing:
            raise RefusedInput(f"the zip holds no {missing!r}")
        stamp = zf.getinfo(members[FILES["company"]]).date_time
        for filename in FILES.values():
            with zf.open(members[filename]) as src, open(work / filename, "wb") as dst:
                shutil.copyfileobj(src, dst, 1 << 20)
    return work, f"{stamp[0]:04d}-{stamp[1]:02d}-{stamp[2]:02d}"


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------


def _reader(path: Path, columns: tuple[str, ...]):
    fh = open(path, encoding="utf-8-sig", newline="")
    reader = csv.reader(fh)
    header = [h.strip() for h in next(reader, [])]
    missing = [c for c in columns if c not in header]
    if missing:
        fh.close()
        raise RefusedInput(f"{path.name}: no column {missing!r} — has the format changed?")
    return fh, reader, header


def _last_section(path: Path, header: list[str]) -> int:
    """The row (counted after the header) that opens the file's last section.

    On 9 Dec 2026 the REQ published every CSV in the zip as two extracts
    joined end to end, each with its own header row: an older one, then the
    current one. Reading both doubled the names and made 2,980,350 NEQs
    repeat. The last section is the newest (its declarations are dated the
    day of the cut), so it is the one read; a file with one header gives 0.
    """
    start = 0
    with open(path, encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        next(reader, None)
        for index, raw in enumerate(reader):
            if raw and raw[0].strip() == header[0] and [h.strip() for h in raw] == header:
                start = index + 1
    return start


def _rows(path: Path, columns: tuple[str, ...], stats: dict[str, int]):
    fh, reader, header = _reader(path, columns)
    width = len(header)
    start = _last_section(path, header)
    if start:
        stats["superseded_rows"] = stats.get("superseded_rows", 0) + start + 1
        log.warning("%s holds more than one extract; reading the last, from row %s",
                    path.name, f"{start + 1:,}")
    with fh:
        for index, raw in enumerate(reader):
            if index < start:
                continue
            if len(raw) != width:
                stats["malformed"] += 1
                continue
            yield dict(zip(header, raw, strict=True))


def build(
    folder: Path,
    out: Path,
    *,
    cut: str,
    min_companies: int | None = None,
    min_names: int | None = None,
    min_vocab: int | None = None,
    corporations_canada: Path | None = None,
) -> dict[str, int]:
    """Build the index from the extracted files; ``min_*`` are for tests.
    ``corporations_canada`` is the Corporations Canada index the federal
    bridge is matched against (no bridge without it)."""
    floors = (
        MIN_COMPANIES if min_companies is None else min_companies,
        MIN_NAMES if min_names is None else min_names,
        MIN_VOCAB if min_vocab is None else min_vocab,
    )
    t0 = time.time()
    tmp = out.with_name(out.name + ".building")
    if tmp.exists():
        tmp.unlink()
    con = sqlite3.connect(str(tmp))
    con.executescript(SCHEMA)
    stats: dict[str, int] = {
        "companies": 0, "sole_proprietorships": 0, "names": 0, "names_searchable": 0,
        "names_skipped_sole_proprietorship": 0, "related": 0, "changes": 0, "vocab": 0,
        "malformed": 0, "duplicate": 0, "superseded_rows": 0,
    }
    seen: set[str] = set()
    sole: set[str] = set()

    try:
        vocab = [
            (_clean(r["TYP_DOM_VAL"]), _clean(r["COD_DOM_VAL"]), _clean(r["VAL_DOM_FRAN"]))
            for r in _rows(folder / FILES["vocab"], VOCAB_COLUMNS, stats)
        ]
        con.executemany("INSERT OR REPLACE INTO vocab VALUES (?,?,?)", vocab)
        stats["vocab"] = len(vocab)

        batch: list[tuple] = []
        for row in _rows(folder / FILES["company"], COMPANY_COLUMNS, stats):
            neq = _neq(row["NEQ"])
            if neq is None:
                stats["malformed"] += 1
                continue
            if neq in seen:
                stats["duplicate"] += 1
                continue
            seen.add(neq)
            form = _clean(row["COD_FORME_JURI"]) or None
            is_sole = form == SOLE_PROPRIETORSHIP_FORM
            if is_sole:
                sole.add(neq)
                stats["sole_proprietorships"] += 1
            exempt = _clean(row["ADR_DOMCL_ADR_DISP"]).upper() == "O"
            address = None
            if not is_sole and not exempt:
                lines = [_clean(row[f"ADR_DOMCL_LIGN{i}_ADR"]) for i in range(1, 5)]
                address = ", ".join(x for x in lines if x) or None
            batch.append((
                neq, form, _clean(row["COD_STAT_IMMAT"]) or None, _day(row["DAT_STAT_IMMAT"]),
                _day(row["DAT_IMMAT"]), _clean(row["COD_REGIM_JURI"]) or None,
                _clean(row["COD_REGIM_JURI_CONSTI"]) or None, _day(row["DAT_CONSTI"]),
                None if is_sole else (_clean(row["NOM_LOCLT_CONSTI"]) or None),
                _flag(row["IND_FAIL"]), _flag(row["IND_CONVEN_UNMN_ACTNR"]),
                _flag(row["IND_RET_TOUT_POUVR"]), _flag(row["IND_LIMIT_RESP"]),
                _day(row["DAT_DEB_RESP"]), _day(row["DAT_FIN_RESP"]),
                _day(row["DAT_CESS_PREVU"]), _clean(row["AN_DECL"]) or None,
                _clean(row["COD_ACT_ECON_CAE"]) or None, _clean(row["COD_ACT_ECON_CAE2"]) or None,
                _clean(row["COD_INTVAL_EMPLO_QUE"]) or None, address,
                1 if exempt else 0,
            ))
            stats["companies"] += 1
            if len(batch) >= 100_000:
                con.executemany(f"INSERT INTO company VALUES ({','.join('?' * 22)})", batch)
                batch.clear()
        con.executemany(f"INSERT INTO company VALUES ({','.join('?' * 22)})", batch)
        batch.clear()
        log.info("companies: %s (%s sole proprietorships), %.0fs",
                 f"{stats['companies']:,}", f"{stats['sole_proprietorships']:,}", time.time() - t0)

        fts: list[tuple] = []
        rowid = 0
        for row in _rows(folder / FILES["name"], NAME_COLUMNS, stats):
            neq = _neq(row["NEQ"])
            name = _clean(row["NOM_ASSUJ"])
            if neq is None or not name:
                stats["malformed"] += 1
                continue
            if neq in sole:
                # Decision 3: a sole proprietor's trade names are never kept.
                stats["names_skipped_sole_proprietorship"] += 1
                continue
            status = _clean(row["STAT_NOM"]).upper()
            if status not in KEPT_NAME_STATUSES:
                continue
            other = _clean(row["NOM_ASSUJ_LANG_ETRNG"]) or None
            rowid += 1
            batch.append((
                rowid, neq, name, other, status, _clean(row["TYP_NOM_ASSUJ"]).upper() or None,
                _day(row["DAT_INIT_NOM_ASSUJ"]), _day(row["DAT_FIN_NOM_ASSUJ"]),
            ))
            stats["names"] += 1
            if status == "V":
                fts.append((rowid, search_text(" ".join(x for x in (name, other) if x))))
                stats["names_searchable"] += 1
            if len(batch) >= 100_000:
                con.executemany("INSERT INTO name(rowid, neq, name, other_language, status, type,"
                                " start_on, end_on) VALUES (?,?,?,?,?,?,?,?)", batch)
                batch.clear()
            if len(fts) >= 100_000:
                con.executemany("INSERT INTO name_fts(rowid, name) VALUES (?,?)", fts)
                fts.clear()
        con.executemany("INSERT INTO name(rowid, neq, name, other_language, status, type,"
                        " start_on, end_on) VALUES (?,?,?,?,?,?,?,?)", batch)
        con.executemany("INSERT INTO name_fts(rowid, name) VALUES (?,?)", fts)
        batch.clear()
        fts.clear()
        log.info("names: %s (%s searchable), %.0fs",
                 f"{stats['names']:,}", f"{stats['names_searchable']:,}", time.time() - t0)

        for row in _rows(folder / FILES["related"], RELATED_COLUMNS, stats):
            neq = _neq(row["NEQ"])
            if neq is None:
                stats["malformed"] += 1
                continue
            batch.append((
                neq, _neq(row["NEQ_ASSUJ_REL"]), _clean(row["DENOMN_SOC"]) or None,
                _clean(row["COD_RELA_ASSUJ"]).upper() or None, _day(row["DAT_EFCTVT"]),
            ))
        con.executemany("INSERT INTO related VALUES (?,?,?,?,?)", batch)
        stats["related"] = len(batch)
        batch.clear()

        for row in _rows(folder / FILES["change"], CHANGE_COLUMNS, stats):
            neq = _neq(row["NEQ"])
            if neq is None:
                stats["malformed"] += 1
                continue
            batch.append((
                neq, _clean(row["COD_TYP_CHANG"]).upper() or None,
                _clean(row["COD_REGIM_JURI"]) or None, _clean(row["AUTR_REGIM_JURI"]) or None,
                _clean(row["NOM_LOCLT"]) or None, _day(row["DAT_EFCTVT"]),
            ))
        con.executemany("INSERT INTO change VALUES (?,?,?,?,?,?)", batch)
        stats["changes"] = len(batch)
        batch.clear()

        if stats["companies"] < floors[0]:
            raise RefusedInput(f"only {stats['companies']:,} enterprises — not the register")
        if stats["names"] < floors[1]:
            raise RefusedInput(f"only {stats['names']:,} names — not the register")
        if stats["vocab"] < floors[2]:
            raise RefusedInput(f"only {stats['vocab']} code values — not the register")
        if stats["malformed"] > MAX_MALFORMED:
            raise RefusedInput(f"{stats['malformed']:,} malformed rows — the format has changed")
        if stats["duplicate"] > MAX_DUPLICATE:
            raise RefusedInput(f"{stats['duplicate']:,} repeated NEQs — not one row per enterprise")
    except Exception:
        con.close()
        tmp.unlink(missing_ok=True)
        raise

    con.commit()
    con.executescript(INDEXES)
    con.execute("INSERT INTO name_fts(name_fts) VALUES ('optimize')")
    if corporations_canada is not None:
        bridge = build_bridge(con, corporations_canada)
        stats.update({f"bridge_{k}": v for k, v in bridge.items()})
    con.executemany(
        "INSERT OR REPLACE INTO meta VALUES (?,?)",
        [
            ("schema_version", INDEX_SCHEMA_VERSION),
            ("source", "Registre des entreprises open data, Registraire des entreprises du Québec"),
            ("cut", cut),
            ("built_at", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
            ("licence", "CC BY-NC-SA 4.0 — Registraire des entreprises du Québec"),
            *[(f"count_{k}", str(v)) for k, v in sorted(stats.items())],
        ],
    )
    con.commit()
    con.execute("VACUUM")
    con.close()
    os.replace(tmp, out)
    stats["seconds"] = int(time.time() - t0)
    stats["megabytes"] = int(os.path.getsize(out) / 1e6)
    return stats


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--download", action="store_true", help="fetch the current zip from the REQ")
    ap.add_argument("--work", type=Path, help="where the zip is written and unpacked (default: beside --out)")
    ap.add_argument("--zip", type=Path, help="a zip already downloaded")
    ap.add_argument("--dir", type=Path, help="the files already unzipped (with --cut)")
    ap.add_argument("--cut", help="the files' publication day (YYYY-MM-DD); read from the zip otherwise")
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--gzip", action="store_true", help="also write <out>.gz, the release asset's shape")
    ap.add_argument("--corporations-canada", type=Path,
                    help="the Corporations Canada index (corporations_canada.sqlite) to build the "
                         "federal bridge from")
    ap.add_argument("--add-bridge", action="store_true",
                    help="(re)write only the federal bridge into the existing index at --out")
    args = ap.parse_args(argv)

    if args.add_bridge:
        if not args.corporations_canada or not args.out.exists():
            ap.error("--add-bridge needs an existing --out and --corporations-canada")
        con = sqlite3.connect(str(args.out))
        try:
            bridge = build_bridge(con, args.corporations_canada)
            con.executemany(
                "INSERT OR REPLACE INTO meta VALUES (?,?)",
                [(f"count_bridge_{k}", str(v)) for k, v in sorted(bridge.items())],
            )
            con.commit()
        finally:
            con.close()
        for key, value in bridge.items():
            log.info("  %-34s %s", key, f"{value:,}")
        return 0

    try:
        work = args.work or args.out.parent
        work.mkdir(parents=True, exist_ok=True)
        if args.dir:
            if not args.cut:
                ap.error("--dir needs --cut")
            folder, cut = args.dir, args.cut
        elif args.download or args.zip:
            zip_path = download(work) if args.download else args.zip
            folder, cut = extract(zip_path, work)
            cut = args.cut or cut
        else:
            ap.error("--download, --zip or --dir")
        stats = build(folder, args.out, cut=cut, corporations_canada=args.corporations_canada)
    except RefusedInput as exc:
        log.error("refused: %s", exc)
        return 2
    log.info("wrote %s (%s MB, %ss)", args.out, stats["megabytes"], stats["seconds"])
    for key, value in stats.items():
        log.info("  %-34s %s", key, f"{value:,}")
    if args.gzip:
        gz_path = args.out.with_name(args.out.name + ".gz")
        with open(args.out, "rb") as src, gzip.open(gz_path, "wb", compresslevel=6) as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        log.info("wrote %s (%s MB)", gz_path, int(os.path.getsize(gz_path) / 1e6))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
