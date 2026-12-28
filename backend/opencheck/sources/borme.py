"""Spain — BORME, the Boletín Oficial del Registro Mercantil (Section A).

An **index-tier** register source, the ``cyprus_drcor`` shape: the lookup
reads a SQLite index of the acts the provincial Registros Mercantiles have
published in BORME **since 1 January 2020**, downloaded at boot from the
``borme-index`` release asset (``BORME_DB_URL``) and replaced when the asset
changes. The index is extended every weekday by
``.github/workflows/refresh-borme-index.yml`` running
``scripts/build_borme_index.py``, which reads the BOE open-data API (keyless;
it answers a datacentre address) from the day after the last one it holds.

What BORME is, and is not
-------------------------
BORME publishes the **acts** a Registro Mercantil has inscribed — a company
formed, an administrator appointed or removed, a sole shareholder declared,
an address or name changed, a dissolution, an extinction. It is a gazette of
changes, not a register extract: a company's current officers are what the
acts since the window opened add up to, and an appointment made before
1 January 2020 and never re-elected since is not in the index at all. Every
reading here says so (Stephen's decisions on the BORME ticket, 30 Nov 2026):

* **A** — officers and the sole shareholder (``socio único``) are both read.
* **B** — officers are an *inference* ("appointed per BORME, no removal
  published since"); appointments before the window are said as unknown.
* **C** — the window starts on 1 January 2020 (disk on the server is short).
* **D** — "Otros conceptos", insolvency text and errata text are dropped; only
  labelled facts and the act's PDF link are kept, and every DNI/NIE-shaped
  number is removed before anything is stored.
* **E** — apoderados (attorneys) and auditors are not read.
* **F** — the LEI joins on the company's name, never a number: GLEIF's Spanish
  issuers file the Registradores' 13-digit id (RA000533) or the NIF
  (RA000780, RA000535), and BORME publishes neither. Names are nationally
  unique (the Registro Mercantil Central certifies them); a name the index
  holds on more than one sheet whose acts overlap is refused, never guessed.
  RA000534 (CNMV fund codes) is never dispatched.

Only the signed PDF is the official text. Every statement cites the act's
PDF; the parsed text is OpenCheck's reading of the XML BOE publishes beside it.

Licence: the BOE's reuse conditions (Resolución de 27 de junio de 2024, in
force 28 June 2024) — commercial reuse allowed, with the credit "Basado en
datos de la Agencia Estatal Boletín Oficial del Estado" and the update date;
reuse must not suggest that the BOE sponsors it, and must comply with the
GDPR and the LOPDGDD.
"""

from __future__ import annotations

import html
import json
import logging
import re
import sqlite3
import unicodedata
import xml.etree.ElementTree as ET
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from .. import degradation, provenance
from ..config import get_settings
from .base import LookupDeriver, SearchKind, SourceAdapter, SourceHit, SourceInfo, index_search
from .index_conn import PerThreadConnections
from .schemas import validate_raw
from .schemas.borme import BormeBundle

logger = logging.getLogger(__name__)

#: GLEIF registration authorities whose Spanish companies BORME is asked
#: about: the Registro Mercantil (the Registradores' 13-digit id), the
#: Registro Mercantil Central and the Agencia Tributaria (both the NIF).
#: RA000534 (CNMV, fund codes) is deliberately absent.
ES_RA_CODES: frozenset[str] = frozenset({"RA000533", "RA000780", "RA000535"})

#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

#: The first publication day the index reads (decision C).
WINDOW_START = "2020-01-01"

SUMMARY_URL = "https://www.boe.es/datosabiertos/api/borme/sumario/{day}"
ACT_XML_URL = "https://www.boe.es/diario_borme/xml.php?id={doc}"
PDF_URL = "https://www.boe.es/borme/dias/{y}/{m}/{d}/pdfs/{doc}.pdf"
HOMEPAGE = "https://www.boe.es/diario_borme/"
API_DOCS_URL = "https://www.boe.es/datosabiertos/documentos/APIsumarioBORME.pdf"
LICENCE_URL = "https://www.boe.es/buscar/doc.php?id=BOE-A-2024-13134"
LICENSE_ID = "BOE-Reuse-2024"
ATTRIBUTION = (
    "Basado en datos de la Agencia Estatal Boletín Oficial del Estado "
    "(https://www.boe.es), BORME Sección Primera, under the BOE reuse "
    "conditions of 27 June 2024. OpenCheck's reading of the acts; only the "
    "signed PDF is official, and the BOE does not sponsor this reuse."
)

COVERAGE_NOT_IN_INDEX = (
    "No company of this name is in OpenCheck's index of BORME acts published "
    "since 1 Jan 2020. A company with no act inscribed since then is not "
    "in the index, and GLEIF may hold a name the register no longer uses."
)
COVERAGE_AMBIGUOUS = (
    "More than one register sheet in BORME carries this name with acts at the "
    "same time, so OpenCheck does not say which one is this company."
)
COVERAGE_NO_NAME = (
    "GLEIF gave no name to look up, and BORME publishes no number GLEIF files, "
    "so the company could not be found in BORME."
)

#: The sentence that says what an officer list from BORME is (decision B).
OFFICERS_NOTE = (
    "Officers are OpenCheck's reading of the BORME acts published since "
    "1 Jan 2020: each was appointed or re-elected in an act, and no "
    "removal of them has been published since. An appointment made before "
    "1 Jan 2020 and not re-elected since is not shown; whether such "
    "officers exist is unknown."
)

# ---------------------------------------------------------------------------
# Personal-data scrub (decision D)
# ---------------------------------------------------------------------------

#: A DNI (8 digits + letter) or NIE (X/Y/Z + 7 digits + letter), with or
#: without hyphens. Measured: 179 of 28,419 acts in ten days carried one, in
#: free text; the scrub runs on every stored string regardless.
_DOCUMENT_NUMBER = re.compile(r"\b\d{8}-?[A-Z]\b|\b[XYZ]-?\d{7}-?[A-Z]\b", re.I)
SCRUBBED = "[número de documento suprimido]"


def scrub(text: str | None) -> str:
    """``text`` with every DNI/NIE-shaped number replaced and spaces collapsed."""
    return " ".join(_DOCUMENT_NUMBER.sub(SCRUBBED, str(text or "")).split())


def has_document_number(text: str | None) -> bool:
    return bool(_DOCUMENT_NUMBER.search(str(text or "")))


# ---------------------------------------------------------------------------
# Labels
# ---------------------------------------------------------------------------

#: The act labels BORME writes at the start of a clause, with the kind each
#: is read as. A label not listed here joins the text of the one before it —
#: which is why every kind whose text is not kept reads nothing from it.
ACT_LABELS: dict[str, str] = {
    "Constitución": "constitution",
    "Nombramientos": "appointed",
    "Reelecciones": "reelected",
    "Ceses/Dimisiones": "ceased",
    "Revocaciones": "revoked",
    "Cancelaciones de oficio de nombramientos": "cancelled",
    "Declaración de unipersonalidad": "sole_declared",
    "Socio único": "sole_shareholder",
    "Cambio de identidad del socio único": "sole_changed",
    "Pérdida del carácter de unipersonalidad": "sole_lost",
    "Pérdida del caracter de unipersonalidad": "sole_lost",
    "Sociedad unipersonal": "sole_company",
    "Cambio de domicilio social": "address",
    "Cambio de denominación social": "renamed",
    "Cambio de objeto social": "object",
    "Ampliación del objeto social": "object",
    "Ampliacion del objeto social": "object",
    "Modificaciones estatutarias": "statutes",
    "Ampliación de capital": "capital_up",
    "Reducción de capital": "capital_down",
    "Disolución": "dissolved",
    "Extinción": "extinguished",
    "Cierre provisional hoja registral": "sheet_closed",
    "Reapertura hoja registral": "sheet_reopened",
    "Situación concursal": "insolvency",
    "Fusión por absorción": "merger_absorption",
    "Fusión por unión": "merger_union",
    "Escisión parcial": "split_partial",
    "Escisión total": "split_total",
    "Transformación de sociedad": "transformation",
    "Página web de la sociedad": "website",
    "Creación de la página web corporativa": "website",
    "Desembolso de dividendos pasivos": "capital_paid",
    "Emisión de obligaciones": "bonds",
    "Cesión global de activo y pasivo": "transfer_of_assets",
    "Otros conceptos": "other",
    "Fe de erratas": "erratum",
}

#: Kinds whose names are role lists ("Adm. Unico: A;B. Consejero: C.").
ROLE_KINDS = frozenset({"appointed", "reelected", "ceased", "revoked", "cancelled"})
#: Kinds that end an officer's appointment.
ENDING_KINDS = frozenset({"ceased", "revoked", "cancelled"})
#: Kinds that name another company taking part (a merger, a split, a transformation).
PARTY_KINDS = frozenset(
    {"merger_absorption", "merger_union", "split_partial", "split_total", "transformation",
     "transfer_of_assets"}
)

#: English words for each kind — the History reading and the finding.
KIND_WORDS: dict[str, str] = {
    "constitution": "Formed",
    "appointed": "Officers appointed",
    "reelected": "Officers re-elected",
    "ceased": "Officers ceased or resigned",
    "revoked": "Appointments revoked",
    "cancelled": "Appointments cancelled by the register",
    "sole_declared": "Declared a single-member company",
    "sole_shareholder": "Sole shareholder named",
    "sole_changed": "Sole shareholder changed",
    "sole_lost": "No longer a single-member company",
    "sole_company": "Single-member company",
    "address": "Registered office moved",
    "renamed": "Renamed",
    "object": "Objects changed",
    "statutes": "Articles amended",
    "capital_up": "Capital increased",
    "capital_down": "Capital reduced",
    "capital_paid": "Unpaid capital paid up",
    "dissolved": "Dissolved",
    "extinguished": "Extinguished",
    "sheet_closed": "Register sheet provisionally closed",
    "sheet_reopened": "Register sheet reopened",
    "insolvency": "Insolvency proceedings recorded",
    "merger_absorption": "Merger by absorption",
    "merger_union": "Merger",
    "split_partial": "Partial split",
    "split_total": "Total split",
    "transformation": "Changed legal form",
    "website": "Website recorded",
    "bonds": "Bonds issued",
    "transfer_of_assets": "Global transfer of assets and liabilities",
    "other": "Other entries",
    "erratum": "Correction",
}

#: Officer roles read (decision E: attorneys and auditors are not), keyed on
#: the label with spaces and dots removed and upper-cased, because BORME
#: writes the same role two ways ("Adm. Unico" / "ADM.UNICO"). Value:
#: (role id, the words shown).
ROLES: dict[str, tuple[str, str]] = {
    "ADMUNICO": ("sole_administrator", "Sole administrator (administrador único)"),
    "ADMINISTR": ("sole_administrator", "Sole administrator (administrador único)"),
    "ADMSOLID": ("several_administrator", "Joint and several administrator (administrador solidario)"),
    "ADMSOLIDAR": ("several_administrator", "Joint and several administrator (administrador solidario)"),
    "ADMMANCOM": ("joint_administrator", "Joint administrator (administrador mancomunado)"),
    "ADMMANC": ("joint_administrator", "Joint administrator (administrador mancomunado)"),
    "ADMCONJUNTO": ("joint_administrator", "Joint administrator (administrador mancomunado)"),
    "CONSEJERO": ("board_member", "Board member (consejero)"),
    "CONS": ("board_member", "Board member (consejero)"),
    "CONSJDOMINI": ("board_member", "Board member (consejero dominical)"),
    "CONIND": ("board_member", "Board member (consejero independiente)"),
    "PRESIDENTE": ("chair", "Chair of the board (presidente)"),
    "VICEPRESID": ("vice_chair", "Vice-chair of the board (vicepresidente)"),
    "VICEPRESIDEN": ("vice_chair", "Vice-chair of the board (vicepresidente)"),
    "CONDELEGADO": ("managing_director", "Managing director (consejero delegado)"),
    "CONSDELSOL": ("managing_director", "Managing director (consejero delegado solidario)"),
    "CONSDELMAN": ("managing_director", "Managing director (consejero delegado mancomunado)"),
    "CONSDELEG": ("managing_director", "Managing director (consejero delegado)"),
    "CODEMASO": ("managing_director", "Managing director (consejero delegado)"),
    "SECRETARIO": ("secretary", "Secretary of the board (secretario)"),
    "SECRENOCONSJ": ("secretary", "Secretary, not a board member (secretario no consejero)"),
    "SECRNOCONS": ("secretary", "Secretary, not a board member (secretario no consejero)"),
    "SECNOCON": ("secretary", "Secretary, not a board member (secretario no consejero)"),
    "VSECRNOCONSJ": ("vice_secretary", "Vice-secretary, not a board member (vicesecretario no consejero)"),
    "VICESECRET": ("vice_secretary", "Vice-secretary (vicesecretario)"),
    "LIQUIDADOR": ("liquidator", "Liquidator (liquidador)"),
    "LIQUIDADORM": ("liquidator", "Liquidator (liquidador mancomunado)"),
    "LIQUNICO": ("liquidator", "Sole liquidator (liquidador único)"),
    "LIQUISOLI": ("liquidator", "Joint and several liquidator (liquidador solidario)"),
    "LIQSOLID": ("liquidator", "Joint and several liquidator (liquidador solidario)"),
    "LIQMANC": ("liquidator", "Joint liquidator (liquidador mancomunado)"),
    "LIQUIDMANC": ("liquidator", "Joint liquidator (liquidador mancomunado)"),
    "REPRESENTAN": (
        "representative",
        "Representative of a legal-person officer (representante)",
    ),
}


def role_key(label: str) -> str:
    return re.sub(r"[\s.]", "", _fold(label)).upper()


def role_of(label: str) -> tuple[str, str] | None:
    """(role id, words) for a BORME role label, or None for a role not read."""
    return ROLES.get(role_key(label))


def role_words(role: str) -> str:
    for rid, words in ROLES.values():
        if rid == role:
            return words
    return role


# ---------------------------------------------------------------------------
# Names
# ---------------------------------------------------------------------------


def _fold(text: str) -> str:
    """Accents removed (ñ → n), case kept."""
    decomposed = unicodedata.normalize("NFKD", str(text or ""))
    return "".join(c for c in decomposed if not unicodedata.combining(c))


_RM_SUFFIX = re.compile(r"\s*\(R\.\s*M\.[^)]*\)\s*$", re.I)
_LEGAL_FORM_TAIL = re.compile(
    r"(?:\s+(?:SOCIEDAD\s+(?:LIMITADA|ANONIMA|COOPERATIVA|CIVIL|COLECTIVA|COMANDITARIA)"
    r"(?:\s+(?:UNIPERSONAL|PROFESIONAL|LABORAL|NUEVA\s+EMPRESA|DEPORTIVA|SIMPLE|POR\s+ACCIONES))*"
    r"|S\s?L\s?(?:U|P|L|NE)?|S\s?A\s?(?:U|L|P|D)?|S\s?COOP(?:\s?[A-Z]{1,3})?|SRL|SLLP|SC|SCP))+\s*$"
)


def company_name(articulo: str) -> str:
    """The company name from an act heading, without the number, the
    trailing full stop or a "(R.M. A CORUÑA)" registry suffix."""
    text = html.unescape(str(articulo or "")).strip()
    text = re.sub(r"^\s*\d+\s*-\s*", "", text)
    text = text.rstrip(".").strip()
    text = _RM_SUFFIX.sub("", text).strip().rstrip(".").strip()
    return " ".join(text.split())


def name_key(name: str | None) -> str:
    """The key a company name is matched on (decision F).

    Upper-case, accents removed, punctuation gone, the legal-form words at
    the end dropped (the Registro Mercantil's identity rule disregards them,
    so a name cannot be taken twice in two forms), then every space removed:
    "TELEFONICA, S.A." and "TELEFÓNICA SA" are one key. Empty for a name
    that is nothing but a legal form.
    """
    text = _fold(str(name or "")).upper()
    text = _RM_SUFFIX.sub("", text)
    text = text.replace(".", "").replace("&", " Y ")
    text = re.sub(r"[^A-Z0-9 ]+", " ", text)
    text = " ".join(text.split())
    stripped = _LEGAL_FORM_TAIL.sub("", " " + text).strip()
    return re.sub(r"\s+", "", stripped or text)


#: Words that mark a party named in BORME as a legal person. Matched on
#: whole words after folding; a legal form at the end of the name also counts.
_ORG_TOKENS = frozenset(
    {
        "SL", "SLU", "SLP", "SLL", "SA", "SAU", "SAL", "SLNE", "SCOOP", "SOCIEDAD",
        "LIMITADA", "ANONIMA", "COOPERATIVA", "FUNDACION", "ASOCIACION", "AYUNTAMIENTO",
        "LTD", "LIMITED", "PLC", "LLC", "LLP", "INC", "CORP", "CORPORATION", "GMBH", "AG",
        "BV", "NV", "SARL", "SAS", "SPA", "SRL", "AB", "OY", "KG", "SE", "SICAV", "SCR",
        "FCR", "FONDO", "HOLDING", "HOLDINGS", "GROUP", "GRUPO", "INVERSIONES", "CAPITAL",
        "PARTNERS", "AUDITORES", "ABOGADOS", "ASESORES", "CONSULTING", "COMPANY",
        "BANCO", "BANK", "CAJA", "MINISTERIO", "CONSEJERIA", "DIPUTACION", "ENTIDAD",
        "INSTITUTO", "UNIVERSIDAD", "AGENCIA", "COMUNIDAD", "CORPORACION",
    }
)


def is_organisation(name: str | None) -> bool:
    folded = _fold(str(name or "")).upper().replace(".", "")
    words = set(re.findall(r"[A-Z0-9]+", folded))
    if words & _ORG_TOKENS:
        return True
    return bool(_LEGAL_FORM_TAIL.search(" " + " ".join(re.findall(r"[A-Z0-9]+", folded))))


# ---------------------------------------------------------------------------
# Parsing one act
# ---------------------------------------------------------------------------

_LABEL_RE = re.compile(
    r"(?:^|\.\s+|\.(?=[A-ZÁÉÍÓÚÑ]))("
    + "|".join(re.escape(label) for label in sorted(ACT_LABELS, key=len, reverse=True))
    + r")(?=[\s.:]|$)"
)
_ROLE_RE = re.compile(r"(?:^|\.\s+)([^.:;\d\s][^:;\d]{0,15}?):\s")
_REGISTRY_SPLIT = re.compile(r"\s*Datos registrales\.\s*")
_SHEET_RE = re.compile(r"\bH\s*([A-Z]{1,3})\s*(\d{1,7})(?:\s*,\s*([A-Z])(?![/\w]))?")
_INSCRIPTION_RE = re.compile(
    r"I/A?\s*([0-9A-Z]+(?:\s[0-9A-Z]{1,2})?)\s*\.?\s*\(\s*(\d{1,2})\.(\d{1,2})\.(\d{2})\s*\)"
)
_DATE_DMY = re.compile(r"(\d{1,2})\.(\d{1,2})\.(\d{2,4})")


def _two_digit_year(yy: int, ref_year: int) -> int:
    year = 2000 + yy
    return year - 100 if year > ref_year + 1 else year


def _iso(day: int, month: int, year: int) -> str | None:
    try:
        return date(year, month, day).isoformat()
    except ValueError:
        return None


def parse_registry_data(text: str, ref_year: int) -> dict[str, Any]:
    """The sheet, inscription number and inscription date from "Datos
    registrales. T 27496 , F 48, S 8, H M 77910, I/A 62 ( 5.06.23)."."""
    out: dict[str, Any] = {"sheet": None, "inscription": None, "inscription_date": None}
    sheet = _SHEET_RE.search(text or "")
    if sheet:
        out["sheet"] = "-".join(g for g in sheet.groups() if g)
    ins = _INSCRIPTION_RE.search(text or "")
    if ins:
        out["inscription"] = ins.group(1).strip()
        out["inscription_date"] = _iso(
            int(ins.group(2)), int(ins.group(3)), _two_digit_year(int(ins.group(4)), ref_year)
        )
    return out


def split_labels(text: str) -> list[tuple[str, str]]:
    """``[(kind, content)]`` in the order BORME wrote them. Text before the
    first label, and labels not in ``ACT_LABELS``, join the clause before."""
    matches = list(_LABEL_RE.finditer(text or ""))
    out: list[tuple[str, str]] = []
    for i, m in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else len(text)
        content = text[m.end(1):end].strip().lstrip(":.").strip().rstrip(".").strip()
        out.append((ACT_LABELS[m.group(1)], content))
    return out


def _split_names(text: str) -> list[str]:
    names = []
    for part in (text or "").split(";"):
        name = scrub(part).strip().rstrip(".").strip()
        if name:
            names.append(name)
    return names


def parse_roles(content: str) -> list[list[Any]]:
    """``[[role id, [names]]]`` for the roles read, in BORME's order. A role
    not in ``ROLES`` (an attorney, an auditor) is skipped with its names."""
    matches = list(_ROLE_RE.finditer(content or ""))
    out: list[list[Any]] = []
    for i, m in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else len(content)
        role = role_of(m.group(1))
        if role is None:
            continue
        names = _split_names(content[m.end():end])
        if names:
            out.append([role[0], names])
    return out


def _after(label: str, content: str) -> str | None:
    """The text after "label:" up to the next "Word:" field, scrubbed."""
    m = re.search(
        re.escape(label) + r"\s*:\s*(.+?)(?=\.\s+[A-ZÁÉÍÓÚ][a-záéíóúñ ]{2,40}:|$)",
        content or "",
        re.S,
    )
    if not m:
        return None
    return scrub(m.group(1)).rstrip(".").strip() or None


def _parties(content: str) -> list[str]:
    """Companies named under a labelled field of a merger, split or
    transformation ("Sociedades absorbidas: A SL. B SA.")."""
    out: list[str] = []
    for m in re.finditer(
        r"(Sociedad(?:es)?\s[a-záéíóúñ ]+?|Denominación y forma adoptada)\s*:\s*(.+?)"
        r"(?=\.\s+(?:Sociedad|Denominación)|$)",
        content or "",
        re.S,
    ):
        for part in re.split(r";|\.\s+", m.group(2)):
            name = scrub(part).strip().rstrip(".").strip()
            if name and is_organisation(name) and name not in out:
                out.append(name)
    return out[:10]


def _event(kind: str, content: str, ref_year: int) -> dict[str, Any] | None:
    """One clause read into its labelled facts (decision D: no free text)."""
    event: dict[str, Any] = {"k": kind}
    if kind in ROLE_KINDS:
        event["roles"] = parse_roles(content)
    elif kind == "constitution":
        start = _after("Comienzo de operaciones", content)
        if start:
            m = _DATE_DMY.search(start)
            if m:
                year = int(m.group(3))
                year = _two_digit_year(year, ref_year) if year < 100 else year
                event["start"] = _iso(int(m.group(1)), int(m.group(2)), year)
        address = _after("Domicilio", content)
        if address:
            event["address"] = address[:200]
        capital = _after("Capital", content)
        if capital:
            event["capital"] = capital[:60]
    elif kind in ("sole_shareholder", "sole_changed"):
        names = _split_names(content.split(". ")[0])
        if not names:
            return {"k": "sole_declared"} if kind == "sole_shareholder" else None
        event["name"] = names[0]
    elif kind == "address":
        if content:
            event["to"] = scrub(content)[:200]
    elif kind == "renamed":
        if content:
            event["to"] = scrub(content)[:200]
    elif kind in ("capital_up", "capital_down"):
        result = _after("Resultante Suscrito", content) or _after("Capital", content)
        if result:
            event["capital"] = result[:60]
    elif kind == "dissolved":
        word = scrub(content).split(".")[0].strip()
        if word and len(word) <= 40:
            event["cause"] = word
    elif kind in PARTY_KINDS:
        parties = _parties(content)
        if parties:
            event["parties"] = parties
    return event


def parse_act(articulo: str, parrafo: str, ref_year: int) -> dict[str, Any] | None:
    """One act: its number, company name, sheet, inscription and events."""
    heading = html.unescape(str(articulo or "")).strip()
    number = re.match(r"\s*(\d+)\s*-", heading)
    if not number:
        return None
    text = " ".join(html.unescape(str(parrafo or "")).split())
    parts = _REGISTRY_SPLIT.split(text, 1)
    body = parts[0]
    registry = parts[1] if len(parts) > 1 else ""
    data = parse_registry_data(registry, ref_year)
    events: list[dict[str, Any]] = []
    for kind, content in split_labels(body):
        event = _event(kind, content, ref_year)
        if event is not None:
            events.append(event)
    return {
        "act": int(number.group(1)),
        "name": scrub(company_name(heading)),
        "sheet": data["sheet"],
        "inscription": data["inscription"],
        "inscription_date": data["inscription_date"],
        "events": events,
    }


def parse_act_document(payload: bytes | str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """``(metadata, acts)`` from one province's Section A XML file."""
    root = ET.fromstring(payload)
    meta_el = root.find("metadatos")

    def _text(tag: str) -> str:
        el = meta_el.find(tag) if meta_el is not None else None
        return (el.text or "").strip() if el is not None else ""

    published = _text("fecha_publicacion")
    meta = {
        "doc": _text("identificador"),
        "province": _text("titulo"),
        "published": (
            f"{published[:4]}-{published[4:6]}-{published[6:8]}" if len(published) == 8 else ""
        ),
        "pdf": _text("url_pdf"),
        "updated": root.get("fecha_actualizacion") or "",
    }
    ref_year = int(published[:4]) if published[:4].isdigit() else date.today().year
    acts: list[dict[str, Any]] = []
    texto = root.find("texto")
    articulo: str | None = None
    for p in list(texto) if texto is not None else []:
        cls = p.get("class")
        content = "".join(p.itertext())
        if cls == "articulo":
            articulo = content
        elif cls == "parrafo" and articulo is not None:
            act = parse_act(articulo, content, ref_year)
            if act is not None:
                acts.append(act)
            articulo = None
    return meta, acts


def parse_summary(payload: bytes | str) -> list[dict[str, str]]:
    """Section A province files in one day's summary; never the ``-99``
    alphabetical index, which holds no acts."""
    root = ET.fromstring(payload)
    out: list[dict[str, str]] = []
    for seccion in root.iter("seccion"):
        if seccion.get("codigo") != "A":
            continue
        for item in seccion.iter("item"):
            doc = (item.findtext("identificador") or "").strip()
            if not doc or doc.endswith("-99"):
                continue
            out.append(
                {
                    "doc": doc,
                    "province": (item.findtext("titulo") or "").strip(),
                    "xml": (item.findtext("url_xml") or ACT_XML_URL.format(doc=doc)).strip(),
                }
            )
    return out


def pdf_url(doc: str, published: str) -> str:
    """The signed PDF of one province's acts for one day — the official text."""
    y, m, d = (published or "0000-00-00").split("-")[:3]
    return PDF_URL.format(y=y, m=m, d=d, doc=doc)


# ---------------------------------------------------------------------------
# A company's state from its acts
# ---------------------------------------------------------------------------


def _act_day(act: dict[str, Any]) -> str:
    return act.get("inscription_date") or act.get("published") or ""


def company_state(acts: list[dict[str, Any]]) -> dict[str, Any]:
    """What the acts since the window opened add up to, for one sheet.

    ``acts`` carry ``published``, ``doc`` and the parsed fields. Acts are
    read in publication order, then by act number (BORME numbers acts
    through the year), and each act's clauses in the order written — a
    "Ceses … Nombramientos" act re-appointing the same person leaves them
    appointed.
    """
    ordered = sorted(acts, key=lambda a: (a.get("published") or "", a.get("act") or 0))
    names: list[str] = []
    officers: dict[tuple[str, str], dict[str, Any]] = {}
    sole: dict[str, Any] | None = None
    sole_flag = False
    former_sole: list[dict[str, Any]] = []
    founded: str | None = None
    address: str | None = None
    capital: str | None = None
    status: dict[str, Any] = {"class": "unknown", "label": None, "since": None}
    sheet_closed: str | None = None
    successions: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    province = None
    for act in ordered:
        day = _act_day(act)
        name = act.get("name") or ""
        if name and (not names or names[-1] != name):
            if name in names:
                names.remove(name)
            names.append(name)
        province = act.get("province") or province
        kinds: list[str] = []
        for event in act.get("events") or []:
            kind = event.get("k")
            kinds.append(kind)
            if kind in ("appointed", "reelected"):
                for role, people in event.get("roles") or []:
                    for person in people:
                        key = (role, name_key(person) or person.upper())
                        held = officers.get(key)
                        if held is None:
                            officers[key] = {
                                "name": person,
                                "role": role,
                                "since": day,
                                "since_act": act.get("doc"),
                                "first_seen_as": kind,
                                "reelected": day if kind == "reelected" else None,
                            }
                        elif kind == "reelected":
                            held["reelected"] = day
            elif kind in ENDING_KINDS:
                for role, people in event.get("roles") or []:
                    for person in people:
                        officers.pop((role, name_key(person) or person.upper()), None)
            elif kind == "constitution":
                founded = day or founded
                address = event.get("address") or address
                capital = event.get("capital") or capital
            elif kind in ("sole_shareholder", "sole_changed"):
                sole_flag = True
                person = event.get("name")
                if person and (sole is None or name_key(sole["name"]) != name_key(person)):
                    if sole is not None:
                        former_sole.append({**sole, "until": day})
                    sole = {"name": person, "since": day, "since_act": act.get("doc")}
            elif kind in ("sole_declared", "sole_company"):
                sole_flag = True
            elif kind == "sole_lost":
                sole_flag = False
                if sole is not None:
                    former_sole.append({**sole, "until": day})
                    sole = None
            elif kind == "address":
                address = event.get("to") or address
            elif kind == "renamed":
                target = event.get("to")
                if target and target not in names:
                    names.append(target)
            elif kind in ("capital_up", "capital_down"):
                capital = event.get("capital") or capital
            elif kind == "dissolved":
                if status["class"] != "terminal":
                    status = {"class": "pending", "label": "Dissolved, in liquidation", "since": day}
            elif kind == "extinguished":
                status = {"class": "terminal", "label": "Extinguished", "since": day}
                officers.clear()
            elif kind == "sheet_closed":
                sheet_closed = day
            elif kind == "sheet_reopened":
                sheet_closed = None
            if kind in PARTY_KINDS and event.get("parties"):
                successions.append(
                    {"kind": kind, "date": day, "parties": event["parties"], "act": act.get("doc")}
                )
        events.append(
            {
                "date": day,
                "published": act.get("published"),
                "act": act.get("act"),
                "doc": act.get("doc"),
                "kinds": kinds,
            }
        )
    current = names[-1] if names else ""
    return {
        "name": current,
        "former_names": [n for n in names[:-1] if n != current],
        "province": province,
        "founded": founded,
        "address": address,
        "capital": capital,
        "status": status,
        "sheet_closed": sheet_closed,
        "officers": sorted(officers.values(), key=lambda o: (o["role"], o["name"])),
        "sole_shareholder": sole,
        "single_member": sole_flag or sole is not None,
        "former_sole_shareholders": former_sole,
        "successions": successions,
        "events": events,
    }


# ---------------------------------------------------------------------------
# Index access
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``BORME_DB_FILE`` or the data-root default — one function, so the
    reader, the boot download and the sweep's ``requires_files`` agree."""
    from ..cache import data_root

    configured = get_settings().borme_db_file
    return Path(configured) if configured else data_root() / "borme.sqlite"


#: Per thread: an index search runs in a worker thread (``index_conn``).
_SHARED: PerThreadConnections = PerThreadConnections()


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().borme_db_file:
            logger.warning("borme: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning(
            "borme: index at %s has an unexpected schema (want %s); ignoring",
            path, INDEX_SCHEMA_VERSION,
        )
        conn.close()
        return None
    return conn


def _shared_conn() -> sqlite3.Connection | None:
    if _SHARED.get("conn") is None:
        _SHARED["conn"] = _connect()
    return _SHARED.get("conn")


def reset_connection() -> None:
    """Forget the cached connection (after a download, or in tests)."""
    conn = _SHARED.pop("conn", None)
    if conn is not None:
        try:
            conn.close()
        except sqlite3.Error:  # pragma: no cover - best effort
            pass


def index_available() -> bool:
    return _shared_conn() is not None


def read_meta() -> dict[str, str]:
    conn = _shared_conn()
    if conn is None:
        return {}
    try:
        return {str(k): str(v) for k, v in conn.execute("SELECT key, value FROM meta")}
    except sqlite3.Error:  # pragma: no cover
        return {}


def cut_date(meta: dict[str, str] | None = None) -> datetime | None:
    """The last BORME publication day the index holds."""
    meta = read_meta() if meta is None else meta
    try:
        return datetime.strptime(meta.get("cut") or "", "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        return None


def declare_snapshot(meta: dict[str, str] | None = None) -> None:
    """Declare an index read as a snapshot (Phase 314): the last BORME day
    read is the source's clock, ``built_at`` OpenCheck's."""
    meta = read_meta() if meta is None else meta
    cut = meta.get("cut") or ""
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=cut_date(meta),
        detail=(
            f"BORME Section A acts published {WINDOW_START} to {cut}"
            if cut else "BORME Section A acts"
        ),
    )


def warm_index() -> dict[str, Any]:
    """Download the index at boot when absent; replace it when the release
    asset changed. Never raises — no index is a modelled state."""
    from ..entity_pages import ASSET_STAMP_KEY, asset_check, download_db, record_asset_stamp
    from ..entity_pages import read_meta as read_file_meta

    settings = get_settings()
    path = db_path()
    url = settings.borme_db_url
    if not url:
        state = "present" if path.exists() else "absent"
        return {"borme": f"{state}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_file_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {"borme": f"already present: {path}"}
            outcome = "replaced"
        else:
            outcome = "downloaded"
        downloaded, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {"borme": f"{outcome}: {path} ({downloaded} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 — no index is a state, not a crash
        logger.warning("borme: asset check/download failed: %s", exc)
        return {"borme": f"failed: {exc}"}


def acts_of(sheet: str) -> list[dict[str, Any]]:
    """Every act the index holds for one sheet (``M-694405``), parsed back."""
    conn = _shared_conn()
    if conn is None:
        return []
    rows = conn.execute(
        "SELECT published, act, name, province, doc, inscription, inscription_date, facts"
        " FROM act WHERE sheet = ? ORDER BY published, act",
        (sheet,),
    ).fetchall()
    out = []
    for row in rows:
        record = dict(row)
        record["events"] = json.loads(record.pop("facts") or "[]")
        record["sheet"] = sheet
        out.append(record)
    return out


def company_row(sheet: str) -> dict[str, Any] | None:
    conn = _shared_conn()
    if conn is None:
        return None
    row = conn.execute(
        "SELECT sheet, name, province, first_published, last_published, acts"
        " FROM company WHERE sheet = ?",
        (sheet,),
    ).fetchone()
    return dict(row) if row is not None else None


def sheets_for_name(name: str) -> list[dict[str, Any]]:
    """Company rows whose current or any earlier name has this key."""
    key = name_key(name)
    conn = _shared_conn()
    if conn is None or not key:
        return []
    rows = conn.execute(
        "SELECT c.sheet, c.name, c.province, c.first_published, c.last_published, c.acts"
        " FROM name_key n JOIN company c ON c.sheet = n.sheet WHERE n.key = ?"
        " ORDER BY c.first_published",
        (key,),
    ).fetchall()
    return [dict(r) for r in rows]


def resolve_name(name: str) -> tuple[str, dict[str, Any] | None, list[str]]:
    """``(outcome, row, earlier_sheets)`` for GLEIF's name (decision F).

    ``found`` — one sheet, or several whose acts follow one another (a
    company that moved its registered office to another province gets a new
    sheet there; the latest is the company, the earlier ones are named).
    ``ambiguous`` — sheets whose acts overlap in time. ``none`` — no sheet.
    """
    rows = sheets_for_name(name)
    if not rows:
        return "none", None, []
    if len(rows) == 1:
        return "found", rows[0], []
    ordered = sorted(rows, key=lambda r: (r["first_published"] or "", r["last_published"] or ""))
    for earlier, later in zip(ordered, ordered[1:], strict=False):
        if (earlier["last_published"] or "") >= (later["first_published"] or ""):
            return "ambiguous", None, []
    return "found", ordered[-1], [r["sheet"] for r in ordered[:-1]]


def sheet_display(sheet: str) -> str:
    """``M-694405`` → ``hoja M-694405``."""
    return f"hoja {sheet}"


def normalise_sheet(raw: str) -> str | None:
    """A sheet as a search hit or a caller writes it (``M-694405``, ``M 694405``,
    ``H M 694405``), or None when the text is not one."""
    m = re.fullmatch(
        r"\s*(?:H\s*)?([A-Za-z]{1,3})[\s-]*(\d{1,7})(?:\s*[,-]\s*([A-Za-z]))?\s*", str(raw or "")
    )
    if not m:
        return None
    return "-".join(g.upper() for g in m.groups() if g)


def normalise_gleif_number(raw: str) -> str:
    """The number GLEIF files under one of ``ES_RA_CODES``, compact.

    BORME publishes no number GLEIF files; the value only marks the company
    as Spanish and registered, and the adapter looks it up by name. Raises
    ValueError on an empty value so the lookup skips the source."""
    text = re.sub(r"\s+", "", str(raw or "")).upper()
    if not text:
        raise ValueError("empty registration number")
    return text


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class BormeAdapter(SourceAdapter):
    """Source adapter for BORME Section A (local SQLite index of acts)."""

    id = "borme"
    supplies = frozenset({"identity", "officers", "shareholders"})

    lookup_derivers = (
        LookupDeriver(ES_RA_CODES, "es_registration", normalise_gleif_number),
    )
    lookup_pass_legal_name = True

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="BORME — Boletín Oficial del Registro Mercantil (Spain)",
            homepage=HOMEPAGE,
            description=(
                "Spain's gazette of the acts its Registros Mercantiles inscribe, "
                "read from an index of every Section A act published since "
                "1 January 2020: company formations, officers appointed and "
                "removed, the sole shareholder of a single-member company, "
                "renames, moves, dissolutions and extinctions. Officers are "
                "what the acts add up to, not a register extract; no "
                "shareholders beyond a sole shareholder and no beneficial owners."
            ),
            license=LICENSE_ID,
            attribution=ATTRIBUTION,
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=index_available(),
            is_national_register=True,
            country="ES",
        )

    def covers_lei(self, lei: str) -> bool:
        """Gate dispatch on the index file, not on the LEI (the JAR gate)."""
        return index_available()

    @index_search
    def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind != SearchKind.ENTITY or not (query or "").strip():
            return []
        conn = _shared_conn()
        if conn is None:
            return []
        words = re.findall(r"\w+", _fold(query))
        if not words:
            return []
        match = " ".join(f'"{w}"' for w in words)
        try:
            rows = conn.execute(
                "SELECT c.sheet, c.name, c.province, c.first_published, c.last_published, c.acts"
                " FROM company_fts f JOIN company c ON c.id = f.rowid"
                " WHERE company_fts MATCH ? ORDER BY c.terminal, rank LIMIT 10",
                (match,),
            ).fetchall()
        except sqlite3.Error:
            return []
        if not rows:
            return []
        declare_snapshot()
        return [self._search_hit(dict(row)) for row in rows]

    @staticmethod
    def _search_hit(row: dict[str, Any]) -> SourceHit:
        segments = [f"ES {sheet_display(row['sheet'])}"]
        if row.get("province"):
            segments.append(str(row["province"]).title())
        segments.append(f"{row.get('acts') or 0} acts since 2020")
        return SourceHit(
            source_id="borme",
            hit_id=row["sheet"],
            kind=SearchKind.ENTITY,
            name=row.get("name") or sheet_display(row["sheet"]),
            summary=" · ".join(segments),
            identifiers={"es_hoja": row["sheet"]},
            raw={"sheet": row["sheet"]},
            is_stub=False,
            liveness="snapshot",
        )

    def _stub(self, hit_id: str, legal_name: str) -> dict[str, Any]:
        """Nothing was read: no index, or no name. Dropped by the pipeline."""
        return {
            "source_id": self.id,
            "sheet": None,
            "query": hit_id,
            "name": legal_name or "",
            "legal_name": legal_name,
            "officers": [],
            "link": HOMEPAGE,
            "is_stub": True,
        }

    def _note(self, hit_id: str, legal_name: str, meta: dict[str, str], *, reason: str,
              note: str) -> dict[str, Any]:
        """A note card: the index answered and holds no single company for this
        name. Not cached and not a degradation: nothing failed."""
        bundle = self._stub(hit_id, legal_name)
        bundle.update(
            {
                "is_stub": False,
                "not_found": True,
                "reason": reason,
                "coverage_note": note,
                "cut": meta.get("cut"),
                "window_start": WINDOW_START,
            }
        )
        return bundle

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """Return what BORME's acts say about one company.

        ``hit_id`` is a sheet (``M-694405``, from a search hit or a re-fetch)
        or the number GLEIF files, which BORME does not publish; then the
        company is found by ``legal_name`` (decision F).
        """
        raw = str(hit_id or "").strip()
        conn = _shared_conn()
        if conn is None:
            return self._stub(raw, legal_name)
        sheet = normalise_sheet(raw)
        earlier: list[str] = []
        try:
            meta = read_meta()
            # Declared as soon as the index has answered: "not in it" is what the
            # read found, and a note card must say which snapshot was read.
            declare_snapshot(meta)
            row = company_row(sheet) if sheet else None
            if row is None:
                if not (legal_name or "").strip():
                    if sheet:
                        return self._note(raw, legal_name, meta, reason="not_found",
                                          note=COVERAGE_NOT_IN_INDEX)
                    return self._note(raw, legal_name, meta, reason="no_name",
                                      note=COVERAGE_NO_NAME)
                outcome, row, earlier = resolve_name(legal_name)
                if outcome == "ambiguous":
                    return self._note(raw, legal_name, meta, reason="ambiguous",
                                      note=COVERAGE_AMBIGUOUS)
                if row is None:
                    return self._note(raw, legal_name, meta, reason="not_found",
                                      note=COVERAGE_NOT_IN_INDEX)
            acts = acts_of(row["sheet"])
        except sqlite3.Error as exc:
            degradation.record(
                self.id,
                "The BORME index could not be read; the card shows nothing from "
                "BORME. This is not a confirmation that BORME holds nothing.",
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
            return self._stub(raw, legal_name)

        state = company_state(acts)
        latest = acts[-1] if acts else {}
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "sheet": row["sheet"],
            "earlier_sheets": earlier,
            "matched_by": "sheet" if sheet and row["sheet"] == sheet else "name",
            "name": state["name"] or row.get("name") or legal_name,
            "legal_name": legal_name,
            "former_names": state["former_names"],
            "province": state["province"] or row.get("province"),
            "founded": state["founded"],
            "address": state["address"],
            "capital": state["capital"],
            "status_class": state["status"]["class"],
            "status_label": state["status"]["label"],
            "status_date": state["status"]["since"],
            "sheet_closed": state["sheet_closed"],
            "officers": state["officers"],
            "sole_shareholder": state["sole_shareholder"],
            "single_member": state["single_member"],
            "former_sole_shareholders": state["former_sole_shareholders"],
            "successions": state["successions"],
            "events": state["events"][-200:],
            "acts_count": len(acts),
            "first_published": row.get("first_published"),
            "last_published": row.get("last_published"),
            "window_start": WINDOW_START,
            "cut": meta.get("cut"),
            "link": pdf_url(latest.get("doc") or "", latest.get("published") or "")
            if latest.get("doc") else HOMEPAGE,
            "is_stub": False,
        }
        validate_raw("borme", BormeBundle, bundle)
        return bundle


def documents(bundle: dict[str, Any]) -> list[Any]:
    """Each act's signed PDF as a register document, newest first (the "Link
    to registers' own documents" ticket). One BORME PDF holds a province's
    acts for one day, so two acts in one issue share a link; the act number
    says which entry is the company's."""
    from .documents import make_document

    out = []
    for event in reversed(bundle.get("events") or []):
        doc, published = event.get("doc"), event.get("published")
        if not doc or not published:
            continue
        kinds = [KIND_WORDS.get(k, k) for k in event.get("kinds") or [] if k != "other"]
        number = f" {event['act']}" if event.get("act") else ""
        title = f"BORME act{number}" + (": " + "; ".join(kinds) if kinds else "")
        out.append(
            make_document(
                "borme", title=title, kind="gazette_notice", date=published,
                url=pdf_url(doc, published), format="pdf",
            )
        )
    return out
