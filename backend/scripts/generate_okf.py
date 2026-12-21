#!/usr/bin/env python3
"""Generate the auto-derived parts of OpenCheck's Open Knowledge Format bundle.

OKF (Open Knowledge Format, https://github.com/GoogleCloudPlatform/knowledge-catalog)
is a directory of markdown files with YAML frontmatter that lets humans and AI
agents understand a project, its data sources, and its standards.

This script is OpenCheck's *enrichment agent*: it reads the live source registry
and licensing module and writes one **Data Source** concept per registered
adapter (plus the sources index and the licensing matrix), so those concepts
stay in sync with the code. The glossary concept is written from
``opencheck.glossary``, the one place each definition lives, with the copy the
site's ``/glossary`` page reads (``frontend/src/lib/glossary.json``). The
narrative concepts (overview, architecture, standards, api) are hand-authored
and are NOT touched here.

Usage:
    python backend/scripts/generate_okf.py            # (re)generate auto concepts
    python backend/scripts/generate_okf.py --check    # validate conformance and drift, write nothing
"""

from __future__ import annotations

import argparse
import calendar
import hashlib
import importlib
import inspect
import json
import subprocess
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

import yaml

from opencheck import glossary, licensing, okf
from opencheck.sources import REGISTRY

REPO_ROOT = Path(__file__).resolve().parents[2]
OKF_ROOT = REPO_ROOT / "okf"
BODS_LINK = "/standards/bods.md"
MATRIX_LINK = "/licensing/matrix.md"
REPO_URL = "https://github.com/StephenAbbott/opencheck"

#: Who wrote a generated concept, in the actor convention (OKF §7).
GENERATOR = "process:generate_okf"
#: Who wrote the code and files a generated concept is read from. ``team:`` is
#: the form the spec's own sample bundles use for an organisation; trust tiers
#: key off ``human:`` only, so it claims no review.
OPENCHECK = "team:opencheck"


# --- YAML frontmatter ---------------------------------------------------------


class _Timestamp(str):
    """An ISO 8601 datetime written unquoted, as the spec writes them."""


class _Flow(list):
    """A list written on one line (``tags: [a, b]``), as the spec writes tags."""


class _Dumper(yaml.SafeDumper):
    pass


_Dumper.add_representer(
    _Flow,
    lambda dumper, value: dumper.represent_sequence(
        "tag:yaml.org,2002:seq", list(value), flow_style=True
    ),
)

_Dumper.add_representer(
    _Timestamp,
    lambda dumper, value: dumper.represent_scalar("tag:yaml.org,2002:timestamp", str(value)),
)


def _frontmatter(fields: dict) -> str:
    kept = {k: v for k, v in fields.items() if v is not None}
    if isinstance(kept.get("tags"), (list, tuple)):
        kept["tags"] = _Flow(kept["tags"])
    dumped = yaml.dump(
        kept,
        Dumper=_Dumper,
        sort_keys=False,
        allow_unicode=True,
        default_flow_style=False,
        width=10_000,
    )
    return "---\n" + dumped + "---"


def _doc(fields: dict, body: str) -> str:
    return _frontmatter(fields) + "\n\n" + body.strip() + "\n"


# --- dates that only move when something did -----------------------------------
#
# ``generated.at`` is "the content's last meaningful change" (OKF §5.2) and
# ``sources[].last_modified`` "when the source itself last changed" (§5.1). For
# a concept read from code, both are the last commit to that code — never
# today's date, which would rewrite every concept on every run.


@lru_cache(maxsize=None)
def _history_available() -> bool:
    """False in a shallow clone, where every file's last commit reads as the tip."""
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--is-shallow-repository"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return False
    return out == "false"


@lru_cache(maxsize=None)
def _git_last_changed(*paths: str) -> _Timestamp | None:
    """UTC time of the last commit to any of ``paths`` (repo-relative), if known."""
    if not _history_available():
        return None
    try:
        out = subprocess.run(
            ["git", "log", "-1", "--format=%cI", "--", *paths],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    if not out:
        return None
    moment = datetime.fromisoformat(out).astimezone(timezone.utc)
    return _Timestamp(moment.strftime("%Y-%m-%dT%H:%M:%SZ"))


def _committed_generated_at(path: Path) -> _Timestamp | None:
    """The ``generated.at`` the committed concept already carries.

    The fallback where git history is not to hand (CI's shallow checkout, a
    source tarball): keep the date that was true when the concept was last
    regenerated with history, instead of inventing one.
    """
    try:
        meta, _ = okf.parse_concept(path.read_text(encoding="utf-8"))
    except (OSError, okf.FrontmatterError):
        return None
    generated = meta.get("generated")
    moment = okf.as_datetime(generated.get("at")) if isinstance(generated, dict) else None
    if moment is None:
        return None
    return _Timestamp(moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))


def _last_changed(concept_path: Path, *paths: str) -> _Timestamp | None:
    return _git_last_changed(*paths) or _committed_generated_at(concept_path)


def _generated(at: _Timestamp | None) -> dict:
    return {"by": GENERATOR, "at": at} if at else {"by": GENERATOR}


def _adapter_path(adapter) -> str | None:
    """The adapter module's path in the repo, or ``None`` for one defined elsewhere."""
    try:
        source = Path(inspect.getsourcefile(type(adapter)) or "").resolve()
        return source.relative_to(REPO_ROOT).as_posix()
    except (TypeError, ValueError):
        return None


def _footnotes(sources: list[dict]) -> str:
    return "\n".join(f"[^{s['id']}]: {s['title']}" for s in sources)


# --- who has checked a concept (OKF §5.2) ---------------------------------------
#
# ``verified`` is only ever written from one of two committed records, never
# by hand and never by default:
#
# * ``okf_reviews.json`` — a person read the concept against its sources and
#   confirmed it (``scripts/okf_review.py`` writes it). Gives the
#   "human-reviewed" tier and a ``stale_after`` one review interval later.
# * ``okf_machine_checks.json`` — the weekly source-health sweep reached the
#   live source through the adapter and got the shape and provenance it
#   expects (``scripts/record_okf_checks.py`` writes it). Gives the
#   "machine-confirmed" tier.

DATA_DIR = REPO_ROOT / "backend" / "opencheck" / "data"
REVIEWS_FILE = DATA_DIR / "okf_reviews.json"
MACHINE_CHECKS_FILE = DATA_DIR / "okf_machine_checks.json"
SWEEP = "process:source-health-sweep"


def _stamp(moment: datetime) -> _Timestamp:
    return _Timestamp(moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))


def load_reviews() -> dict:
    """``{"review_interval_months": n, "reviews": {concept path: {by, at, note}}}``."""
    if not REVIEWS_FILE.exists():
        return {"review_interval_months": 12, "reviews": {}}
    return json.loads(REVIEWS_FILE.read_text(encoding="utf-8"))


def load_machine_checks() -> dict:
    """``{"sources": {source id: {last_ok, last_status}}}``."""
    if not MACHINE_CHECKS_FILE.exists():
        return {"sources": {}}
    return json.loads(MACHINE_CHECKS_FILE.read_text(encoding="utf-8"))


def _add_months(moment: datetime, months: int) -> datetime:
    index = moment.month - 1 + months
    year, month = moment.year + index // 12, index % 12 + 1
    day = min(moment.day, calendar.monthrange(year, month)[1])
    return moment.replace(year=year, month=month, day=day)


def review_fingerprint(concept: str) -> str | None:
    """A hash of what a reviewer vouched for in ``concept``, or ``None``.

    A review is of the concept as it read that day. ``okf_review.py --confirm``
    stores this value, and a review whose stored value no longer matches does
    not count: the concept goes back to waiting. It covers the claims, not the
    dates or the title: for a source, its description, licence and the terms
    read from it, attribution line, home page and whether it needs a key; for
    the glossary, its rendered definitions; for a hand-written page, its body.
    The licensing matrix has none: it is a table of every source's licence, so
    it would lapse each time a source is added, and the source reviews already
    cover its rows.
    """
    if concept == "licensing/matrix.md":
        return None
    if concept.startswith("sources/"):
        source_id = Path(concept).stem
        if source_id in REGISTRY:
            info = REGISTRY[source_id].info
            terms = licensing.classify(info.license)
            claims: object = [
                info.description, info.license, terms.commercial_use,
                terms.attribution_required, terms.share_alike, info.attribution,
                info.homepage, info.requires_api_key,
            ]
        elif source_id in UNREGISTERED:
            facts = _unregistered_facts(source_id)
            claims = sorted((k, str(v)) for k, v in facts.items() if k not in ("class", "name"))
        else:
            return None
        text = json.dumps(claims, ensure_ascii=False, default=str)
    elif concept == "glossary.md":
        text = glossary.render_markdown(cite=True, heading_level=2)
    else:
        path = OKF_ROOT / concept
        if not path.exists():
            return None
        _, text = okf.parse_concept(path.read_text(encoding="utf-8"))
    return hashlib.sha256(" ".join(text.split()).encode("utf-8")).hexdigest()[:16]


def review_stands(concept: str, review: dict) -> bool:
    """Whether a recorded review is still of the concept as it reads now."""
    stored = review.get("fingerprint")
    return not stored or review_fingerprint(concept) in (None, stored)


def trust_fields(concept: str) -> dict:
    """The ``verified`` / ``stale_after`` a concept has earned, or ``{}``.

    ``concept`` is the bundle-relative path (``sources/gleif.md``).
    """
    events: list[dict] = []
    fields: dict = {}
    reviews = load_reviews()
    review = reviews["reviews"].get(concept)
    # A review of a concept that has changed since no longer vouches for it.
    if review and review_stands(concept, review):
        at = okf.as_datetime(review["at"])
        if at is None or not str(review.get("by", "")).startswith("human:"):
            raise ValueError(f"{REVIEWS_FILE.name}: bad review record for {concept}")
        events.append({"by": review["by"], "at": _stamp(at)})
        # A review vouches for the concept for one interval, from a stored
        # date — never from today, which would move on every run.
        fields["stale_after"] = _stamp(_add_months(at, int(reviews["review_interval_months"])))
    if concept.startswith("sources/"):
        check = load_machine_checks()["sources"].get(Path(concept).stem)
        # A source the last sweep could not read is not confirmed, whatever an
        # earlier sweep found.
        if check and check.get("last_ok") and check.get("last_status") != "fail":
            at = okf.as_datetime(check["last_ok"])
            if at is not None:
                events.append({"by": SWEEP, "at": _stamp(at)})
    if events:
        fields = {"verified": events, **fields}
    return fields


def _with_trust(fields: dict, concept: str) -> dict:
    """``fields`` with the earned trust keys placed after ``generated``."""
    out: dict = {}
    for key, value in fields.items():
        if key in ("verified", "stale_after"):
            continue
        out[key] = value
        if key == "generated":
            out.update(trust_fields(concept))
    return out


def _restamp_hand_written(path: Path) -> str:
    """A hand-written concept with its trust keys set from the records.

    Nothing else in the file is the generator's: the body is returned as it
    is, and the other frontmatter keys in the order they were written.
    """
    text = path.read_text(encoding="utf-8")
    meta, _ = okf.parse_concept(text)
    raw, _ = okf.split_frontmatter(text)
    body = text[text.index(raw) + len(raw) :].split("---", 1)[1].lstrip("\n")
    return _frontmatter(_with_trust(_plain(meta), path.relative_to(OKF_ROOT).as_posix())) + "\n\n" + body


def _plain(value):
    """Parsed YAML back into what ``_frontmatter`` writes: datetimes unquoted."""
    if isinstance(value, datetime):
        return _stamp(value)
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return value


def hand_written_concepts() -> list[Path]:
    generated = set(_expected_auto_concepts())
    return [
        f
        for f in sorted(OKF_ROOT.rglob("*.md"))
        if f.name not in okf.RESERVED and f not in generated
    ]


# Bundle titles (Stephen, 16 Dec 2026). A concept's title is the source's name
# as the site shows it, except where that name leaves an acronym unexplained:
# an importer may index the title alone, so the bundle spells it out. This
# changes nothing on the site, which keeps ``SourceInfo.name``. Pattern:
# "ACRONYM — full name (country)". Leave a source out rather than guess an
# expansion. ``tests/test_okf.py`` fails a key that is not a known source.

OKF_TITLES: dict[str, str] = {
    "abr_australia": "Australian Business Register (Australian Business Number Lookup)",
    "ares": "ARES — Administrative Register of Economic Subjects (Czechia)",
    "asic_companies": "ASIC — Australian Securities and Investments Commission company register",
    "asp_moldova": "ASP — Public Services Agency, State Register of Legal Entities (Moldova)",
    "bg_ppa": "CAIS EOP — Centralised Automated Information System for Electronic Public Procurement (Bulgaria)",
    "bods_gleif": "Open Ownership — GLEIF data as Beneficial Ownership Data Standard (BODS) bulk files",
    "bods_uk_psc": "Open Ownership — UK Persons with Significant Control as Beneficial Ownership Data Standard (BODS) bulk files",
    "cac_nigeria": "Nigeria CAC — Corporate Affairs Commission, Persons with Significant Control register",
    "cnpj_brazil": "Receita Federal — Cadastro Nacional da Pessoa Jurídica (CNPJ), Brazil",
    "corporations_canada": "Corporations Canada — federal register (Innovation, Science and Economic Development Canada)",
    "cvr_denmark": "CVR — Det Centrale Virksomhedsregister (Danish Central Business Register)",
    "cyprus_drcor": "Cyprus DRCOR — Department of Registrar of Companies and Intellectual Property",
    "dart_korea": "Open DART — Data Analysis, Retrieval and Transfer System, Korean disclosure filings (Financial Supervisory Service)",
    "dgcp_dominican": "DGCP — Dirección General de Contrataciones Públicas (Dominican Republic public procurement)",
    "eiti_assessment": "EITI Company Assessment (Extractive Industries Transparency Initiative)",
    "eiti_bo": "EITI countries — national beneficial ownership registers (Extractive Industries Transparency Initiative)",
    "eiti_soe": "EITI State-Owned Enterprises Database (Extractive Industries Transparency Initiative)",
    "eiti_zambia": "Zambia EITI data portal (Extractive Industries Transparency Initiative)",
    "estma": "ESTMA — Extractive Sector Transparency Measures Act payments to governments (Canada)",
    "gcis_taiwan": "Taiwan company register (Ministry of Economic Affairs, GCIS open data)",
    "gleif": "GLEIF — Global Legal Entity Identifier Foundation",
    "hatvp_lobbying": "HATVP — Haute Autorité pour la transparence de la vie publique, register of interest representatives (France)",
    "audiencias_argentina": "Registro Único de Audiencias de Gestión de Intereses — Argentina's register of meetings to influence decisions",
    "grants_canada": "Grants and Contributions — the Government of Canada's proactive disclosure of federal grants and contributions",
    "fintrac_msb": "FINTRAC — the Financial Transactions and Reports Analysis Centre of Canada's registry of money services businesses",
    "inpi": "INPI — Institut national de la propriété industrielle, Registre National des Entreprises (France)",
    "kimdis_greece": "ΚΗΜΔΗΣ — Central Electronic Registry of Public Contracts (Greece)",
    "nrgi_noc": "Natural Resource Governance Institute (NRGI) National Oil Company Database",
    "nz_companies": "New Zealand Companies Register and New Zealand Business Number (NZBN)",
    "oece_rnp": "OECE — Organismo Especializado para las Contrataciones Públicas Eficientes, Registro Nacional de Proveedores (Peru)",
    "registro_sociedades_argentina": "Argentina — Registro Nacional de Sociedades and Inspección General de Justicia (IGJ)",
    "rpo_slovakia": "RPO — Register of Legal Entities, Entrepreneurs and Public Authorities (Slovakia)",
    "rpvs_slovakia": "RPVS — Register of Public Sector Partners (Slovakia)",
    "rues_colombia": "Colombia RUES — Registro Único Empresarial y Social, chambers of commerce (Confecámaras)",
    "ruz_slovakia": "RÚZ — Register of Financial Statements (Slovakia)",
    "seao_quebec": "SEAO — Système électronique d'appel d'offres, Québec public contracts",
    "sec_edgar": "SEC EDGAR — US Securities and Exchange Commission filings (Schedule 13D/13G)",
    "si_prs": "AJPES — Agency for Public Legal Records and Related Services, Slovenian Business Register (PRS)",
    "sii_chile": "SII — Servicio de Impuestos Internos company lists and Registro de Empresas y Sociedades (Chile)",
    "sirene": "Sirene — INSEE (Institut national de la statistique et des études économiques) register of legal units (France), with the Répertoire National des Associations (RNA)",
}


def okf_title(source_id: str, name: str) -> str:
    """The concept's title: the longer bundle title where one is set."""
    return OKF_TITLES.get(source_id, name)


# --- sources a lookup does not reach ---------------------------------------------
#
# An adapter module that is deliberately not in the registry (the same list as
# ``_DELIBERATELY_UNREGISTERED`` in tests/test_sources.py; a test holds the two
# together). Each still gets a concept, so a reader of the bundle is not left
# to assume it is live: ``draft`` for one that works only where an operator
# has set it up, ``deprecated`` for one that can no longer be enabled.

UNREGISTERED: dict[str, dict] = {
    "bods_gleif": {
        "status": "draft",
        "class": "BODSGleifAdapter",
        "why": (
            "Not in the source registry: it reads Open Ownership's bulk BODS files "
            "for GLEIF from local Parquet files that an operator has to download "
            "first (`BODS_GLEIF_PARQUET_DIR`). No check queries it; GLEIF is read "
            "through the [GLEIF source](/sources/gleif.md)."
        ),
    },
    "bods_uk_psc": {
        "status": "draft",
        "class": "BODSUKPSCAdapter",
        "why": (
            "Not in the source registry: it reads Open Ownership's bulk BODS files "
            "for the UK PSC register from local Parquet files that an operator has "
            "to download first (`BODS_UK_PSC_PARQUET_DIR`). No check queries it; "
            "the PSC register is read through the "
            "[Companies House source](/sources/companies_house.md)."
        ),
    },
    "brightquery": {
        "status": "deprecated",
        "class": "BrightQueryAdapter",
        "name": "BrightQuery (OpenData.org)",
        "homepage": "https://opendata.org/",
        "license": "ODC-By",
        "description": (
            "Open US company and executive data from BrightQuery, published on "
            "opendata.org."
        ),
        "why": (
            "Retired: the adapter module is kept for history, but the setting that "
            "pointed it at its data no longer exists, so it cannot be enabled. No "
            "check queries it."
        ),
    },
}


def _unregistered_facts(source_id: str) -> dict:
    """Name, homepage, licence and description of an unregistered adapter.

    Read from the adapter where it can still be built; a retired one states
    them in ``UNREGISTERED``.
    """
    spec = UNREGISTERED[source_id]
    if "name" in spec:
        return spec
    module = importlib.import_module(f"opencheck.sources.{source_id}")
    info = getattr(module, spec["class"])().info
    return {
        **spec,
        "name": info.name,
        "homepage": info.homepage,
        "license": info.license,
        "description": info.description,
    }


def _unregistered_concept(source_id: str) -> str:
    facts = _unregistered_facts(source_id)
    terms = licensing.classify(facts["license"])
    concept_path = OKF_ROOT / "sources" / f"{source_id}.md"
    adapter_path = f"backend/opencheck/sources/{source_id}.py"
    changed = _last_changed(concept_path, adapter_path)
    adapter_source = {
        "id": "adapter",
        "resource": f"{REPO_URL}/blob/main/{adapter_path}",
        "title": f"OpenCheck {source_id} adapter",
        "author": OPENCHECK,
    }
    if changed:
        adapter_source["last_modified"] = changed
    sources = [
        {"id": "register", "resource": facts["homepage"], "title": facts["name"]},
        adapter_source,
    ]
    fields = {
        "type": "Data Source",
        "title": okf_title(source_id, facts["name"]),
        "description": facts["description"],
        "resource": facts["homepage"],
        "tags": ["not-queried", facts["license"], f"commercial-{terms.commercial_use}"],
        "status": facts["status"],
        "generated": _generated(changed),
        "sources": sources,
        "source_id": source_id,
        "license": facts["license"],
        "registered": False,
    }
    lead = facts["description"].rstrip(". ")
    body = f"""# Overview

{lead}.[^register]

# Status

**{facts["status"].capitalize()}.** {facts["why"]}[^adapter]

# Licensing

- **Licence:** `{facts["license"]}` — {terms.name}
- **Commercial use:** {terms.commercial_use} · **Attribution:** {"required" if terms.attribution_required else "not required"} · **Share-alike:** {"yes" if terms.share_alike else "no"}

{_footnotes(sources)}
"""
    return _doc(_with_trust(fields, f"sources/{source_id}.md"), body)


# --- per-source concept -------------------------------------------------------


def _source_concept(adapter) -> str:
    info = adapter.info
    terms = licensing.classify(info.license)
    kinds = [k.value for k in info.supports]
    register_kind = (
        "Official national company / beneficial ownership register"
        if info.is_national_register
        else "Aggregator, cross-border database or ESG source"
    )
    tags = [
        info.category,
        "national-register" if info.is_national_register else "aggregator",
        info.license,
        f"commercial-{terms.commercial_use}",
    ]

    # What this concept was read from (OKF §5.1). Each claim in the body cites
    # one of these by id, so a reader can tell the register's own page from
    # OpenCheck's reading of it.
    concept_path = OKF_ROOT / "sources" / f"{info.id}.md"
    adapter_path = _adapter_path(adapter)
    changed = _last_changed(concept_path, adapter_path) if adapter_path else None
    sources: list[dict] = []
    if info.homepage:
        sources.append({"id": "register", "resource": info.homepage, "title": info.name})
    if adapter_path:
        entry = {
            "id": "adapter",
            "resource": f"{REPO_URL}/blob/main/{adapter_path}",
            "title": f"OpenCheck {info.id} adapter",
            "author": OPENCHECK,
        }
        if changed:
            entry["last_modified"] = changed
        sources.append(entry)
    if terms.url:
        sources.append({"id": "licence", "resource": terms.url, "title": terms.name})
    sources.append(
        {
            "id": "licence-matrix",
            "resource": MATRIX_LINK,
            "title": "OpenCheck licensing compatibility matrix",
        }
    )
    cited = {s["id"] for s in sources}

    def cite(source_id: str) -> str:
        return f"[^{source_id}]" if source_id in cited else ""

    fields = {
        "type": "Data Source",
        "title": okf_title(info.id, info.name),
        "description": info.description or f"{info.name} data source.",
        "resource": info.homepage,
        "tags": tags,
        "status": "stable",
        "generated": _generated(changed),
        "sources": sources,
        "source_id": info.id,
        "license": info.license,
        "commercial_use": terms.commercial_use,
        "category": info.category,
        "national_register": info.is_national_register,
    }

    lookup_keys = adapter.lookup_keys()
    raw_note = (
        "\n\n> **Raw data:** OpenCheck does not redistribute this source's raw "
        "records (licence permits derived output only). Only the mapped BODS "
        "statements are served; the raw payload is redacted from API responses "
        "and exports."
        if not getattr(adapter, "republish_raw", True)
        else ""
    )

    lead = (info.description or info.name).rstrip(". ")
    body = f"""# Overview

{lead}. {register_kind}.{cite("register")}

- **Source id:** `{info.id}`
- **Category:** {info.category} ({"customer due diligence / compliance" if info.category == "cdd" else "environmental, social & governance"})
- **Search kinds:** {", ".join(kinds) or "—"}
- **Requires API key:** {"yes" if info.requires_api_key else "no"}
- **National register:** {"yes" if info.is_national_register else "no"}
{f"- **Lookup keys (LEI-anchored dispatch):** {', '.join(f'`{k}`' for k in lookup_keys)}" if lookup_keys else ""}

# Licensing

- **Licence:** `{info.license}` — {terms.name}{cite("licence")}
- **Commercial use:** {terms.commercial_use} · **Attribution:** {"required" if terms.attribution_required else "not required"} · **Share-alike:** {"yes" if terms.share_alike else "no"}
- **Attribution line:** {info.attribution}
- {terms.summary}

See the [licensing compatibility matrix]({MATRIX_LINK}) for how this licence combines with others at export time.{cite("licence-matrix")}{raw_note}

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4]({BODS_LINK})
statements by OpenCheck's mapper (`opencheck.bods.map_{info.id}`).{cite("adapter")} Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

{_footnotes(sources)}
"""
    return _doc(_with_trust(fields, f"sources/{info.id}.md"), body)


def _sources_index() -> str:
    nat, agg, esg = [], [], []
    for sid in sorted(REGISTRY):
        info = REGISTRY[sid].info
        line = f"* [{okf_title(sid, info.name)}](/sources/{sid}.md) - {info.description or info.name}"
        if info.category == "esg":
            esg.append(line)
        elif info.is_national_register:
            nat.append(line)
        else:
            agg.append(line)
    return (
        "# National company / beneficial ownership registers\n\n"
        + "\n".join(nat)
        + "\n\n# Aggregators & cross-border databases\n\n"
        + "\n".join(agg)
        + "\n\n# ESG / climate sources\n\n"
        + "\n".join(esg)
        + "\n\n# Not queried by a check\n\n"
        + "\n".join(
            f"* [{okf_title(sid, facts['name'])}](/sources/{sid}.md) - {facts['status'].capitalize()}: "
            f"{facts['description']}"
            for sid, facts in ((sid, _unregistered_facts(sid)) for sid in sorted(UNREGISTERED))
        )
        + "\n"
    )


def _licensing_matrix() -> str:
    matrix = licensing.full_matrix()
    rows = []
    for s in matrix["sources"]:
        t = s["terms"]
        rows.append(
            f"| {s['name']} (`{s['source_id']}`) | `{t['license']}` | {t['commercial_use']} "
            f"| {'yes' if t['attribution_required'] else 'no'} | {'yes' if t['share_alike'] else 'no'} |"
        )
    concept_path = OKF_ROOT / "licensing" / "matrix.md"
    module = "backend/opencheck/licensing.py"
    module_changed = _git_last_changed(module)
    sources: list[dict] = [
        {
            "id": "licensing-module",
            "resource": f"{REPO_URL}/blob/main/{module}",
            "title": "OpenCheck licence classification (opencheck.licensing)",
            "author": OPENCHECK,
        },
        {
            "id": "attributions",
            "resource": f"{REPO_URL}/blob/main/ATTRIBUTIONS.md",
            "title": "OpenCheck source attributions",
            "author": OPENCHECK,
        },
    ]
    if module_changed:
        sources[0]["last_modified"] = module_changed
    fields = {
        "type": "Reference",
        "title": "Licensing compatibility matrix",
        "description": (
            "Per-source licence terms (commercial use, attribution, share-alike) "
            "for combining OpenCheck data in exports. Most-restrictive licence wins."
        ),
        "resource": "/license-matrix",
        "tags": ["licensing", "export", "compliance"],
        "status": "stable",
        # The matrix changes when the licence rules do or when a source is
        # added, removed or relicensed.
        "generated": _generated(_last_changed(concept_path, module, "backend/opencheck/sources")),
        "sources": sources,
    }
    body = (
        "# Source licence matrix\n\n"
        "Generated from the live registry. The OpenCheck `/license-matrix` API "
        "endpoint and the `LICENSES.md` in every export bundle carry the same data."
        "[^attributions]\n\n"
        "| Source | Licence | Commercial | Attribution | Share-alike |\n"
        "|---|---|---|---|---|\n"
        + "\n".join(rows)
        + "\n\n# How combined licensing is assessed\n\n"
        "When a result combines several sources, the **most restrictive** licence "
        "applies to the bundle: a single non-commercial source (e.g. OpenSanctions "
        "`CC-BY-NC-4.0`) makes the whole export non-commercial. OpenCheck computes "
        "this verdict at export time (`opencheck.licensing.assess`)."
        "[^licensing-module]\n\n"
        f"> {matrix['disclaimer']}\n\n" + _footnotes(sources) + "\n"
    )
    return _doc(_with_trust(fields, "licensing/matrix.md"), body)


def _licensing_index() -> str:
    return (
        "# Concepts\n\n"
        "* [Licensing compatibility matrix](/licensing/matrix.md) - per-source "
        "licence terms and how they combine in exports.\n"
    )


# --- the glossary -------------------------------------------------------------

GLOSSARY_JSON = REPO_ROOT / "frontend" / "src" / "lib" / "glossary.json"

#: The files a definition is read from: the glossary itself and the two
#: modules whose own text it quotes.
_GLOSSARY_INPUTS = (
    "backend/opencheck/glossary.py",
    "backend/opencheck/integrated_ownership.py",
    "backend/opencheck/disclosure.py",
)


def _glossary_concept() -> str:
    """``okf/glossary.md``, from ``opencheck.glossary``.

    One concept, not one per term (Stephen, 16 Dec 2026). Every definition
    cites the authority it rests on by footnote. Like every concept, it
    carries ``verified`` only while the review record holds a review of it.
    """
    concept_path = OKF_ROOT / "glossary.md"
    sources: list[dict] = []
    for a in glossary.used_authorities():
        entry = {"id": a.id, "resource": a.url, "title": a.title, "author": a.author}
        if a.author == OPENCHECK:
            changed = _git_last_changed(a.url.removeprefix(f"{REPO_URL}/blob/main/"))
            if changed:
                entry["last_modified"] = changed
        sources.append(entry)
    fields = {
        "type": "Reference",
        "title": glossary.TITLE,
        "description": glossary.DESCRIPTION,
        "resource": glossary.SITE_PATH,
        "tags": ["glossary", "terminology", "beneficial-ownership", "risk-signals"],
        "status": "stable",
        "generated": _generated(_last_changed(concept_path, *_GLOSSARY_INPUTS)),
        "sources": sources,
    }
    body = (
        "# Terms\n\n"
        "Generated from `opencheck.glossary`, where each definition is written once. "
        "The same text is the page at https://opencheck.world/glossary, and a term's "
        "anchor there is its id here.\n\n"
        + glossary.render_markdown(cite=True, heading_level=2)
        + "\n"
        + _footnotes(sources)
        + "\n"
    )
    return _doc(_with_trust(fields, "glossary.md"), body)


def _glossary_json() -> str:
    return json.dumps(glossary.as_json(), ensure_ascii=False, indent=2) + "\n"


def _expected_auto_concepts() -> dict[Path, str]:
    """The auto-generated files (path -> content) derived from the code."""
    exp: dict[Path, str] = {}
    exp[OKF_ROOT / "glossary.md"] = _glossary_concept()
    exp[GLOSSARY_JSON] = _glossary_json()
    for sid in sorted(REGISTRY):
        exp[OKF_ROOT / "sources" / f"{sid}.md"] = _source_concept(REGISTRY[sid])
    for sid in sorted(UNREGISTERED):
        exp[OKF_ROOT / "sources" / f"{sid}.md"] = _unregistered_concept(sid)
    exp[OKF_ROOT / "sources" / "index.md"] = _sources_index()
    exp[OKF_ROOT / "licensing" / "matrix.md"] = _licensing_matrix()
    exp[OKF_ROOT / "licensing" / "index.md"] = _licensing_index()
    return exp


def generate() -> list[Path]:
    (OKF_ROOT / "sources").mkdir(parents=True, exist_ok=True)
    (OKF_ROOT / "licensing").mkdir(parents=True, exist_ok=True)
    expected = _expected_auto_concepts()
    for path, content in expected.items():
        path.write_text(content, encoding="utf-8")
    # The hand-written concepts keep their words; only the trust keys a review
    # has earned them are written.
    for path in hand_written_concepts():
        path.write_text(_restamp_hand_written(path), encoding="utf-8")
    return list(expected)


_VOLATILE = ("at:", "last_modified:")


def _norm(text: str) -> str:
    """Drop the dated lines, so a date-only difference is not flagged as drift.

    The dates are read from git history, which CI's shallow checkout does not
    have; what the drift check guards is everything else.
    """
    return "\n".join(
        ln for ln in text.splitlines() if not ln.strip().startswith(_VOLATILE)
    )


def stale_concepts() -> list[Path]:
    """Auto-generated concepts whose committed content differs from the registry."""
    stale: list[Path] = []
    for path, content in _expected_auto_concepts().items():
        current = path.read_text(encoding="utf-8") if path.exists() else ""
        if _norm(current) != _norm(content):
            stale.append(path)
    for path in hand_written_concepts():
        if _norm(path.read_text(encoding="utf-8")) != _norm(_restamp_hand_written(path)):
            stale.append(path)
    return stale


# --- conformance check (OKF v0.2 §11, and the producer's SHOULDs of §5) ---------


def bundle_issues(root: Path = OKF_ROOT) -> tuple[int, list[str]]:
    """``(concepts checked, issues)`` for the bundle at ``root``."""
    issues: list[str] = []
    concepts = 0
    for f in sorted(root.rglob("*.md")):
        rel = f.relative_to(root)
        text = f.read_text(encoding="utf-8")
        if f.name == "index.md":
            found = okf.index_issues(text, is_root=f.parent == root)
        elif f.name == "log.md":
            found = okf.log_issues(text)
        else:
            concepts += 1
            try:
                meta, body = okf.parse_concept(text)
            except okf.FrontmatterError as exc:
                found = [str(exc)]
            else:
                found = okf.concept_issues(meta, body)
        issues.extend(f"{rel}: {issue}" for issue in found)
    return concepts, issues


def stale_after_passed(root: Path = OKF_ROOT) -> list[Path]:
    """Concepts whose ``stale_after`` has passed. Reported, never a failure:
    a date going by must not break a build that changed nothing."""
    passed = []
    for f in sorted(root.rglob("*.md")):
        if f.name in okf.RESERVED:
            continue
        try:
            meta, _ = okf.parse_concept(f.read_text(encoding="utf-8"))
        except okf.FrontmatterError:
            continue
        if okf.is_stale(meta):
            passed.append(f)
    return passed


def check() -> int:
    if not OKF_ROOT.is_dir() or not any(OKF_ROOT.rglob("*.md")):
        print(f"No OKF bundle found at {OKF_ROOT}")
        return 1
    concepts, issues = bundle_issues()
    for issue in issues:
        print("  ✗", issue)
    print(
        f"OKF v{okf.OKF_VERSION} conformance: {concepts} concept docs checked, "
        f"{len(issues)} issue(s)."
    )
    for path in stale_after_passed():
        print(f"  ! past its stale_after date (review it): {path.relative_to(OKF_ROOT)}")
    return 1 if issues else 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--check",
        action="store_true",
        help="validate OKF conformance and that generated concepts match the registry",
    )
    args = ap.parse_args()
    if args.check:
        rc = check()
        stale = stale_concepts()
        if stale:
            print(
                f"STALE: {len(stale)} generated OKF concept(s) differ from the live "
                "registry — run `python backend/scripts/generate_okf.py`:"
            )
            for p in stale:
                print("  ✗", p.relative_to(REPO_ROOT))
            rc = 1
        else:
            print("OKF generated concepts are in sync with the registry.")
        return rc
    written = generate()
    print(f"Wrote {len(written)} generated OKF concepts under {OKF_ROOT}.")
    return check()


if __name__ == "__main__":
    raise SystemExit(main())
