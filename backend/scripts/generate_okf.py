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
        "title": info.name,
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
    return _doc(fields, body)


def _sources_index() -> str:
    nat, agg, esg = [], [], []
    for sid in sorted(REGISTRY):
        info = REGISTRY[sid].info
        line = f"* [{info.name}](/sources/{sid}.md) - {info.description or info.name}"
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
    return _doc(fields, body)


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
    cites the authority it rests on by footnote. It carries no ``verified``:
    a definition gains it when Stephen's review of it is recorded.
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
    return _doc(fields, body)


def _glossary_json() -> str:
    return json.dumps(glossary.as_json(), ensure_ascii=False, indent=2) + "\n"


def _expected_auto_concepts() -> dict[Path, str]:
    """The auto-generated files (path -> content) derived from the code."""
    exp: dict[Path, str] = {}
    exp[OKF_ROOT / "glossary.md"] = _glossary_concept()
    exp[GLOSSARY_JSON] = _glossary_json()
    for sid in sorted(REGISTRY):
        exp[OKF_ROOT / "sources" / f"{sid}.md"] = _source_concept(REGISTRY[sid])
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
