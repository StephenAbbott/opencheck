#!/usr/bin/env python3
"""Write a new source: an adapter, its schema, its BODS mapper, its hit
builder, its test, and the registration lines that wire it in.

For a data provider adding its own API to its own instance
(``docs/adding-a-source.md``). The files it writes work as they stand
against an example API, so the new source's tests pass at once; you then
replace the example API with yours, part by part, and keep them passing.

Run from ``backend/``::

    uv run python scripts/new_source.py acme_data \\
        --name "Acme Company Data" --key-env ACME_DATA_API_KEY

    # keyed on one country's register numbers instead of the LEI:
    uv run python scripts/new_source.py acme_gb --name "Acme GB" \\
        --lookup gb_coh --country GB

``--dry-run`` prints what would be written and changed, and writes nothing.
It refuses an id that is taken and changes nothing when any step would fail.

Standard library only, so it runs with plain ``python3`` too.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent
TEMPLATES = HERE / "source_template"
DEFAULT_ROOT = HERE.parent.parent  # the repository

#: A fictional company the example fixture describes. Its LEI is valid
#: (ISO 17442 check digits) and names no real company.
FIXTURE_LEI = "984500EXAMPLE0ACME07"
FIXTURE_NUMBER = "00000001"

_ID_RE = re.compile(r"^[a-z][a-z0-9]*(_[a-z0-9]+)*$")
_ENV_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")


class ScaffoldError(Exception):
    """Something the scaffold will not do; nothing has been written."""


@dataclass(frozen=True)
class Spec:
    source_id: str
    name: str
    key_env: str
    lookup: str  # a derived key: "lei", or a register number key
    country: str  # ISO 3166-1 alpha-2, "" for none
    ra_codes: tuple[str, ...]
    official_register: bool
    api_base: str
    homepage: str
    license: str

    @property
    def stem(self) -> str:
        return "".join(part.capitalize() for part in self.source_id.split("_"))

    @property
    def adapter_class(self) -> str:
        return f"{self.stem}Adapter"

    @property
    def schema_class(self) -> str:
        return f"{self.stem}Bundle"

    @property
    def key_field(self) -> str:
        return self.key_env.lower()

    @property
    def lei_keyed(self) -> bool:
        return self.lookup == "lei"


# --- what the templates become -----------------------------------------------


def _lookup_wiring(spec: Spec) -> str:
    if spec.ra_codes:
        codes = ", ".join(f'"{c}"' for c in spec.ra_codes)
        return (
            "    #: GLEIF registration authorities whose numbers this source reads:\n"
            "    #: a lookup whose LEI is filed under one of them stores the\n"
            f"    #: number under ``{spec.lookup}`` and calls ``fetch`` with it.\n"
            "    lookup_derivers = (\n"
            f'        LookupDeriver(frozenset({{{codes}}}), "{spec.lookup}", normalise_number),\n'
            "    )\n"
            "    lookup_pass_legal_name = True"
        )
    if spec.lei_keyed:
        comment = (
            "    #: Every lookup carries its LEI under ``lei``, so this source is\n"
            "    #: asked on every lookup, with the LEI as ``hit_id``."
        )
    else:
        comment = (
            f"    #: Asked when the lookup derived ``{spec.lookup}`` (another\n"
            "    #: source's register number), with that number as ``hit_id``.\n"
            "    #: That source declares the derivation: switch it off and this\n"
            "    #: one is no longer asked."
        )
    return (
        f"{comment}\n"
        f'    lookup_dispatch_keys = ("{spec.lookup}",)\n'
        "    lookup_pass_legal_name = True"
    )


def _lookup_sentence(spec: Spec) -> str:
    if spec.ra_codes:
        return (
            "a lookup whose LEI is filed under "
            + ", ".join(spec.ra_codes)
            + f" reads the number GLEIF holds, stores it as ``{spec.lookup}``\n"
            "and calls ``fetch`` with it."
        )
    if spec.lei_keyed:
        return "every lookup calls ``fetch`` with its LEI."
    return f"every lookup that derived ``{spec.lookup}`` calls ``fetch``\nwith that number."


def replacements(spec: Spec) -> dict[str, str]:
    fixture_key = FIXTURE_LEI if spec.lei_keyed else FIXTURE_NUMBER
    return {
        "__ID__": spec.source_id,
        "__UPPER_ID__": spec.source_id.upper(),
        "__CLASS_STEM__": spec.stem,
        "__CLASS__": spec.adapter_class,
        "__SCHEMA__": spec.schema_class,
        "__NAME__": spec.name,
        "__KEY_ENV__": spec.key_env,
        "__KEY_FIELD__": spec.key_field,
        "__LOOKUP_KEY__": spec.lookup,
        "__LOOKUP_PARAM__": "lei" if spec.lei_keyed else "registration_number",
        "__LOOKUP_COUNTRY__": "" if spec.lei_keyed else spec.country,
        "__LOOKUP_WIRING__": _lookup_wiring(spec),
        "__LOOKUP_SENTENCE__": _lookup_sentence(spec),
        "__API_BASE__": spec.api_base,
        "__HOMEPAGE__": spec.homepage,
        "__DESCRIPTION__": f"Company records and shareholders from {spec.name}.",
        "__LICENSE__": spec.license,
        "__ATTRIBUTION__": f"Contains data from {spec.name}.",
        "__IS_REGISTER__": "True" if spec.official_register else "False",
        "__COUNTRY_VALUE__": f'"{spec.country}"' if spec.country else "None",
        "__FIXTURE_KEY__": fixture_key,
        "__FIXTURE_LEI__": FIXTURE_LEI,
    }


def render(template: str, spec: Spec) -> str:
    text = (TEMPLATES / template).read_text(encoding="utf-8")
    # Longest placeholders first, so ``__CLASS_STEM__`` is not read as
    # ``__CLASS__`` followed by ``STEM__``.
    for key, value in sorted(replacements(spec).items(), key=lambda kv: -len(kv[0])):
        text = text.replace(key, value)
    leftover = re.findall(r"__[A-Z][A-Z_]*__", text)
    if leftover:
        raise ScaffoldError(f"{template}: unfilled placeholders {sorted(set(leftover))}")
    return text


# --- the new files -------------------------------------------------------------


def new_files(spec: Spec) -> dict[str, str]:
    """Repository path → content of every file the scaffold creates."""
    sid = spec.source_id
    fixture = json.loads(render("fixture.json.tmpl", spec))
    if not spec.lei_keyed and spec.country:
        fixture["data"][0]["country"] = spec.country
    return {
        f"backend/opencheck/sources/{sid}.py": render("adapter.py.tmpl", spec),
        f"backend/opencheck/sources/schemas/{sid}.py": render("schema.py.tmpl", spec),
        f"backend/opencheck/bods/mappers/{sid}.py": render("mapper.py.tmpl", spec),
        f"backend/tests/test_{sid}.py": render("test.py.tmpl", spec),
        f"backend/tests/fixtures/{sid}/company.json": json.dumps(fixture, indent=2) + "\n",
    }


def mapper_names(spec: Spec) -> list[str]:
    """Every top-level name the mapper module defines: ``bods/mapper.py``
    re-exports them all (``tests/test_mapper_modules.py``)."""
    import ast

    tree = ast.parse(render("mapper.py.tmpl", spec))
    names: list[str] = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names.append(node.name)
        elif isinstance(node, ast.Assign):
            names += [t.id for t in node.targets if isinstance(t, ast.Name)]
    return sorted(names, key=lambda n: (n.startswith("_"), n.lower()))


# --- the registration lines ----------------------------------------------------


@dataclass(frozen=True)
class Insert:
    """Put ``text`` into ``path`` just before ``before`` (searched for from
    ``after`` when given), once; or just after it, with ``following``."""

    path: str
    text: str
    before: str
    after: str = ""
    following: bool = False

    def apply(self, content: str) -> str:
        start = 0
        if self.after:
            start = content.find(self.after)
            if start < 0:
                raise ScaffoldError(f"{self.path}: anchor not found: {self.after!r}")
            start += len(self.after)
        at = content.find(self.before, start)
        if at < 0:
            raise ScaffoldError(f"{self.path}: anchor not found: {self.before!r}")
        if self.following:
            at += len(self.before)
        return content[:at] + self.text + content[at:]


def inserts(spec: Spec) -> list[Insert]:
    sid, cls = spec.source_id, spec.adapter_class
    probe_key = FIXTURE_LEI if spec.lei_keyed else FIXTURE_NUMBER
    out = [
        Insert(
            "backend/opencheck/sources/__init__.py",
            f"from .{sid} import {cls}\n",
            "\nREGISTRY: dict[str, SourceAdapter] = {",
        ),
        Insert(
            "backend/opencheck/sources/__init__.py",
            f'    "{sid}": {cls}(),\n',
            "}\n",
            after="\nREGISTRY: dict[str, SourceAdapter] = {",
        ),
        Insert(
            "backend/opencheck/bods/__init__.py",
            f"    map_{sid},\n",
            ")\n",
            after="from .mapper import (",
        ),
        Insert(
            "backend/opencheck/bods/__init__.py",
            f'    "map_{sid}",\n',
            "]\n",
            after="__all__ = [",
        ),
        Insert(
            "backend/opencheck/bods/mapper.py",
            f"from .mappers.{sid} import (  # noqa: F401  (re-exported; scripts/new_source.py)\n"
            + "".join(f"    {name},\n" for name in mapper_names(spec))
            + ")\n",
            "\n)\n",
            after="\nfrom .mappers.us_ct import (",
            following=True,
        ),
        Insert(
            "backend/opencheck/bods/statements.py",
            f'    "{sid}": "{spec.name}",\n',
            "}\n",
            after="\nSOURCE_NAMES: dict[str, str] = {",
        ),
        Insert(
            "backend/opencheck/routers/hit_builders.py",
            render("hit_builder.py.tmpl", spec),
            "\n\n\n@dataclass(frozen=True)\nclass _RegistrySource:",
        ),
        Insert(
            "backend/opencheck/config.py",
            f"\n    # --- {spec.name} (scripts/new_source.py) ---\n"
            f'    {spec.key_field}: str | None = Field(default=None, alias="{spec.key_env}")\n',
            "\n@lru_cache\ndef get_settings",
        ),
        Insert(
            "backend/opencheck/credentials.py",
            "    Credential(\n"
            f'        "{spec.key_env}", ("{sid}",), "paid",\n'
            f'        "{spec.name} API key. Replace this sentence with how a reader "\n'
            '        "of docs/api-keys.md obtains one.",\n'
            f'        "{spec.homepage}",\n'
            "    ),\n",
            "    # --- Tests only ---",
        ),
        Insert(
            ".env.example",
            f"# {spec.name} API key (scripts/new_source.py). See docs/api-keys.md.\n"
            f"{spec.key_env}=\n\n",
            "# ---------------- Listings and securities ----------------",
        ),
        Insert(
            "backend/opencheck/sources/probes.py",
            f'    "{sid}": _p(\n'
            '        tier="live",\n'
            '        subject="Example Industries PLC",\n'
            f'        args=("{probe_key}",),\n'
            f'        requires_env=("{spec.key_env}",),\n'
            f'        bods_mapper="map_{sid}",\n'
            "        notes=(\n"
            '            "Written by scripts/new_source.py. Replace the subject and "\n'
            '            "args with a company your API is sure to hold."\n'
            "        ),\n"
            "    ),\n",
            "}\n",
            after="\nPROBES: dict[str, SourceProbe] = {",
        ),
    ]
    if not spec.country:
        # Placed in no country, so the field table must be told on purpose.
        out.append(
            Insert(
                "backend/opencheck/field_sources.py",
                f'        "{sid}",\n',
                "    }\n)\n",
                after="\nNOT_IN_TABLE: frozenset[str] = frozenset(",
            )
        )
    if spec.official_register:
        out.append(
            Insert(
                "backend/opencheck/bods/statements.py",
                f'    "{sid}",\n',
                "})\n",
                after="\nOFFICIAL_REGISTER_SOURCES: frozenset[str] = frozenset({",
            )
        )
    return out


_FALLBACK_COUNT = re.compile(r"(export const FALLBACK_SOURCE_COUNT = )(\d+);")
FRONTEND_INSTANCE = "frontend/src/lib/instance.ts"


def bump_fallback_count(content: str) -> str:
    """The homepage's first-paint source count, kept equal to the registry."""
    match = _FALLBACK_COUNT.search(content)
    if match is None:
        raise ScaffoldError(f"{FRONTEND_INSTANCE}: FALLBACK_SOURCE_COUNT not found")
    return _FALLBACK_COUNT.sub(lambda m: f"{m.group(1)}{int(m.group(2)) + 1};", content, 1)


# --- checks --------------------------------------------------------------------


def check_spec(spec: Spec, root: Path) -> None:
    if not _ID_RE.match(spec.source_id):
        raise ScaffoldError(
            f"{spec.source_id!r} is not a source id: lower-case letters, digits "
            "and single underscores, starting with a letter"
        )
    if spec.source_id in {"base", "schemas", "documents", "probes", "lineage"}:
        raise ScaffoldError(f"{spec.source_id!r} is a module name the package uses")
    if not spec.name or any(c in spec.name for c in '"\\\n'):
        raise ScaffoldError("--name must be one line with no quotes or backslashes")
    if not _ENV_RE.match(spec.key_env):
        raise ScaffoldError(f"{spec.key_env!r} is not an environment variable name")
    if spec.country and not re.fullmatch(r"[A-Z]{2}", spec.country):
        raise ScaffoldError("--country takes an ISO 3166-1 alpha-2 code, e.g. GB")
    if not spec.lei_keyed and not spec.country:
        raise ScaffoldError(
            "a source keyed on register numbers needs --country: the example "
            "API is asked for a number and the country it belongs to"
        )
    for code in spec.ra_codes:
        if not re.fullmatch(r"RA\d{6}", code):
            raise ScaffoldError(f"{code!r} is not a GLEIF registration authority code")
    if spec.ra_codes and spec.lei_keyed:
        raise ScaffoldError("--ra-codes needs --lookup naming the key to store the number under")
    sources = root / "backend/opencheck/sources"
    if (sources / f"{spec.source_id}.py").exists():
        raise ScaffoldError(f"sources/{spec.source_id}.py already exists")
    registry = (sources / "__init__.py").read_text(encoding="utf-8")
    if f'"{spec.source_id}":' in registry:
        raise ScaffoldError(f"{spec.source_id!r} is already in the registry")
    config = (root / "backend/opencheck/config.py").read_text(encoding="utf-8")
    if f'alias="{spec.key_env}"' in config:
        raise ScaffoldError(f"{spec.key_env} is already a setting")
    if not spec.lei_keyed and not spec.ra_codes:
        derived = _derived_keys(root)
        if spec.lookup not in derived:
            raise ScaffoldError(
                f"no source derives {spec.lookup!r}. Name one that does "
                f"({', '.join(sorted(derived)[:8])}, …), or give --ra-codes "
                "for a number no source reads yet"
            )
    elif spec.ra_codes and spec.lookup in _derived_keys(root):
        raise ScaffoldError(
            f"{spec.lookup!r} is already derived by another source: drop "
            "--ra-codes to reuse it, or choose a new key name"
        )


_DERIVED_RE = re.compile(r'LookupDeriver\([^)]*?"([a-z0-9_]+)"', re.S)
_DISPATCH_RE = re.compile(r'lookup_dispatch_keys\s*=\s*\(\s*"([a-z0-9_]+)"')


def _derived_keys(root: Path) -> set[str]:
    """Keys some adapter derives, read from the source (the scaffold does not
    import the package, so it runs without its dependencies)."""
    keys: set[str] = set()
    for path in (root / "backend/opencheck/sources").glob("*.py"):
        text = path.read_text(encoding="utf-8")
        keys.update(_DERIVED_RE.findall(text))
    # Derived in the lookup itself, not by an adapter.
    keys.update({"gb_coh", "us_ein", "zm_tpin"})
    return keys


# --- doing it ------------------------------------------------------------------


def plan(spec: Spec, root: Path) -> tuple[dict[str, str], dict[str, str]]:
    """(new files, changed files), path → content. Writes nothing."""
    check_spec(spec, root)
    created = new_files(spec)
    for path in created:
        if (root / path).exists():
            raise ScaffoldError(f"{path} already exists")
    changed: dict[str, str] = {}
    for insert in inserts(spec):
        current = changed.get(insert.path)
        if current is None:
            current = (root / insert.path).read_text(encoding="utf-8")
        changed[insert.path] = insert.apply(current)
    frontend = root / FRONTEND_INSTANCE
    if frontend.exists():
        changed[FRONTEND_INSTANCE] = bump_fallback_count(frontend.read_text(encoding="utf-8"))
    return created, changed


NEXT_STEPS = """\
Next, from backend/:

  uv run pytest -q tests/test_{sid}.py             # the new source's own tests
  uv run python scripts/generate_setup_docs.py       # docs/api-keys.md
  uv run python scripts/gen_lineage.py               # frontend/src/lib/lineage.json
  uv run python scripts/generate_field_sources_doc.py  # docs/sources-by-country.md
  uv run python scripts/generate_okf.py && uv run python scripts/generate_okf_viz.py
  uv run python scripts/generate_data_dictionary.py
  uv run pytest -q                                   # the whole suite

Then replace the example API with yours (docs/adding-a-source.md, "The three
parts you replace"), keeping tests/test_{sid}.py passing. Set {env} in your .env.
"""


def run(spec: Spec, root: Path, *, dry_run: bool, out=None) -> int:
    out = out or sys.stdout
    created, changed = plan(spec, root)
    verb = "Would write" if dry_run else "Wrote"
    for path in sorted(created):
        print(f"{verb} {path}", file=out)
    verb = "Would change" if dry_run else "Changed"
    for path in sorted(changed):
        print(f"{verb} {path}", file=out)
    if dry_run:
        return 0
    for path, content in {**created, **changed}.items():
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    print("", file=out)
    print(NEXT_STEPS.format(sid=spec.source_id, env=spec.key_env), file=out)
    return 0


def parse(argv: list[str] | None = None) -> tuple[Spec, Path, bool]:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("source_id", help="snake_case id, e.g. acme_data")
    parser.add_argument("--name", required=True, help='display name, e.g. "Acme Company Data"')
    parser.add_argument(
        "--key-env", help="the API key's environment variable (default <ID>_API_KEY)"
    )
    parser.add_argument(
        "--lookup",
        default="lei",
        help="the key a lookup calls fetch with: lei (default), or a register "
        "number key another source derives (gb_coh, ee_registry_code, …)",
    )
    parser.add_argument(
        "--country", default="", help="ISO 3166-1 alpha-2, for a one-country source"
    )
    parser.add_argument(
        "--ra-codes",
        default="",
        help="comma-separated GLEIF RA codes, to derive a new --lookup key from GLEIF's record",
    )
    parser.add_argument(
        "--official-register",
        action="store_true",
        help="the source is an official register (BODS source type officialRegister)",
    )
    parser.add_argument("--api-base", default="https://api.example.com/v1")
    parser.add_argument("--homepage", default="https://example.com/")
    parser.add_argument("--license", default="Proprietary")
    parser.add_argument("--root", type=Path, default=DEFAULT_ROOT, help=argparse.SUPPRESS)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    spec = Spec(
        source_id=args.source_id,
        name=args.name.strip(),
        key_env=args.key_env or f"{args.source_id.upper()}_API_KEY",
        lookup=args.lookup,
        country=args.country.upper(),
        ra_codes=tuple(c.strip().upper() for c in args.ra_codes.split(",") if c.strip()),
        official_register=args.official_register,
        api_base=args.api_base.rstrip("/"),
        homepage=args.homepage,
        license=args.license,
    )
    return spec, args.root, args.dry_run


#: The worked example committed under ``docs/examples/acme_data/``.
EXAMPLE_SPEC = Spec(
    source_id="acme_data",
    name="Acme Company Data",
    key_env="ACME_DATA_API_KEY",
    lookup="lei",
    country="",
    ra_codes=(),
    official_register=False,
    api_base="https://api.example.com/v1",
    homepage="https://example.com/",
    license="Proprietary",
)
EXAMPLE_DIR = "docs/examples/acme_data"


def example_files() -> dict[str, str]:
    """Path under ``EXAMPLE_DIR`` → content: the five new files, plus the
    hit builder the scaffold inserts into ``routers/hit_builders.py``."""
    files = {path.removeprefix("backend/"): text for path, text in new_files(EXAMPLE_SPEC).items()}
    files["opencheck/routers/hit_builders.py (excerpt)"] = render(
        "hit_builder.py.tmpl", EXAMPLE_SPEC
    )
    return {_example_name(k): v for k, v in files.items()}


def _example_name(path: str) -> str:
    if path.endswith(" (excerpt)"):
        return path.removesuffix(" (excerpt)").replace(".py", "_excerpt.py")
    return path


def write_example(root: Path) -> None:
    base = root / EXAMPLE_DIR
    for rel, text in example_files().items():
        target = base / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv == ["--write-example"]:
        write_example(DEFAULT_ROOT)
        print(f"wrote {EXAMPLE_DIR}/")
        return 0
    spec, root, dry_run = parse(argv)
    try:
        return run(spec, root, dry_run=dry_run)
    except ScaffoldError as exc:
        print(f"new_source: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
