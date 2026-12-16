#!/usr/bin/env python3
"""Record a person's review of concepts in the OKF bundle (``okf/``).

A concept reads as "human-reviewed" to whoever imports the bundle only when
``opencheck/data/okf_reviews.json`` holds a review of it. This script is the
only writer of that file. Nothing here decides that a concept is right: a
person reads it against its sources and then says so.

    # What is waiting, with what to check and where (Markdown):
    python backend/scripts/okf_review.py --pending

    # Record that concepts were read and are right, on the day they were read:
    python backend/scripts/okf_review.py --confirm sources/gleif.md sources/brreg.md \\
        --on 2026-12-20 --by human:StephenAbbott --note "licence page re-read"

    # Counts:
    python backend/scripts/okf_review.py --status

``--confirm`` then regenerates the bundle, so the concept carries
``verified`` and a ``stale_after`` one review interval later. A concept past
that date is listed by ``--pending`` again.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from opencheck import licensing, okf
from opencheck.sources import REGISTRY

_spec = importlib.util.spec_from_file_location(
    "generate_okf", Path(__file__).resolve().parent / "generate_okf.py"
)
assert _spec and _spec.loader
generate_okf = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(generate_okf)

OKF_ROOT = generate_okf.OKF_ROOT
REVIEWS_FILE = generate_okf.REVIEWS_FILE
CONCEPT_URL = f"{generate_okf.REPO_URL}/blob/main/okf/"


def concepts() -> list[str]:
    return [
        f.relative_to(OKF_ROOT).as_posix()
        for f in sorted(OKF_ROOT.rglob("*.md"))
        if f.name not in okf.RESERVED
    ]


def needs_review(concept: str, reviews: dict, now: datetime) -> str:
    """Why a concept is waiting (``""`` when it is not)."""
    review = reviews["reviews"].get(concept)
    if not review:
        return "never reviewed"
    if not generate_okf.review_stands(concept, review):
        return f"changed since the review of {str(review['at'])[:10]}"
    fields = generate_okf.trust_fields(concept)
    if okf.is_stale(fields, now):
        return f"review of {str(review['at'])[:10]} has expired"
    return ""


def what_to_check(concept: str) -> dict:
    """The claims a reviewer confirms for one concept, and where to check them."""
    meta, _ = okf.parse_concept((OKF_ROOT / concept).read_text(encoding="utf-8"))
    entry = {
        "concept": concept,
        "title": str(meta.get("title") or concept),
        "kind": "Hand-written",
        "status": okf.status_of(meta),
        "concept_url": CONCEPT_URL + concept,
        "source_url": "",
        "licence_url": "",
        "checks": ["Read the whole page: is every statement still true of OpenCheck today?"],
    }
    if concept == "licensing/matrix.md":
        entry["kind"] = "Licensing"
        entry["checks"] = [
            "The rule is right: the most restrictive licence among the sources decides the export.",
            "Spot-check five rows against each source's own page (the source reviews cover the rest).",
        ]
        return entry
    if not concept.startswith("sources/"):
        return entry
    source_id = Path(concept).stem
    entry["source_url"] = str(meta.get("resource") or "")
    terms = licensing.classify(str(meta.get("license")))
    entry["licence_url"] = terms.url or ""
    if source_id in generate_okf.UNREGISTERED:
        entry["kind"] = "Source (not queried)"
        entry["checks"] = [
            f"The status is right: {entry['status']}.",
            "The reason given under Status is true.",
            f"Licence `{meta.get('license')}` is what the source's own page states.",
        ]
        return entry
    info = REGISTRY[source_id].info
    entry["kind"] = "Source"
    entry["checks"] = [
        f"Description is accurate: {info.description}",
        f"Licence `{info.license}` ({terms.name}) is what the source's own terms page states today.",
        f"Commercial use: {terms.commercial_use}. Attribution: "
        f"{'required' if terms.attribution_required else 'not required'}. "
        f"Share-alike: {'yes' if terms.share_alike else 'no'}.",
        f"Attribution line is the wording the source asks for: {info.attribution}",
        f"API key required: {'yes' if info.requires_api_key else 'no'}.",
    ]
    return entry


def pending(now: datetime | None = None) -> list[dict]:
    now = now or datetime.now(timezone.utc)
    reviews = generate_okf.load_reviews()
    rows = []
    for concept in concepts():
        why = needs_review(concept, reviews, now)
        if why:
            rows.append({**what_to_check(concept), "why": why})
    return rows


def render(rows: list[dict]) -> str:
    out = [f"# OKF concepts waiting for review ({len(rows)})", ""]
    for row in rows:
        out.append(f"## {row['title']} (`{row['concept']}`)")
        out.append("")
        out.append(f"{row['kind']}, {row['why']}. [Concept]({row['concept_url']})")
        if row["source_url"]:
            out[-1] += f" · [source]({row['source_url']})"
        if row["licence_url"]:
            out[-1] += f" · [licence text]({row['licence_url']})"
        out.append("")
        out.extend(f"- [ ] {check}" for check in row["checks"])
        out.append("")
    return "\n".join(out)


def confirm(paths: list[str], *, on: str, by: str, note: str) -> None:
    if not by.startswith("human:"):
        raise SystemExit("--by must be a person, written human:<id>")
    day = date.fromisoformat(on)
    if day > datetime.now(timezone.utc).date():
        raise SystemExit("--on is in the future: record the day the concept was read")
    known = set(concepts())
    unknown = [p for p in paths if p not in known]
    if unknown:
        raise SystemExit(f"not a concept in okf/: {', '.join(unknown)}")
    reviews = generate_okf.load_reviews()
    for path in paths:
        record = {"by": by, "at": f"{day.isoformat()}T00:00:00Z"}
        fingerprint = generate_okf.review_fingerprint(path)
        if fingerprint:
            # What was vouched for: a later change to it ends the review.
            record["fingerprint"] = fingerprint
        if note:
            record["note"] = note
        reviews["reviews"][path] = record
    reviews["reviews"] = dict(sorted(reviews["reviews"].items()))
    REVIEWS_FILE.write_text(json.dumps(reviews, indent=1) + "\n", encoding="utf-8")
    generate_okf.generate()
    print(f"Recorded {len(paths)} review(s) by {by} on {day.isoformat()} and regenerated okf/.")
    print("Now run: python3 backend/scripts/generate_okf_viz.py")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--pending", action="store_true", help="print the checklist of concepts waiting")
    mode.add_argument("--json", action="store_true", help="the same, as JSON")
    mode.add_argument("--status", action="store_true", help="print counts")
    mode.add_argument("--confirm", nargs="+", metavar="CONCEPT", help="record a review")
    ap.add_argument("--on", help="the day the concepts were read, YYYY-MM-DD (required with --confirm)")
    ap.add_argument("--by", default="human:StephenAbbott")
    ap.add_argument("--note", default="")
    args = ap.parse_args()
    if args.confirm:
        if not args.on:
            raise SystemExit("--confirm needs --on YYYY-MM-DD: the day the concepts were read")
        confirm(args.confirm, on=args.on, by=args.by, note=args.note)
    elif args.status:
        waiting = pending()
        total = len(concepts())
        print(f"{total - len(waiting)} of {total} concepts have a current review; {len(waiting)} waiting.")
    elif args.json:
        print(json.dumps(pending(), indent=1))
    else:
        print(render(pending()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
