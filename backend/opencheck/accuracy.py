"""Weekly accuracy test: is what production says about a company *true*?

The unit tests ask whether the code does what it was written to do. The
findings regression (Phase 277) asks whether an answer changed. On 22 Dec 2026
every test passed while the first sentence of the Volkswagen, Glencore, Shell
and NatWest reports was wrong, because nothing compared an answer with the
register. This does.

The accuracy set is ``backend/accuracy_set/*.json``: one file per company,
each fact read on the page it links to, never on OpenCheck.
Three groups, three numbers:

``owners``
    Read against ``ownership_answer``, the "Who owns and controls it?" panel
    at the top of the report. ``holds``: the panel names this party, and its
    share, where the file gives one, fits what was filed. ``not_holder``: the
    panel does not name them. ``no_owner``: the panel names nobody at 25% or
    more, because the company has no such owner.
``directors``
    Read against the people the BODS bundle links to the company, as the
    BackgroundCheck list reads them: a role is current when it has not ended
    and the register does not leave it unconfirmed. ``current``: listed as
    current. ``former``: not listed as current. Not being listed at all is
    right for a former director and wrong for a current one. A person listed
    only as "Wikidata records no end date" is claimed to be neither, so the
    fact is not tested: a caveat on everybody must not raise the score.
``claims``
    Read against the verdict (the headline) and the risk signals. ``signal`` /
    ``no_signal``: a code is or is not raised above low confidence, as the
    ``kind`` given, about the ``party`` given if any. ``says`` / ``never_says``: a pattern the
    headline must or must not match.

A fact is **right**, **wrong** or **not tested**. Not tested means the lookup
failed, or the fact came out wrong while a source it is read ``from`` did not
answer, twice, or OpenCheck makes no claim either way (``directors`` above).
An outage is not an error of fact, so it leaves the score
alone, and it is counted and named so that it cannot hide one.

A **drop** is a fact that the last published report has right and this one has
wrong. It is judged fact by fact, not on the percentage: adding a company we
get wrong lowers the score and is not a drop, and one new error is a drop even
if another was mended the same week.

Files hold facts and links only. Never copy an OpenSanctions or OpenCorporates
record into one. ``docs/accuracy-test.md`` is the guide.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

from .bods.lifecycle import interest_ended, record_closed, today_iso
from .bods.refs import resolver, statement_index
from .findings_regression import (
    RERUN_WAIT_S,
    Sleep,
    fetch_lookup,
    is_register_subject,
    transient_degradations,
)
from .names import normalise_name
from .register_roles import STAKE_INTERESTS, no_end_date_interests, unconfirmed_interests
from .verdict import is_name_only_lead

BACKEND = Path(__file__).resolve().parent.parent
ACCURACY_DIR = BACKEND / "accuracy_set"

RIGHT = "right"
WRONG = "wrong"
NOT_TESTED = "not_tested"

GROUPS = ("owners", "directors", "claims")
GROUP_TITLES = {
    "owners": "Owners right",
    "directors": "Directors right",
    "claims": "Headline claims right",
}

#: One fresh lookup every 20 seconds stays inside the per-address lookup
#: budget (10 a minute) and leaves most of the GLEIF throttle to readers.
DEFAULT_PACE_S = 20.0
#: Second lookups a run may spend, each after ``RERUN_WAIT_S``.
MAX_RERUNS = 6
#: A share read off a page rounded to one decimal still agrees with a filed one.
SHARE_TOLERANCE = 1.0
#: ``no_owner``: nobody the panel names reaches this share.
OWNER_MIN = 25.0

# --- the files ------------------------------------------------------------------

#: fact -> (required fields, optional fields), per group. ``source`` is always required.
_FACTS: dict[str, dict[str, tuple[set[str], set[str]]]] = {
    "owners": {
        "holds": ({"name"}, {"also", "share", "from", "note"}),
        "not_holder": ({"name"}, {"also", "from", "note"}),
        "no_owner": (set(), {"from", "note"}),
    },
    "directors": {
        "current": ({"name"}, {"also", "from", "note"}),
        "former": ({"name", "left"}, {"also", "from", "note"}),
    },
    "claims": {
        "signal": ({"code", "kind"}, {"party", "from", "note"}),
        "no_signal": ({"code"}, {"kind", "party", "from", "note"}),
        "says": ({"pattern"}, {"from", "note"}),
        "never_says": ({"pattern"}, {"from", "note"}),
    },
}
_TOP = {"lei", "name", "country", "why", "checked_on", *GROUPS}
_LEI = re.compile(r"^[0-9A-Z]{18}[0-9]{2}$")
_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def validate_company(data: Mapping[str, Any], name: str = "<company>") -> None:
    """Raise ``ValueError`` naming the file and what is wrong with it."""
    if set(data) - _TOP or _TOP - set(data):
        raise ValueError(f"{name}: fields must be exactly {sorted(_TOP)}")
    if not (_LEI.match(data["lei"]) or is_register_subject(data["lei"])):
        raise ValueError(f"{name}: {data['lei']!r} is not an LEI or a SCHEME:id")
    if not re.fullmatch(r"[A-Z]{2}", data["country"]):
        raise ValueError(f"{name}: country must be an ISO 3166 two-letter code")
    if not _DAY.match(data["checked_on"]):
        raise ValueError(f"{name}: checked_on must be a YYYY-MM-DD date")
    if not any(data[g] for g in GROUPS):
        raise ValueError(f"{name}: no facts")
    seen: set[str] = set()
    for group in GROUPS:
        for fact in data[group]:
            kind = fact.get("fact")
            if kind not in _FACTS[group]:
                raise ValueError(f"{name}: {group}: unknown fact {kind!r}")
            required, optional = _FACTS[group][kind]
            required = required | {"fact", "source"}
            if required - set(fact) or set(fact) - required - optional:
                raise ValueError(
                    f"{name}: {group}/{kind} needs {sorted(required)} "
                    f"and may have {sorted(optional)}"
                )
            if not str(fact["source"]).startswith("https://"):
                raise ValueError(f"{name}: {group}/{kind}: source must be an https link")
            share = fact.get("share")
            if share is not None and not (
                isinstance(share, list)
                and len(share) == 2
                and all(isinstance(n, int | float) for n in share)
                and 0 <= share[0] <= share[1] <= 100
            ):
                raise ValueError(f"{name}: {group}/{kind}: share must be [lowest, highest]")
            if "left" in fact and not _DAY.match(fact["left"]):
                raise ValueError(f"{name}: {group}/{kind}: left must be a YYYY-MM-DD date")
            if "pattern" in fact:
                try:
                    re.compile(fact["pattern"])
                except re.error as exc:
                    raise ValueError(f"{name}: bad pattern {fact['pattern']!r}: {exc}") from exc
            fid = fact_id(group, fact)
            if fid in seen:
                raise ValueError(f"{name}: {fid} is stated twice")
            seen.add(fid)


def load_companies(directory: Path = ACCURACY_DIR) -> list[dict[str, Any]]:
    """Every company file, validated, in file-name order."""
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for path in sorted(directory.glob("*.json")):
        data = json.loads(path.read_text(encoding="utf-8"))
        validate_company(data, path.name)
        if data["lei"] in seen:
            raise ValueError(f"{path.name}: {data['lei']} appears in two files")
        seen.add(data["lei"])
        out.append(data)
    return out


def fact_id(group: str, fact: Mapping[str, Any]) -> str:
    """What a fact is called from week to week. The share, link and spellings
    can be corrected without it becoming another fact."""
    what = fact.get("name") or fact.get("code") or fact.get("pattern") or ""
    party = f" ({fact['party']})" if fact.get("party") else ""
    return f"{group}/{fact['fact']}/{what}{party}"


def fact_words(group: str, fact: Mapping[str, Any]) -> str:
    """The fact as a sentence, for the report and the issue."""
    kind = fact["fact"]
    if kind == "holds":
        share = fact.get("share")
        if not share:
            return f"{fact['name']} is an owner"
        low, high = (f"{n:g}" for n in share)
        return f"{fact['name']} holds {low if low == high else f'{low} to {high}'}%"
    if kind == "not_holder":
        return f"{fact['name']} is not an owner"
    if kind == "no_owner":
        return f"nobody holds {OWNER_MIN:g}% or more"
    if kind == "current":
        return f"{fact['name']} is a director or officer now"
    if kind == "former":
        return f"{fact['name']} left on {fact['left']}"
    about = f" about {fact['party']}" if fact.get("party") else ""
    if kind == "signal":
        return f"{fact['code']} is right{about} ({fact['kind']})"
    if kind == "no_signal":
        as_kind = f" as {fact['kind']}" if fact.get("kind") else ""
        return f"{fact['code']} must not appear{about}{as_kind}"
    if kind == "says":
        return f"the headline says /{fact['pattern']}/"
    return f"the headline never says /{fact['pattern']}/"


# --- reading what production says --------------------------------------------------


def _tokens(name: str | None) -> frozenset[str]:
    return frozenset(normalise_name(name).split())


def _same_name(fact: Mapping[str, Any], shown: Iterable[str | None]) -> bool:
    """Whether a shown name is the fact's party: one spelling the file gives
    has all its words in the shown name, in any order. So ``Gerrit Zalm``
    finds "ZALM, Gerrit" and ``Bank Mellat`` finds "Bank Mellat PJSC", while a
    name shown only in another script is not found unless the file lists it."""
    shown_tokens = [t for t in (_tokens(s) for s in shown) if t]
    for spelling in (fact["name"], *(fact.get("also") or ())):
        wanted = _tokens(spelling)
        if wanted and any(wanted <= t for t in shown_tokens):
            return True
    return False


def shown_owners(payload: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The holders the "Who owns and controls it?" panel names."""
    answer = payload.get("ownership_answer") or {}
    return [h for h in answer.get("holders") or [] if h.get("name")]


def shown_people(payload: Mapping[str, Any], *, as_of: str | None = None) -> list[dict[str, Any]]:
    """``{"names", "sources", "current", "no_end_date"}`` for each person or company the
    bundle gives a role at the subject (``lib/backgroundCheck.ts`` reads the
    same statements the same way)."""
    as_of = as_of or today_iso()
    bods = payload.get("bods") or []
    index = statement_index(bods)
    resolve = resolver(bods)
    subjects = {
        resolve(s) for s in (payload.get("integrated_ownership") or {}).get("subject_ids") or []
    }
    people: dict[str, dict[str, Any]] = {}
    for stmt in bods:
        if stmt.get("recordType") != "relationship":
            continue
        details = stmt.get("recordDetails") or {}
        if resolve(details.get("subject")) not in subjects:
            continue
        party = index.get(resolve(details.get("interestedParty")))
        if party is None:
            continue
        roles = [
            (i, interest)
            for i, interest in enumerate(details.get("interests") or [])
            if interest.get("type") not in STAKE_INTERESTS
        ]
        if not roles:
            continue
        unconfirmed, undated = unconfirmed_interests(stmt), no_end_date_interests(stmt)
        closed = record_closed(stmt)
        still_open = {
            i for i, interest in roles if not interest_ended(interest, closed, as_of)
        } - unconfirmed
        row = people.setdefault(
            str(party.get("statementId")),
            {"names": [], "sources": [], "current": False, "no_end_date": False},
        )
        for name in _party_names(party):
            if name not in row["names"]:
                row["names"].append(name)
        source = (stmt.get("source") or {}).get("opencheckSourceId")
        if source and source not in row["sources"]:
            row["sources"].append(source)
        row["current"] = row["current"] or bool(still_open - undated)
        row["no_end_date"] = row["no_end_date"] or bool(still_open & undated)
    return list(people.values())


def _party_names(stmt: Mapping[str, Any]) -> list[str]:
    details = stmt.get("recordDetails") or {}
    names = [details.get("name")]
    names += [n.get("fullName") for n in details.get("names") or []]
    return [n for n in names if isinstance(n, str) and n.strip()]


# --- judging ---------------------------------------------------------------------


def _share_fits(share: list[float], holder: Mapping[str, Any]) -> bool:
    low, high = holder.get("minimum"), holder.get("maximum")
    if low is None and high is None:
        return True  # named without a figure: the name is what was claimed
    low = 0.0 if low is None else float(low)
    high = 100.0 if high is None else float(high)
    return low - SHARE_TOLERANCE <= share[1] and high + SHARE_TOLERANCE >= share[0]


def _judge_owner(fact: Mapping[str, Any], payload: Mapping[str, Any]) -> tuple[bool, str]:
    answer = payload.get("ownership_answer") or {}
    holders = shown_owners(payload)
    said = str(answer.get("sentence") or "no ownership answer")
    if fact["fact"] == "no_owner":
        # A nominee is on the register for somebody else, and the panel says so.
        big = [
            h for h in holders if not h.get("nominee") and float(h.get("minimum") or 0) >= OWNER_MIN
        ]
        return not big, said
    named = [h for h in holders if _same_name(fact, (h.get("name"), h.get("name_latin")))]
    if fact["fact"] == "not_holder":
        # "Nigeria's register lists A as holding 73%" repeats the register and
        # does not say that A owns the shares.
        named = [h for h in named if not h.get("listed_by")]
    elif not named and any(h.get("listed_by") for h in holders):
        # The parent is named beside such an entry, in the note under it.
        for note in (str(n.get("text") or "") for n in answer.get("notes") or []):
            if _same_name(fact, (note,)):
                named, said = [{}], f"{said} {note}"
    if not holders and _same_name(fact, (said,)):
        # No holder is listed, but the sentence names a parent: "X is its
        # ultimate parent, according to GLEIF. No source read gives the size".
        named = [{}]
    if fact["fact"] == "not_holder":
        return not named, said
    if not named:
        return False, f"not named: {said}"
    share = fact.get("share")
    if share and not any(_share_fits(share, h) for h in named):
        return False, f"named with another share ({named[0].get('text')}): {said}"
    return True, said


def _judge_director(
    fact: Mapping[str, Any], payload: Mapping[str, Any]
) -> tuple[bool | None, str]:
    """``None``: listed, but claimed to be neither current nor former."""
    matches = [p for p in shown_people(payload) if _same_name(fact, p["names"])]
    current = [p for p in matches if p["current"]]
    sources = ", ".join(sorted({s for p in (current or matches) for s in p["sources"]}))
    if current:
        said = f"shown as current ({sources})"
    elif any(p["no_end_date"] for p in matches):
        return None, f"no claim: listed with no end date and no register to confirm it ({sources})"
    elif matches:
        said = f"shown as former or not confirmed ({sources})"
    else:
        said = "not listed"
    return bool(current) == (fact["fact"] == "current"), said


def _judge_claim(fact: Mapping[str, Any], payload: Mapping[str, Any]) -> tuple[bool, str]:
    kind = fact["fact"]
    if kind in ("says", "never_says"):
        verdict = str(payload.get("verdict") or "")
        found = re.search(fact["pattern"], verdict, re.I) is not None
        return found == (kind == "says"), f"headline: {verdict or 'none'}"
    wanted = _tokens(fact.get("party"))
    # A name-only or low-confidence match is a lead: listed for review, kept out of the
    # headline, and so not something OpenCheck claims.
    raised = [
        s
        for s in payload.get("risk_signals") or []
        if s.get("code") == fact["code"]
        and s.get("confidence") != "low"
        and not is_name_only_lead(dict(s))
        and (not fact.get("kind") or s.get("kind") == fact["kind"])
        and (not wanted or wanted <= _tokens(s.get("summary")))
    ]
    # Codes, confidence and sources only: a summary can quote a CC-BY-NC record.
    said = (
        "raised: "
        + "; ".join(sorted({f"{s.get('confidence')}, {s.get('source_id')}" for s in raised}))
        if raised
        else "not raised"
    )
    return bool(raised) == (kind == "signal"), said


_JUDGES: dict[str, Callable[[Mapping[str, Any], Mapping[str, Any]], tuple[bool | None, str]]] = {
    "owners": _judge_owner,
    "directors": _judge_director,
    "claims": _judge_claim,
}


def _silent_sources(payload: Mapping[str, Any]) -> set[str]:
    return {key.partition(":")[0] for key in transient_degradations(payload)}


def judge(company: Mapping[str, Any], payload: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    """Every fact of one company against one lookup (``None``: it failed)."""
    silent = _silent_sources(payload) if payload is not None else set()
    out: list[dict[str, Any]] = []
    for group in GROUPS:
        for fact in company[group]:
            row = {
                "id": fact_id(group, fact),
                "group": group,
                "fact": fact_words(group, fact),
                "source": fact["source"],
            }
            if payload is None:
                out.append({**row, "result": NOT_TESTED, "said": "the lookup failed"})
                continue
            right, said = _JUDGES[group](fact, payload)
            missing = sorted(silent & set(fact.get("from") or ()))
            if right is None:
                result = NOT_TESTED
            elif right:
                result = RIGHT
            elif missing:
                result, said = NOT_TESTED, f"{', '.join(missing)} did not answer; {said}"
            else:
                result = WRONG
            out.append({**row, "result": result, "said": said})
    return out


# --- the run -----------------------------------------------------------------------


def score(companies: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """The three numbers, and how many facts each rests on."""
    facts = [f for c in companies for f in c["facts"]]
    out: dict[str, dict[str, Any]] = {}
    for group in GROUPS:
        mine = [f for f in facts if f["group"] == group]
        right = sum(f["result"] == RIGHT for f in mine)
        wrong = sum(f["result"] == WRONG for f in mine)
        tested = right + wrong
        out[group] = {
            "right": right,
            "tested": tested,
            "not_tested": len(mine) - tested,
            "percent": round(100 * right / tested, 1) if tested else None,
        }
    return out


def compare(previous: Mapping[str, Any] | None, report: Mapping[str, Any]) -> dict[str, Any]:
    """Facts that went wrong or came right since the last published report.

    A fact not tested last week is compared with the last result it did have
    (``last_known``), so an outage in between cannot hide a drop.
    """
    before = {
        (c["lei"], f["id"]): f.get("last_known") or f["result"]
        for c in (previous or {}).get("companies", [])
        for f in c["facts"]
    }
    dropped, mended = [], []
    for company in report["companies"]:
        for fact in company["facts"]:
            was = before.get((company["lei"], fact["id"]))
            fact["last_known"] = (
                (was if was in (RIGHT, WRONG) else None)
                if fact["result"] == NOT_TESTED
                else fact["result"]
            )
            row = {"company": company["name"], "lei": company["lei"], **fact}
            if was == RIGHT and fact["result"] == WRONG:
                dropped.append(row)
            elif was == WRONG and fact["result"] == RIGHT:
                mended.append(row)
    return {"dropped": dropped, "mended": mended}


def run(
    companies: list[dict[str, Any]],
    *,
    client: Any,
    base_url: str,
    pace_s: float = DEFAULT_PACE_S,
    rerun_wait_s: float = RERUN_WAIT_S,
    sleep: Sleep = time.sleep,
    previous: Mapping[str, Any] | None = None,
    now: Callable[[], str] | None = None,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """Look every company up on production and judge its facts.

    A company with a wrong fact and a source that did not answer is looked up
    once more, after every other company, and the second lookup decides.
    """
    stamp = now or (lambda: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    say = progress or (lambda _line: None)
    rows: list[dict[str, Any]] = []
    again: list[int] = []

    def look(company: Mapping[str, Any]) -> tuple[dict[str, Any], bool]:
        fetched = fetch_lookup(client, base_url, company["lei"], sleep=sleep)
        payload = fetched.payload
        facts = judge(company, payload)
        silent = transient_degradations(payload) if payload is not None else []
        # A second lookup helps only where something did not answer.
        unsettled = payload is None or (
            bool(silent) and any(f["result"] in (WRONG, NOT_TESTED) for f in facts)
        )
        row = {
            "lei": company["lei"],
            "name": company["name"],
            "country": company["country"],
            "checked_on": company["checked_on"],
            "error": fetched.error,
            "seconds": fetched.seconds,
            "did_not_answer": silent,
            "looked_up_twice": False,
            "facts": facts,
        }
        return row, unsettled

    for i, company in enumerate(companies):
        if i:
            sleep(pace_s)
        row, unsettled = look(company)
        rows.append(row)
        if unsettled:
            again.append(i)
        say(f"{company['name']}: " + _tally_line(row["facts"]))
    if again:
        sleep(rerun_wait_s)
    for n, i in enumerate(again[:MAX_RERUNS]):
        if n:
            sleep(pace_s)
        row, _ = look(companies[i])
        if row["error"] is None or rows[i]["error"] is not None:
            rows[i] = {**row, "looked_up_twice": True}
        say(f"{companies[i]['name']} (second lookup): " + _tally_line(rows[i]["facts"]))

    report: dict[str, Any] = {
        "generated_at": stamp(),
        "base_url": base_url,
        "compared_against": (previous or {}).get("generated_at"),
        "companies": rows,
    }
    report["countries"] = len({c["country"] for c in rows})
    report["score"] = score(rows)
    report["previous_score"] = (previous or {}).get("score")
    report.update(compare(previous, report))
    return report


def _tally_line(facts: list[dict[str, Any]]) -> str:
    counts = {r: sum(f["result"] == r for f in facts) for r in (RIGHT, WRONG, NOT_TESTED)}
    return f"{counts[RIGHT]} right, {counts[WRONG]} wrong, {counts[NOT_TESTED]} not tested"


# --- the report --------------------------------------------------------------------


def _cell(text: str) -> str:
    return str(text).replace("|", "\\|").replace("\n", " ")


def _points(rows: Iterable[Mapping[str, Any]]) -> list[str]:
    return [
        f"- **{r['company']}**: {_cell(r['fact'])} ([source]({r['source']})). "
        f"OpenCheck: {_cell(r['said'])}"
        for r in rows
    ]


def render_markdown(report: Mapping[str, Any]) -> str:
    companies = report["companies"]
    lines = [
        "# Accuracy test",
        "",
        f"Run {report['generated_at']} against `{report['base_url']}`: {len(companies)} companies "
        f"in {report['countries']} countries, each fact read on the page it links to.",
        "",
        "| | Right | Last run |",
        "|---|---|---|",
    ]
    before = report.get("previous_score") or {}
    for group in GROUPS:
        s = report["score"][group]
        now = f"**{s['percent']:g}%** ({s['right']} of {s['tested']})" if s["tested"] else "none"
        if s["not_tested"]:
            now += f", {s['not_tested']} not tested"
        was = before.get(group) or {}
        then = (
            f"{was['percent']:g}% ({was['right']} of {was['tested']})" if was.get("tested") else "—"
        )
        lines.append(f"| {GROUP_TITLES[group]} | {now} | {then} |")
    lines.append("")
    if report["dropped"]:
        lines += ["## Right last time, wrong now", "", *_points(report["dropped"]), ""]
    if report["mended"]:
        lines += ["## Wrong last time, right now", "", *_points(report["mended"]), ""]
    for result, title in ((WRONG, "Wrong"), (NOT_TESTED, "Not tested")):
        rows = [
            {"company": c["name"], **f}
            for c in companies
            for f in c["facts"]
            if f["result"] == result
        ]
        if rows:
            lines += [f"## {title} ({len(rows)})", "", *_points(rows), ""]
    lines += [
        "## Every company",
        "",
        "| Company | Country | Owners | Directors | Claims | Checked |",
        "|---|---|---|---|---|---|",
    ]
    for c in companies:
        cells = []
        for group in GROUPS:
            mine = [f for f in c["facts"] if f["group"] == group]
            right = sum(f["result"] == RIGHT for f in mine)
            untested = sum(f["result"] == NOT_TESTED for f in mine)
            cells.append(
                (f"{right} of {len(mine)}" + (f" ({untested} not tested)" if untested else ""))
                if mine
                else "—"
            )
        lines.append(
            f"| {_cell(c['name'])} (`{c['lei']}`) | {c['country']} | "
            + " | ".join(cells)
            + f" | {c['checked_on']} |"
        )
    lines += [
        "",
        "A wrong line is an error in OpenCheck, or a register that has changed since the date in "
        "the last column. Open the link first; if the register changed, correct the company's "
        "file in `backend/accuracy_set/`. See `docs/accuracy-test.md`.",
    ]
    return "\n".join(lines) + "\n"


def render_drop(report: Mapping[str, Any]) -> str:
    """The ticket a drop opens: what went wrong, where to look, the three numbers."""
    now = ", ".join(
        f"{GROUP_TITLES[g].lower()} {s['percent']:g}%"
        for g, s in report["score"].items()
        if s["tested"]
    )
    return "\n".join(
        [
            "These facts were right in the last accuracy test and are wrong now.",
            "",
            *_points(report["dropped"]),
            "",
            f"This run ({report['generated_at']}): {now}.",
            "",
            "Open the link first. If the register changed, correct the company's file in "
            "`backend/accuracy_set/`; if it did not, OpenCheck is wrong. "
            "See `docs/accuracy-test.md`.",
            "",
        ]
    )
