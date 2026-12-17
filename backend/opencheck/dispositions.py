"""Analyst claim dispositions — the human half of the audit trail.

The narrative pipeline produces machine-grounded claims; this module records
what the *analyst* did with each one (accepted / disputed / needs review, plus
an optional comment). A disposition set is bound to one exact narrative via a
deterministic ``run_id`` — regenerating the narrative produces a new run and a
fresh, empty disposition sheet, so a sign-off can never silently apply to text
the analyst didn't read.

Persistence (Phase 216): a ``dispositions`` table in the saved-reports SQLite
file (``OPENCHECK_SAVED_REPORTS_DB_FILE``) when it is configured — on Render
that is the persistent disk, so a sign-off survives a deploy, which the old
files under the data root did not. A saved report carries a frozen copy of
the sheet as it stood at save time. When the file is unset (local dev, the
test suite) the sheet is filesystem JSON under
``data/dispositions/<LEI>/<run_id>.json`` as before, and a store-backed read
still falls back to that file for sheets written before the store existed.
Writes are whole-record overwrites (last-write-wins; single-analyst v1).

``reviewer`` is the name the analyst typed into the summary panel — free
text, self-declared and **not verified**: OpenCheck has no accounts, so it
records who said they reviewed the summary, not who logged in. It is one
name for the whole sheet (the person who saved it last), it travels into
saved reports and the PDF / HTML / Markdown exports, and it is the agent of
the AI summary's review in the provenance record. Blank means "not given",
never "anonymous reviewer". See :func:`normalise_reviewer`.
"""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field, field_validator

from . import identifiers
from .cache import data_root

# 3.10-compatible alias for datetime.UTC.
UTC = timezone.utc

DispositionStatus = Literal["accepted", "disputed", "needs_review"]

# Path-safety shape only (shared; see opencheck/identifiers.py). Deliberately
# NO check-digit enforcement here: disposition files stored before Phase A
# were keyed on shape-valid LEIs and must stay readable.
_LEI_RE = identifiers.LEI_PATH_SHAPE
_RUN_ID_RE = re.compile(r"^[0-9a-f]{16}$")

MAX_COMMENT_LENGTH = 2000
#: Long enough for any real name with a role or team ("Jane Doe, KYC team"),
#: short enough that the field cannot carry a note — that is what the
#: per-claim comment is for.
MAX_REVIEWER_LENGTH = 120


def normalise_reviewer(value: str | None) -> str | None:
    """Tidy the typed reviewer name, or refuse it.

    Runs of whitespace collapse to one space and the ends are stripped, so
    "Jane  Doe " and "Jane Doe" are the same reviewer in an audit trail.
    Blank becomes ``None`` (not given). Control characters (newlines, tabs,
    NUL) are refused rather than removed: the name is printed inline in the
    exports, and a newline in it would break the Markdown report's lines.
    """
    if value is None:
        return None
    if any(unicodedata.category(ch) == "Cc" for ch in value.strip()):
        raise ValueError("reviewer must be one line with no control characters")
    tidy = " ".join(value.split())
    if not tidy:
        return None
    if len(tidy) > MAX_REVIEWER_LENGTH:
        raise ValueError(f"reviewer must be at most {MAX_REVIEWER_LENGTH} characters")
    return tidy


class ClaimDisposition(BaseModel):
    """One analyst decision about one narrative claim."""

    claim_id: str
    status: DispositionStatus
    comment: str | None = Field(default=None, max_length=MAX_COMMENT_LENGTH)
    decided_at: datetime | None = None  # server-set; preserved when unchanged


class DispositionRecord(BaseModel):
    """The full disposition sheet for one narrative run of one LEI."""

    lei: str
    run_id: str  # binds the decisions to one exact narrative (see compute_run_id)
    prompt_version: str = ""
    model: str = ""
    #: The name the analyst typed — self-declared, not verified (no accounts).
    #: See the module docstring and :func:`normalise_reviewer`.
    reviewer: str | None = None
    dispositions: list[ClaimDisposition] = Field(default_factory=list)
    #: The analyst has read the summary as a whole. Deliberately separate from
    #: the per-claim dispositions and never derived from them: "I have read
    #: this" is a weaker statement than "I accept every sentence in it", and
    #: collapsing the two would let a page-level acknowledgement stand in an
    #: audit trail as claim-by-claim agreement. Bound to ``run_id`` like the
    #: dispositions, so a regenerate clears it rather than carrying a review
    #: of words the analyst never saw.
    reviewed: bool = False
    reviewed_at: datetime | None = None  # server-set when reviewed flips true
    updated_at: datetime | None = None  # server-set on save

    @field_validator("reviewer", mode="before")
    @classmethod
    def _tidy_reviewer(cls, value: object) -> object:
        return normalise_reviewer(value) if isinstance(value, str) else value


def compute_run_id(
    lei: str | None,
    prompt_version: str,
    model: str,
    summary: str,
    claim_texts: list[str],
) -> str:
    """Deterministic id for one generated narrative.

    Hashes exactly what the analyst signs off on (the summary and claim texts)
    plus the provenance that produced it. Re-serving the same narrative yields
    the same id; a regenerate (different text) yields a new id, so stored
    dispositions can never attach to words the analyst didn't review.
    """
    h = hashlib.sha256()
    for part in [lei or "", prompt_version, model, summary, *sorted(claim_texts)]:
        h.update(part.encode("utf-8"))
        h.update(b"\x00")  # unambiguous field separator
    return h.hexdigest()[:16]


def validate_keys(lei: str, run_id: str) -> None:
    """Reject anything that isn't a well-formed (and so path-safe) key pair."""
    if not _LEI_RE.match(lei):
        raise ValueError("lei must be a 20-character alphanumeric LEI")
    if not _RUN_ID_RE.match(run_id):
        raise ValueError("run_id must be 16 lowercase hex characters")


def _record_path(lei: str, run_id: str) -> Path:
    return data_root() / "dispositions" / lei / f"{run_id}.json"


def _store():  # noqa: ANN202 - SavedReportsStore | None; imported lazily
    from .saved_reports import get_store

    return get_store()


def load_dispositions(lei: str, run_id: str) -> DispositionRecord | None:
    """Return the stored record for ``(lei, run_id)``, or ``None``."""
    validate_keys(lei, run_id)
    store = _store()
    if store is not None:
        raw = store.get_disposition(lei, run_id)
        if raw is not None:
            return DispositionRecord.model_validate_json(raw)
    path = _record_path(lei, run_id)
    if not path.is_file():
        return None
    with path.open("r", encoding="utf-8") as fh:
        return DispositionRecord.model_validate(json.load(fh))


def save_dispositions(record: DispositionRecord) -> DispositionRecord:
    """Persist ``record``, stamping ``updated_at`` and per-claim ``decided_at``.

    ``decided_at`` is preserved from the previously stored record when a claim's
    (status, comment) pair is unchanged — so the timestamp reflects when the
    decision was actually made, not when the sheet was last touched.
    """
    validate_keys(record.lei, record.run_id)
    now = datetime.now(UTC)

    previous = load_dispositions(record.lei, record.run_id)
    prev_by_claim = {d.claim_id: d for d in previous.dispositions} if previous else {}

    stamped: list[ClaimDisposition] = []
    for d in record.dispositions:
        old = prev_by_claim.get(d.claim_id)
        if old is not None and old.status == d.status and old.comment == d.comment:
            decided_at = old.decided_at or now
        else:
            decided_at = now
        stamped.append(d.model_copy(update={"decided_at": decided_at}))

    # Like decided_at: keep the moment the review actually happened rather
    # than the moment the sheet was last written, and clear the timestamp
    # when the review is withdrawn so a stale one cannot outlive it.
    if not record.reviewed:
        reviewed_at = None
    elif previous is not None and previous.reviewed and previous.reviewed_at:
        reviewed_at = previous.reviewed_at
    else:
        reviewed_at = now

    out = record.model_copy(
        update={"dispositions": stamped, "reviewed_at": reviewed_at, "updated_at": now}
    )
    store = _store()
    if store is not None:
        store.put_disposition(out.lei, out.run_id, out.model_dump_json(), now.isoformat())
        return out
    path = _record_path(out.lei, out.run_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        fh.write(out.model_dump_json(indent=2))
    return out
