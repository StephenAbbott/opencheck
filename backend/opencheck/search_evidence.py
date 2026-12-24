"""What GLEIF's records say about the LEIs a name search found, for
``search_rank``: each LEI's registration status and how many companies GLEIF
files under it (the Volkswagen ticket, 24 Dec 2026).

Several companies can hold one name ("Siemens" in nine countries), and the
number of subsidiaries is what tells the group's parent from its branch
offices. It orders rows and nothing else: accounting consolidation is not
ownership, and the count is never shown.

Read from the local mirror only, on a connection of its own: the entity
store's connection is behind a lock the event loop also takes. No mirror, or
one that cannot be read, answers ``None`` and the ranking does without.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Iterable

from .search_rank import LeiEvidence

log = logging.getLogger(__name__)

_CHUNK = 500


def for_leis(leis: Iterable[str]) -> dict[str, LeiEvidence] | None:
    """Evidence for each LEI the mirror holds, or ``None`` when there is no
    mirror to read. Blocking: run it off the event loop."""
    from .entity_pages import _db_path

    path = _db_path()
    if path is None or not path.exists():
        return None
    wanted = sorted(set(leis))
    statuses: dict[str, str | None] = {}
    counts: dict[str, int] = {}
    try:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5.0)
    except sqlite3.Error:
        return None
    try:
        for i in range(0, len(wanted), _CHUNK):
            chunk = wanted[i : i + _CHUNK]
            marks = ",".join("?" * len(chunk))
            statuses.update(
                conn.execute(
                    f"SELECT lei, registration_status FROM entities WHERE lei IN ({marks})", chunk
                )
            )
            for column in ("direct_parent_lei", "ultimate_parent_lei"):
                for lei, n in conn.execute(
                    f"SELECT {column}, COUNT(*) FROM entities WHERE {column} IN ({marks}) "
                    f"GROUP BY {column}",
                    chunk,
                ):
                    counts[lei] = max(counts.get(lei, 0), n)
    except sqlite3.Error as exc:
        log.warning("search evidence not read: %s", type(exc).__name__)
        return None
    finally:
        conn.close()
    return {
        lei: LeiEvidence(registration_status=status, subsidiaries=counts.get(lei, 0))
        for lei, status in statuses.items()
    }
