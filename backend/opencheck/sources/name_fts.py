"""Reading a name index (``entity_fts``) beside a register's table.

``name LIKE '%…%'`` can use no index, so it reads the whole table. On
Bulgaria's 0.9 GB file that took 7 to 10 seconds in production, past the 1.5
seconds ``register_search`` gives an index, so no Bulgarian company was ever
found by name there (the Bulgarian name search ticket, 28 Dec 2026). The
builders of ``bg_tr``, ``ica_israel``, ``cyprus_drcor``, ``jar_lithuania`` and
``ccew`` now add an FTS5 table of the names, contentless and keyed on the
table's rowid (``jar_lithuania``: on the entity code, its table having no
rowid), and :func:`matching_rowids` reads it.

The last three also index a second column, ``listed_first``, holding ``y`` for
the rows the register's search shows first (companies in Cyprus, registered
entities in the other two) and, for ``ccew``, ``z`` for those shown next
(registered charities linked to another), read by :func:`preferred_rowids`: the 50 best
matches for a common word may hold none of them.

An index built before the table existed still answers, by scan, so adding it
asks for no schema bump.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable

#: Rows read from the table to be put in order, for ten shown.
CANDIDATES = 50

#: Rows a register's search shows.
SHOWN = 10


def has_name_index(conn: sqlite3.Connection) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'entity_fts'"
    ).fetchone() is not None


def matching_rowids(
    conn: sqlite3.Connection, phrases: Iterable[str], limit: int = CANDIDATES
) -> list[int]:
    """Rowids whose name holds one of ``phrases``, best first: a name that
    starts with it, then one that holds it as whole words, then one where its
    last word is only the start of a word ("sofar" finds "Sofarma"). Within
    each, the shortest name first (``rank``).

    A phrase is quoted, so punctuation and FTS5 operators in it are literal.
    A word is matched from its beginning, never from its middle."""
    return _matching(conn, phrases, limit, "{}")


def preferred_rowids(conn: sqlite3.Connection, phrase: str) -> list[int]:
    """As :func:`matching_rowids`, for a table with ``listed_first``: the
    rows marked ``y``, then ``z``, then the others, each read only when those
    before do not fill a page."""
    found: list[int] = []
    # The column filter keeps a search for "y" out of ``listed_first``.
    for template in (
        "name : ({}) AND listed_first : y",
        "name : ({}) AND listed_first : z",
        "name : ({})",
    ):
        if len(found) < SHOWN:
            found += _matching(conn, [phrase], CANDIDATES, template)
    return list(dict.fromkeys(found))


def former_rowids(conn: sqlite3.Connection, phrase: str) -> list[int]:
    """As :func:`matching_rowids`, for a table with a ``former`` column
    (``rpo_slovakia``): the rows with a former name that matches."""
    return _matching(conn, [phrase], CANDIDATES, "former : ({})")


def _matching(
    conn: sqlite3.Connection, phrases: Iterable[str], limit: int, template: str
) -> list[int]:
    found: dict[int, None] = {}
    for phrase in phrases:
        quoted = '"' + phrase.replace('"', '""') + '"'
        for match in (f"^ {quoted}", quoted, f"{quoted} *"):
            if len(found) >= limit:
                return list(found)[:limit]
            for (rowid,) in conn.execute(
                "SELECT rowid FROM entity_fts WHERE entity_fts MATCH ? ORDER BY rank LIMIT ?",
                (template.format(match), limit),
            ):
                found.setdefault(rowid)
    return list(found)[:limit]
