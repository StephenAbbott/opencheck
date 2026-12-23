"""A register number as typed → the number the register holds, for a GLEIF
reverse lookup.

GLEIF's ``registeredAs`` filter matches the stored string, so ``102498`` found
nothing while ``00102498`` is BP p.l.c. — and spreadsheets drop leading zeros.
:func:`canonical_number` reads a typed number with the normaliser of the
register that owns it (the adapters' own ``lookup_derivers``; Companies House
is keyed on jurisdiction, so it is named here).

Which *spellings* GLEIF stores that number in (``923 609 016`` in Norway,
``556016-0680`` in Sweden) is ``sources.gleif.local_id_query``. The website's
National ID tab asks GLEIF from the browser, so ``frontend/src/lib/raCodes.ts``
mirrors both; ``frontend/src/lib/nationalNumberCases.json`` is read by the tests on
both sides.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from functools import cache

from .identifiers import normalise_ch_company_number
from .ra_codes import RA_BY_COUNTRY, SUB_REGISTRIES

_CH_RA_CODES = frozenset(
    {RA_BY_COUNTRY["GB"], *(rule.ra_code for rule in SUB_REGISTRIES["GB"])}
)
_SEPARATORS = re.compile(r"[\s.\-/]+")
_DIGITS = re.compile(r"[0-9]+")
_NOT_A_LETTER = re.compile(r"[\W\d_]+")
_ZEROS_BEFORE_A_LETTER = re.compile(r"0+\s*[^\W\d_]")


@cache
def _normaliser(ra_code: str) -> Callable[[str], str | None] | None:
    if ra_code in _CH_RA_CODES:
        return normalise_ch_company_number
    from .sources import REGISTRY  # lazy: the sources import the GLEIF adapter

    for adapter in REGISTRY.values():
        for deriver in adapter.lookup_derivers:
            if ra_code in deriver.ra_codes:
                return deriver.normalise
    return None


def canonical_number(number: str, ra_code: str) -> str:
    """``number`` as the register behind ``ra_code`` writes it, or as typed.

    As typed when no register is known, when its normaliser refuses the value,
    and when the normaliser would change the value's *letters*: several drop
    them (Ireland's ``LP4147``, a limited partnership, would become company
    4147) or add a prefix of OpenCheck's own (``IGJ:``), and either would ask
    about a different entity.
    """
    typed = number.strip()
    normalise = _normaliser(ra_code)
    if not typed or normalise is None:
        return typed
    compact = _SEPARATORS.sub("", typed)
    value = compact if _DIGITS.fullmatch(compact) else typed
    try:
        canonical = str(normalise(value) or "")
    except (ValueError, TypeError):
        return typed
    if (
        not canonical
        or _NOT_A_LETTER.sub("", canonical).upper() != _NOT_A_LETTER.sub("", typed).upper()
        or _ZEROS_BEFORE_A_LETTER.match(canonical)
    ):
        return typed
    return canonical
