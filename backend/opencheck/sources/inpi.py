"""INPI (Institut National de la Propriété Industrielle) adapter.

INPI operates the Registre National des Entreprises (RNE) — France's
national company register, incorporating data from SIRENE (INSEE) and the
Greffe network.  This adapter fetches entity data for French companies
whose SIREN number can be derived from a GLEIF record where
``registeredAt.id`` is ``RA000189`` (Sirene, INSEE), ``RA000192``
(Infogreffe, RCS) or ``RA001129`` (the RNE itself, INPI) and ``registeredAs``
carries a 9-digit SIREN.

Three things about French LEI records the adapter depends on (measured on
live GLEIF, 11 Sept 2026 — Phase 205):

* **Two authorities, one number.** 149,237 active French LEIs file under
  ``RA000189`` and 8,145 under ``RA000192``. Both carry the SIREN in
  ``registeredAs`` — an RCS registration number *is* the SIREN plus the
  court's name — so both dispatch here. Until Phase 205 only ``RA000189``
  did, and an Infogreffe-registered company (TotalEnergies SE) silently got
  no INPI result and no ``siren`` at all.
* **A third authority, added by GLEIF (Phase 265).** Registration
  Authorities List v1.9 (30 Sept 2026) added ``RA001129`` — the Registre
  national des entreprises, run by INPI: the register this adapter reads.
  No LEI filed under it on the day it was published, so the number it will
  carry is assumed, not measured: the RNE keys every company on its SIREN
  (``/api/companies/{siren}``), so it dispatches here like the other two, and
  :func:`normalise_siren` still refuses anything that is not nine digits.
  Claiming it before the first record lands is the point — an unclaimed code
  fails closed, and a French company filed under it would have read as
  *nothing in INPI* rather than as a missed dispatch (the Phase 140 shape).
* **Spaced SIRENs.** 391 sampled records were all nine digits, either plain
  (``552032534``) or grouped in threes (``542 051 180``). The spacing follows
  the LEI issuer, not the authority, so it appears under both codes.
  :func:`normalise_siren` stripped only the ends until Phase 205, and the
  request went to ``/companies/941%20395%20501`` and 404'd for a company the
  RNE holds (COACH AND GO, 894500G1US92Y8BTL511).
* **A 404 is an answer.** The RNE does not hold associations or foundations
  without a commercial registration (Transparency International France,
  an *association déclarée*, 969500AEH12X8M5XEO53). The API answers 404 for
  them, which this adapter reports as *not in the register* — a bundle with
  ``company: None``, ``not_found: True`` and a ``coverage_note`` the source
  card shows (the KvK pattern) — rather than raising, which read as a
  failing source.

Live endpoints used:

* ``POST https://registre-national-entreprises.inpi.fr/api/sso/login``
  — exchange username + password for a Bearer token.
* ``GET  https://registre-national-entreprises.inpi.fr/api/companies/{siren}``
  — full company record for a SIREN.

Auth: The token is held in-process for the lifetime of the server; a 401
response triggers a single re-authentication before raising.

⚠️  French BO restriction
French law (Loi Sapin II / décret 2017-1094) restricts public redistribution
of beneficial ownership data from the RNE.  This adapter therefore:

1. Returns ``is_stub=True`` when ``diffusionINSEE == "N"`` (non-diffusable
   company — no data may be redistributed).
2. Never emits a beneficial owner as a BODS statement: any entry in
   ``composition.pouvoirs`` that has ``beneficiaireEffectif: true`` is a BO
   record and MUST NOT be republished without legitimate-interest
   authorisation.
3. (Phase 262) Strips those BO rows from the RAW payload too, before it is
   cached and before it reaches the bundle — ``/deepen`` republishes an INPI
   bundle's raw payload in the Data drawer, so dropping them only in the
   mapper was not enough. See ``strip_beneficial_owners``.

Identifier scheme: ``FR-SIREN`` (follows GB-COH / CH-UID / NL-KVK pattern)
API documentation: https://registre-national-entreprises.inpi.fr/
GLEIF RA codes: RA000189 (Sirene, INSEE), RA000192 (RCS, Infogreffe) and
RA001129 (RNE, INPI — GLEIF RA list v1.9)
"""

from __future__ import annotations

import asyncio
import re
from typing import Any

from ..cache import Cache
from ..config import get_settings
from ..http import build_client
from .base import LookupDeriver, SearchKind, SourceAdapter, SourceHit, SourceInfo

_AUTH_URL = "https://registre-national-entreprises.inpi.fr/api/sso/login"
_API_BASE = "https://registre-national-entreprises.inpi.fr/api"
_CACHE_NS = "inpi"

#: Shown on the INPI source card when the RNE has no record for the SIREN
#: (the KvK ``_COVERAGE_404`` pattern). Worded as "usually": the ordinary case
#: is an association or a foundation, but a 404 alone does not prove which.
COVERAGE_404: str = (
    "Not in the Registre National des Entreprises. The RNE covers businesses "
    "with a commercial, craft, agricultural or independent activity, so "
    "associations and foundations without one are not registered there and "
    "INPI has no record for this SIREN. This usually reflects the register's "
    "coverage, not a lookup error. INSEE's Sirene card shows this unit."
)

# GLEIF Registration Authority codes that file a French SIREN in
# ``registeredAs``: Sirene (INSEE) — the dominant one, and the code
# ``ra_codes.RA_BY_COUNTRY["FR"]`` scopes a reverse lookup to — the
# Registre du Commerce et des Sociétés (Infogreffe), and the Registre national
# des entreprises (INPI), added in GLEIF's RA list v1.9 (Phase 265).
INPI_RA_CODE: str = "RA000189"
INFOGREFFE_RA_CODE: str = "RA000192"
RNE_RA_CODE: str = "RA001129"
INPI_RA_CODES: frozenset[str] = frozenset(
    {INPI_RA_CODE, INFOGREFFE_RA_CODE, RNE_RA_CODE}
)

# In-process lock to prevent concurrent token-refresh races.
_TOKEN_LOCK = asyncio.Lock()


_SIREN_DIGITS = re.compile(r"[0-9]{1,9}")


def normalise_siren(siren: str) -> str:
    """Normalise a SIREN number: remove all whitespace, zero-pad to 9 digits.

    ``"542 051 180"`` → ``"542051180"``. Whitespace anywhere is removed —
    including a no-break or narrow no-break space, which a French thousands
    separator can be. Raises ``ValueError`` for anything that is not then one
    to nine ASCII digits, so the lookup pipeline skips the adapter instead of
    requesting a URL the register cannot answer. Returns a string: a SIREN can
    start with zero (John Deere SAS, ``086 280 393``).
    """
    compact = re.sub(r"\s+", "", siren or "")
    if not _SIREN_DIGITS.fullmatch(compact):
        raise ValueError(f"not a SIREN: {siren!r}")
    return compact.zfill(9)


def siren_spellings(siren: str) -> tuple[str, ...]:
    """Both ways GLEIF writes a SIREN: plain and grouped in threes.

    GLEIF's ``registeredAs`` filter matches the stored string exactly, so a
    reverse lookup for ``542051180`` finds nothing when the record holds
    ``542 051 180``. Returns the input unchanged (one spelling) when it is not
    a SIREN.
    """
    try:
        plain = normalise_siren(siren)
    except ValueError:
        return (siren.strip(),)
    return (plain, f"{plain[:3]} {plain[3:6]} {plain[6:]}")


#: Keys whose whole value is beneficial ownership data in the RNE schema. The
#: flag-per-row form (``beneficiaireEffectif`` on a ``pouvoirs`` entry) is the
#: one documented; a plural block is dropped too in case the account's scope
#: ever returns one.
_BO_BLOCK_KEYS = frozenset({"beneficiairesEffectifs", "beneficiaireEffectifs"})
_BO_TRUE_STRINGS = frozenset({"true", "oui", "o", "1"})


def _is_bo_flag(value: Any) -> bool:
    if value is True:
        return True
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return value == 1
    if isinstance(value, str):
        return value.strip().lower() in _BO_TRUE_STRINGS
    return False


def strip_beneficial_owners(data: Any) -> Any:
    """Return a copy of an RNE payload with every beneficial-owner row removed.

    French law (Loi Sapin II / décret 2017-1094) forbids OpenCheck from
    republishing RNE beneficial ownership data. Until Phase 262 the adapter
    returned the RNE ``company`` payload unchanged and BO rows were dropped
    only in the BODS mapper — but ``/deepen`` hands the raw payload to the
    Data drawer, and the payload was cached as received. Whether OpenCheck's
    RNE account is ever sent BO rows is unconfirmed; they are stripped
    regardless.

    Walks the whole payload, not just ``composition.pouvoirs``: the RNE also
    carries historical formalities, and a BO row there is just as restricted.
    A list item that is a mapping with a truthy ``beneficiaireEffectif`` is
    dropped; a plural BO block key is dropped with its value. Idempotent.
    """
    if isinstance(data, dict):
        return {
            key: strip_beneficial_owners(value)
            for key, value in data.items()
            if key not in _BO_BLOCK_KEYS
        }
    if isinstance(data, list):
        return [
            strip_beneficial_owners(item)
            for item in data
            if not (isinstance(item, dict) and _is_bo_flag(item.get("beneficiaireEffectif")))
        ]
    return data


class InpiAdapter(SourceAdapter):
    """Source adapter for INPI — French national company register (RNE)."""

    id = "inpi"
    supplies = frozenset({"identity", "officers"})

    lookup_derivers = (
        LookupDeriver(INPI_RA_CODES, "siren", normalise_siren),
    )


    def __init__(self) -> None:
        self._cache = Cache()
        self._token: str | None = None

    @property
    def info(self) -> SourceInfo:
        settings = get_settings()
        # live_available requires both allow_live AND credentials
        live = (
            settings.allow_live
            and bool(settings.inpi_username)
            and bool(settings.inpi_password)
        )
        return SourceInfo(
            id=self.id,
            name="INPI — Registre National des Entreprises",
            homepage="https://registre-national-entreprises.inpi.fr/",
            description=(
                "French company data from the Registre National des Entreprises "
                "(RNE), operated by INPI, sourced via the SIREN number."
            ),
            license="Licence Ouverte / Open Licence 2.0",
            attribution=(
                "Contains data from the Registre National des Entreprises (RNE), "
                "INPI — Licence Ouverte / Open Licence 2.0."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=True,
            live_available=live,
            is_national_register=True,
            country="FR",
        )

    # ------------------------------------------------------------------
    # Search — identifier-keyed, not name-searchable.
    # ------------------------------------------------------------------

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        """Name search is not supported — returns an empty list.

        INPI entities are reached via their SIREN number (from GLEIF
        ``registeredAs``), not by free-text name.
        """
        return []

    # ------------------------------------------------------------------
    # Fetch
    # ------------------------------------------------------------------

    async def fetch(self, hit_id: str) -> dict[str, Any]:
        """Return the RNE company record for a SIREN number.

        ``hit_id`` must be a SIREN (string, with or without leading zeros or
        spaces).  Returns a stub bundle when live mode is disabled or when
        the company's ``diffusionINSEE`` field is ``"N"`` (non-diffusable),
        and a not-found bundle (``company: None``, ``not_found: True``) when
        the RNE holds no record for the SIREN.
        """
        siren = normalise_siren(hit_id)
        cache_key = f"{_CACHE_NS}/company/{siren}"

        cached = self._cache.get_payload(cache_key)
        if cached is not None:
            # _make_bundle strips BO rows, so an entry cached before Phase 262
            # with BO rows in it is still never served raw.
            data = cached[0]
            return self._make_bundle(siren, data)

        if not self.info.live_available:
            return {
                "source_id": self.id,
                "siren": siren,
                "company": None,
                "is_stub": True,
            }

        data = await self._get_company(siren)
        if data is None:
            # Not in the RNE. Deliberately not cached: an association is never
            # going to appear, but a company registered yesterday will.
            return {
                "source_id": self.id,
                "siren": siren,
                "company": None,
                "is_stub": False,
                "not_found": True,
                "coverage_note": COVERAGE_404,
            }
        # Strip BEFORE caching: a restricted row must not sit on disk either.
        data = strip_beneficial_owners(data)
        self._cache.put(cache_key, data)
        return self._make_bundle(siren, data)

    def _make_bundle(self, siren: str, data: dict[str, Any]) -> dict[str, Any]:
        """Build the bundle dict from a raw RNE API response.

        Companies with ``diffusionINSEE == "N"`` are non-diffusable:
        their data must not be redistributed, so we return a stub.
        """
        if (data.get("diffusionINSEE") or "").upper() == "N":
            return {
                "source_id": self.id,
                "siren": siren,
                "company": None,
                "is_stub": True,
                "non_diffusable": True,
            }
        return {
            "source_id": self.id,
            "siren": siren,
            "company": strip_beneficial_owners(data),
            "is_stub": False,
        }

    # ------------------------------------------------------------------
    # HTTP with token auth
    # ------------------------------------------------------------------

    async def _get_company(self, siren: str) -> dict[str, Any] | None:
        """GET /api/companies/{siren}, refreshing the Bearer token on 401.

        Returns ``None`` on 404 — the RNE has no record for this SIREN, which
        is the ordinary answer for an association or a foundation. Every other
        failure still raises and surfaces as a source error.
        """
        token = await self._ensure_token()
        async with build_client() as client:
            response = await client.get(
                f"{_API_BASE}/companies/{siren}",
                headers={"Authorization": f"Bearer {token}"},
            )
            if response.status_code == 401:
                # Token expired — refresh once and retry. The stale token has
                # to be passed in: without it the refresh sees a cached token
                # and hands the expired one straight back (see below).
                token = await self._refresh_token(stale=token)
                response = await client.get(
                    f"{_API_BASE}/companies/{siren}",
                    headers={"Authorization": f"Bearer {token}"},
                )
            if response.status_code == 404:
                return None
            response.raise_for_status()
            return response.json()

    async def _ensure_token(self) -> str:
        """Return the cached token, obtaining one first if needed."""
        if self._token:
            return self._token
        return await self._refresh_token()

    async def _refresh_token(self, *, stale: str | None = None) -> str:
        """Authenticate and store a fresh Bearer token in-process.

        ``stale`` is the token the caller just found rejected. It is what makes
        a forced refresh possible: the double-checked-locking guard below is
        correct for the race it was written for — two coroutines both needing a
        FIRST token, only one of which should log in — but called from the 401
        path ``self._token`` is still set to the expired token, so an
        unconditional "return the cached one" handed the dead token straight
        back. The retry then re-sent it, got 401 again, and raised.

        Because the token is fetched once per process and never cleared, that
        made INPI work from deploy until first expiry and fail on every French
        lookup afterwards until the service restarted — while the weekly sweep,
        which starts a fresh process each run, only ever exercised the
        first-login path and reported the source healthy.

        Comparing against ``stale`` keeps both properties: a caller that lost
        the lock finds a token that is no longer the one it saw rejected, and
        uses it instead of logging in again.
        """
        async with _TOKEN_LOCK:
            if self._token is not None and self._token != stale:
                # Someone else refreshed while we waited for the lock.
                return self._token

            settings = get_settings()
            async with build_client() as client:
                response = await client.post(
                    _AUTH_URL,
                    json={
                        "username": settings.inpi_username,
                        "password": settings.inpi_password,
                    },
                )
                response.raise_for_status()
                payload = response.json()

            token: str = payload["token"]
            self._token = token
            return token
