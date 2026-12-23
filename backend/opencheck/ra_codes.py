"""Country → GLEIF Registration Authority dispatch, in one place.

Every reverse lookup OpenCheck runs — national registration number to LEI —
has to answer one question first: *which* registration authority should the
GLEIF query be scoped to? Getting it wrong does not raise; it appends
``filter[entity.registeredAt]=<wrong code>`` and returns an empty result set,
which reads as an absent company rather than a defect.

That failure mode is why this module exists. The mapping had been written out
four times — ``routers/lookup.py``, ``routers/search.py``, ``sources/gleif.py``
and ``frontend/src/lib/raCodes.ts`` — and by 2026-08-28 every copy had drifted
separately: twenty wrong values between them, each one a real code belonging to
a different authority. Phase 140 corrected all four. Phase 141 removes the
premise, because correcting copies does not stop them diverging again.

**Two questions, not one.** Phase 140 fixed the values and left the shape,
and the shape was the remaining half of the bug: the country map and the
prefix rule lived in different modules and only one entry point consulted
both. ``/search``'s Companies House → LEI bridge applied the prefix rule;
``/resolve-national-id`` went straight to the flat country map, so
``country="GB"`` sent a Scottish number to the England & Wales authority and
found nothing. Both now go through :func:`ra_code_for`.

**Sub-registries are data, not a special case.** GB is the only country that
needs one today, but expressing it as a table rather than an ``if`` means the
frontend can mirror the same declaration and ``tests/test_ra_codes.py`` can
check the two agree — which is the only mechanism that has ever caught these
copies drifting.

Every code here was verified against **live GLEIF records** — reading
``registeredAt.id`` off real entities via ``filter[entity.legalAddress.country]``
— and not against the RA catalogue, which only says which authorities exist.
``filter[country]`` on that catalogue endpoint is silently ignored and returns
the unfiltered global list, so spot-checking a code that way appears to confirm
whatever you already believed. That is the most likely origin of the original
values, and it is worth knowing before changing anything below.
"""

from __future__ import annotations

import re
from typing import NamedTuple

__all__ = [
    "RA_BY_COUNTRY",
    "is_ra_scheme",
    "SUB_REGISTRIES",
    "SubRegistry",
    "ch_ra_code",
    "ra_code_for",
]


#: Country (ISO 3166-1 alpha-2) → the GLEIF Registration Authority code that
#: scopes a reverse lookup for that country. Where a country files companies
#: under several authorities this is the **dominant** one; :data:`SUB_REGISTRIES`
#: refines it from the registration number. Pass an explicit ``ra_code`` to
#: target a specific authority directly.
RA_BY_COUNTRY: dict[str, str] = {
    "GB": "RA000585",  # UK Companies House (England & Wales) — see SUB_REGISTRIES
    "NL": "RA000463",  # KvK (Netherlands)
    "NO": "RA000472",  # Brønnøysund / Brreg (Norway)
    "NZ": "RA000466",  # Companies Office (New Zealand)
    "IE": "RA000402",  # CRO (Ireland)
    "LV": "RA000423",  # UR (Latvia)
    "LT": "RA000430",  # JAR (Lithuania)
    "CY": "RA000161",  # DRCOR Companies Section (Cyprus)
    "SI": "RA000529",  # Slovenian Business Register (AJPES) — bare ten digits
    "AR": "RA000009",  # ARCA (formerly AFIP) — the CUIT; RA000010 (the
    # Registro Nacional de Sociedades) and RA000800 (CNV) file the same CUIT;
    # GleifAdapter.search_by_local_id widens an Argentine scope to all three.
    "PE": "RA000689",  # SUNAT — the RUC; RA000482 (SUNARP, for most of its
    # records), RA000979 (SMV) and RA000980 (SBS) file the same RUC;
    # GleifAdapter.search_by_local_id widens a Peruvian scope to all four.
    "JP": "RA000412",  # Legal Affairs Bureau — the 12-digit 会社法人等番号;
    # RA001075 (the NTA's Corporate Number Publication Site) files the 13-digit
    # corporate number of the same body. GleifAdapter.search_by_local_id
    # widens a Japanese scope to both and tries both spellings; RA000413 (the
    # FSA's funds) is never included.
    "IL": "RA000406",  # Registrar of Companies, Israel Corporations Authority —
    # one authority files companies and partnerships alike (bare 9 digits).
    "FR": "RA000189",  # Sirene / INSEE (France) — RA000192 Infogreffe and
    # RA001129 the RNE (GLEIF RA list v1.9) file the same SIREN;
    # GleifAdapter.search_by_local_id widens a French scope to all three
    # (Phases 205, 265), and the frontend mirrors that through the FR entry's
    # ``sameNumberAuthorities`` in raCodes.ts.
    "SE": "RA000544",  # Bolagsverket (Sweden)
    "EE": "RA000181",  # ariregister (Estonia)
    "BE": "RA000025",  # BCE/KBO (Belgium)
    "AT": "RA000017",  # Firmenbuch (Austria)
    "PL": "RA000484",  # KRS (Poland)
    "CZ": "RA000163",  # Commercial Register — the 8-digit IČO (Czechia)
    "SK": "RA000526",  # RPO (Slovakia)
    "SG": "RA000523",  # ACRA (Singapore)
    "CA": "RA000072",  # Corporations Canada
    "DK": "RA000170",  # CVR (Denmark)
    "HR": "RA000156",  # Sudski registar (Croatia)
    "MT": "RA000443",  # Malta Business Registry
    "BR": "RA000681",  # Receita Federal CNPJ (Brazil)
    "GR": "RA000685",  # ΓΕΜΗ — General Commercial Registry (Greece)
    "RS": "RA000517",  # APR — Business Registers Agency (Serbia)
    "TW": "RA000551",  # Ministry of Economic Affairs company register (Taiwan).
    # RA001009 (Financial Supervisory Commission) files funds' tax numbers.
    "BG": "RA000065",  # Commercial Register (Registry Agency, Bulgaria) — the
    # 9-digit ЕИК; RA000730 (BULSTAT) and RA000731 (public-benefit non-profits)
    # file the same number; GleifAdapter.search_by_local_id widens a Bulgarian
    # scope to all three. RA000066 (FSC funds) is never included.
    "UA": "RA000567",  # ЄДР — Unified State Register (Ukraine). RA001026 (NSSMC)
    # and RA001027 (National Bank) file the same EDRPOU — 15 % of Ukrainian
    # LEIs; GleifAdapter.search_by_local_id widens a Ukrainian scope to all
    # three, and the frontend mirrors that through the UA entry's
    # ``sameNumberAuthorities`` in raCodes.ts (the French arrangement).
}


class SubRegistry(NamedTuple):
    """One authority within a country, selected by registration-number prefix."""

    prefixes: tuple[str, ...]
    ra_code: str
    label: str


#: Countries whose companies are filed under more than one authority, where the
#: registration number's prefix says which. Rules are tried in order; a number
#: matching none of them keeps the country's default from :data:`RA_BY_COUNTRY`.
#:
#: Companies House is the only such country OpenCheck covers. Its three
#: authorities are ``RA000585`` England & Wales, ``RA000586`` Northern Ireland
#: and ``RA000587`` Scotland — confirmed against real records (THON MARITIME
#: LTD, ``registeredAs "SC651281"``, sits under RA000587). ``RA000591`` is
#: **The Pensions Regulator** and not a company registry at all; it sat here as
#: Northern Ireland's code until Phase 140, and ``tests/test_ra_codes.py``
#: now fails if it reappears in any mapping.
SUB_REGISTRIES: dict[str, tuple[SubRegistry, ...]] = {
    "GB": (
        # Scottish limited companies are SC; Scottish limited partnerships and
        # qualifying partnerships are SO and SF.
        SubRegistry(("SC", "SO", "SF"), "RA000587", "Companies House — Scotland"),
        # Northern Irish companies are NI; NC and R0 are older registrations
        # carried over from the pre-2009 Belfast registry.
        SubRegistry(("NI", "NC", "R0"), "RA000586", "Companies House — Northern Ireland"),
    ),
}


def ch_ra_code(company_number: str) -> str:
    """Return the GLEIF Registration Authority code for a Companies House number.

    A thin, well-named alias for ``ra_code_for("GB", company_number)``, kept
    because the Companies House → LEI bridge in ``routers/search.py`` reads
    better with it and because ``opencheck.app`` re-exports the name.
    """
    return ra_code_for("GB", company_number)


def ra_code_for(country: str, number: str = "") -> str:
    """Return the RA code a reverse lookup should be scoped to.

    ``country`` is an ISO 3166-1 alpha-2 code; ``number`` is the national
    registration number, used only to pick between a country's sub-registries.
    Returns ``""`` for a country OpenCheck has no mapping for — the caller
    then queries GLEIF unscoped, which is a wider search rather than a wrong
    one.

    Passing no ``number`` yields the country's dominant authority. That is the
    right answer for "which registry is this country's", and the wrong one for
    "which registry is *this company* in" — so callers that have the number
    should always pass it.
    """
    code = country.strip().upper()
    default = RA_BY_COUNTRY.get(code, "")

    upper = (number or "").strip().upper()
    if upper:
        for rule in SUB_REGISTRIES.get(code, ()):
            if upper.startswith(rule.prefixes):
                return rule.ra_code

    return default


_RA_SCHEME_RE = re.compile(r"^RA\d{6}$")


def is_ra_scheme(scheme: str | None) -> bool:
    """True for an identifier ``scheme`` that is a bare GLEIF Registration
    Authority code (``RA000473``).

    Since Phase 239 the GLEIF mapper names a registration number it has no
    org-id scheme for by the RA code that issued it, where it used to leave
    the scheme blank. Everything that bridged a *blank* scheme to the same
    number under a register's own label (``JUR:<country>:<number>`` in the
    reconciler, ``REGISTER:<country>`` in the consistency check) treats an RA
    code the same way — it is the same number, now with its authority named.
    """
    return bool(_RA_SCHEME_RE.match((scheme or "").strip().upper()))
