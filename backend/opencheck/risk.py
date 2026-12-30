"""Deterministic risk-signal rules.

OpenCheck never invents risk — it surfaces what the open data already
asserts. Every rule is keyed off either a raw source payload (topics,
collections, positions) or BODS v0.4 statements assembled by the
mapper. The structural rules track the elements regulators use to judge
ownership complexity — see "Structural complexity signals" below — without
asserting that any one regime's threshold has been met.

Source-derived signals
======================

* ``PEP`` — politically exposed person.
  Fires when:
    - OpenSanctions hit has a ``role.pep`` family topic
    - EveryPolitician hit (the dataset is, by construction, PEPs only)
    - Wikidata person bundle (``/deepen``) has at least one position
      with no end date — i.e. a *currently held* office

* ``SANCTIONED`` — the entity is itself the subject of a sanctions listing.
  Fires only when an OpenSanctions hit/bundle has a direct ``sanction``
  topic.

* ``COUNTER_SANCTIONED`` — designated under a counter-sanctions regime.
  Fires on the OpenSanctions ``sanction.counter`` topic: a listing issued
  by a state with weak democratic institutions, typically as a punitive
  response to foreign sanctions or to suppress domestic opposition.
  Structurally a direct listing of the entity — which is why it sat inside
  ``SANCTIONED`` until Phase 105 — but a materially different fact. It is
  not a designation by an authority most users owe an obligation to, and
  appearing on such a list is frequently a *consequence* of journalism,
  sanctions enforcement or human-rights work. Ranked at the bottom of the
  sanctions ladder in a deliberately non-red palette so it reads as
  context rather than as an adverse finding.

* ``SANCTIONS_CONTROLLED`` — inside a sanctioned party's ownership chain:
  a direct or indirect subsidiary, asset or vessel. Fires on the
  OpenSanctions ``sanction.control`` topic, which carries no percentage
  threshold and no depth limit (an end-dated holding stops the chain).
  The starting point for an ownership-and-control test such as OFAC's
  50 Percent Rule — not the answer to one. Ranked between ``SANCTIONED``
  and ``SANCTIONS_LINKED``: being *owned by* a designated party is a
  materially stronger fact than standing next to one.

* ``SANCTIONS_LINKED`` — adjacent to a sanctioned party but neither
  designated nor owned by one. Fires on the OpenSanctions
  ``sanction.linked`` topic (and, conservatively, on any unrecognised
  ``sanction.*`` subtopic). Kept distinct from ``SANCTIONED`` so an
  associated entity (e.g. Vale S.A.) is never reported as sanctioned, and
  suppressed when ``SANCTIONS_CONTROLLED`` fires because upstream declares
  it a superset of ``sanction.control``.

* ``DEBARMENT`` — on an exclusion list: public contracts, development bank
  funding, a US health programme or another list the summary names. Fires on
  the OpenSanctions ``debarment`` topic. A confirmed adverse listing, distinct
  from sanctions.
* ``INVESTOR_EXCLUSION`` — ``kind="context"``. The same topic, set by an
  investor's list of companies it will not hold.

* ``OFFSHORE_LEAKS`` — appears in an ICIJ-style leak.
  Fires for OpenAleph hits whose collection is one of the known leak
  collections (Panama / Paradise / Pandora / Bahamas / Offshore Leaks).

* ``OPAQUE_OWNERSHIP`` — a party exists whose identity is deliberately
  withheld or could not be obtained. Fires on: GLEIF ``NON_PUBLIC``-family
  reporting exceptions (a known consolidating parent is not published);
  ``anonymousPerson`` / ``anonymousEntity`` statements (e.g. Companies
  House super-secure PSCs); and relationships whose unspecified
  ``interestedParty`` reason says an owner exists but is unidentified or
  withholding information. Deliberately does NOT fire on ``unknownPerson``
  / ``unknownEntity`` statements or on GLEIF's benign exception reasons —
  see ``GLEIF_REPORTING_EXCEPTION``.

* ``GLEIF_REPORTING_EXCEPTION`` — ``kind="context"``. A GLEIF Level 2
  reporting exception from the benign/structural family
  (``NATURAL_PERSONS``, ``NO_KNOWN_PERSON``, ``NON_CONSOLIDATING``,
  ``NO_LEI``): permitted reasons under the LEI ROC policy for having no
  accounting-consolidation parent record. Informational only — GLEIF
  relationships record accounting consolidation, not beneficial
  ownership, and only entities (never people) are identified in them.

Structural complexity signals (BODS v0.4 derived)
=================================================

OpenCheck's own indicators of how complex an ownership structure is. They
are deliberately regime-neutral: each one describes something observable in
the BODS graph, and none of them asserts that a legal threshold has been met.
Each fires independently so a UI can show them as discrete chips.

They line up with the four "elements that may increase complexity" in
Article 11(4) of AMLA's **final draft** CDD RTS (Art 28(1) AMLR, 30 Sep
2026) — (a) intermediate layers, (b) legal arrangements in any of those
layers, (c) the customer or a layer entity registered in a high-risk
jurisdiction, (d) nominees involved in the structure — but the RTS is one
framework among several that look at the same facts, and since Phase 272
the signal text no longer names it. The mapping lives in
``docs/risk-signals.md`` § "Regulatory crosswalk".

What the final draft removed, and OpenCheck therefore no longer claims:
there is no definition of a "complex structure" and no threshold, so no
composite signal says a structure "meets" one; "registered outside the EU"
is no longer an element (being non-EU is context, never risk); and the
subjective "obfuscation" condition left CDD for an optional enhanced due
diligence measure (Art 21(d)).

* ``TRUST_OR_ARRANGEMENT`` — the subject or an ``entityStatement`` above it
  on the ownership chain whose entityType is ``arrangement``, or whose
  ``legalForm``/``entitySubtype``/``details`` mentions ``trust`` or
  ``anstalt``. Subsidiaries never count, neither does a subject GLEIF files as
  a fund (a unit trust fund), and a foundation never does, as the subject or
  above it (Stephen, 29 Dec 2026).
* ``NON_EU_JURISDICTION`` — ``kind="context"``. An entity on the ownership
  chain above the subject registered outside the EU+EEA set. A structural
  observation only; it feeds no other signal.
* ``NOMINEE`` — any ``relationshipStatement`` with an interest type or
  ``details`` field mentioning ``nominee``, a ``personStatement`` whose
  names/details mention nominee, or a filed nominee code.
* ``COMPLEX_OWNERSHIP_LAYERS`` — the chain of entities above the subject
  has two or more intermediate corporate layers (three or more entities
  counting the subject). Its evidence also records which other complexity
  elements sit on that chain — ``evidence.complexity_elements`` — so the
  chip can say "3 intermediate layers, with a nominee and a high-risk
  jurisdiction on the chain" without inventing a verdict on top.
* ``POSSIBLE_OBFUSCATION`` — advisory (``low``): withheld or unidentified
  parties combined with layered ownership. Whether there is a legitimate
  rationale cannot be judged from data; the summary points to an analysis
  of the structure's rationale as an enhanced due diligence step.

Retired: ``COMPLEX_CORPORATE_STRUCTURE`` (Phase 272) — the consultation
draft's "≥3 layers and more than one condition" composite. Never emitted
now; the constant survives so stored reports, watch snapshots and batch rows
that carry it still resolve, and see ``RETIRED_SIGNAL_CODES``.

Each signal is intentionally explained — confidence + a one-line
``summary`` + the ``evidence`` dict — because users want to be told
*why* something is flagged, not just see a red dot.

Confidence ladder
-----------------

* ``high`` — the source asserts it directly (e.g. ``topic == sanction``,
  ``entityType == arrangement``).
* ``medium`` — strong proxy (e.g. ICIJ leak collection, a BODS chain with
  two or more intermediate layers).
* ``low`` — advisory inference, requires human review (e.g.
  ``POSSIBLE_OBFUSCATION``).
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from . import debarment as _debarment
from . import pep_wording
from . import sanction_dates as _sanction_dates
from . import trade_risk as _trade_risk
from . import default_address as _default_address
from . import identity_overdue as _identity_overdue
from . import shared_address as _shared_address
from . import ownership_math as _ownership_math
from .bods import jurisdiction as _bods_jurisdiction
from .bods.components import without_summaries
from .bods.lifecycle import statement_lifecycle
from .bods.mapper import GLEIF_FUND_DETAILS, GLEIF_UNDISCLOSED_REASONS, SOURCE_NAMES
from .bods.mapper import _stable_id as _bods_stable_id
from .bods.nominees import NOMINEE_NATURE_CODES, is_nominee_nature
from .bods.refs import Iterable
from .bods.refs import resolver as _refs_resolver
from .config import get_settings
from .sources import SearchKind, SourceHit
from .topics import topic_phrase

_LOG = logging.getLogger(__name__)


# Codes — source-derived
PEP = "PEP"
SANCTIONED = "SANCTIONED"
COUNTER_SANCTIONED = "COUNTER_SANCTIONED"
SANCTIONS_CONTROLLED = "SANCTIONS_CONTROLLED"
SANCTIONS_LINKED = "SANCTIONS_LINKED"
#: Phase 342 — the sanctions 50% rule, computed (``opencheck.sanctions_ownership``).
#: ``SANCTIONS_OWNERSHIP_TEST`` (risk): the low ends of the stated
#: shareholdings of parties designated under OFAC, the EU or the UK meet that
#: regime's ownership test. ``SANCTIONS_OWNERSHIP_TEST_POSSIBLE`` (context):
#: they may meet it (the high ends do), or would if a name-only match were
#: confirmed. Neither says the company is sanctioned.
SANCTIONS_OWNERSHIP_TEST = "SANCTIONS_OWNERSHIP_TEST"
SANCTIONS_OWNERSHIP_TEST_POSSIBLE = "SANCTIONS_OWNERSHIP_TEST_POSSIBLE"
DEBARMENT = "DEBARMENT"
#: ``kind="context"``. An investor (Norway's sovereign wealth fund) will not
#: hold the company. OpenSanctions files it under ``debarment``; it is not one.
INVESTOR_EXCLUSION = "INVESTOR_EXCLUSION"
#: Enforcement, regulatory and crime topics on the subject's OWN OpenSanctions
#: record (Notion "Enforcement, regulatory-action and financial-crime
#: OpenSanctions topics on the subject should raise a signal"). Read only
#: from a record that carries the looked-up LEI and is not a branch's record
#: — never from a name match, never from a related-party screen (Stephen,
#: 20 Oct 2026). ``CRIME_RECORD`` (risk): a ``crime`` / ``crime.*`` topic.
#: ``REGULATORY_ACTION`` / ``REGULATORY_WARNING`` (context): ``reg.action`` /
#: ``reg.warn`` — a supervisor's action or notice, which the record does not
#: grade, so it is stated and never counted as a finding.
CRIME_RECORD = "CRIME_RECORD"
REGULATORY_ACTION = "REGULATORY_ACTION"
REGULATORY_WARNING = "REGULATORY_WARNING"
EXPORT_CONTROLLED = "EXPORT_CONTROLLED"
EXPORT_CONTROL_LINKED = "EXPORT_CONTROL_LINKED"
EXPORT_RISK = "EXPORT_RISK"
#: ``kind="context"``. The same ``export.risk`` tag, set only by a campaign or
#: research group's list (``trade_risk.claims``; Stephen, 24 Dec 2026).
TRADE_RISK_REPORTED = "TRADE_RISK_REPORTED"
OFFSHORE_LEAKS = "OFFSHORE_LEAKS"
OPAQUE_OWNERSHIP = "OPAQUE_OWNERSHIP"

# Code — GLEIF Level 2 reporting exception, benign family (BODS/raw-derived).
# ``kind="context"``: the LEI ROC policy defines these as *permitted* reasons
# not to report an accounting-consolidation parent (controlled directly by
# natural persons, diversified shareholding, non-consolidating parents, or a
# parent without an LEI). Surfaced so a reviewer sees WHY no parent appears
# in GLEIF — but never presented as a risk finding.
GLEIF_REPORTING_EXCEPTION = "GLEIF_REPORTING_EXCEPTION"

# Codes — ownership structure (BODS-derived). One fires when an owner /
# controlling party above the subject is modelled as a state or state body
# (BODS entityType 'state'/'stateBody', per the SOE modelling requirement):
# STATE_CONTROLLED (risk) at 50% or more or on a stated control right
# (``state_control``), STATE_SHAREHOLDER (context) on a stated share that does
# not reach it, STATE_OWNERSHIP_UNSTATED (context) when no share is stated
# (Stephen, 24 Dec 2026). Presence-only,
# corroborating — the state nodes come from Wikidata, GEM, the EITI SOE
# database, OpenSanctions' public bodies and (Phase 240) any owner whose LEI
# GLEIF files as a resident government entity; every one covers part of the
# world, so its absence means nothing. At most one signal per code per lookup,
# one holding per state (``merge_state_signals``), and a state is in one of
# them only. Medium confidence; not a structural complexity element.
STATE_CONTROLLED = "STATE_CONTROLLED"
STATE_SHAREHOLDER = "STATE_SHAREHOLDER"
STATE_OWNERSHIP_UNSTATED = "STATE_OWNERSHIP_UNSTATED"
STATE_OWNERSHIP_CODES = (STATE_CONTROLLED, STATE_SHAREHOLDER, STATE_OWNERSHIP_UNSTATED)

# Codes — structural complexity (BODS-derived)
TRUST_OR_ARRANGEMENT = "TRUST_OR_ARRANGEMENT"
NON_EU_JURISDICTION = "NON_EU_JURISDICTION"
NOMINEE = "NOMINEE"
COMPLEX_OWNERSHIP_LAYERS = "COMPLEX_OWNERSHIP_LAYERS"
POSSIBLE_OBFUSCATION = "POSSIBLE_OBFUSCATION"

#: Retired in Phase 272 and never emitted. The consultation draft of AMLA's
#: CDD RTS defined a "complex corporate structure" (old Art 12(1)); the final
#: draft of 30 Sep 2026 dropped the definition and the threshold, so a chip
#: saying a structure "meets" it would assert a rule that does not exist.
#: The constant stays because saved reports, watchlist snapshots and batch
#: rows written before Phase 272 carry the code.
COMPLEX_CORPORATE_STRUCTURE = "COMPLEX_CORPORATE_STRUCTURE"

#: Codes the engine has stopped emitting on purpose. A stored snapshot that
#: carries one of these did not see a company improve when it vanishes — the
#: rule was withdrawn — so the watchlist does not report its absence as a
#: retired finding.
RETIRED_SIGNAL_CODES: frozenset[str] = frozenset({COMPLEX_CORPORATE_STRUCTURE})

#: Complexity-element labels carried in
#: ``COMPLEX_OWNERSHIP_LAYERS.evidence.complexity_elements[].element``.
ELEMENT_ARRANGEMENT = "arrangement"
ELEMENT_HIGH_RISK_JURISDICTION = "high_risk_jurisdiction"
ELEMENT_NOMINEE = "nominee"

# Codes — jurisdiction-list signals (BODS-derived).
#
# These are the ONLY geographic risk claims OpenCheck makes, and each
# comes from an authoritative, externally maintained, dated list. Being
# outside the EU is not itself one of them — see NON_EU_JURISDICTION,
# which is classified ``kind="context"``.
FATF_BLACK_LIST = "FATF_BLACK_LIST"
FATF_GREY_LIST = "FATF_GREY_LIST"
EU_HIGH_RISK_THIRD_COUNTRY = "EU_HIGH_RISK_THIRD_COUNTRY"
#: Phase 319 — Annex I of the EU list of non-cooperative jurisdictions for
#: tax purposes. A tax-governance list, not an AML one: it is a risk signal
#: (Stephen, 10 Oct 2026) but at medium confidence and the lowest graph
#: severity of the four lists, and its summary says it carries no AML
#: enhanced-due-diligence obligation. See ``EU_TAX_NON_COOPERATIVE_CODES``.
EU_TAX_NON_COOPERATIVE = "EU_TAX_NON_COOPERATIVE"

#: The early-filing ticket (16 Dec 2026) — ``kind="context"``. Companies House
#: shows an officer or individual PSC of the subject whose identity
#: verification statement is past the register's due date. Built by
#: ``identity_overdue.py`` from the mapper's ``status: "overdue"`` annotations;
#: carries an early 2025 confirmation statement as a dated fact. Never a risk
#: finding (Stephen, 16 Dec 2026): 15% of active private limited companies had
#: an individual PSC in this state when it was measured.
IDENTITY_VERIFICATION_OVERDUE = "IDENTITY_VERIFICATION_OVERDUE"

#: The default-address ticket (30 Dec 2026) — ``kind="context"``. The company's
#: registered office is one of Companies House's three default addresses, where
#: the registrar moves a company whose own address was not appropriate. Built by
#: ``default_address.py`` from the profile alone. Never a risk finding.
REGISTERED_OFFICE_DEFAULT_ADDRESS = "REGISTERED_OFFICE_DEFAULT_ADDRESS"

#: The shared-address ticket (30 Dec 2026) — ``kind="context"``. A hundred or
#: more live companies on the subject's register have its registered address,
#: by ``shared_address.py``'s monthly counts from bulk register files. About
#: four in ten Irish and a third of UK companies with an LEI: never a risk finding.
SHARED_ADDRESS = "SHARED_ADDRESS"

#: Read off the looked-up company's own record only (Stephen, 30 Dec 2026):
#: a company reached by expanding the graph does not carry them.
SUBJECT_ONLY_CODES: frozenset[str] = frozenset(
    {REGISTERED_OFFICE_DEFAULT_ADDRESS, SHARED_ADDRESS}
)

#: Phase 273 — ``kind="context"``. Subsidiaries (entities BELOW the subject)
#: registered in a jurisdiction on one of the three lists above. Until Phase
#: 273 those subsidiaries fired the list signals themselves, worded as places
#: the subject's "ownership chain reaches into"; measured on 30 production
#: subjects on 1 Oct 2026, 26 of 33 list-signal firings rested on nothing
#: else. A subsidiary's jurisdiction is not the subject's ownership chain, but
#: it is not nothing either (TotalEnergies' stake in Arctic LNG 2), so it is
#: reported — once per lookup, as context, never as risk or in the verdict.
SUBSIDIARY_LISTED_JURISDICTION = "SUBSIDIARY_LISTED_JURISDICTION"


# Default EU + EEA member states (ISO 3166-1 alpha-2), used ONLY by the
# ``NON_EU_JURISDICTION`` context note. EEA (NO/IS/LI) is included because
# those states apply the EU AML framework. Since Phase 272 nothing else reads
# this set: AMLA's consultation-draft "registered outside the EU" condition
# became "registered in high-risk jurisdictions" in the final draft, which
# OpenCheck answers from the FATF and EU lists below, not from EU membership.
# Keep this list visible rather than buried so reviewers can audit it.
#
# Operators can adjust this at runtime via two env vars (legacy ``AMLA_``
# names, kept so existing deployments keep working):
#
# * ``OPENCHECK_AMLA_EQUIVALENT_JURISDICTIONS`` — comma-separated codes
#   ADDED to the default set (e.g. ``GB,CH`` for UK + Swiss equivalence).
# * ``OPENCHECK_AMLA_EU_EEA_OVERRIDE`` — when set, REPLACES the default
#   set entirely. Use only when you want strict EU-only or a fully custom
#   basis.
DEFAULT_EU_EEA_COUNTRY_CODES: frozenset[str] = frozenset(
    {
        # EU-27
        "AT", "BE", "BG", "HR", "CY", "CZ", "DK", "EE", "FI", "FR",
        "DE", "GR", "HU", "IE", "IT", "LV", "LT", "LU", "MT", "NL",
        "PL", "PT", "RO", "SK", "SI", "ES", "SE",
        # EEA non-EU
        "IS", "LI", "NO",
    }
)

# Back-compat alias — older code (and external callers) imported the
# original constant. Keep the name pointing at the defaults; the rule
# itself now resolves at call-time via ``_eu_eea_codes()``.
EU_EEA_COUNTRY_CODES = DEFAULT_EU_EEA_COUNTRY_CODES


def _split_codes(raw: str | None) -> set[str]:
    if not raw:
        return set()
    return {part.strip().upper() for part in raw.split(",") if part.strip()}


def _eu_eea_codes() -> frozenset[str]:
    """Resolve the active EU+EEA-equivalent jurisdiction set.

    Reads settings every call (settings is itself ``lru_cache``'d, so
    this is cheap and stays in sync if the cache is cleared in tests).
    """
    settings = get_settings()
    if settings.amla_eu_eea_override is not None:
        return frozenset(_split_codes(settings.amla_eu_eea_override))
    extras = _split_codes(settings.amla_equivalent_jurisdictions)
    if not extras:
        return DEFAULT_EU_EEA_COUNTRY_CODES
    return frozenset(DEFAULT_EU_EEA_COUNTRY_CODES | extras)

# FATF High-Risk Jurisdictions subject to a Call for Action ("black list")
# as of the October 2026 plenary (30 October 2026, unchanged since February
# 2026) — Democratic People's Republic of Korea, Iran, Myanmar.
# Source: https://www.fatf-gafi.org/en/publications/High-risk-and-other-monitored-jurisdictions/call-for-action-october-2026.html
FATF_BLACK_LIST_CODES: frozenset[str] = frozenset({"KP", "IR", "MM"})

# FATF Jurisdictions under Increased Monitoring ("grey list") as of the
# October 2026 plenary (30 October 2026).
# October 2026 changes: no additions; removed Bulgaria (BG), Côte d'Ivoire
# (CI), the Democratic Republic of the Congo (CD) and Monaco (MC).
# June 2026 changes: added Bosnia and Herzegovina (BA) and Iraq (IQ); removed
# Algeria (DZ) and Namibia (NA).
# Source: https://www.fatf-gafi.org/en/publications/High-risk-and-other-monitored-jurisdictions/increased-monitoring-october-2026.html
FATF_GREY_LIST_CODES: frozenset[str] = frozenset(
    {
        "AO",  # Angola
        "BA",  # Bosnia and Herzegovina
        "BO",  # Bolivia
        "CM",  # Cameroon
        "HT",  # Haiti
        "IQ",  # Iraq
        "KE",  # Kenya
        "KW",  # Kuwait
        "LA",  # Laos (Lao PDR)
        "LB",  # Lebanon
        "NP",  # Nepal
        "PG",  # Papua New Guinea
        "SS",  # South Sudan
        "SY",  # Syria
        "VE",  # Venezuela
        "VN",  # Vietnam
        "VG",  # British Virgin Islands
        "YE",  # Yemen
    }
)

# EU high-risk third countries — the Annex to Commission Delegated
# Regulation (EU) 2016/1675, as amended. This is a DIFFERENT INSTRUMENT
# from the FATF lists above and is deliberately a separate signal, not a
# widening of the FATF code sets.
#
# Why separate: the EU list is the legally decisive trigger for mandatory
# enhanced due diligence under the AML framework; a FATF listing is not,
# by itself, binding in EU law. The two also diverge in practice, because
# the Commission adopts its updates months after the FATF plenary that
# prompted them:
#
#   * DZ (Algeria) and NA (Namibia) are on this list but were REMOVED
#     from the FATF grey list at the June 2026 plenary; CI (Côte d'Ivoire),
#     CD (DR Congo) and MC (Monaco) likewise at the October 2026 plenary.
#   * MM (Myanmar) is FATF black but sits in the EU's Section I.
#   * BA, IQ, KW, PG are FATF grey but not EU-listed (the Commission
#     adopted the addition of IQ, KW and PG on 7 December 2026 — not yet in
#     force; see "The Commission's update of 7 December 2026" below).
#   * RU (Russian Federation) is EU-listed in Section IV and appears on
#     NO FATF list at all — see the Section IV note below. This is the
#     widest case of the divergence: the EU listing rests on a category
#     the FATF does not have.
#
# Folding them together would make the summary text unable to say which
# instrument applies, and a delisting from one would silently move a
# signal attributed to the other.
#
# Current as of the two delegated regulations that apply from
# 29 January 2026, both published in OJ L of 9 January 2026:
#
#   * (EU) 2026/46 of 3 December 2025 — inserts a new SECTION IV and adds
#     the Russian Federation to it.
#   * (EU) 2026/83 of 4 December 2025 — adds Bolivia and the British
#     Virgin Islands to Section I, and removes Burkina Faso, Mali,
#     Mozambique, Nigeria, South Africa and Tanzania.
#
# Verified against the EUR-Lex consolidated text 02016R1675-20260129.
# Both instruments share an application date, so a date-only staleness
# check does not distinguish them: 2026/46 was missed for seven months
# because "as amended to 29 January 2026" was already true without it.
# Check the AMENDING ACT LIST on EUR-Lex, not the date.
#
# Re-check after each Commission update — they follow FATF plenaries
# (typically February, June, October) at a lag of several months.
# Sources: https://eur-lex.europa.eu/eli/reg_del/2026/46/oj
#          https://eur-lex.europa.eu/eli/reg_del/2026/83/oj/eng
EU_HRTC_INSTRUMENT = (
    "Delegated Regulation (EU) 2016/1675, as amended by (EU) 2026/46 and "
    "(EU) 2026/83, applying from 29 Jan 2026"
)

EU_HIGH_RISK_THIRD_COUNTRY_CODES: frozenset[str] = frozenset(
    {
        # Section I — written commitment + FATF action plan
        "AF",  # Afghanistan
        "DZ",  # Algeria
        "AO",  # Angola
        "BO",  # Bolivia
        "VG",  # British Virgin Islands
        "CM",  # Cameroon
        "CI",  # Côte d'Ivoire
        "CD",  # Democratic Republic of the Congo
        "HT",  # Haiti
        "KE",  # Kenya
        "LA",  # Laos
        "LB",  # Lebanon
        "MC",  # Monaco
        "MM",  # Myanmar
        "NA",  # Namibia
        "NP",  # Nepal
        "SS",  # South Sudan
        "SY",  # Syria
        "TT",  # Trinidad and Tobago
        "VU",  # Vanuatu
        "VE",  # Venezuela
        "VN",  # Vietnam
        "YE",  # Yemen
        # Section II — seeking technical assistance
        "IR",  # Iran
        # Section III — ongoing and substantial risk
        "KP",  # Democratic People's Republic of Korea
        # Section IV — FATF membership suspended (added by (EU) 2026/46)
        "RU",  # Russian Federation
    }
)

# The Commission's update of 7 December 2026 — ADOPTED, NOT YET IN FORCE.
#
# On 7 December 2026 the Commission announced a delegated regulation amending
# the Annex: Iraq, Kuwait and Papua New Guinea are added; Algeria, Côte
# d'Ivoire, the Democratic Republic of the Congo, Monaco and Namibia are
# removed. These follow the FATF: the three additions are on the grey list
# (and so already fire FATF_GREY_LIST), and the five removals left it at the
# June (DZ, NA) and October (CI, CD, MC) 2026 plenaries.
#
# A delegated act under Article 9 of Directive (EU) 2015/849 enters into
# force only if neither the European Parliament nor the Council objects
# within one month of notification (extendable by one month, Article 64),
# and applies 20 days after publication in the Official Journal. The last
# update followed the same path: adopted 3–4 December 2025, published
# 9 January 2026, applying from 29 January 2026. So on the day of the
# announcement the Annex above is still the law, and the codes above are
# deliberately UNCHANGED: Algeria-registered companies still attract
# mandatory enhanced due diligence until the removal applies, and an Iraqi
# one does not yet.
#
# What changes now is what the signals SAY: a hit on a country this update
# removes names the pending removal (``EU_HIGH_RISK_THIRD_COUNTRY``), and a
# FATF grey-list hit on a country it adds names the pending addition
# (``FATF_GREY_LIST`` — the one signal that fires for them today). Each hit
# carries ``eu_pending_change`` (``"removal"`` / ``"addition"``) and the
# signal ``evidence.eu_pending_amendment``. Neither moves a code, so no
# ``watchlist.SIGNAL_RULES`` bump.
#
# WHEN THE ACT IS PUBLISHED in the Official Journal: move the five codes out
# of and the three into ``EU_HIGH_RISK_THIRD_COUNTRY_CODES`` (all three to
# Section I, if the published Annex says so), add the act's number and
# application date to ``EU_HRTC_INSTRUMENT``, empty the two pending sets,
# and bump ``watchlist.SIGNAL_RULES`` with EU_HIGH_RISK_THIRD_COUNTRY in its
# changed codes. Verify against the EUR-Lex consolidated text, not a press
# summary. ``test_risk_amla`` pins the pending sets against the list.
# Source: https://finance.ec.europa.eu/news/commission-updates-list-high-risk-third-countries-support-international-fight-against-financial-2026-12-07_en
EU_HRTC_PENDING_ADOPTED = "7 Dec 2026"
EU_HRTC_PENDING_SOURCE = (
    "https://finance.ec.europa.eu/news/commission-updates-list-high-risk-"
    "third-countries-support-international-fight-against-financial-2026-12-07_en"
)
EU_HRTC_PENDING_ADDITIONS: frozenset[str] = frozenset({"IQ", "KW", "PG"})
EU_HRTC_PENDING_REMOVALS: frozenset[str] = frozenset({"DZ", "CI", "CD", "MC", "NA"})
EU_HRTC_PENDING_NOT_IN_FORCE = (
    "not yet in force: it applies 20 days after publication in the Official "
    "Journal, if the European Parliament and the Council do not object"
)


def _eu_pending_evidence() -> dict[str, Any]:
    """The pending amendment, as carried on a signal's evidence."""
    return {
        "adopted": EU_HRTC_PENDING_ADOPTED,
        "additions": sorted(EU_HRTC_PENDING_ADDITIONS),
        "removals": sorted(EU_HRTC_PENDING_REMOVALS),
        "in_force": False,
        "source": EU_HRTC_PENDING_SOURCE,
    }


def _mark_eu_pending(hits: list[dict[str, Any]], codes: frozenset[str], change: str) -> bool:
    """Mark each hit on a pending country; True when any was marked."""
    marked = False
    for h in hits:
        if h.get("code") in codes:
            h["eu_pending_change"] = change
            marked = True
    return marked


def _eu_pending_sentence(hits: list[dict[str, Any]], change: str) -> str:
    """" The Commission adopted … removing Algeria from the list; it is not
    yet in force …" — empty when no hit carries ``change``."""
    pending = [h for h in hits if h.get("eu_pending_change") == change]
    if not pending:
        return ""
    names = _place_label(pending)
    if change == "removal":
        what = f"removing {names} from the list"
    else:
        what = f"adding {names} to the EU list of high-risk third countries"
    return (
        f" On {EU_HRTC_PENDING_ADOPTED} the European Commission adopted a "
        f"delegated regulation {what}; it is {EU_HRTC_PENDING_NOT_IN_FORCE}."
    )


# Section IV of the Annex, inserted by Delegated Regulation (EU) 2026/46:
# "high-risk third countries which are not identified as being subject to
# calls for action or increased monitoring by the FATF, but whose membership
# in that international standard-setter is suspended".
#
# The FATF suspended the Russian Federation's membership on 24 February 2023
# following the invasion of Ukraine; follow-up runs through the Eurasian
# Group (EAG). Russia is on neither the FATF black nor the FATF grey list,
# so no FATF signal fires for it and this is the only listing OpenCheck can
# report — which is exactly why the summary has to say WHICH kind of listing
# it is rather than asserting that the FATF identified deficiencies.
#
# Deliberately NOT a separate RiskSignal code. Article 29 attaches the same
# mandatory enhanced due diligence to every jurisdiction in the Annex
# regardless of section, and a distinct code would imply a distinct
# obligation, fragment the severity ladder, and need its own chip, colour,
# graph severity and og_image label. The section is a property of the hit,
# carried in ``evidence.jurisdictions[].annex_section``, not a new signal.
#
# Sections I–III need no such treatment: each tracks a FATF listing, so the
# FATF signals already carry the nuance alongside this one. Section IV is
# the only section with no FATF counterpart.
# Source: https://www.fatf-gafi.org/en/countries/detail/Russian-Federation.html
EU_HRTC_SECTION_IV_CODES: frozenset[str] = frozenset({"RU"})

# Phase 319 — the EU list of non-cooperative jurisdictions for tax purposes,
# ANNEX I ONLY, as revised by the Council conclusions of 9 October 2026
# (doc. 13854/26, ECOFIN 4158th meeting). A different instrument from the
# AML list above, and it must never be folded into it: the Council's tax
# list attaches no enhanced-due-diligence obligation, and Russia and Vanuatu
# are on both today — one code for the two would leave the summary unable
# to say which instrument applies.
#
# Annex II (the "state of play": jurisdictions with open commitments) is
# deliberately NOT read (Stephen, 10 Oct 2026). It is a list of promises,
# not a listing; carrying it would put a chip on the British Virgin Islands,
# Panama or Türkiye for commitments they have made. As of 9 Oct 2026 it
# names Türkiye, Jordan, Montenegro, Panama, Viet Nam, the British Virgin
# Islands, Eswatini, Brunei Darussalam, Greenland and Morocco.
#
# GLEIF codes the three US territories as ISO 3166-1 (``GU`` 30 records,
# ``AS`` 3, ``VI`` 66 on 10 Oct 2026; none under ``US-GU`` / ``US-AS`` /
# ``US-VI``). The ISO 3166-2 spellings are folded to the territory code by
# ``_list_code`` in case another source writes them.
#
# The Council revises the list twice a year (February and October); the
# next revision is due in February 2027. Re-check the Annex against the
# Council's own conclusions, not a press summary, and add the Official
# Journal reference once the conclusions are published there.
# Sources: https://www.consilium.europa.eu/en/press/press-releases/2026/10/09/taxation-council-updates-the-eu-list-of-non-cooperative-jurisdictions-for-tax-purposes/
#          https://data.consilium.europa.eu/doc/document/ST-13854-2026-INIT/en/pdf
EU_TAX_LIST_INSTRUMENT = (
    "Council conclusions of 9 Oct 2026 on the revised EU list of "
    "non-cooperative jurisdictions for tax purposes, Annex I"
)

EU_TAX_NON_COOPERATIVE_CODES: frozenset[str] = frozenset(
    {
        "AS",  # American Samoa
        "AI",  # Anguilla
        "GU",  # Guam
        "PW",  # Palau
        "RU",  # Russian Federation
        "TC",  # Turks and Caicos Islands
        "VI",  # US Virgin Islands
        "VU",  # Vanuatu
    }
)

#: ISO 3166-2 subdivision spellings of territories that ISO 3166-1 also codes
#: on their own. A list names the territory; a source may write either.
_TERRITORY_SUBDIVISIONS: dict[str, str] = {
    "US-AS": "AS",
    "US-GU": "GU",
    "US-MP": "MP",
    "US-PR": "PR",
    "US-UM": "UM",
    "US-VI": "VI",
}


def _list_code(code: str | None) -> str:
    """A jurisdiction code as the external lists spell it (upper case, with a
    territory's subdivision code folded to its own ISO 3166-1 code)."""
    code = (code or "").upper()
    return _TERRITORY_SUBDIVISIONS.get(code, code)

#: The lists that make a jurisdiction "high-risk" for the complexity element
#: on ``COMPLEX_OWNERSHIP_LAYERS`` (final draft RTS Art 11(4)(c), which leaves
#: the term undefined). Phase 272 default: the EU's own Article 29 list —
#: the legally decisive one — plus both FATF lists. Operators can narrow it
#: with ``OPENCHECK_HIGH_RISK_JURISDICTION_LISTS`` (comma-separated
#: ``eu``, ``fatf_black``, ``fatf_grey``, ``eu_tax``). The standalone list
#: signals are unaffected by the setting; it only decides what the element
#: counts.
#:
#: Phase 319: ``eu_tax`` (Annex I of the EU tax list) is a known id but is
#: NOT in the default — opt-in only (Stephen, 10 Oct 2026). It is a
#: tax-governance list, and "registered in high-risk jurisdictions" in the
#: RTS is an AML judgement. An operator who wants it names it alongside the
#: others: ``eu,fatf_black,fatf_grey,eu_tax``.
HIGH_RISK_LIST_EU = "eu"
HIGH_RISK_LIST_FATF_BLACK = "fatf_black"
HIGH_RISK_LIST_FATF_GREY = "fatf_grey"
HIGH_RISK_LIST_EU_TAX = "eu_tax"
DEFAULT_HIGH_RISK_LISTS: tuple[str, ...] = (
    HIGH_RISK_LIST_EU, HIGH_RISK_LIST_FATF_BLACK, HIGH_RISK_LIST_FATF_GREY,
)
#: Every list id OpenCheck knows, in display order — the default plus the
#: opt-in ones.
KNOWN_HIGH_RISK_LISTS: tuple[str, ...] = DEFAULT_HIGH_RISK_LISTS + (
    HIGH_RISK_LIST_EU_TAX,
)
_HIGH_RISK_LIST_CODES: dict[str, frozenset[str]] = {
    HIGH_RISK_LIST_EU: EU_HIGH_RISK_THIRD_COUNTRY_CODES,
    HIGH_RISK_LIST_FATF_BLACK: FATF_BLACK_LIST_CODES,
    HIGH_RISK_LIST_FATF_GREY: FATF_GREY_LIST_CODES,
    HIGH_RISK_LIST_EU_TAX: EU_TAX_NON_COOPERATIVE_CODES,
}


def _active_high_risk_lists() -> tuple[str, ...]:
    """The configured list ids, in a stable order; unknown ids are ignored."""
    raw = getattr(get_settings(), "high_risk_jurisdiction_lists", None)
    if not raw:
        return DEFAULT_HIGH_RISK_LISTS
    wanted = {p.strip().lower() for p in str(raw).split(",") if p.strip()}
    return tuple(lid for lid in KNOWN_HIGH_RISK_LISTS if lid in wanted)


def high_risk_lists_for(code: str) -> list[str]:
    """Which active high-risk lists name ``code`` (empty when none do)."""
    code = _list_code(code)
    return [
        lid for lid in _active_high_risk_lists()
        if code in _HIGH_RISK_LIST_CODES[lid]
    ]


# Free-text fragments that signal a trust / non-corporate arrangement
# in legal-form / details fields. Lower-cased.
# "foundation" and "stiftung" were here until 29 Dec 2026: a foundation is a
# legal person in its own right, and its form alone is not a reason to ask more
# of it (Stephen, on the AMLR Chapter IV ticket). ``_FOUNDATION_FORM`` keeps one
# out even where a source types it an arrangement.
_TRUST_LEGAL_FORM_FRAGMENTS = (
    "trust",
    "anstalt",
    "fideicomiso",  # ES/LATAM trust
    "treuhand",     # German trust-equivalent
)

_FOUNDATION_FORM = re.compile(
    r"foundation|stiftung|stiftelse|stichting|fondation|fundaci|fundação|fondazione|"
    r"fundacja|nadace|nadácia|sihtasutus|nodibinājums|säätiö",
    re.IGNORECASE,
)

# "Nominee" terms across English / common European legal-vocabulary.
# Nominee arrangements come in two grades of evidence, and OpenCheck should not
# pretend they are the same thing.
#
# STRUCTURED: a register states it with a code. The Register of Overseas
# Entities' six registered-owner-as-nominee-* nature-of-control codes are the
# case OpenCheck can read today (see bods/psc_natures.NOMINEE_NATURE_CODES).
#
# TEXTUAL: the word turns up in a name or a free-text descriptor. Real evidence,
# but weaker — "Nominee Services Ltd" is a company name, not a filed fact.
#
# Until this phase there was only the textual path, and it worked on UK ROE
# filings *by accident*: the mapper renders each nature code as an English
# descriptor into interest.details, and those descriptors happen to contain the
# word "nominee". A register stating the identical fact in a code, a boolean or
# another language was invisible. The fragments below stay as the fallback for
# every source that publishes only prose.
_NOMINEE_FRAGMENTS = (
    "nominee",
    "nomineeshareholder",
    "nominee shareholder",
    "nomineedirector",
    "nominee director",
    "prête-nom",
    "prete-nom",
    "fiduciaire",
)


# OpenSanctions topic taxonomy. A PEP and a PEP's relative or close associate
# raise the same signal, worded for what the record says (``pep_wording``).
_PEP_TOPICS = pep_wording.PEP_TOPICS

# Sanction-family topics carry very different meanings and must NOT be
# conflated (this is exactly the Vale S.A. false positive):
#   * "sanction"          — the entity is itself the subject of a sanctions
#                           listing.
#   * "sanction.counter"  — the entity is listed under a counter-sanctions
#                           regime: a designation issued by a state with weak
#                           democratic institutions, usually retaliation for
#                           foreign sanctions or suppression of domestic
#                           opposition. Structurally a direct listing of the
#                           entity, which is why it was bundled with
#                           "sanction" until Phase 105 — but not the same
#                           fact, and not one that should render red.
#   * "sanction.control"  — the entity is a direct or *indirect* subsidiary,
#                           asset or vessel of a sanctioned party. Any stake,
#                           any depth; an end-dated holding stops the chain.
#                           OpenSanctions applies no percentage threshold, so
#                           this is the starting point for an ownership-and-
#                           control test (OFAC's 50 Percent Rule and friends),
#                           not the answer to one.
#   * "sanction.linked"   — plain one-hop adjacency to a sanctioned party
#                           (ownership, directorship, membership, employment,
#                           association, family, succession, securities).
#                           Declared upstream as a SUPERSET of
#                           "sanction.control", so a controlled entity always
#                           carries both topics.
#
# Taxonomy per https://www.opensanctions.org/docs/topics/ and
# https://www.opensanctions.org/articles/2026-08-13-sanction-control/.
#
# Direct listings → SANCTIONED; counter-designations → COUNTER_SANCTIONED.
# An unrecognised "sanction.*" subtopic is still treated as linked
# (conservative — we never assert a listing we can't confirm), but it lands in
# ``SanctionTopics.unknown`` and is logged, so a new upstream subtopic can no
# longer be absorbed *silently* the way "sanction.control" was.
_DIRECT_SANCTION_TOPICS = frozenset({"sanction"})
_COUNTER_SANCTION_TOPICS = frozenset({"sanction.counter"})
_CONTROL_SANCTION_TOPICS = frozenset({"sanction.control"})
_LINKED_SANCTION_TOPICS = frozenset({"sanction.linked"})
_KNOWN_SANCTION_TOPICS = (
    _DIRECT_SANCTION_TOPICS
    | _COUNTER_SANCTION_TOPICS
    | _CONTROL_SANCTION_TOPICS
    | _LINKED_SANCTION_TOPICS
)
_SANCTION_TOPIC_PREFIX = "sanction"


@dataclass(frozen=True)
class SanctionTopics:
    """One record's sanction-family topics, split by what they mean.

    Every field is a sorted tuple so it can go straight into a signal's
    ``evidence``. ``unknown`` collects ``sanction.*`` subtopics this build
    does not recognise; callers must keep treating those as linked.

    ``counter`` is kept out of ``direct`` deliberately. Both are listings of
    the entity itself, but a counter-sanction is issued by a regime the user
    almost certainly owes no obligation to, so merging them let a Russian
    MFA retaliation list render identically to an OFAC designation.
    """

    direct: tuple[str, ...] = ()
    counter: tuple[str, ...] = ()
    control: tuple[str, ...] = ()
    linked: tuple[str, ...] = ()
    unknown: tuple[str, ...] = ()

    def __bool__(self) -> bool:
        return bool(
            self.direct or self.counter or self.control or self.linked or self.unknown
        )


def classify_sanction_topics(topics: Iterable[str]) -> SanctionTopics:
    """Split sanction-family topics into direct / counter / control / linked /
    unknown.

    Single source of truth for ``risk.py``, ``cross_check.py`` and
    ``openaleph_check.py``. Those three each carried their own copy of the
    taxonomy plus a ``startswith("sanction")`` catch-all — which is exactly
    how ``sanction.control`` came to be classified as plain adjacency in all
    three at once. Classify here, rank at the call site.
    """
    direct: list[str] = []
    counter: list[str] = []
    control: list[str] = []
    linked: list[str] = []
    unknown: list[str] = []
    for topic in topics:
        if topic in _DIRECT_SANCTION_TOPICS:
            direct.append(topic)
        elif topic in _COUNTER_SANCTION_TOPICS:
            counter.append(topic)
        elif topic in _CONTROL_SANCTION_TOPICS:
            control.append(topic)
        elif topic in _LINKED_SANCTION_TOPICS:
            linked.append(topic)
        elif topic.startswith(_SANCTION_TOPIC_PREFIX):
            unknown.append(topic)
            _LOG.warning(
                "Unrecognised OpenSanctions sanction-family topic %r — treating "
                "it as sanction.linked. Classify it in risk.py "
                "(_KNOWN_SANCTION_TOPICS) and update the drift canary in "
                "tests/test_opensanctions_live.py.",
                topic,
            )
    return SanctionTopics(
        direct=tuple(sorted(direct)),
        counter=tuple(sorted(counter)),
        control=tuple(sorted(control)),
        linked=tuple(sorted(linked)),
        unknown=tuple(sorted(unknown)),
    )

# Debarment: on an exclusion list, of a kind ``debarment.list_kind`` reads from
# the record's datasets. A confirmed adverse listing of the entity, but a
# distinct category from financial sanctions — its own signal.
# BODS person name types the nominee text heuristic does NOT read. An
# ``alternative`` name is what a source also calls the party — an aka list,
# not a name the party is known by officially — and it is the class that
# arrives in bulk from FtM aliases. Everything else (legal, transliteration,
# former, birth, translation, or an untyped entry from third-party BODS) is
# read, which keeps the surface this heuristic had before FtM aliases were
# mapped.
_NOMINEE_NAME_TYPES_EXCLUDED = frozenset({"alternative"})

_DEBARMENT_TOPICS = {"debarment"}

# Export-control topics. Verified against the published model
# (data.opensanctions.org/meta/model.json, checked 2026-08-20), which labels
# them "Export controlled" / "Export control-linked" / "Trade risk" and —
# unlike ``sanction.linked`` over ``sanction.control`` — declares NO superset
# relationship among them, so no suppression rule applies here:
#   * "export.control"        — the entity is itself subject to export-control
#                               restrictions (e.g. the BIS Entity List or
#                               Military End-User List).
#   * "export.control.linked" — adjacent to an export-controlled party; the
#                               record is not itself restricted.
#   * "export.risk"           — "Trade risk": on one of the lists in
#                               ``trade_risk``, several of them campaign
#                               groups' or researchers'. Never an
#                               export-control listing. Those lists are
#                               context (``TRADE_RISK_REPORTED``).
#   * "export.control.control" — "Export control affiliate": owned or
#                               controlled by an export-controlled party, the
#                               export-control analogue of "sanction.control"
#                               (cf. BIS's 50% Affiliates Rule). Reached the
#                               published target_topics unannounced (found by
#                               the live-smoke canary, 15 Dec 2026). Filed
#                               under LINKED for now — the class the unknown-
#                               topic fallback already gave it, so no signal
#                               changes — pending a decision on whether it
#                               earns its own signal, as sanction.control did.
# ``export.control.linked``.startswith(``export.control``) is True, so
# classification uses exact set membership first — a bare prefix test would
# misfile the linked topic as control.
_CONTROL_EXPORT_TOPICS = frozenset({"export.control"})
_LINKED_EXPORT_TOPICS = frozenset({"export.control.linked", "export.control.control"})
_RISK_EXPORT_TOPICS = frozenset({"export.risk"})
_KNOWN_EXPORT_TOPICS = (
    _CONTROL_EXPORT_TOPICS | _LINKED_EXPORT_TOPICS | _RISK_EXPORT_TOPICS
)
_EXPORT_TOPIC_PREFIX = "export"


# Topics OpenCheck retrieves but deliberately does NOT classify into a risk
# signal — the explicit "informational only" allowlist (decided 2026-08-20 on
# the export-control ticket). Matching entities still reach search results and
# the OpenAleph informational screening block; they raise no chip. The drift
# canary in tests/test_opensanctions_live.py asserts that every published
# target topic is either classified by a signal family or listed here — so
# promoting one of these to a signal (several arguably deserve it: "wanted",
# "role.oligarch", "invest.ban") is a deliberate edit with its own ticket, and
# a NEW upstream topic fails the build instead of being fetched but silently
# not understood, the way "sanction.control" and the export family both were.
#
# ``corp.clone`` and ``geo.risk`` (unannounced additions to ``target_topics``,
# found 6 Nov 2026) are here by decision, not by default. ``corp.clone`` marks
# a firm impersonating a real one — 3,235 records of the FCA Warning List
# (``gb_fca_notices``) on 10 Nov 2026, every one ``LegalEntity``, every one
# also ``reg.warn``, none with an LEI — and its name IS the real firm's name,
# so a name screen of the real firm finds its own clone. Any signal would
# rest on a name match alone and would assert the impersonation against its
# victim; the hit row says what the record is instead
# (``findings.finding_opensanctions``). ``geo.risk`` sits on FtM's
# ``Territory`` schema (a designated place), which no company or person
# search returns; OpenCheck's jurisdiction signals come from its own lists.
_INFORMATIONAL_TOPICS = frozenset(
    {
        "corp.clone",
        "corp.disqual",
        "geo.risk",
        "invest.ban",
        "invest.risk",
        "mare.detained",
        "mare.shadow",
        "poi",
        "role.oligarch",
        "wanted",
    }
)

# Subject-only topics. Classified, so they left ``_INFORMATIONAL_TOPICS``,
# but read by ``assess_subject_record`` alone: the hit and deepen rules
# above and the related-party screens (cross_check, openaleph_check) do not
# look at them, so a related party tagged ``crime.fin`` still raises
# nothing. Topic meanings per https://www.opensanctions.org/docs/topics/ —
# OpenSanctions tags a civil enforcement record (the SEC's "harmed
# investors" list) ``crime.fin`` too, which is why the summary says what the
# tag is and not what a court decided.
_CRIME_TOPICS = frozenset(
    {
        "crime",
        "crime.boss",
        "crime.fin",
        "crime.fraud",
        "crime.terror",
        "crime.theft",
        "crime.traffick",
        "crime.war",
    }
)
_REG_ACTION_TOPICS = frozenset({"reg.action"})
_REG_WARN_TOPICS = frozenset({"reg.warn"})
_SUBJECT_RECORD_TOPICS = _CRIME_TOPICS | _REG_ACTION_TOPICS | _REG_WARN_TOPICS


@dataclass(frozen=True)
class ExportTopics:
    """One record's export-control-family topics, split by what they mean.

    Mirrors :class:`SanctionTopics`. ``unknown`` collects ``export.*``
    subtopics this build does not recognise; callers keep treating those as
    linked — conservative (we never assert a restriction we can't confirm),
    and logged, so a new upstream subtopic cannot be absorbed silently the
    way ``sanction.control`` once was.
    """

    control: tuple[str, ...] = ()
    linked: tuple[str, ...] = ()
    risk: tuple[str, ...] = ()
    unknown: tuple[str, ...] = ()

    def __bool__(self) -> bool:
        return bool(self.control or self.linked or self.risk or self.unknown)


def classify_export_topics(topics: Iterable[str]) -> ExportTopics:
    """Split export-family topics into control / linked / risk / unknown.

    Single source of truth for ``risk.py``, ``cross_check.py`` and
    ``openaleph_check.py`` — the same classify-here / rank-at-the-call-site
    contract as :func:`classify_sanction_topics`.
    """
    control: list[str] = []
    linked: list[str] = []
    risk: list[str] = []
    unknown: list[str] = []
    for topic in topics:
        if topic in _CONTROL_EXPORT_TOPICS:
            control.append(topic)
        elif topic in _LINKED_EXPORT_TOPICS:
            linked.append(topic)
        elif topic in _RISK_EXPORT_TOPICS:
            risk.append(topic)
        elif topic.startswith(_EXPORT_TOPIC_PREFIX):
            unknown.append(topic)
            _LOG.warning(
                "Unrecognised OpenSanctions export-family topic %r — treating "
                "it as export.control.linked. Classify it in risk.py "
                "(_KNOWN_EXPORT_TOPICS) and update the drift canary in "
                "tests/test_opensanctions_live.py.",
                topic,
            )
    return ExportTopics(
        control=tuple(sorted(control)),
        linked=tuple(sorted(linked)),
        risk=tuple(sorted(risk)),
        unknown=tuple(sorted(unknown)),
    )

# Known ICIJ leak collections on OpenAleph. Match on either the
# collection foreign_id (preferred) or a fragment of the label.
_LEAK_FOREIGN_ID_PREFIXES = (
    "icij",
    "panama_papers",
    "paradise_papers",
    "pandora_papers",
    "bahamas_leaks",
    "offshore_leaks",
)
_LEAK_LABEL_FRAGMENTS = (
    "icij",
    "panama papers",
    "paradise papers",
    "pandora papers",
    "bahamas leaks",
    "offshore leaks",
)


@dataclass
class RiskSignal:
    """One risk assertion about a hit, with explanation.

    ``evidence`` carries the raw bits the rule keyed off (topic name,
    collection foreign_id, position label) so the UI can show a tooltip
    without re-running the rule.
    """

    code: str
    confidence: str
    summary: str
    source_id: str
    hit_id: str
    evidence: dict[str, Any] = field(default_factory=dict)
    #: ``"risk"`` (default) or ``"context"``. A *context* signal is a
    #: structural observation that is NOT an adverse finding — it is worth
    #: showing, and it may feed a composite rule, but it must not be
    #: presented as a risk or counted in "N risk signals".
    #:
    #: This lives on the signal rather than in a per-surface exclusion list
    #: because the count is rendered independently by the results page, the
    #: OG share card and the share-page meta description; three hand-kept
    #: lists would drift the way the curated homepage claims have before.
    #: Classify once here, and every surface agrees by construction.
    kind: str = "risk"

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "confidence": self.confidence,
            "summary": self.summary,
            "source_id": self.source_id,
            "hit_id": self.hit_id,
            "evidence": self.evidence,
            "kind": self.kind,
        }


# ----------------------------------------------------------------------
# Degraded upstream screens (issue #50)
# ----------------------------------------------------------------------
#
# Derived risk checks (cross-source name screening, ICIJ offshore-leaks
# reconciliation) produce "evidence of absence" signals: an empty result
# normally means "screened, nothing found". When the upstream call fails,
# that empty result silently masquerades as a clean screen. DegradedSource
# is the structured record that breaks the ambiguity — it rides on the
# same response block as the risk signals so the UI, PDF and narrative can
# all say "this screen did not fully run".

#: Closed reason vocabulary — additions need UI + docs updates.
DEGRADED_UPSTREAM_ERROR = "upstream_error"
DEGRADED_TIMEOUT = "timeout"
DEGRADED_NOT_CONFIGURED = "not_configured"
DEGRADED_RATE_LIMITED = "rate_limited"
#: Phase 279: the screen ran, but OpenCheck's own per-lookup limit left some
#: related parties unread (``related_targets``). Not an upstream failure and
#: not retryable — the same bundle selects the same parties again.
DEGRADED_TRUNCATED = "truncated"
#: Step 6 of the "OpenCheck Out" ticket (``paid_sources``): the instance's own
#: cap on calls to a paid source is spent, or an order is not ready yet.
DEGRADED_BUDGET_SPENT = "budget_spent"
DEGRADED_PENDING = "pending"

#: Tie-break order when one source fails for several reasons in one run —
#: most systemic first (a config gap explains everything else).
_DEGRADED_REASON_PRIORITY = [
    DEGRADED_NOT_CONFIGURED,
    DEGRADED_BUDGET_SPENT,
    DEGRADED_RATE_LIMITED,
    DEGRADED_TIMEOUT,
    DEGRADED_UPSTREAM_ERROR,
    DEGRADED_PENDING,
    DEGRADED_TRUNCATED,
]


@dataclass
class DegradedSource:
    """One upstream screen that did not fully run for this lookup.

    PRIVACY: ``detail`` must only ever carry counts and source/check
    names — never the related-party names that were being screened
    (they are people and companies from the subject's ownership graph).
    ``test_degraded_sources.py`` enforces this.
    """

    #: Adapter id of the upstream that failed ("opensanctions", "icij", …);
    #: "opencheck" when the failure happened before reaching any upstream.
    source_id: str
    #: Which derived check degraded ("cross_source_names", "icij_offshore_leaks").
    check: str
    #: Risk codes whose absence is now unreliable (e.g. RELATED_SANCTIONED).
    affected_signals: list[str]
    #: Human-readable summary — counts only, never names.
    detail: str
    #: One of the DEGRADED_* constants above.
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id,
            "check": self.check,
            "affected_signals": self.affected_signals,
            "detail": self.detail,
            "reason": self.reason,
        }


#: Plain-English phrasing per reason, shared by the narrative packet and
#: the PDF/markdown report builders.
DEGRADATION_REASON_LABELS: dict[str, str] = {
    DEGRADED_UPSTREAM_ERROR: "the upstream service errored",
    DEGRADED_TIMEOUT: "the upstream service timed out",
    DEGRADED_NOT_CONFIGURED: "the required API credential is not configured",
    DEGRADED_RATE_LIMITED: "the upstream service rate-limited the request",
    DEGRADED_TRUNCATED: "OpenCheck's per-lookup limit on related parties was reached",
    DEGRADED_BUDGET_SPENT: "this instance's allowance of calls to the source is used up",
    DEGRADED_PENDING: "the source's report was ordered and is not ready yet",
}


#: The ``source_id`` a degradation carries when the failure is OpenCheck's
#: own — the Phase 279 related-party limit, or a probe that died before it
#: reached any upstream. It is not a registered adapter.
OPENCHECK_SOURCE_ID = "opencheck"

#: Phase 332: what each derived screen is called in a sentence. A
#: degradation from ``OPENCHECK_SOURCE_ID`` names no upstream, so the check is
#: what a reader needs to hear: "Related-party sanctions and PEP screening
#: covered the 25 highest-ranked of 96 related parties", never "Screening
#: against opencheck did not fully run". The screens pass the same words to
#: ``related_targets.Selection.detail``, so the label and the detail cannot
#: drift.
DEGRADED_CHECK_LABELS: dict[str, str] = {
    "cross_source_names": "Related-party sanctions and PEP screening",
    "icij_offshore_leaks": "Offshore Leaks screening",
    "openaleph_percolation": "OpenAleph archive screening",
}


def degraded_caution(degraded: list[Any] | None) -> str:
    """The sentence an MCP ``summary`` carries when a check did not fully run,
    or "". One wording for ``opencheck_lookup`` and ``opencheck_owners``."""
    if not degraded:
        return ""
    return (
        f"CAUTION: {len(degraded)} screening check(s) did not fully run "
        "(see degraded_sources) — the absence of their signals is not a "
        "clean screen."
    )


def degraded_source_name(d: dict[str, Any]) -> str:
    """The name a reader sees for the source a degradation record names.

    The registry's name for an adapter, "ICIJ Offshore Leaks" for the
    reconciliation endpoint, "OpenCheck" for OpenCheck's own limit — via
    ``sources.source_display_name``. An id nothing can name is never
    printed: it is a slug, not a source, and "an upstream source" is true.
    """
    from .sources import REGISTRY, source_display_name  # lazy: sources import risk

    sid = d.get("source_id") or ""
    if not sid:
        return "an upstream source"
    name = source_display_name(sid)
    if name == sid and sid not in REGISTRY:
        return "an upstream source"
    return name


def degraded_screen_lead(d: dict[str, Any]) -> str:
    """The opening of a sentence saying a screen did not fully run.

    "Screening against OpenSanctions" for an upstream; the check's own name
    ("Related-party sanctions and PEP screening") when the source is
    OpenCheck itself, since "screening against OpenCheck" says nothing.
    """
    if d.get("source_id") == OPENCHECK_SOURCE_ID:
        return DEGRADED_CHECK_LABELS.get(d.get("check") or "", "An OpenCheck screen")
    return f"Screening against {degraded_source_name(d)}"


def classify_degradation_reason(exc: BaseException) -> str:
    """Map an upstream exception onto the closed reason vocabulary."""
    import asyncio

    import httpx

    if isinstance(exc, (httpx.TimeoutException, asyncio.TimeoutError)):
        return DEGRADED_TIMEOUT
    if isinstance(exc, httpx.HTTPStatusError):
        if exc.response.status_code == 429:
            return DEGRADED_RATE_LIMITED
        return DEGRADED_UPSTREAM_ERROR
    return DEGRADED_UPSTREAM_ERROR


def pick_degradation_reason(reason_counts: dict[str, int]) -> str:
    """Single headline reason for a source that failed in mixed ways:
    the most frequent, tie-broken by how systemic the reason is."""
    if not reason_counts:
        return DEGRADED_UPSTREAM_ERROR
    return max(
        reason_counts,
        key=lambda r: (
            reason_counts[r],
            -_DEGRADED_REASON_PRIORITY.index(r)
            if r in _DEGRADED_REASON_PRIORITY
            else -len(_DEGRADED_REASON_PRIORITY),
        ),
    )


# ----------------------------------------------------------------------
# Rules over SourceHit (search-time data)
# ----------------------------------------------------------------------


def assess_hit(hit: SourceHit) -> list[RiskSignal]:
    """Risk signals derivable from a single search-time hit.

    Stub hits never produce signals — the raw payload is fictional.
    """
    if hit.is_stub:
        return []

    signals: list[RiskSignal] = []

    if hit.source_id == "opensanctions":
        signals.extend(_opensanctions_topic_signals(hit, hit.raw))
    elif hit.source_id == "everypolitician" and hit.kind == SearchKind.PERSON:
        # The EveryPolitician dataset (now sourced from OpenSanctions
        # peps) is, by construction, persons-with-political-positions.
        signals.append(
            RiskSignal(
                code=PEP,
                confidence="high",
                summary="Listed in the EveryPolitician / OpenSanctions PEPs dataset.",
                source_id=hit.source_id,
                hit_id=hit.hit_id,
                evidence={"dataset": "peps"},
            )
        )

    return signals


def assess_hits(hits: Iterable[SourceHit]) -> list[RiskSignal]:
    """Risk signals across an entire fan-out result.

    Deduplicates by (code, source_id, hit_id) — a hit that is both PEP
    and sanctioned still produces both signals, but the same PEP signal
    isn't emitted twice for one hit.
    """
    seen: set[tuple[str, str, str]] = set()
    out: list[RiskSignal] = []
    for hit in hits:
        for signal in assess_hit(hit):
            key = (signal.code, signal.source_id, signal.hit_id)
            if key in seen:
                continue
            seen.add(key)
            out.append(signal)
    return out


# ----------------------------------------------------------------------
# Rules over deepen bundles (post-fetch data)
# ----------------------------------------------------------------------


def assess_bundle(
    source_id: str, raw: dict[str, Any], bods: list[dict[str, Any]] | None = None,
    hit_id: str = "",
) -> list[RiskSignal]:
    """Risk signals derivable from a ``/deepen`` payload.

    Fed both the raw source-shaped bundle and the BODS statements so it
    can reason over either layer. ``bods`` may be empty/None for sources
    we haven't mapped yet — rules that need BODS will simply not fire.
    """
    signals: list[RiskSignal] = []

    if raw.get("is_stub"):
        return signals

    if source_id == "opensanctions":
        entity = raw.get("entity") or {}
        hit_id = raw.get("entity_id") or entity.get("id") or ""
        signals.extend(_opensanctions_topic_signals_from_entity(hit_id, entity))

    elif source_id == "everypolitician":
        entity = raw.get("entity") or {}
        hit_id = raw.get("entity_id") or entity.get("id") or ""
        if hit_id:
            signals.append(
                RiskSignal(
                    code=PEP,
                    confidence="high",
                    summary="Listed in the EveryPolitician / OpenSanctions PEPs dataset.",
                    source_id=source_id,
                    hit_id=hit_id,
                    evidence={"dataset": "peps"},
                )
            )
            # Some PEP records also carry sanction topics — surface both.
            signals.extend(
                _opensanctions_topic_signals_from_entity(
                    hit_id, entity, source_id=source_id
                )
            )

    elif source_id == "openaleph":
        signals.extend(_openaleph_leak_signals(raw))

    elif source_id == "wikidata":
        signals.extend(_wikidata_position_signals(raw))

    elif source_id == "dgcp_dominican":
        signals.extend(_dgcp_debarment_signals(raw, bods or [], hit_id=hit_id))

    elif source_id == "fintrac_msb":
        signals.extend(_fintrac_revocation_signals(raw, bods or [], hit_id=hit_id))

    if bods and source_id == "companies_house":
        overdue = _identity_overdue.facts(raw, bods)
        if overdue is not None:
            summary, evidence = overdue
            signals.append(
                RiskSignal(
                    code=IDENTITY_VERIFICATION_OVERDUE,
                    confidence="high",
                    kind="context",
                    summary=summary,
                    source_id=source_id,
                    hit_id=hit_id or evidence["company_number"],
                    evidence=evidence,
                )
            )
        moved = _default_address.facts(raw, bods)
        if moved is not None:
            summary, evidence = moved
            signals.append(
                RiskSignal(
                    code=REGISTERED_OFFICE_DEFAULT_ADDRESS,
                    confidence="high",
                    kind="context",
                    summary=summary,
                    source_id=source_id,
                    hit_id=hit_id or evidence["company_number"],
                    evidence=evidence,
                )
            )

    shared = _shared_address.facts(source_id, raw)
    if shared is not None:
        summary, evidence = shared
        signals.append(
            RiskSignal(
                code=SHARED_ADDRESS,
                confidence="high",
                kind="context",
                summary=summary,
                source_id=source_id,
                hit_id=hit_id,
                evidence=evidence,
            )
        )

    if bods:
        signals.extend(_opaque_ownership_signals(source_id, raw, bods, hit_id=hit_id))
        signals.extend(assess_amla(source_id, raw, bods, hit_id=hit_id))
        signals.extend(_state_ownership_signals(source_id, hit_id, bods))

    # The advisory opacity-with-layering signal looks at the assembled
    # signal set (after every other rule has fired) — last to run.
    obfuscation = _possible_obfuscation_signal(
        source_id, hit_id or raw.get("entity_id") or raw.get("hit_id") or "", signals
    )
    if obfuscation is not None:
        signals.append(obfuscation)

    return signals


# ----------------------------------------------------------------------
# Per-source rule helpers
# ----------------------------------------------------------------------


def _dgcp_debarment_signals(
    raw: dict[str, Any], bods: list[dict[str, Any]], *, hit_id: str = ""
) -> list[RiskSignal]:
    """``DEBARMENT`` from the Dominican supplier register (decision C of the
    DGCP ticket, 9 Dec 2026).

    Only a debarment (*inhabilitación*) with a resolution number, not
    reinstated, on a supplier the register shows today as ``Inhabilitado``
    (``debarred_now``, decided by the adapter). Suspensions — the 2026
    precautionary ones name "a possible corporate link", never a finding —
    cancellations and the Art. 99 regime are the card's status, never a
    signal. The terms take ``debarment.debarment_terms``' shape so the chip
    reads as an OpenSanctions-sourced ban does.
    """
    if not raw.get("debarred_now"):
        return []
    from .sources.dgcp_dominican import AUTHORITY, GROUNDS_WORDS

    supplier = raw.get("supplier") or {}
    source_url = str(supplier.get("certificate_url") or raw.get("data_url") or "")
    terms: list[dict[str, Any]] = []
    for action in raw.get("actions") or []:
        if not isinstance(action, dict) or not action.get("current"):
            continue
        grounds = GROUNDS_WORDS.get(str(action.get("grounds") or ""), "")
        term: dict[str, Any] = {
            "authority": AUTHORITY,
            "decision": action.get("resolution"),
            "reason": grounds or None,
            "start_date": action.get("start") or action.get("recorded"),
            "end_date": None if action.get("permanent") else action.get("until"),
            "ended": False,
            "source_url": source_url or None,
        }
        terms.append({k: v for k, v in term.items() if k == "ended" or v not in (None, "")})
    if not terms:
        return []
    terms.sort(key=lambda t: (t.get("start_date") or "", t.get("end_date") or ""), reverse=True)
    stmt_id = next(
        (s.get("statementId") for s in bods
         if isinstance(s, dict) and s.get("recordType") == "entity"),
        None,
    )
    summary = (
        "The DGCP's supplier register (Registro de Proveedores del Estado) "
        "records this company as debarred from Dominican public contracts. "
        f"{_debarment.terms_summary(terms)}"
    )
    evidence: dict[str, Any] = {
        "register_status": supplier.get("status") or None,
        "debarment_kinds": [_debarment.PUBLIC_CONTRACTS],
        "debarment_terms": terms,
        "rnc": raw.get("rnc") or None,
    }
    if stmt_id:
        evidence["statement_id"] = stmt_id
    return [
        RiskSignal(
            code=DEBARMENT,
            confidence="high",
            summary=summary,
            source_id="dgcp_dominican",
            hit_id=hit_id or str(raw.get("rnc") or ""),
            evidence=evidence,
        )
    ]


def _fintrac_revocation_signals(
    raw: dict[str, Any], bods: list[dict[str, Any]], *, hit_id: str = ""
) -> list[RiskSignal]:
    """``REGULATORY_ACTION`` (context) from FINTRAC's money services business
    registry (the FINTRAC MSB ticket, 21 Dec 2026).

    One signal for a company with a registration FINTRAC **revoked**: a
    supervisor's enforcement action under the Proceeds of Crime (Money
    Laundering) and Terrorist Financing Act, which the registry dates but
    does not explain or grade — so it is context, never a finding, the
    OpenSanctions ``reg.action`` rule. Reached by jurisdiction and
    incorporation number only, never by name. An expired or ceased
    registration is the business's own lapse or choice and raises nothing.
    """
    regs = [r for r in raw.get("registrations") or [] if isinstance(r, dict)]
    revoked = sorted(
        (r for r in regs if r.get("status") == "Revoked"),
        key=lambda r: str(r.get("revoked") or ""), reverse=True,
    )
    if not revoked:
        return []
    from .findings import human_date
    from .sources.fintrac_msb import AUTHORITY

    listed = "; ".join(
        f"{r.get('registration')}"
        + (f", revoked {human_date(r.get('revoked'))}" if human_date(r.get("revoked")) else "")
        for r in revoked
    )
    plural = len(revoked) > 1
    summary = (
        f"FINTRAC, Canada's financial intelligence unit, revoked "
        f"{'these money services business registrations' if plural else 'the money services business registration'} "
        f"filed under this company's incorporation number ({listed}). "
        "Context, not a risk finding: the registry does not say why."
    )
    if raw.get("status") == "Registered":
        summary += " The company holds another registration that is current."
    stmt_id = next(
        (s.get("statementId") for s in bods
         if isinstance(s, dict) and s.get("recordType") == "entity"),
        None,
    )
    evidence: dict[str, Any] = {
        "authority": AUTHORITY,
        "matched_on": "incorporation number",
        "registrations": [
            {"registration": r.get("registration"), "revoked": r.get("revoked")} for r in revoked
        ],
        "current_status": raw.get("status") or None,
        "source_url": raw.get("link") or None,
    }
    if stmt_id:
        evidence["statement_id"] = stmt_id
    return [
        RiskSignal(
            code=REGULATORY_ACTION,
            confidence="high",
            summary=summary,
            source_id="fintrac_msb",
            hit_id=hit_id or str(raw.get("key") or ""),
            evidence=evidence,
            kind="context",
        )
    ]


def _opensanctions_topic_signals(
    hit: SourceHit, raw: dict[str, Any]
) -> list[RiskSignal]:
    """OpenSanctions search-card topics → PEP / SANCTIONED."""
    return _opensanctions_topic_signals_from_entity(hit.hit_id, raw, source_id=hit.source_id)


def _datasets_evidence(entity: dict[str, Any]) -> dict[str, Any]:
    """``{"datasets": [...]}`` for an OpenSanctions record that names them."""
    ds = entity.get("datasets")
    if isinstance(ds, list) and ds:
        return {"datasets": sorted({str(d) for d in ds if d})}
    return {}


def _ftm_record_id(source_id: str, hit_id: str, entity: dict[str, Any]) -> str:
    """The recordId ``bods.mappers.ftm`` gives an FtM record: a ``Person``
    is a person statement, anything else an entity statement."""
    kind = "person" if (entity.get("schema") or "") == "Person" else "entity"
    return _bods_stable_id(source_id, kind, hit_id)


def _record_name(entity: dict[str, Any]) -> str:
    """The name OpenSanctions gives a record: its caption, else its first
    ``name`` property, else ""."""
    caption = str(entity.get("caption") or "").strip()
    if caption:
        return caption
    names = (entity.get("properties") or {}).get("name") or []
    if isinstance(names, str):
        names = [names]
    return next((str(n).strip() for n in names if str(n).strip()), "")


def _record_phrase(entity: dict[str, Any]) -> str:
    """"its record of <name>", or "this record" when the record has no name.

    A subject-level signal names the record it was read from. FullCheck folds
    each added layer's signals into the network's list, where "this record"
    reads as the looked-up company's (the NVIDIA FullCheck of 13 Nov 2026
    carried The Vanguard Group's crime tag as "its record of this company")."""
    name = _record_name(entity)
    return f"its record of {name}" if name else "this record"


def _opensanctions_topic_signals_from_entity(
    hit_id: str, entity: dict[str, Any], *, source_id: str = "opensanctions"
) -> list[RiskSignal]:
    topics = _extract_topics(entity)
    out: list[RiskSignal] = []
    record = _record_phrase(entity)
    # statement_id lets the frontend highlight the exact BODS graph node:
    # the recordId the FtM mapper gives the record (``_stable_id(source,
    # kind, ftm id)``), resolved to the statementId by
    # ``resolve_signal_references`` once the bundle is known. Until the
    # content-addressed statementId phase this predicted a two-part id
    # the mapper never wrote.
    stmt_id = _ftm_record_id(source_id, hit_id, entity)
    if any(t in _PEP_TOPICS for t in topics):
        matched = sorted(t for t in topics if t in _PEP_TOPICS)
        tagged_as = (
            "a relative or close associate of a politically exposed person"
            if pep_wording.associate_only(topics)
            else "a politically exposed person"
        )
        out.append(
            RiskSignal(
                code=PEP,
                confidence="high",
                summary=f"OpenSanctions tags {record} as {tagged_as}.",
                source_id=source_id,
                hit_id=hit_id,
                evidence={
                    "topics": matched,
                    "statement_id": stmt_id,
                    **pep_wording.relation_evidence(topics),
                },
            )
        )
    sanctions = classify_sanction_topics(topics)
    # Direct listing ("sanction") → SANCTIONED.
    direct_topics = list(sanctions.direct)
    if direct_topics:
        summary = f"OpenSanctions lists {record} as sanctioned."
        sanction_evidence: dict[str, Any] = {
            "topics": direct_topics,
            "statement_id": stmt_id,
            # Phase 342: which lists — the regime is in the dataset.
            **_datasets_evidence(entity),
        }
        # A full record (``/entities/{id}``) nests its Sanction entities;
        # when each listing was made and last changed (``sanction_dates``).
        dates_sentence, dates_evidence = _sanction_dates.describe_entity(entity)
        if dates_evidence:
            if dates_sentence:
                summary = f"{summary} {dates_sentence}"
            sanction_evidence.update(dates_evidence)
        out.append(
            RiskSignal(
                code=SANCTIONED,
                confidence="high",
                summary=summary,
                source_id=source_id,
                hit_id=hit_id,
                evidence=sanction_evidence,
            )
        )
    # Counter-designation ("sanction.counter") → COUNTER_SANCTIONED. Also a
    # listing of the entity itself, so it fires alongside SANCTIONED rather
    # than instead of it — but stated as what it is. High confidence: the
    # listing is a fact; what the summary declines to assert is that it
    # carries a compliance obligation for the reader.
    counter_topics = list(sanctions.counter)
    if counter_topics:
        out.append(
            RiskSignal(
                code=COUNTER_SANCTIONED,
                confidence="high",
                summary=(
                    f"OpenSanctions lists {record} under a counter-sanctions "
                    "regime — a designation issued by a state with weak "
                    "democratic institutions, typically retaliation for foreign "
                    "sanctions or suppression of domestic opposition. It is not "
                    "a designation by an EU, UK, US, UN or other mainstream "
                    "sanctions authority, and being listed is frequently a "
                    "consequence of journalism, sanctions enforcement or "
                    "human-rights work."
                ),
                source_id=source_id,
                hit_id=hit_id,
                evidence={"topics": counter_topics, "statement_id": stmt_id},
            )
        )
    # Ownership chain ("sanction.control") → SANCTIONS_CONTROLLED. Fires
    # independently of SANCTIONED: an entity can be designated in its own
    # right *and* sit inside another designated party's ownership chain, and
    # both facts are worth reporting.
    control_topics = list(sanctions.control)
    if control_topics:
        out.append(
            RiskSignal(
                code=SANCTIONS_CONTROLLED,
                confidence="high",
                summary=(
                    f"OpenSanctions places {record} in a sanctioned party's "
                    "ownership chain — a direct or indirect subsidiary, asset "
                    "or vessel. It is not itself designated. No percentage "
                    "threshold is applied, so whether an ownership-and-control "
                    "test (such as OFAC's 50 Percent Rule) brings it into scope "
                    "depends on the stake and the regime."
                ),
                source_id=source_id,
                hit_id=hit_id,
                evidence={"topics": control_topics, "statement_id": stmt_id},
            )
        )
    # Plain adjacency ("sanction.linked", or any unrecognised "sanction.*")
    # → SANCTIONS_LINKED. Not itself sanctioned, so a separate, softer signal.
    #
    # ``sanction.linked`` is a declared SUPERSET of ``sanction.control``
    # upstream, so a controlled entity always carries both topics. Suppress
    # the weaker chip when control fires — it is the same fact stated less
    # precisely, not an additional one. (Contrast SANCTIONED above, which is
    # a genuinely different fact and so co-exists with everything.)
    linked_topics = (
        [] if control_topics else sorted(sanctions.linked + sanctions.unknown)
    )
    if linked_topics:
        out.append(
            RiskSignal(
                code=SANCTIONS_LINKED,
                confidence="medium",
                summary=(
                    f"OpenSanctions links {record} to sanctioned entities; the "
                    "record is not itself sanctioned."
                ),
                source_id=source_id,
                hit_id=hit_id,
                evidence={"topics": linked_topics, "statement_id": stmt_id},
            )
        )
    # The ``debarment`` topic → DEBARMENT, worded by what the list excludes the
    # party from, or INVESTOR_EXCLUSION (context) when the list is an
    # investor's own. A full record (``/entities/{id}``) nests its Sanction
    # entities; their authority, decision, reason and dates are said.
    if any(t in _DEBARMENT_TOPICS for t in topics):
        for investor, summary, evidence in _debarment.subject_signal(record, entity):
            out.append(
                RiskSignal(
                    code=INVESTOR_EXCLUSION if investor else DEBARMENT,
                    confidence="high",
                    kind="context" if investor else "risk",
                    summary=summary,
                    source_id=source_id,
                    hit_id=hit_id,
                    evidence={"topics": ["debarment"], "statement_id": stmt_id, **evidence},
                )
            )
    # Export-control family — the sanction pattern minus the suppression rule:
    # upstream declares no superset relationship among the export topics
    # (model.json, 2026-08-20), so each fires on its own merit.
    exports = classify_export_topics(topics)
    control_export = list(exports.control)
    if control_export:
        out.append(
            RiskSignal(
                code=EXPORT_CONTROLLED,
                confidence="high",
                summary=(
                    f"OpenSanctions lists {record} as subject to "
                    "export-control restrictions — e.g. an entity-list or "
                    "military end-user designation."
                ),
                source_id=source_id,
                hit_id=hit_id,
                evidence={"topics": control_export, "statement_id": stmt_id},
            )
        )
    # Adjacency ("export.control.linked", or any unrecognised "export.*")
    # → EXPORT_CONTROL_LINKED. Not itself restricted, so a softer signal.
    linked_export = sorted(exports.linked + exports.unknown)
    if linked_export:
        out.append(
            RiskSignal(
                code=EXPORT_CONTROL_LINKED,
                confidence="medium",
                summary=(
                    f"OpenSanctions links {record} to an export-controlled "
                    "party; the record is not itself subject to export-control "
                    "restrictions."
                ),
                source_id=source_id,
                hit_id=hit_id,
                evidence={"topics": linked_export, "statement_id": stmt_id},
            )
        )
    risk_export = list(exports.risk)
    if risk_export:
        for claim in _trade_risk.claims(entity.get("datasets")):
            out.append(
                RiskSignal(
                    code=TRADE_RISK_REPORTED if claim.context else EXPORT_RISK,
                    confidence="medium",
                    kind="context" if claim.context else "risk",
                    summary=(
                        f"OpenSanctions flags {record} for trade risk. "
                        f"{_trade_risk.subject_note(claim)}"
                    ),
                    source_id=source_id,
                    hit_id=hit_id,
                    evidence={
                        "topics": risk_export,
                        "statement_id": stmt_id,
                        **_datasets_evidence(entity),
                        **_trade_risk.evidence_for(claim.lists),
                    },
                )
            )
    return out


# ----------------------------------------------------------------------
# The subject's own OpenSanctions record: crime and regulatory topics
# ----------------------------------------------------------------------

#: Words that mark a record as a branch's. Measured on 19 Oct 2026: the only
#: record OpenSanctions files under Danske Bank A/S's LEI is captioned
#: "DANSKE BANK A/S, FINLAND BRANCH" (its ESMA regulator warning came from
#: the Finnish branch's MiFID entry), and a branch record carrying the
#: parent's LEI is not the parent (Stephen, 20 Oct 2026). The word counts
#: only when the subject's own name lacks it, so a GLEIF-registered branch
#: looked up as itself still reads its record.
_BRANCH_WORDS = re.compile(
    r"\b(branch|filial|filiale|filiaal|filiāle|filialas|succursale|sucursal|"
    r"zweigniederlassung|niederlassung|oddział|sivuliike|pobočka|podružnica|"
    r"fióktelep|υποκατάστημα)\b",
    re.IGNORECASE,
)


def _branch_words(text: str) -> set[str]:
    return {m.group(1).casefold() for m in _BRANCH_WORDS.finditer(text or "")}


def is_branch_record(entity: dict[str, Any], subject_names: Iterable[str]) -> bool:
    """True when the record's caption names a branch the subject's name does not."""
    words = _branch_words(str(entity.get("caption") or ""))
    if not words:
        return False
    subject_words: set[str] = set()
    for name in subject_names:
        subject_words |= _branch_words(name or "")
    return bool(words - subject_words)


def record_carries_lei(entity: dict[str, Any], lei: str) -> bool:
    """The record's own ``leiCode`` property holds ``lei`` exactly."""
    props = entity.get("properties") or {}
    values = props.get("leiCode") or []
    if isinstance(values, str):
        values = [values]
    target = (lei or "").strip().upper()
    return bool(target) and any(str(v).strip().upper() == target for v in values)


def assess_subject_record(
    hits: Iterable[SourceHit], subject_lei: str | None, subject_names: Iterable[str] = ()
) -> list[RiskSignal]:
    """``CRIME_RECORD`` / ``REGULATORY_ACTION`` / ``REGULATORY_WARNING`` from
    the subject's own OpenSanctions record.

    Three gates, all on the record itself (Stephen, 20 Oct 2026): it is an
    OpenSanctions result, its ``leiCode`` is the looked-up LEI exactly, and it
    is not a branch's record (``is_branch_record``). No name match reaches
    here: a banking group has many similarly named entities, and the
    unmerged, identifier-less enforcement records (the SEC's for Danske Bank
    and BP) are therefore not read. A register-anchored lookup has no LEI and
    gets nothing from this rule.
    """
    if not subject_lei:
        return []
    names = [n for n in subject_names if n]
    out: list[RiskSignal] = []
    for hit in hits:
        if hit.source_id != "opensanctions" or hit.is_stub:
            continue
        entity = hit.raw or {}
        if not record_carries_lei(entity, subject_lei):
            continue
        if is_branch_record(entity, names):
            continue
        topics = _extract_topics(entity)
        stmt_id = _ftm_record_id(hit.source_id, hit.hit_id, entity)
        base = {
            "statement_id": stmt_id,
            "matched_on": "lei",
            "record_name": entity.get("caption") or hit.name,
            **_datasets_evidence(entity),
        }
        # Name the company (Stephen, 13 Nov 2026): FullCheck folds an added
        # layer's signals into the network's list, where "this company" read
        # as the looked-up company's record. GLEIF's legal name first (the
        # company the LEI identifies), else OpenSanctions' caption.
        company = (names[0] if names else "") or _record_name(entity) or hit.name or ""
        who = f"{company} (LEI {subject_lei})" if company else f"the company with LEI {subject_lei}"
        crime = sorted({t for t in topics if t in _CRIME_TOPICS})
        if crime:
            out.append(
                RiskSignal(
                    code=CRIME_RECORD,
                    confidence="high",
                    summary=(
                        f"OpenSanctions tags its record of {who}, which "
                        f"carries that LEI, as {topic_phrase(crime)}. "
                        "The tag says what the publishing dataset records; it "
                        "does not say whether a case ended in a conviction, a "
                        "settlement or a civil finding."
                    ),
                    source_id=hit.source_id,
                    hit_id=hit.hit_id,
                    evidence={"topics": crime, **base},
                )
            )
        if any(t in _REG_ACTION_TOPICS for t in topics):
            out.append(
                RiskSignal(
                    code=REGULATORY_ACTION,
                    confidence="high",
                    summary=(
                        "OpenSanctions records a regulatory action concerning "
                        f"{who}, on a record that carries that LEI. "
                        "Context, not a risk finding: an action may be a fine, "
                        "a consent order or a settled matter, and the record "
                        "does not grade it."
                    ),
                    source_id=hit.source_id,
                    hit_id=hit.hit_id,
                    evidence={"topics": ["reg.action"], **base},
                    kind="context",
                )
            )
        if any(t in _REG_WARN_TOPICS for t in topics):
            out.append(
                RiskSignal(
                    code=REGULATORY_WARNING,
                    confidence="high",
                    summary=(
                        "OpenSanctions records a regulator's warning concerning "
                        f"{who}, on a record that carries that LEI. "
                        "Context, not a risk finding: a warning is a "
                        "supervisor's notice, not a finding of wrongdoing."
                    ),
                    source_id=hit.source_id,
                    hit_id=hit.hit_id,
                    evidence={"topics": ["reg.warn"], **base},
                    kind="context",
                )
            )
    return out


def _extract_topics(payload: dict[str, Any]) -> list[str]:
    """Topics may live at the top level or under ``properties``."""
    topics = payload.get("topics")
    if not topics:
        topics = (payload.get("properties") or {}).get("topics") or []
    if isinstance(topics, str):
        topics = [topics]
    return [t for t in topics if isinstance(t, str)]


def _openaleph_leak_signals(raw: dict[str, Any]) -> list[RiskSignal]:
    """OpenAleph bundle → OFFSHORE_LEAKS when the collection is a leak."""
    collection = raw.get("collection") or {}
    inline = (raw.get("entity") or {}).get("collection") or {}
    # Some hosts return the collection block inline on the entity.
    foreign_id = (
        collection.get("foreign_id")
        or inline.get("foreign_id")
        or ""
    ).lower()
    label = (collection.get("label") or inline.get("label") or "").lower()

    matched_via: dict[str, str] | None = None
    if any(foreign_id.startswith(prefix) for prefix in _LEAK_FOREIGN_ID_PREFIXES):
        matched_via = {"foreign_id": foreign_id}
    elif any(frag in label for frag in _LEAK_LABEL_FRAGMENTS):
        matched_via = {"label": label}

    if not matched_via:
        return []

    hit_id = raw.get("entity_id") or (raw.get("entity") or {}).get("id") or ""
    return [
        RiskSignal(
            code=OFFSHORE_LEAKS,
            confidence="medium",
            summary=(
                "Mentioned in the "
                f"{collection.get('label') or inline.get('label') or foreign_id} "
                "leak collection on OpenAleph."
            ),
            source_id="openaleph",
            hit_id=hit_id,
            evidence={
                "collection": collection.get("label")
                or inline.get("label")
                or foreign_id,
                "match": matched_via,
            },
        )
    ]


def _wikidata_position_signals(raw: dict[str, Any]) -> list[RiskSignal]:
    """Wikidata person with a current position → PEP."""
    if not raw.get("is_person"):
        return []
    positions = raw.get("positions") or []
    current = [p for p in positions if not p.get("end")]
    if not current:
        return []
    labels = [p.get("label") for p in current if p.get("label")]
    qid = raw.get("qid") or ""
    return [
        RiskSignal(
            code=PEP,
            confidence="medium",
            summary=(
                "Wikidata records a currently-held political or public"
                f" position ({', '.join(labels) or 'unspecified'})."
            ),
            source_id="wikidata",
            hit_id=qid,
            evidence={"positions": labels},
        )
    ]


# GLEIF reporting-exception reason families (Level 2 Reporting Exceptions
# Format 2.1 + the GLEIF Reporting Exception Ontology). The undisclosed set
# is imported from the mapper so the two modules cannot drift.
#
# * Exempt/structural — "there is no parent according to the definition
#   used" (accounting consolidation), or the parent is real but simply not
#   identified in GLEIF. Permitted exceptions under the LEI ROC policy and
#   NOT evidence of opacity: Eli Lilly, for instance, reports
#   ``NATURAL_PERSONS`` for both parents because a widely held issuer has
#   no consolidating parent entity. → ``GLEIF_REPORTING_EXCEPTION``
#   (kind="context").
# * Undisclosed — a consolidating parent exists and is known but is
#   deliberately withheld from publication (``NON_PUBLIC`` and its five
#   deprecated pre-2022 variants). → ``OPAQUE_OWNERSHIP``.
_GLEIF_EXEMPT_REASONS: frozenset[str] = frozenset(
    {"NATURAL_PERSONS", "NO_KNOWN_PERSON", "NON_CONSOLIDATING", "NO_LEI"}
)

#: Human phrasing for each exempt reason, used in the context-signal summary.
_GLEIF_EXEMPT_REASON_TEXT: dict[str, str] = {
    "NATURAL_PERSONS": (
        "the entity is controlled directly by natural person(s), with no"
        " intermediate legal entity that consolidates it — common for"
        " founder-, family-owned and widely held companies"
    ),
    "NO_KNOWN_PERSON": (
        "no known person controls the entity (e.g. diversified shareholding)"
    ),
    "NON_CONSOLIDATING": (
        "its controlling legal entities are not subject to preparing"
        " consolidated financial statements"
    ),
    "NO_LEI": (
        "a parent exists but does not consent to have an LEI, so it is not"
        " identified in GLEIF — national registers may still identify it"
    ),
}

_GLEIF_UNDISCLOSED_REASON_TEXT: dict[str, str] = {
    "NON_PUBLIC": (
        "a parent exists but the relationship is non-public and is not"
        " disclosed"
    ),
    "BINDING_LEGAL_COMMITMENTS": (
        "binding legal commitments prevent disclosure of the parent"
    ),
    "LEGAL_OBSTACLES": (
        "obstacles in laws or regulations prevent disclosure of the parent"
    ),
    "DISCLOSURE_DETRIMENTAL": (
        "the entity declares disclosure would be detrimental to it or its"
        " parent"
    ),
    "DETRIMENT_NOT_EXCLUDED": (
        "detriment to the parent from disclosure could not be excluded"
    ),
    "CONSENT_NOT_OBTAINED": (
        "the parent's consent to disclose the relationship was not obtained"
    ),
}


def _gleif_exceptions_from_raw(
    raw: dict[str, Any]
) -> list[dict[str, str]]:
    """Extract normalised reporting-exception entries from a GLEIF bundle.

    Returns one entry per declared exception with ``relationship``
    ("direct"/"ultimate"), ``reason``, ``category``, ``reference`` and the
    deterministic ``statement_id`` of the bridging statement the mapper
    emits for it (same ``_stable_id`` inputs — see
    ``mapper._gleif_exception_statements``).
    """
    lei = (raw.get("lei") or "").strip().upper()
    entries: list[dict[str, str]] = []
    for kind in ("direct", "ultimate"):
        exc = raw.get(f"{kind}_parent_exception")
        if not exc:
            continue
        attrs = exc.get("attributes") or exc
        reason = (attrs.get("reason") or attrs.get("exceptionReason") or "").upper()
        category = (
            attrs.get("category") or attrs.get("exceptionCategory") or ""
        ).upper()
        reference = attrs.get("reference") or attrs.get("exceptionReference") or ""
        ip_kind = (
            "person"
            if reason in {"NATURAL_PERSONS", "NO_KNOWN_PERSON"}
            else "entity"
        )
        entries.append(
            {
                "relationship": kind,
                "reason": reason,
                "category": category,
                "reference": reference,
                "statement_id": _bods_stable_id(
                    "gleif",
                    ip_kind,
                    f"{lei}:{kind}-parent-exception:{reason or 'unspecified'}",
                ),
            }
        )
    return entries


def _gleif_exception_signals(
    raw: dict[str, Any], hit_id: str
) -> list[RiskSignal]:
    """Classify GLEIF Level 2 reporting exceptions into signals.

    Undisclosed-parent reasons (the ``NON_PUBLIC`` family) →
    ``OPAQUE_OWNERSHIP`` (risk). Everything else — including unrecognised
    future codes — → ``GLEIF_REPORTING_EXCEPTION`` (context): the ROC
    policy defines exceptions as *permitted* reasons not to report an
    accounting-consolidation parent, so absence of a parent record is not
    by itself opacity. GLEIF Level 2 only ever names entities (LEI
    holders), never people, so no wording here may claim an "unknown
    person in the ownership chain".
    """
    entries = _gleif_exceptions_from_raw(raw)
    if not entries:
        return []
    hit = hit_id or (raw.get("lei") or "")
    signals: list[RiskSignal] = []

    undisclosed = [e for e in entries if e["reason"] in GLEIF_UNDISCLOSED_REASONS]
    exempt = [e for e in entries if e["reason"] not in GLEIF_UNDISCLOSED_REASONS]

    if undisclosed:
        parts = []
        for e in undisclosed:
            text = _GLEIF_UNDISCLOSED_REASON_TEXT.get(
                e["reason"], "the parent is withheld from publication"
            )
            parts.append(f"{e['reason']} for the {e['relationship']} parent ({text})")
        signals.append(
            RiskSignal(
                code=OPAQUE_OWNERSHIP,
                confidence="high",
                summary=(
                    "GLEIF records a reporting exception withholding a known"
                    " parent: " + "; ".join(parts) + ". A consolidating parent"
                    " exists but is deliberately not published — permitted"
                    " under the LEI ROC policy, but a transparency gap worth"
                    " reviewing."
                ),
                source_id="gleif",
                hit_id=hit,
                evidence={
                    "exceptions": undisclosed,
                    # Same shape as the structural signals so signalScope.ts /
                    # buildSignalMap badge the bridging graph node.
                    "matches": [
                        {"statement_id": e["statement_id"]} for e in undisclosed
                    ],
                },
            )
        )

    if exempt:
        # One line per distinct reason; both categories often carry the same
        # reason (e.g. Eli Lilly: NATURAL_PERSONS for direct and ultimate).
        by_reason: dict[str, list[str]] = {}
        for e in exempt:
            by_reason.setdefault(e["reason"], []).append(e["relationship"])
        parts = []
        for reason, rels in by_reason.items():
            text = _GLEIF_EXEMPT_REASON_TEXT.get(
                reason, "a permitted reporting exception was declared"
            )
            parts.append(
                f"{reason or 'unspecified'} for the {' and '.join(rels)}"
                f" parent ({text})"
            )
        # Say which level has no parent on file: an exception for one level
        # leaves the other filed (EIDE SEAFOOD AS: no direct parent, an
        # ultimate parent named — the production check of 23 Nov 2026).
        levels = {e["relationship"] for e in exempt}
        level = (
            ""
            if levels >= {"direct", "ultimate"}
            else ("direct " if "direct" in levels else "ultimate ")
        )
        signals.append(
            RiskSignal(
                code=GLEIF_REPORTING_EXCEPTION,
                confidence="high",
                kind="context",
                summary=(
                    f"No {level}accounting-consolidation parent is reported"
                    " to GLEIF: "
                    + "; ".join(parts)
                    + ". Structural context, not a risk finding — these are"
                    " permitted exceptions under the LEI ROC policy, and"
                    " GLEIF Level 2 records accounting consolidation, not"
                    " beneficial ownership."
                ),
                source_id="gleif",
                hit_id=hit,
                evidence={
                    "exceptions": exempt,
                    "matches": [
                        {"statement_id": e["statement_id"]} for e in exempt
                    ],
                },
            )
        )
    return signals


# BODS unspecified-interestedParty reasons that assert genuine opacity: the
# register says an owner exists but is unidentified or withholding
# information (Companies House "PSC exists but not identified" / "PSC
# contacted but no response" families — see mapper._PSC_STATEMENT_REASON).
# ``noBeneficialOwners`` (nobody meets the threshold) and
# ``interestedPartyExemptFromDisclosure`` (a lawful exemption, e.g. listed
# companies) are deliberately absent.
_OPAQUE_UNSPECIFIED_REASONS: frozenset[str] = frozenset(
    {
        "subjectUnableToConfirmOrIdentifyBeneficialOwner",
        "interestedPartyHasNotProvidedInformation",
    }
)


def _unspecified_party_reason(stmt: dict[str, Any]) -> tuple[str, str]:
    """Return ``(reason, description)`` for an unspecified interestedParty.

    Handles both the v0.4 shape the mapper emits (``interestedParty`` is a
    ``{"reason": ..., "description": ...}`` dict) and the legacy wrapped
    ``{"unspecified": {"reason": ...}}`` form. Returns ``("", "")`` when the
    interested party is a normal statement reference.
    """
    rd = _record_details(stmt)
    ip = rd.get("interestedParty")
    if not isinstance(ip, dict):
        return "", ""
    if "unspecified" in ip and isinstance(ip["unspecified"], dict):
        ip = ip["unspecified"]
    if any(k.startswith("describedBy") for k in ip):
        return "", ""
    return str(ip.get("reason") or ""), str(ip.get("description") or "")


def _opaque_ownership_signals(
    source_id: str,
    raw: dict[str, Any],
    bods: list[dict[str, Any]],
    hit_id: str = "",
) -> list[RiskSignal]:
    """Genuine opacity: a party exists whose identity is withheld or unobtainable.

    Three families fire, each directly asserted by the register (so
    ``high`` confidence):

    * GLEIF ``NON_PUBLIC``-family reporting exceptions — handled via the
      raw bundle so the reason code drives classification (the benign
      exception reasons instead produce the ``GLEIF_REPORTING_EXCEPTION``
      context signal; see ``_gleif_exception_signals``).
    * ``anonymousPerson`` / ``anonymousEntity`` statements — identifying
      details deliberately withheld (e.g. a Companies House super-secure
      PSC protected by court order).
    * Relationship statements whose unspecified ``interestedParty`` reason
      says an owner exists but is unidentified or non-cooperative
      (``subjectUnableToConfirmOrIdentifyBeneficialOwner`` /
      ``interestedPartyHasNotProvidedInformation``).

    ``unknownPerson`` / ``unknownEntity`` statements do NOT fire: unknown-
    to-this-source is not the same claim as deliberately-withheld, and the
    GLEIF/OO reporting-exception bridges use exactly those types for the
    benign exception reasons.
    """
    hit = hit_id or raw.get("entity_id") or raw.get("hit_id") or ""

    # GLEIF bundles carry the exception records raw — classify from the
    # reason codes and skip the generic statement scan (the bridging
    # statements would otherwise double-count).
    if source_id == "gleif":
        return _gleif_exception_signals(raw, hit)

    # The OO bulk GLEIF dataset flattens away the exception reason, so a
    # placeholder statement there cannot be classified — stay silent rather
    # than mislabel a permitted exception as opacity (the live ``gleif``
    # source covers the same ground with full reason codes).
    if source_id == "bods_gleif":
        return []

    findings: list[str] = []
    matches: list[dict[str, str]] = []
    # Phase 220: an opacity disclosure on an ENDED relationship still counts —
    # kept, and said.
    ended = _ended_relationship_ids(bods)
    ended_matches: list[str] = []
    # A withheld party whose every link has ended (a ceased super-secure PSC)
    # is a former party: it still counts, and the ended links are named.
    former = former_party_ids(bods)
    ended_naming: dict[str, list[str]] = {}
    if former:
        _resolve = _refs_resolver(bods)
        for rel in bods:
            if _stmt_kind(rel) == "relationship" and _statement_id(rel) in ended:
                _, ip, _ = _relationship_endpoints(rel, _resolve)
                if ip in former:
                    ended_naming.setdefault(ip, []).append(_statement_id(rel))
    for stmt in bods:
        kind = _stmt_kind(stmt)
        if kind == "person" and _person_type(stmt) == "anonymousPerson":
            findings.append(
                "a person whose identifying details are withheld"
                " (anonymousPerson — e.g. a super-secure PSC protected by"
                " court order)"
            )
            matches.append({"statement_id": _statement_id(stmt)})
            ended_matches.extend(ended_naming.get(_statement_id(stmt), []))
        elif kind == "entity" and _entity_type(stmt) == "anonymousEntity":
            findings.append(
                "an entity whose identifying details are withheld"
                " (anonymousEntity)"
            )
            matches.append({"statement_id": _statement_id(stmt)})
            ended_matches.extend(ended_naming.get(_statement_id(stmt), []))
        elif kind == "relationship":
            reason, description = _unspecified_party_reason(stmt)
            if reason in _OPAQUE_UNSPECIFIED_REASONS:
                findings.append(
                    description
                    or "an owner exists but has not been identified"
                )
                matches.append({"statement_id": _statement_id(stmt)})
                if _statement_id(stmt) in ended:
                    ended_matches.append(_statement_id(stmt))
    if not findings:
        return []
    # Dedupe but keep order.
    deduped: list[str] = []
    for f in findings:
        if f not in deduped:
            deduped.append(f)
    return [
        RiskSignal(
            code=OPAQUE_OWNERSHIP,
            confidence="high",
            summary=(
                "The register discloses that ownership information is"
                " withheld or could not be obtained"
                + (f" ({INCLUDING_ENDED})" if ended_matches else "")
                + ": "
                + "; ".join(deduped)
                + "."
            ),
            source_id=source_id,
            hit_id=hit,
            evidence={
                "findings": deduped,
                "matches": matches,
                **_ended_evidence(ended_matches),
            },
        )
    ]


# ----------------------------------------------------------------------
# BODS shape readers (tolerate v0.4 nested + flat fixtures)
# ----------------------------------------------------------------------


def _stmt_kind(stmt: dict[str, Any]) -> str:
    """Return ``"entity"``, ``"person"``, ``"relationship"`` or ``""``.

    v0.4 puts the kind under ``recordType``. Older flat fixtures may
    use ``statementType: "entityStatement"`` etc.
    """
    rt = stmt.get("recordType")
    if rt:
        return rt
    st = stmt.get("statementType", "")
    return st.replace("Statement", "") if st else ""


def _record_details(stmt: dict[str, Any]) -> dict[str, Any]:
    rd = stmt.get("recordDetails")
    return rd if isinstance(rd, dict) else {}


def _entity_type(stmt: dict[str, Any]) -> str:
    rd = _record_details(stmt)
    et = rd.get("entityType")
    if isinstance(et, dict):
        return et.get("type", "")
    if isinstance(et, str):
        return et
    return stmt.get("entityType", "") or ""


def _person_type(stmt: dict[str, Any]) -> str:
    rd = _record_details(stmt)
    return rd.get("personType") or stmt.get("personType", "") or ""


def _entity_jurisdiction(stmt: dict[str, Any]) -> dict[str, str] | None:
    # v0.4 ``recordDetails.jurisdiction``, or v0.3's ``incorporatedInJurisdiction``
    # from a statement written before Phase 239. This read the legacy key at
    # the top level, where no writer ever put it, so the FATF / EU high-risk /
    # non-EU checks never saw an Open Ownership bundle's entities.
    return _bods_jurisdiction.read(stmt)


def _entity_legal_form_fields(stmt: dict[str, Any]) -> list[tuple[str, str]]:
    """Return ``(field_name, value)`` pairs carrying an entity's legal form.

    Deliberately EXCLUDES ``name``: matching a trust/foundation fragment in the
    entity's *name* over-fires — any company with "Foundation", "Trust" etc. in
    its trading name would trip the signal regardless of its actual legal form
    (e.g. GLEIF, "Global Legal Entity Identifier Foundation"). We key only off
    genuine legal-form fields: the ``legalFormLabel`` annotation mappers attach,
    plus BODS ``entityType.subtype`` / ``entityType.details`` and any
    forward-compat ``legalForm`` / ``entitySubtype`` / ``details`` fields.
    """
    rd = _record_details(stmt)
    out: list[tuple[str, str]] = []

    def _add(field: str, v: Any) -> None:
        if isinstance(v, str) and v:
            out.append((field, v))
        elif isinstance(v, dict):
            for sub in v.values():
                if isinstance(sub, str) and sub:
                    out.append((field, sub))

    for key in ("legalForm", "legalFormLabel", "entitySubtype", "details"):
        _add(key, rd.get(key))
    et = rd.get("entityType")
    if isinstance(et, dict):
        _add("entityType.subtype", et.get("subtype"))
        _add("entityType.details", et.get("details"))
    return out


def _statement_id(stmt: dict[str, Any]) -> str:
    return stmt.get("statementId") or stmt.get("statement_id") or ""


def _relationship_endpoints(
    stmt: dict[str, Any], resolve: Callable[[Any], str] | None = None
) -> tuple[str, str, str]:
    """Return (subject_id, ip_id, ip_kind) for a relationship statement.

    Handles both the BODS v0.4 bare-string format (``subject: "id"``) and the
    older wrapped format (``subject: {"describedByEntityStatement": "id"}``).
    ``ip_kind`` is ``"entity"``, ``"person"`` or ``""`` (unknown).

    Pass ``resolve`` (``bods.refs.resolver(bods)``) to get **statementIds**
    back whatever the relationship referenced: v0.4 references are recordIds,
    and a publisher's own statements (MEIP, Phase 208) carry a recordId that
    differs from the statementId every set in this module is keyed on. Without
    it the raw references are returned, which is only correct for OpenCheck's
    own mappers (statementId == recordId).
    """
    rd = _record_details(stmt)
    if resolve is not None:
        subj = resolve(rd.get("subject"))
        raw_ip = rd.get("interestedParty") or {}
        ip = resolve(raw_ip)
        if isinstance(raw_ip, dict):
            if "describedByPersonStatement" in raw_ip:
                return subj, ip, "person"
            if "describedByEntityStatement" in raw_ip or "describedByAnonymousEntityStatement" in raw_ip:
                return subj, ip, "entity"
            return subj, "", ""
        return subj, ip, ""

    # BODS v0.4: subject is a bare string record-id.
    raw_subj = rd.get("subject") or {}
    if isinstance(raw_subj, str):
        subj = raw_subj
    else:
        subj = raw_subj.get("describedByEntityStatement") or ""

    # BODS v0.4: interestedParty is a bare string record-id.
    raw_ip = rd.get("interestedParty") or {}
    if isinstance(raw_ip, str):
        # For bare string we can't determine ip_kind from the key name alone;
        # resolve it later via statement lookup.  Return "" for ip_kind.
        return subj, raw_ip, ""

    # Legacy wrapped format.
    if "describedByEntityStatement" in raw_ip:
        return subj, raw_ip["describedByEntityStatement"], "entity"
    if "describedByPersonStatement" in raw_ip:
        return subj, raw_ip["describedByPersonStatement"], "person"
    if "describedByAnonymousEntityStatement" in raw_ip:
        return subj, raw_ip["describedByAnonymousEntityStatement"], "entity"
    return subj, "", ""


# ----------------------------------------------------------------------
# Ended relationships (Phase 220)
# ----------------------------------------------------------------------

#: The words every structural signal adds when an ended relationship is part of
#: what it counted. Stephen's decision (17 Sept 2026): ended relationships are
#: KEPT in structural signals — a ceased link is still part of the structure's
#: history, and dropping it would silently change what a signal counted — but
#: the signal must say so, in its summary and in its evidence.
INCLUDING_ENDED = "including ended relationships"


def _ended_relationship_ids(
    bods: list[dict[str, Any]], as_of: str | None = None
) -> set[str]:
    """statementIds of the relationship statements that have ended.

    The rule is ``bods.lifecycle.statement_lifecycle`` — the one the diagrams
    use (Phase 219): the record is closed, or every interest has an
    ``endDate`` on or before ``as_of`` (today by default).
    """
    return {
        _statement_id(stmt)
        for stmt in bods
        if _stmt_kind(stmt) == "relationship"
        and statement_lifecycle(stmt, as_of).ended
    }


def _ended_evidence(ended_ids: Iterable[str]) -> dict[str, Any]:
    """The evidence keys a structural signal carries when an ended relationship
    contributed. Empty — no keys at all — when none did, so a signal built only
    from current relationships is byte-for-byte what it was before Phase 220."""
    ids = sorted({i for i in ended_ids if i})
    if not ids:
        return {}
    return {
        "includes_ended_relationships": True,
        "ended_relationship_statement_ids": ids,
    }


def former_party_ids(
    bods: list[dict[str, Any]], as_of: str | None = None
) -> set[str]:
    """statementIds of the parties that are **former** related parties.

    A party is former when it is the interested party of at least one
    relationship, **every** relationship naming it as interested party has
    ended, and it is not the subject of any current relationship. So a ceased
    PSC or a resigned director who holds nothing else in the bundle is former;
    a person who ceased as PSC but is still a director is not.

    Deliberately conservative — it can miss a former party, never invent one:

    * a former corporate owner that still has current owners of its own in
      the bundle stays current (it is the subject of a current relationship);
    * a party that is never an interested party — the looked-up company on a
      bundle of its own owners — is never former, even when every one of its
      relationships has ended (BANK SADERAT PLC's closed PSC record).

    The screens are handed the merged bundle, not the subject, so the rule
    cannot anchor on the subject; this is the anchor-free form.
    """
    ended = _ended_relationship_ids(bods, as_of)
    _resolve = _refs_resolver(bods)
    as_party_current: set[str] = set()
    as_party_ended: set[str] = set()
    subject_current: set[str] = set()
    for stmt in bods:
        if _stmt_kind(stmt) != "relationship":
            continue
        subj, ip, _ = _relationship_endpoints(stmt, _resolve)
        is_ended = _statement_id(stmt) in ended
        if ip:
            (as_party_ended if is_ended else as_party_current).add(ip)
        if subj and not is_ended:
            subject_current.add(subj)
    return as_party_ended - as_party_current - subject_current


def _interests(stmt: dict[str, Any]) -> list[dict[str, Any]]:
    rd = _record_details(stmt)
    interests = rd.get("interests")
    return interests if isinstance(interests, list) else []


# BODS entityType.type values that denote a state / government body (per the
# SOE modelling requirement). A relationship to such an entity = state control.
_STATE_ENTITY_TYPES = {"state", "stateBody"}

#: Per-source coverage caveat for the state-ownership summaries. Every source
#: that can produce a state/stateBody node covers only part of the world, so
#: the signal names the one it actually came from rather than whichever source
#: happened to be implemented first.
_STATE_SOURCE_CAVEATS: dict[str, str] = {
    "wikidata": "Wikidata-sourced — crowd-sourced, famous names only",
    "climatetrace": "Global Energy Monitor ownership data — energy sector only",
    "eiti_soe": "EITI State-Owned Enterprises Database — EITI countries only",
    "opensanctions": "OpenSanctions — public bodies as OpenSanctions types them",
}

#: Phase 240: the ``entityType.details`` a party carries when OpenCheck typed
#: it a state body from GLEIF's entity category rather than from the source
#: that named it (``bods/state_bodies.py``). The caveat then names both.
GLEIF_GOVERNMENT_DETAILS_PREFIX = "Resident government entity in GLEIF"


def _state_source_caveat(source_id: str) -> str:
    """Human-readable coverage caveat for the source that produced the node."""
    return _STATE_SOURCE_CAVEATS.get(source_id, f"sourced from {source_id}")


def _state_code(stmt: dict[str, Any]) -> str | None:
    """The ISO 3166-1 country a state / state body belongs to, if stated.

    A subdivision code (``US-TX``) counts as its country: Texas and a US
    federal agency are both the United States for the purpose of saying
    "the state holds X%". Only the code is read, never a name — two sources
    naming Norway differently must not become two states, and a name alone
    is exactly the stand-in Phase 239 forbids.
    """
    code = (_bods_jurisdiction.read(stmt) or {}).get("code") or ""
    code = str(code).strip().upper()
    if len(code) >= 2 and code[:2].isalpha() and (len(code) == 2 or code[2] == "-"):
        return code[:2]
    return None


def _state_name(code: str) -> str:
    try:
        import pycountry

        country = pycountry.countries.get(alpha_2=code)
    except Exception:  # noqa: BLE001 — a name is cosmetic
        country = None
    return getattr(country, "name", None) or code


_SHARE_KEYS = ("exact", "minimum", "exclusiveMinimum", "maximum", "exclusiveMaximum")


def _share_of(stmt: dict[str, Any]) -> dict[str, Any] | None:
    """The stated share on a relationship, as published: a shareholding's
    share first (Phase 338 — the figure is cash rights), else the first
    interest that states one. Every v0.4 bound is read, the exclusive ones
    included: UK PSC bands are ``exclusiveMinimum`` / ``maximum``, and until
    Phase 338 the lower end of every band was dropped. A direct and an
    indirect share on one relationship read as the range they make
    (``ownership_math.filed_share``)."""
    stated = _stated_shares(stmt)
    if not stated:
        return None
    if len({_is_indirect(i) for i in stated}) > 1:
        both = _ownership_math.filed_share(_share_readings(stated))
        if both is not None:
            lo, hi = (None if v is None else round(v * 100.0, 6) for v in both)
            return {"minimum": lo} if hi is None else {"minimum": lo, "maximum": hi}
    share = stated[0]["share"]
    return {k: share[k] for k in _SHARE_KEYS if share.get(k) is not None}


def _stated_shares(stmt: dict[str, Any]) -> list[dict[str, Any]]:
    """The interests that state a share, of one type: the shareholdings, else
    the type stated first."""
    stated = [
        i for i in _interests(stmt)
        if isinstance(i.get("share"), dict)
        and any(i["share"].get(k) is not None for k in _SHARE_KEYS)
    ]
    stated.sort(key=lambda i: i.get("type") != "shareholding")
    return [i for i in stated if i.get("type") == stated[0].get("type")]


def _is_indirect(interest: dict[str, Any]) -> bool:
    return interest.get("directOrIndirect") == "indirect"


def _share_readings(interests: list[dict[str, Any]]) -> list[_ownership_math.Reading]:
    return [(_ownership_math.share_bounds(i.get("share")), _is_indirect(i)) for i in interests]


def _share_text(share: dict[str, Any] | None) -> str | None:
    """A published share in words: "67%", "75–100%", "at least 10%"."""
    bounds = _ownership_math.share_bounds(share)
    if bounds is None:
        return None
    lo, hi = bounds
    return _ownership_math.figure_text(
        {"minimum": lo * 100.0, "maximum": None if hi is None else hi * 100.0}
    )


def _state_group_key(match: dict[str, Any]) -> str:
    """The holding a state party belongs to: its state's ISO code, or the
    party itself when its source gives no country (Phase 240)."""
    return match.get("state") or f"node:{match['statement_id']}"


def _state_accumulated(
    bods: list[dict[str, Any]],
    *,
    source_id: str,
    subject: str | None,
    by_party: dict[str, dict[str, Any]],
    ended: set[str],
    resolve: Callable[[Any], str],
) -> list[dict[str, Any]]:
    """Phase 338 — each state's integrated share in the subject, in this one
    source's bundle (GROW: the state's bodies collapsed into one owner).

    Current relationships only: an ended holding stays in the sentence as
    "formerly …", never in the figure. One bundle is one consistent graph,
    so the sum is valid inside it; two sources are never added together —
    ``merge_state_signals`` lists each source's figure instead.

    ``control`` on an entry says how this source shows the state to control
    the subject (``state_control``). A state whose every holding has ended has
    an entry only when it did, marked ``ended`` and with no figure."""
    if not subject:
        return []
    from . import state_control  # imports this module, through the 50% rule

    edges: list[_ownership_math.Edge] = []
    for stmt in without_summaries(bods):
        if _stmt_kind(stmt) != "relationship" or _statement_id(stmt) in ended:
            continue
        subj, ip, _ = _relationship_endpoints(stmt, resolve)
        if not subj or not ip:
            continue
        edges += _ownership_math.filed_edges(
            ip, subj, _share_readings(_stated_shares(stmt)) or [(None, False)]
        )
    # An indirect stake beside the chain it is held through counts once.
    edges, _ = _ownership_math.resolve_indirect(edges)
    groups: dict[str, set[str]] = {}
    for party_id, m in by_party.items():
        if m["current"]:
            groups.setdefault(_state_group_key(m), set()).add(party_id)
    as_of = datetime.now(UTC).date().isoformat()
    out: list[dict[str, Any]] = []
    holdings = state_control.Holdings(bods, subject, as_of) if groups else None
    for key in sorted(groups):
        result = _ownership_math.integrated_ownership(edges, groups[key], subject)
        entry = {"state_key": key, "source_id": source_id, **result.as_dict()}
        assert holdings is not None
        if result.reason == _ownership_math.REASON_OVER_100:
            # One stake named by several bodies: they are not added together.
            found = [b for p in sorted(groups[key]) if (b := holdings.control({p}))]
            basis = found[0] if found else None
        else:
            basis = holdings.control(groups[key])
            if basis is None and (result.minimum or 0.0) >= state_control.THRESHOLD - 1e-9:
                basis = state_control.BASIS_SHARES
        if basis:
            entry["control"] = basis
        out.append(entry)
    former: dict[str, set[str]] = {}
    for party_id, m in by_party.items():
        if _state_group_key(m) not in groups:
            former.setdefault(_state_group_key(m), set()).add(party_id)
    if former:
        holdings = state_control.Holdings(bods, subject, as_of, ended=True)
        for key in sorted(former):
            # Bodies that held it in turn, so each is read alone.
            found = [b for p in sorted(former[key]) if (b := holdings.control({p}))]
            if found:
                out.append({
                    "state_key": key, "source_id": source_id, "ended": True, "control": found[0],
                })
    return out


def _figures_of(accumulated: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One entry per distinct figure, with the sources that gave it, largest
    first — "67% (OpenSanctions; Wikidata)" never becomes "134%"."""
    by_text: dict[str, dict[str, Any]] = {}
    for a in accumulated:
        text = _ownership_math.figure_text(a)
        if not text:
            continue
        f = by_text.setdefault(
            text, {"text": text, "sources": [], "minimum": a.get("minimum") or 0.0}
        )
        if a.get("source_id") and a["source_id"] not in f["sources"]:
            f["sources"].append(a["source_id"])
    figures = sorted(by_text.values(), key=lambda f: (-f["minimum"], f["text"]))
    for f in figures:
        f["sources"].sort()
        del f["minimum"]
    return figures


def _state_holdings(
    matches: list[dict[str, Any]],
    accumulated: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Group state parties into one holding per state (Phase 240).

    Two sources that name the same stake by different bodies — OpenSanctions'
    "FINANSDEPARTEMENTET" and Wikidata's "Ministry of Trade, Industry and
    Fisheries", both 67% of Equinor — are one state holding, listed with each
    body and its source. Grouped on the state's ISO code only; a party whose
    source gives no code stays a holding of its own. **No identity is
    claimed** between the bodies (Stephen, 24 Sept 2026: group in the signal;
    the graph keeps every node): they are grouped as the same *state*, which
    is what the signal asserts, not merged as the same body.
    """
    groups: dict[str, dict[str, Any]] = {}
    for m in matches:
        key = _state_group_key(m)
        g = groups.setdefault(key, {
            "state": m.get("state"),
            "state_name": m.get("state_name") or m.get("name"),
            "parties": [],
        })
        g["parties"].append(m)
    acc_by_key: dict[str, list[dict[str, Any]]] = {}
    for a in accumulated or ():
        acc_by_key.setdefault(a.get("state_key") or "", []).append(a)
    out: list[dict[str, Any]] = []
    for key, g in groups.items():
        parties = sorted(
            g["parties"],
            key=lambda m: (not m["current"], m.get("name") or "", m.get("source_id") or ""),
        )
        current = [m for m in parties if m["current"]]
        acc = sorted(acc_by_key.get(key, []), key=lambda a: a.get("source_id") or "")
        figures: list[dict[str, Any]]
        if acc:
            # Phase 338: the state's integrated share in the subject, per source.
            figures = _figures_of(acc)
        else:
            # A signal built before Phase 338 (no figures carried): the
            # parties' own direct shares, as Phase 240 read them.
            figures = []
            for m in current:
                text = _share_text(m.get("share"))
                if text and text not in [f["text"] for f in figures]:
                    sid = m.get("source_id")
                    figures.append({"text": text, "sources": [sid] if sid else []})
        holding: dict[str, Any] = {
            "state": g["state"],
            "state_name": g["state_name"],
            "current": bool(current),
            "shares": [f["text"] for f in figures],
            "figures": figures,
            "sources": sorted({m["source_id"] for m in parties if m.get("source_id")}),
            "parties": parties,
        }
        if acc:
            holding["accumulated"] = acc
        # A former control says nothing about a state another source shows
        # holding the company today.
        control = sorted({
            a["control"] for a in acc
            if a.get("control") and not (current and a.get("ended"))
        })
        if control:
            holding["control"] = control
        out.append(holding)
    out.sort(key=lambda h: (not h["current"], h["state_name"] or ""))
    return out


def _holding_clause(holding: dict[str, Any]) -> str:
    """"Norway, 67% — FINANSDEPARTEMENTET (OpenSanctions); Ministry … (Wikidata)"."""
    def source_name(sid: str | None) -> str:
        return SOURCE_NAMES.get(sid or "", sid or "")

    def label(m: dict[str, Any]) -> str:
        src = source_name(m.get("source_id"))
        text = f"{m.get('name') or m['statement_id']} ({src})" if src else str(m.get("name"))
        if m.get("via_names"):
            # Phase 338: an indirect party says what it holds through.
            route = " and ".join(m["via_names"])
            text += f", directly and through {route}" if m.get("direct") else f", through {route}"
        return text if m["current"] else f"formerly {text}"

    who = "; ".join(label(m) for m in holding["parties"])
    head = holding["state_name"] if holding["state"] else None
    figures = holding.get("figures")
    if figures is None:  # an evidence dict from before Phase 338
        figures = [{"text": t, "sources": []} for t in holding.get("shares") or ()]
    if figures:
        if len(figures) == 1:
            stated = figures[0]["text"]
        else:
            # Sources disagree: each figure with the sources that gave it.
            stated = " or ".join(
                f"{f['text']} ({'; '.join(source_name(s) for s in f['sources'])})"
                if f["sources"] else f["text"]
                for f in figures
            )
        head = f"{head}, {stated}" if head else stated
    # No country to group on and no figure: the party is the holding.
    clause = f"{head} — {who}" if head else who
    control = holding.get("control") or []
    if "control_at_every_level" in control and len(control) == 1:
        clause += ", with control at every level of the chain"
    elif "stated_control_right" in control and len(control) == 1:
        clause += ", by a control right the source states"
    return clause


def _state_code_for(holding: dict[str, Any]) -> str:
    """Which of the three state-ownership codes a state's holding is."""
    if holding.get("control"):
        return STATE_CONTROLLED
    if holding["figures"] or any(
        a.get("reason") == _ownership_math.REASON_OVER_100
        for a in holding.get("accumulated") or ()
    ) or any(_share_text(m.get("share")) for m in holding["parties"]):
        return STATE_SHAREHOLDER
    return STATE_OWNERSHIP_UNSTATED


#: Each code's sentence, before and after the holdings. ``{ended}`` takes the
#: "including ended relationships" qualifier.
_STATE_SENTENCES: dict[str, tuple[str, str]] = {
    STATE_CONTROLLED: (
        "A state or state body controls the company{ended} — a possible "
        "state-owned enterprise.",
        "OpenCheck says so at 50% or more of the shares or votes, or on a stated "
        "control right.",
    ),
    STATE_SHAREHOLDER: (
        "A state or state body is a shareholder in the company{ended}. No source "
        "shows it holding 50% or a control right, so OpenCheck does not call the "
        "company state-controlled.",
        "A smaller holding can still carry influence that these sources do not "
        "state. Structural context, not a risk finding.",
    ),
    STATE_OWNERSHIP_UNSTATED: (
        "State ownership, share not stated: a source names a state or state body "
        "above the company{ended}, and does not say how much it holds or whether "
        "it controls the company.",
        "Structural context, not a risk finding.",
    ),
}


def _state_signals_from_matches(
    matches: list[dict[str, Any]],
    *,
    source_id: str,
    hit_id: str,
    subject_node: str,
    accumulated: list[dict[str, Any]] | None = None,
) -> list[RiskSignal]:
    """The state-ownership signals of these state parties, however many
    sources they came from: one per code, each state in one of them. The
    per-source rule and the lookup's merge (``merge_state_signals``) both end
    here, so the sentence and the evidence cannot differ between a source's
    drawer and the report."""
    accumulated = sorted(
        accumulated or [],
        key=lambda a: (a.get("state_key") or "", a.get("source_id") or ""),
    )
    by_code: dict[str, list[dict[str, Any]]] = {}
    for h in _state_holdings(matches, accumulated):
        by_code.setdefault(_state_code_for(h), []).append(h)
    return [
        _state_signal(
            code, by_code[code], source_id=source_id, hit_id=hit_id,
            subject_node=subject_node, accumulated=accumulated,
        )
        for code in STATE_OWNERSHIP_CODES if code in by_code
    ]


def _state_signal(
    code: str,
    holdings: list[dict[str, Any]],
    *,
    source_id: str,
    hit_id: str,
    subject_node: str,
    accumulated: list[dict[str, Any]],
) -> RiskSignal:
    matches = [m for h in holdings for m in h["parties"]]
    ended_only = [
        rid
        for h in holdings
        if not h["current"]
        for m in h["parties"]
        for rid in m.get("relationship_statement_ids") or ()
    ]
    anchor = next((m for m in matches if m["current"]), matches[0])
    sources = sorted({m["source_id"] for m in matches if m.get("source_id")})
    caveats = [_state_source_caveat(sid) for sid in sources]
    if any(
        str(m.get("basis") or "").startswith(GLEIF_GOVERNMENT_DETAILS_PREFIX)
        for m in matches
    ):
        caveats.append("state body per its GLEIF entity category")
    # One sentence per holding: party names carry commas ("Ministry of Trade,
    # Industry and Fisheries"), so the holdings cannot share a list.
    clauses = " ".join(f"{_holding_clause(h)}." for h in holdings)
    opening, closing = _STATE_SENTENCES[code]
    keys = {_state_group_key(m) for m in matches}
    return RiskSignal(
        code=code,
        confidence="medium",
        kind="risk" if code == STATE_CONTROLLED else "context",
        summary=(
            f"{opening.format(ended=f' ({INCLUDING_ENDED})' if ended_only else '')} "
            f"{clauses} {closing} Corroborating "
            f"indicator ({'; '.join(caveats)}); not a determination, and its "
            "absence is not evidence the entity is privately owned."
        ),
        source_id=source_id,
        hit_id=hit_id,
        evidence={
            "state_owners": sorted({m.get("name") or m["statement_id"] for m in matches}),
            "statement_id": anchor["statement_id"],  # the state/stateBody node
            "subject_statement_id": subject_node,     # the entity it is above
            # Every state party, so each node carries the graph badge.
            "matches": matches,
            "state_holdings": [
                {k: v for k, v in h.items() if k != "parties"}
                | {"party_statement_ids": [m["statement_id"] for m in h["parties"]]}
                for h in holdings
            ],
            "sources": sources,
            # Phase 338: every source's figure per state, pooled by the merge.
            "state_accumulated": [a for a in accumulated if a.get("state_key") in keys],
            **_ended_evidence(ended_only),
        },
    )


def _state_ownership_signals(
    source_id: str, hit_id: str, bods: list[dict[str, Any]]
) -> list[RiskSignal]:
    """STATE_CONTROLLED, STATE_SHAREHOLDER or STATE_OWNERSHIP_UNSTATED — a
    state or state body is above the subject, sorted by how much it holds.

    BODS-derived and source-agnostic: per the BODS *Representing state-owned
    enterprises* requirement, an SOE connects (directly or indirectly) to an
    entity statement with ``entityType.type`` ``state`` / ``stateBody``. We fire
    when such an entity owns or controls the subject, directly or further up
    (Phase 240: *above* the subject only — a state that owns one of the
    subject's subsidiaries, or the subject itself being a ministry that owns
    companies, is not state control of the subject).

    Presence-only and corroborating: every source that can produce such a node
    covers only part of the world (Wikidata is crowd-sourced and famous-names-
    only; GEM covers the energy sector; the EITI SOE database covers EITI
    countries), so its **absence is not evidence** the entity is privately
    owned. The summary names the source the structure came from. Medium
    confidence; never a determination.
    """
    ents: dict[str, dict[str, Any]] = {}
    state_ids: set[str] = set()
    for stmt in bods:
        if _stmt_kind(stmt) != "entity":
            continue
        sid = _statement_id(stmt)
        ents[sid] = stmt
        etype = (_record_details(stmt).get("entityType") or {}).get("type")
        if etype in _STATE_ENTITY_TYPES:
            state_ids.add(sid)
    if not state_ids:
        return []

    subject = _subject_entity_id(hit_id, bods)
    in_scope = (
        _upstream_entity_ids(subject, bods) if subject is not None else set(state_ids)
    )

    # Phase 220: a state holding that has ENDED still counts (Stephen's
    # decision — keep, and say so); Phase 240 groups by state, so only a state
    # with no current holding at all makes the signal rest on ended links.
    ended = _ended_relationship_ids(bods)
    _resolve = _refs_resolver(bods)
    by_party: dict[str, dict[str, Any]] = {}
    subject_node = subject or ""
    for stmt in bods:
        if _stmt_kind(stmt) != "relationship":
            continue
        subj, ip, _ = _relationship_endpoints(stmt, _resolve)
        if ip not in state_ids or ip not in in_scope:
            continue
        rd = _record_details(ents.get(ip, {}))
        code = _state_code(ents.get(ip, {}))
        rel_id = _statement_id(stmt)
        is_current = rel_id not in ended
        m = by_party.get(ip)
        if m is None:
            m = by_party[ip] = {
                "statement_id": ip,
                "name": rd.get("name") or ip,
                "source_id": source_id,
                "entity_type": (rd.get("entityType") or {}).get("type"),
                "basis": (rd.get("entityType") or {}).get("details"),
                "state": code,
                "state_name": _state_name(code) if code else None,
                "share": None,
                "via": [],
                "direct": False,
                "current": False,
                "relationship_statement_ids": [],
            }
        m["relationship_statement_ids"].append(rel_id)
        is_direct = subject is not None and subj == subject
        m["direct"] = m["direct"] or is_direct
        if is_current and not m["current"]:
            # The first current holding: what was gathered from ended ones
            # is replaced, so a party's share and route describe today.
            m["current"] = True
            m["share"] = None
            m["via"] = []
        if is_current or not m["current"]:
            if is_direct:
                # Phase 338: a party's own share only when it holds the
                # subject itself — never an intermediate company's share.
                m["share"] = m["share"] or _share_of(stmt)
            elif subj and subj not in m["via"]:
                m["via"].append(subj)
        subject_node = subject_node or subj
    if not by_party:
        return []
    for m in by_party.values():
        m["via"] = sorted(m.get("via") or [])
        if m["via"]:
            m["via_names"] = [
                _record_details(ents.get(v, {})).get("name") or v for v in m["via"]
            ]
    accumulated = _state_accumulated(
        bods, source_id=source_id, subject=subject or subject_node, by_party=by_party,
        ended=ended, resolve=_resolve,
    )
    if subject is None:
        # Which company the bundle is about is not certain, so no figure is
        # given; control of the first company a state is above still counts.
        accumulated = [
            {k: a[k] for k in ("state_key", "source_id", "ended", "control") if k in a}
            for a in accumulated
        ]
    matches = [
        {k: v for k, v in m.items() if v is not None and v != []} | {"current": m["current"]}
        for m in by_party.values()
    ]
    return _state_signals_from_matches(
        matches, source_id=source_id, hit_id=hit_id, subject_node=subject_node,
        accumulated=accumulated,
    )


def merge_state_signals(signals: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every source's state-ownership signals as one set (Phase 240).

    The lookup's ``_merge_signals`` calls this: the parties are pooled (one
    entry per statement), regrouped by state and the sentences rebuilt, so
    Equinor reads "Norway, 67% — FINANSDEPARTEMENTET (OpenSanctions); Ministry
    of Trade, Industry and Fisheries (Wikidata)" once, rather than two chips
    with a 67% holder each. The code is decided **after** pooling: Wikidata's
    "owned by the ministry" with no share joins OpenSanctions' 67% as state
    control, and never stands beside it as "share not stated".
    """
    seen: set[str] = set()
    matches: list[dict[str, Any]] = []
    for sig in signals:
        for m in (sig.get("evidence") or {}).get("matches") or ():
            sid = m.get("statement_id")
            if isinstance(m, dict) and sid and sid not in seen:
                seen.add(sid)
                matches.append(dict(m))
    if not matches:
        # Nothing to regroup (a hand-built signal): the last of each code.
        return list({s["code"]: s for s in signals}.values())

    # Phase 338: each source's figure per state is pooled, never summed —
    # one entry per (state, source); a source seen twice keeps its larger
    # reading, chosen the same way whichever signal arrived first.
    def rank(x: dict[str, Any]) -> tuple[bool, float, str]:
        return (bool(x.get("control")), x.get("minimum") or 0.0, json.dumps(x, sort_keys=True))

    pooled: dict[tuple[str, str], dict[str, Any]] = {}
    for sig in signals:
        for a in (sig.get("evidence") or {}).get("state_accumulated") or ():
            if not isinstance(a, dict):
                continue
            key = (a.get("state_key") or "", a.get("source_id") or "")
            if key not in pooled or rank(a) > rank(pooled[key]):
                pooled[key] = dict(a)

    def first(key: str) -> str:
        return next((str(s[key]) for s in signals if s.get(key)), "")

    subject_node = next(
        (str(n) for s in signals
         if (n := (s.get("evidence") or {}).get("subject_statement_id"))), "",
    )
    return [
        s.to_dict() for s in _state_signals_from_matches(
            matches, source_id=first("source_id"), hit_id=first("hit_id"),
            subject_node=subject_node, accumulated=list(pooled.values()),
        )
    ]


# ----------------------------------------------------------------------
# Structural complexity rules
# ----------------------------------------------------------------------


#: Sources whose relationship edges never count towards
#: ``COMPLEX_OWNERSHIP_LAYERS``.
_LAYER_COUNT_EXCLUDED: frozenset[str] = frozenset({"meip"})

#: Entities on the upward chain, counting the subject, at which
#: ``COMPLEX_OWNERSHIP_LAYERS`` fires: 3, i.e. two intermediate layers
#: between the subject and whoever owns the top of the chain. An OpenCheck
#: display threshold, not a legal one — the final draft RTS sets none.
#: Two intermediate entities is also where its Art 11(2) per-layer data
#: collection begins ("more than one legal entity or legal arrangement
#: between the customer and their beneficial owners"), so the chip appears
#: exactly where that information becomes relevant.
LAYERS_MIN_ENTITIES = 3


def assess_structure(
    source_id: str, raw: dict[str, Any], bods: list[dict[str, Any]],
    hit_id: str = "",
) -> list[RiskSignal]:
    """Run the structural complexity and jurisdiction rules over a BODS bundle.

    Called from ``assess_bundle``; broken out so callers (CLI, tests,
    a future export pipeline) can invoke it directly on a hand-built
    BODS bundle without going through a deepen response.

    ``hit_id`` should be passed explicitly by ``assess_bundle`` (which
    knows the true hit id). The raw-dict fallback exists for direct
    callers (tests, CLI) that pass ``entity_id`` in the raw dict.
    """
    if not bods:
        return []
    hit_id = hit_id or raw.get("entity_id") or raw.get("hit_id") or ""

    trust_signal = _trust_or_arrangement_signal(source_id, hit_id, bods)
    non_eu_signal = _non_eu_jurisdiction_signal(source_id, hit_id, bods)
    nominee_signal = _nominee_signal(source_id, hit_id, bods, raw)
    # Phase 208: MEIP's edges are excluded from the layer count. The OECD
    # register flattens every membership to one edge, subsidiary → group head,
    # with directOrIndirect "unknown" — the depth of the real chain is exactly
    # what the file does not say, so counting its edge as a layer would
    # assert a structure the source never described. Its entities still feed
    # the jurisdiction signals below (Stephen, 15 Sept 2026).
    layers_signal = (
        None if source_id in _LAYER_COUNT_EXCLUDED
        else _layers_signal(source_id, hit_id, bods)
    )

    # Phase 272: the complexity elements that sit on the layered chain are
    # reported ON the layers signal rather than combined into a verdict.
    # The consultation draft of AMLA's CDD RTS (old Art 12(1)) declared a
    # structure "complex" at three or more layers plus more than one of
    # trust / non-EU / nominee, and the COMPLEX_CORPORATE_STRUCTURE chip
    # said a structure "meets" that threshold. The final draft (30 Sep 2026,
    # Art 11(4)) has no definition and no threshold — it lists elements
    # that MAY increase complexity and leaves the judgement to the obliged
    # entity — so OpenCheck reports which elements are present and stops.
    if layers_signal is not None:
        _attach_complexity_elements(layers_signal, bods, nominee_signal)

    out: list[RiskSignal] = []
    for sig in (trust_signal, non_eu_signal, nominee_signal, layers_signal):
        if sig is not None:
            out.append(sig)

    # Jurisdiction-list signals. These are the only geographic RISK claims
    # OpenCheck makes: both come from an authoritative, externally
    # maintained, dated list. Anything else about where a chain reaches is
    # context, not risk.
    out.extend(_fatf_jurisdiction_signals(source_id, hit_id, bods))
    out.extend(_eu_high_risk_third_country_signals(source_id, hit_id, bods))
    out.extend(_eu_tax_non_cooperative_signals(source_id, hit_id, bods))
    subsidiary_note = _subsidiary_listed_jurisdiction_signal(source_id, hit_id, bods)
    if subsidiary_note is not None:
        out.append(subsidiary_note)

    return out


#: Pre-Phase 272 name, kept for direct callers.
assess_amla = assess_structure


def _attach_complexity_elements(
    layers_signal: RiskSignal,
    bods: list[dict[str, Any]],
    nominee_signal: RiskSignal | None,
) -> None:
    """Record, on the layers signal, which other complexity elements apply.

    Scoping follows the wording the final draft RTS kept from the
    consultation draft, and that the composite already honoured:

    * **arrangement** — "in any of those layers" → path-scoped. A trust on
      a side branch raises its own chip but is not on the chain.
    * **high-risk jurisdiction** — "the customer or any legal entities
      present at any of these layers" → path-scoped, and the subject
      itself counts (it is the first node of ``longest_path``).
    * **nominee** — "involved in the structure" → deliberately bundle-wide.
      The looser wording is kept looser on purpose; a test pins it.

    Mutates ``evidence`` (adds ``intermediate_layers`` and
    ``complexity_elements``) and rewrites ``summary``. The evidence keys the
    graph, ``graph_shape`` and the depth resolver read — ``layers``,
    ``longest_path``, ``subject_statement_id`` — are left alone.
    """
    ev = layers_signal.evidence
    path_ids: list[str] = list(ev.get("longest_path") or [])
    elements: list[dict[str, Any]] = []

    arrangement_ids = _trust_on_path(bods, path_ids)
    if arrangement_ids:
        elements.append(
            {"element": ELEMENT_ARRANGEMENT, "statement_ids": arrangement_ids}
        )

    high_risk = _high_risk_jurisdictions_on_path(bods, path_ids)
    if high_risk:
        elements.append(
            {"element": ELEMENT_HIGH_RISK_JURISDICTION, "jurisdictions": high_risk}
        )

    if nominee_signal is not None:
        elements.append(
            {
                "element": ELEMENT_NOMINEE,
                "scope": "structure",
                "basis": nominee_signal.evidence.get("basis", ""),
            }
        )

    ev["complexity_elements"] = elements
    layers_signal.summary = _layers_summary(
        int(ev.get("intermediate_layers") or 0),
        qualified=bool(ev.get("ended_relationship_statement_ids")),
        elements=elements,
    )


def _layers_summary(
    intermediate: int, *, qualified: bool, elements: list[dict[str, Any]]
) -> str:
    """The layers chip's sentence: a count, then the elements on the chain."""
    qualifier = f", {INCLUDING_ENDED}" if qualified else ""
    noun = "layer" if intermediate == 1 else "layers"
    text = (
        f"Ownership chain above the subject has {intermediate} intermediate "
        f"corporate {noun}{qualifier}."
    )
    clauses: list[str] = []
    for el in elements:
        kind = el.get("element")
        if kind == ELEMENT_ARRANGEMENT:
            clauses.append("a trust or arrangement on the chain")
        elif kind == ELEMENT_HIGH_RISK_JURISDICTION:
            # Phase 319: an operator may opt the EU tax list into the element.
            # A jurisdiction that is on it alone is named as what it is, never
            # as "high-risk" — the tax list carries no AML weight.
            hits = el.get("jurisdictions") or []
            aml = sorted({
                j["code"] for j in hits
                if set(j.get("lists") or [HIGH_RISK_LIST_EU]) - {HIGH_RISK_LIST_EU_TAX}
            })
            tax_only = sorted({j["code"] for j in hits} - set(aml))
            if aml:
                clauses.append(
                    "an entity on the chain registered in a high-risk "
                    f"jurisdiction ({', '.join(aml)})"
                )
            if tax_only:
                clauses.append(
                    "an entity on the chain registered in a jurisdiction on "
                    f"the EU tax list ({', '.join(tax_only)})"
                )
        elif kind == ELEMENT_NOMINEE:
            clauses.append("nominee arrangements in the structure")
    if clauses:
        joined = (
            clauses[0] if len(clauses) == 1
            else ", ".join(clauses[:-1]) + " and " + clauses[-1]
        )
        text += f" Also present: {joined}."
    text += (
        " Layering is an indicator of structural complexity for review, "
        "not a finding in itself."
    )
    return text


def _trust_matches(bods: list[dict[str, Any]]) -> list[dict[str, str]]:
    """Every entity statement in the bundle that is a trust or arrangement,
    by ``entityType`` or a legal-form field — wherever it sits in the graph.

    The one place the keyword matching lives, so the standalone signal and
    the layered-chain element (``_trust_on_path``) cannot disagree about what
    counts as a trust."""
    matches: list[dict[str, str]] = []
    for stmt in bods:
        if _stmt_kind(stmt) != "entity":
            continue
        et = _entity_type(stmt)
        forms = _entity_legal_form_fields(stmt)
        if et == "arrangement":
            if any(_FOUNDATION_FORM.search(v) and "trust" not in v.lower() for _, v in forms):
                continue
            matches.append(
                {
                    "statement_id": _statement_id(stmt),
                    "match": "entityType=arrangement",
                }
            )
            continue
        matched = False
        for field, value in forms:
            low = value.lower()
            for frag in _TRUST_LEGAL_FORM_FRAGMENTS:
                if frag in low:
                    matches.append(
                        {
                            "statement_id": _statement_id(stmt),
                            "match": f"{field} contains '{frag}'",
                        }
                    )
                    matched = True
                    break
            if matched:
                break
    return matches


def _trust_or_arrangement_signal(
    source_id: str, hit_id: str, bods: list[dict[str, Any]]
) -> RiskSignal | None:
    """A trust or arrangement on the subject's ownership chain: the subject
    itself and the parties above it, transitively.

    Two exclusions (the unit-trust ticket, 7 Dec 2026):

    * **Subsidiaries never count.** A company that owns a foundation does not
      have a trust in its ownership chain; the sentence says "ownership
      chain", so only the subject and what is above it are read (the
      STATE_CONTROLLED rule since Phase 240).
    * **A subject GLEIF files as a fund does not count itself.** VG GLOBAL
      PRIVATE DEBT FUND I (GLEIF category FUND, legal form "Unit Trust")
      drew a high-confidence risk signal about its own legal form: a unit
      trust is how a regulated collective investment scheme is constituted,
      not an arrangement standing between the company and who owns it. Its
      legal form stays on its profile. A trust or fund *above* the subject
      still counts.
    """
    subject_id = _subject_entity_id(hit_id, bods)
    if subject_id is None:
        return None
    in_scope = _upstream_entity_ids(subject_id, bods) - {subject_id}
    subject_stmt = next(
        (s for s in bods if _stmt_kind(s) == "entity" and _statement_id(s) == subject_id),
        None,
    )
    if subject_stmt is not None and not _is_registered_fund(subject_stmt):
        in_scope.add(subject_id)
    matches = [m for m in _trust_matches(bods) if m["statement_id"] in in_scope]
    if not matches:
        return None
    return RiskSignal(
        code=TRUST_OR_ARRANGEMENT,
        confidence="high",
        summary=(
            "Ownership chain includes a trust or non-corporate "
            f"arrangement ({len(matches)} entity statement(s))."
        ),
        source_id=source_id,
        hit_id=hit_id,
        evidence={"matches": matches},
    )


def _is_registered_fund(stmt: dict[str, Any]) -> bool:
    """GLEIF files the entity in its FUND category (``entityType.details``,
    written by the GLEIF mapper)."""
    et = _record_details(stmt).get("entityType")
    return isinstance(et, dict) and et.get("details") == GLEIF_FUND_DETAILS


def _subject_entity_id(hit_id: str, bods: list[dict[str, Any]]) -> str | None:
    """The statementId of the entity the bundle is *about*.

    A ``/deepen`` bundle does not say which of its entity statements is the
    looked-up company, so it is inferred, most reliable rule first:

    1. an entity statement carrying an identifier equal to ``hit_id`` — the
       adapter-local id is the register's own number (Companies House number,
       LEI, OpenCorporates id), and every mapper writes it into
       ``identifiers``;
    2. the unique *sink* of the ownership graph — an entity that is the
       subject of a relationship and never an interested party;
    3. the first entity statement, which is where every mapper puts the
       subject it was handed.
    """
    entities: list[dict[str, Any]] = [s for s in bods if _stmt_kind(s) == "entity"]
    if not entities:
        return None
    if hit_id:
        for stmt in entities:
            for ident in _record_details(stmt).get("identifiers") or []:
                if isinstance(ident, dict) and ident.get("id") == hit_id:
                    return _statement_id(stmt)
    entity_ids = {_statement_id(s) for s in entities}
    ended = _ended_relationship_ids(bods)
    _resolve = _refs_resolver(bods)
    edges: list[tuple[str, str, bool]] = []
    for stmt in bods:
        if _stmt_kind(stmt) != "relationship":
            continue
        subj, ip, _ = _relationship_endpoints(stmt, _resolve)
        edges.append((subj, ip, _statement_id(stmt) in ended))

    def unique_sink(include_ended: bool) -> str | None:
        subjects = {s for s, _, e in edges if s and (include_ended or not e)}
        parties = {p for _, p, e in edges if p and (include_ended or not e)}
        sinks = (subjects - parties) & entity_ids
        return next(iter(sinks)) if len(sinks) == 1 else None

    # Phase 220: the whole graph first, as before — an ended link to the
    # subject's own owner must not make that owner the sink. Only when the
    # whole graph is ambiguous (an ended link to a former subsidiary makes a
    # second sink) is the current graph asked on its own, before the
    # first-statement fallback.
    sink = unique_sink(True) or unique_sink(False)
    if sink is not None:
        return sink
    return _statement_id(entities[0])


def _upstream_entity_ids(
    subject_id: str, bods: list[dict[str, Any]], *, current_only: bool = False
) -> set[str]:
    """Every statementId reachable from ``subject_id`` by walking *up* the
    ownership graph — the parties that own or control the subject, their
    owners, and so on. Subsidiaries (which the subject owns) are never in
    this set: they are below it.

    Ended relationships are walked by default (Phase 220: kept, and said).
    ``current_only=True`` walks current relationships only, so a caller can
    tell which parties are reachable *only* through an ended link."""
    owners: dict[str, set[str]] = {}
    ended = _ended_relationship_ids(bods) if current_only else set()
    _resolve = _refs_resolver(bods)
    for stmt in bods:
        if _stmt_kind(stmt) != "relationship":
            continue
        if current_only and _statement_id(stmt) in ended:
            continue
        subj, ip, _ = _relationship_endpoints(stmt, _resolve)
        if subj and ip:
            owners.setdefault(subj, set()).add(ip)
    seen: set[str] = set()
    frontier = [subject_id]
    while frontier:
        node = frontier.pop()
        for ip in owners.get(node, ()):
            if ip not in seen:
                seen.add(ip)
                frontier.append(ip)
    return seen


def _non_eu_jurisdiction_signal(
    source_id: str, hit_id: str, bods: list[dict[str, Any]]
) -> RiskSignal | None:
    """Context note: the *ownership chain above the subject* has an entity
    outside the EU+EEA set. Feeds no other signal (Phase 272).

    The "EU+EEA set" is resolved at call time from settings — see
    ``_eu_eea_codes()`` and the ``OPENCHECK_AMLA_*`` env vars.

    Phase 153. Until now this walked every entity statement in the bundle,
    which produced two claims the sentence could not support. A GB company
    whose bundle held nothing but itself reported "Ownership chain reaches
    jurisdictions outside the EU/EEA: GB" — its own jurisdiction is where it
    *is*, not somewhere its chain *reaches* — and because the signal fires per
    deepened bundle, Shell plc's report carried that chip on seven source
    cards. And a GLEIF bundle that lists a parent's direct subsidiaries
    reported every subsidiary's country as somewhere the ownership chain
    reaches, when a subsidiary is below the subject, not above it. The
    sentence says "ownership chain", so the rule now walks exactly that: the
    parties above the subject, transitively, and nothing else. A bundle with
    no owners in it says nothing — the absence of a chip is then a true
    statement about that source's view.
    """
    eu_eea = _eu_eea_codes()
    subject_id = _subject_entity_id(hit_id, bods)
    if subject_id is None:
        return None
    upstream = _upstream_entity_ids(subject_id, bods)
    if not upstream:
        return None
    non_eu: list[dict[str, str]] = []
    for stmt in bods:
        if _stmt_kind(stmt) != "entity":
            continue
        if _statement_id(stmt) not in upstream:
            continue
        j = _entity_jurisdiction(stmt)
        if not j:
            continue
        code = (j.get("code") or "").upper()
        name = j.get("name") or ""
        if code and code not in eu_eea:
            non_eu.append(
                {
                    "statement_id": _statement_id(stmt),
                    "code": code,
                    "name": name,
                }
            )
    if not non_eu:
        return None
    # Phase 220: a jurisdiction reached only through an ended link still
    # counts — and the signal says so, naming the ended links that reach it.
    via_ended_only = upstream - _upstream_entity_ids(
        subject_id, bods, current_only=True
    )
    for m in non_eu:
        if m["statement_id"] in via_ended_only:
            # Present only when true, like the Phase 220 keys, so a
            # current-only signal's evidence is unchanged.
            m["via_ended_only"] = True
    # Phase 259: the qualifier is about a COUNTRY the chain reaches only
    # through ended links. Apple's SEC EDGAR bundle has Vanguard Capital
    # Management (US, current) and The Vanguard Group (US, ended); the chain
    # reaches the US through a current holding, so it must not read
    # "(including ended relationships) … US".
    ended_only_codes = _ended_only_codes(non_eu)
    ended_ids: list[str] = []
    if ended_only_codes:
        ended = _ended_relationship_ids(bods)
        _resolve = _refs_resolver(bods)
        for stmt in bods:
            if _stmt_kind(stmt) != "relationship" or _statement_id(stmt) not in ended:
                continue
            subj, ip, _ = _relationship_endpoints(stmt, _resolve)
            if ip in via_ended_only and (subj == subject_id or subj in upstream):
                ended_ids.append(_statement_id(stmt))
    # NB: until Phase 272 non-EU status on the layered path was a condition
    # of the COMPLEX_CORPORATE_STRUCTURE composite (consultation-draft AMLA
    # RTS old Art 12(1)(b)). The final draft replaced it with "high-risk
    # jurisdictions", answered from the FATF/EU lists in
    # ``_high_risk_jurisdictions_on_path``; this note is now context only.
    return RiskSignal(
        code=NON_EU_JURISDICTION,
        confidence="low",
        kind="context",
        summary=_non_eu_summary(
            sorted({m["code"] for m in non_eu}), qualified=bool(ended_ids)
        ),
        source_id=source_id,
        hit_id=hit_id,
        evidence={"jurisdictions": non_eu, **_ended_evidence(ended_ids)},
    )


def _ended_only_codes(jurisdictions: Iterable[dict[str, Any]]) -> set[str]:
    """Country codes every entry for which is reached only via ended links."""
    current: set[str] = set()
    ended: set[str] = set()
    for m in jurisdictions:
        code = (m.get("code") or "").upper()
        if not code:
            continue
        (ended if m.get("via_ended_only") else current).add(code)
    return ended - current


def _non_eu_summary(codes: list[str], *, qualified: bool) -> str:
    qualifier = f" ({INCLUDING_ENDED})" if qualified else ""
    return (
        f"Ownership chain{qualifier} reaches jurisdictions outside the "
        "EU/EEA: "
        + ", ".join(codes)
        + ". Structural context, not a risk finding — being outside the "
        "EU/EEA is not a risk factor in itself. Jurisdiction risk comes "
        "only from the FATF lists, the EU high-risk list and the EU tax "
        "list, which have their own signals."
    )


def merge_non_eu_jurisdiction(
    incumbent: dict[str, Any], new: dict[str, Any]
) -> dict[str, Any]:
    """Collapse two sources' NON_EU_JURISDICTION notes into one (Phase 259).

    The note fired once per source that deepened, so a US company read "…
    reaches jurisdictions outside the EU/EEA: US" from Wikidata and again
    from SEC EDGAR. ``_merge_signals`` now keys the code globally and calls
    this: every source's jurisdictions are pooled (one entry per statement,
    so every graph badge stays), the sources that reported it ride along in
    ``evidence.reported_by``, and "including ended relationships" survives
    only while some country is reached through ended links alone, in every
    source that reached it.
    """
    seen: set[str] = set()
    pooled: list[dict[str, Any]] = []
    reported_by: list[str] = []
    ended_ids: set[str] = set()
    for sig in (incumbent, new):
        ev = sig.get("evidence") or {}
        for src in ev.get("reported_by") or [sig.get("source_id") or ""]:
            if src and src not in reported_by:
                reported_by.append(src)
        for m in ev.get("jurisdictions") or ():
            sid = m.get("statement_id") if isinstance(m, dict) else None
            if sid and sid not in seen:
                seen.add(sid)
                pooled.append(dict(m))
        ended_ids.update(ev.get("ended_relationship_statement_ids") or ())
    if not pooled:
        return new
    qualified = bool(_ended_only_codes(pooled)) and bool(ended_ids)
    merged = dict(incumbent)
    merged["summary"] = _non_eu_summary(
        sorted({(m.get("code") or "").upper() for m in pooled if m.get("code")}),
        qualified=qualified,
    )
    merged["evidence"] = {
        "jurisdictions": pooled,
        "reported_by": reported_by,
        **_ended_evidence(ended_ids if qualified else ()),
    }
    return merged


def _trust_on_path(
    bods: list[dict[str, Any]], path_ids: list[str]
) -> list[str]:
    """Statement ids of trusts / arrangements on the layered chain.

    Path-scoped because the element reads "the presence of legal
    arrangements or similar legal entities **in any of those layers**". A
    trust sitting on a side branch of the bundle is not on the chain.

    Reuses ``_trust_matches`` rather than duplicating the legal-form keyword
    matching, so the element and the standalone signal can never disagree
    about what counts as a trust.
    """
    if not path_ids:
        return []
    on_path = set(path_ids)
    out: list[str] = []
    for m in _trust_matches(bods):
        sid = m.get("statement_id")
        if sid in on_path and sid not in out:
            out.append(sid)
    return out


def _high_risk_jurisdictions_on_path(
    bods: list[dict[str, Any]], path_ids: list[str]
) -> list[dict[str, Any]]:
    """Entities on the layered chain registered in a high-risk jurisdiction.

    Final draft RTS Art 11(4)(c): "the fact that the customer or any legal
    entities present at any of these layers are registered in high-risk
    jurisdictions". Two choices follow:

    1. **Path-scoped, subject included.** Only entity nodes on
       ``longest_path`` count, and the path starts at the subject — the
       customer is named in the element itself.
    2. **"High-risk" means a dated, authoritative list.** The RTS does not
       define the term. OpenCheck reads it from the lists it already
       maintains — the EU Article 29 list and, by default, the FATF black
       and grey lists (``OPENCHECK_HIGH_RISK_JURISDICTION_LISTS``) — which
       is the standing geographic-risk rule: no geographic risk claim
       without such a list. Each hit names the lists it is on.

    This replaces the consultation draft's "registered outside the EU"
    condition, which keyed on EU membership. ``NON_EU_JURISDICTION`` no
    longer feeds anything.
    """
    if not path_ids:
        return []
    on_path = set(path_ids)
    out: list[dict[str, Any]] = []
    for stmt in bods:
        if _stmt_kind(stmt) != "entity":
            continue
        sid = _statement_id(stmt)
        if sid not in on_path:
            continue
        j = _entity_jurisdiction(stmt)
        if not j:
            continue
        code = _list_code(j.get("code"))
        lists = high_risk_lists_for(code)
        if lists:
            out.append(
                {
                    "statement_id": sid,
                    "code": code,
                    "name": j.get("name") or "",
                    "lists": lists,
                }
            )
    return out


def _structured_nominee_matches(
    source_id: str, raw: dict[str, Any]
) -> list[dict[str, str]]:
    """Nominee arrangements the SOURCE stated, read from its own codes.

    Companies House / Register of Overseas Entities publish
    ``natures_of_control`` on each PSC record. Six of those codes say the
    overseas entity holds UK land or property as a nominee. Reading them
    directly is the difference between "this register filed a nominee
    arrangement" and "a sentence somewhere contained the word nominee".

    ``raw`` is the adapter payload, which ``assess_bundle`` already receives —
    so the codes are read at full fidelity rather than recovered from the
    English descriptor the mapper renders into ``interest.details``.
    """
    if source_id != "companies_house":
        return []

    matches: list[dict[str, str]] = []
    for psc in ((raw.get("pscs") or {}).get("items") or []):
        if not isinstance(psc, dict):
            continue
        # A ceased PSC's nominee arrangement is historical, not current.
        if psc.get("ceased_on"):
            continue
        for nature in psc.get("natures_of_control") or []:
            if is_nominee_nature(str(nature)):
                matches.append(
                    {
                        "statement_id": "",
                        "psc_name": str(psc.get("name") or ""),
                        "nature_code": str(nature),
                        "match": (
                            "register filed nature-of-control code "
                            f"'{nature}'"
                        ),
                    }
                )
    return matches


def _nominee_signal(
    source_id: str,
    hit_id: str,
    bods: list[dict[str, Any]],
    raw: dict[str, Any] | None = None,
) -> RiskSignal | None:
    """Nominee shareholders or directors involved in the structure.

    Structured evidence first: where the source filed a nominee code, that is
    what the signal reports, and the code travels in the evidence so a reviewer
    can check the filing rather than trusting our reading of it. Textual
    matching remains for sources that publish only prose, but a signal built
    that way says so.
    """
    structured = _structured_nominee_matches(source_id, raw or {})
    matches: list[dict[str, str]] = []
    # Phase 220: a nominee arrangement on an ENDED relationship still counts
    # on the textual path — kept, and said. (The structured path above keeps
    # its own older rule and skips a ceased PSC outright.)
    ended = _ended_relationship_ids(bods)
    ended_matches: list[str] = []
    for stmt in bods:
        kind = _stmt_kind(stmt)
        if kind == "relationship":
            for interest in _interests(stmt):
                blob = " ".join(
                    str(v).lower()
                    for k, v in interest.items()
                    if k in ("type", "details") and isinstance(v, str)
                )
                if any(frag in blob for frag in _NOMINEE_FRAGMENTS):
                    matches.append(
                        {
                            "statement_id": _statement_id(stmt),
                            "match": f"interest mentions nominee ({interest.get('type', '')})",
                        }
                    )
                    if _statement_id(stmt) in ended:
                        ended_matches.append(_statement_id(stmt))
                    break
        elif kind == "person":
            blob_parts: list[str] = []
            rd = _record_details(stmt)
            for name in rd.get("names") or []:
                if isinstance(name, dict):
                    # Names the party is officially known by, not its aka list.
                    # FtM-sourced statements now carry a source's aliases as
                    # ``alternative`` entries — up to ~100 of them on a
                    # sanctioned person (measured 2026-09-07) — and running a
                    # substring heuristic over that many strings would raise
                    # NOMINEE on subjects it has never raised it on, as a side
                    # effect of a mapping change rather than a decision about
                    # nominees. ``legal``/``transliteration`` are what this blob
                    # has always seen; ``former`` joins them because a name the
                    # party itself used is the same kind of evidence.
                    if name.get("type") in _NOMINEE_NAME_TYPES_EXCLUDED:
                        continue
                    blob_parts.extend(
                        str(v) for v in name.values() if isinstance(v, str)
                    )
            for key in ("details", "publicationDetails"):
                v = rd.get(key)
                if isinstance(v, str):
                    blob_parts.append(v)
            blob = " ".join(blob_parts).lower()
            if any(frag in blob for frag in _NOMINEE_FRAGMENTS):
                matches.append(
                    {
                        "statement_id": _statement_id(stmt),
                        "match": "person record mentions nominee",
                    }
                )
    # Structured matches are deduplicated against the textual ones they would
    # otherwise double-count: the mapper renders each nature code into
    # interest.details, so a ROE filing trips both paths for the same fact.
    if structured:
        matched_codes = sorted({m["nature_code"] for m in structured})
        return RiskSignal(
            code=NOMINEE,
            confidence="high",
            summary=(
                f"Register filed a nominee arrangement "
                f"({len(structured)} record(s), "
                f"{len(matched_codes)} nature-of-control code(s))."
            ),
            source_id=source_id,
            hit_id=hit_id,
            evidence={
                "matches": structured,
                "nature_codes": matched_codes,
                "basis": "structured",
            },
        )

    if not matches:
        return None
    # Qualified only when an ended relationship is among what matched; a
    # person-statement match carries no lifecycle of its own.
    qualifier = f", {INCLUDING_ENDED}" if ended_matches else ""
    return RiskSignal(
        code=NOMINEE,
        # Textual evidence is weaker than a filed code and should not claim
        # the same confidence: "Nominee Services Ltd" is a company name, not a
        # declaration. Structured matches above stay high.
        confidence="medium",
        summary=(
            f"Ownership chain mentions nominee shareholders/directors "
            f"({len(matches)} statement(s){qualifier}) — matched on "
            "descriptive text, not a filed nominee code."
        ),
        source_id=source_id,
        hit_id=hit_id,
        evidence={
            "matches": matches,
            "basis": "textual",
            **_ended_evidence(ended_matches),
        },
    )


def _layers_signal(
    source_id: str, hit_id: str, bods: list[dict[str, Any]]
) -> RiskSignal | None:
    """Corporate layers on the ownership chain **above the subject**.

    The layers that matter are those "**between the customer and the
    beneficial owner**" — the wording of both the consultation draft of
    AMLA's CDD RTS (old Art 12(1)) and the final draft (Art 11(4)(a), "the
    number of intermediate layers between the customer and the beneficial
    owner"). Two words in that phrase do all the work, and until Phase 170
    this function honoured neither.

    *Between the customer* — the chain must be the subject's own. The DFS
    used to start from **every** entity node in the bundle and keep the
    longest path found anywhere, so a chain among parties that never touch
    the subject satisfied the rule on the subject's behalf. In production on
    2026-09-05 that is exactly what Shell plc's report was built on: the
    winning path was ``BlackRock -> Royal Dutch Shell plc -> Shell Midstream
    Operating LLC``, three nodes none of which is the looked-up Shell plc.
    The verdict sentence read "over an ownership chain 3 layers deep" and the
    US on that path also fed a condition of the (since retired) composite.

    *And the beneficial owner* — the BO sits **above** the customer, so the
    layers are its owners, not the companies it owns. Edge direction in BODS
    is ``interestedParty --(owns)--> subject``, and the old walk followed it
    forwards, i.e. **downwards into subsidiaries**. A GLEIF bundle that
    lists a parent's children therefore reported the depth of the group
    below the subject as the depth of the chain above it. This is the same
    defect ``_non_eu_jurisdiction_signal`` was corrected for in Phase 153,
    for the same reason and with the same fix.

    So the walk now starts at the subject (``_subject_entity_id``) and
    follows ``subject -> interestedParty`` upwards, entity nodes only —
    persons end a chain rather than extending it, and a subsidiary is never
    on it. ``layers`` counts the entity nodes on that path **including the
    subject** — the convention the depth resolver and ``graph_shape.depth``
    read. Phase 272 adds ``intermediate_layers`` (``layers - 1``): the final
    draft speaks of *intermediate* layers, and every entity above the subject
    is one, since a beneficial owner is a natural person. The chip's summary,
    the verdict sentence ("has N intermediate corporate layers") and the
    verdict strip's network column all report that number.
    The chip fires at ``LAYERS_MIN_ENTITIES`` — unchanged since Phase 170.

    The count is a **lower bound**, not a measured distance to a named BO. A
    chain that runs four entities up without reaching a person still has at
    least those four layers under whoever the BO turns out to be, so the
    signal does not require a person at the top — which also keeps it alive
    on GLEIF and OpenCorporates bundles, neither of which carries person
    statements. ``evidence.reaches_beneficial_owner`` records whether a
    person was actually found at the top, so a consumer can tell a completed
    chain from a truncated one.
    """
    subject_id = _subject_entity_id(hit_id, bods)
    if subject_id is None:
        return None

    # Map statementId -> kind so the walk can stay on entity nodes and can
    # tell when a chain terminates at a person (a beneficial owner).
    entity_ids: set[str] = set()
    person_ids: set[str] = set()
    for stmt in bods:
        sid = _statement_id(stmt)
        if not sid:
            continue
        kind = _stmt_kind(stmt)
        if kind == "entity":
            entity_ids.add(sid)
        elif kind == "person":
            person_ids.add(sid)

    if subject_id not in entity_ids:
        return None

    # Adjacency runs UP the chain: subject -> the parties that own it.
    owners: dict[str, set[str]] = {}
    person_capped: set[str] = set()
    # Phase 220: ended links stay in the walk (Stephen's decision — keep, and
    # say so). For each (subject, owner) pair, the ended relationship ids
    # behind it — empty when any relationship for the pair is current, since
    # a current record makes the link current whatever else was filed.
    ended = _ended_relationship_ids(bods)
    pair_ended: dict[tuple[str, str], list[str]] = {}
    pair_current: set[tuple[str, str]] = set()
    _resolve = _refs_resolver(bods)
    for stmt in bods:
        if _stmt_kind(stmt) != "relationship":
            continue
        subj, ip, ip_kind = _relationship_endpoints(stmt, _resolve)
        if not subj or not ip:
            continue
        # BODS v0.4 bare-string format: ip_kind is "" — resolve from the maps.
        if ip_kind == "":
            ip_kind = "entity" if ip in entity_ids else "person"
        if ip_kind != "entity" or ip not in entity_ids:
            # A person (or an unresolvable party) tops out the chain here.
            if ip in person_ids:
                person_capped.add(subj)
            continue
        if subj not in entity_ids:
            continue
        owners.setdefault(subj, set()).add(ip)
        rel_id = _statement_id(stmt)
        if rel_id in ended:
            pair_ended.setdefault((subj, ip), []).append(rel_id)
        else:
            pair_current.add((subj, ip))

    def ended_on(pair: tuple[str, str]) -> list[str]:
        return [] if pair in pair_current else pair_ended.get(pair, [])

    longest = 0
    longest_path: list[str] = []
    longest_reaches_bo = False
    longest_ended: list[str] = []

    def dfs(
        node: str, visited: list[str], reaches_bo: bool, ended_ids: list[str]
    ) -> None:
        nonlocal longest, longest_path, longest_reaches_bo, longest_ended
        # Longest first; between equally long paths, the one resting on fewer
        # ended links — so a chain that is just as deep today is never
        # reported as "including ended relationships".
        if len(visited) > longest or (
            len(visited) == longest and len(ended_ids) < len(longest_ended)
        ):
            longest = len(visited)
            longest_path = list(visited)
            longest_reaches_bo = reaches_bo
            longest_ended = list(ended_ids)
        for nxt in sorted(owners.get(node, ())):
            if nxt in visited:
                continue  # cycle guard
            visited.append(nxt)
            dfs(nxt, visited, nxt in person_capped, ended_ids + ended_on((node, nxt)))
            visited.pop()

    dfs(subject_id, [subject_id], subject_id in person_capped, [])

    if longest < LAYERS_MIN_ENTITIES:
        return None
    intermediate = longest - 1
    structure = _structure_counts(subject_id, bods, entity_ids)
    return RiskSignal(
        code=COMPLEX_OWNERSHIP_LAYERS,
        confidence="medium",
        summary=_layers_summary(
            intermediate, qualified=bool(longest_ended), elements=[]
        ),
        source_id=source_id,
        hit_id=hit_id,
        evidence={
            "layers": longest,
            "intermediate_layers": intermediate,
            "longest_path": longest_path,
            "subject_statement_id": subject_id,
            "reaches_beneficial_owner": longest_reaches_bo,
            **structure,
            **_ended_evidence(longest_ended),
        },
    )


def _structure_counts(
    subject_id: str, bods: list[dict[str, Any]], entity_ids: set[str]
) -> dict[str, Any]:
    """The whole structure above the subject, counted the way AMLA's draft
    Guidelines on risk factors describe a complex one (para 23(p), consultation
    of 18 Dec 2026): "the number of legal entities and legal arrangements
    within the structure and their jurisdictions of incorporation".

    ``layers`` answers the CDD RTS's wording (Art 11(4)(a), intermediate
    layers on one chain); this answers the other. Both stay on the one
    signal: no new chip, and nothing here changes when it fires. ASDA Stores
    (18 Dec 2026) has 8 intermediate layers on its longest chain and 14
    entities above it, all in GB, none an arrangement — the two numbers say
    different things.

    * Every entity reachable **upwards** from the subject, on any branch
      (``_upstream_entity_ids``), never a subsidiary, never a person (the
      upward walk reaches persons too). The subject is not counted.
    * One record counts once: entities are keyed on ``recordId`` (statement
      ids are per source, so a signal never sees another source's copy).
    * Arrangements are read by ``_trust_matches``, the one place that decides
      what counts as a trust, so this count and the trust element agree.
    * ``structure_jurisdiction_unstated`` counts entities with no ISO code,
      so an empty or one-code list never reads as "all domestic".
    """
    upstream = _upstream_entity_ids(subject_id, bods) & entity_ids
    upstream.discard(subject_id)
    by_id = {_statement_id(s): s for s in bods if _stmt_kind(s) == "entity"}
    subject_record = by_id.get(subject_id, {}).get("recordId") or subject_id
    records: dict[str, dict[str, Any]] = {}
    for sid in sorted(upstream):
        stmt = by_id.get(sid)
        if stmt is None:
            continue
        record = stmt.get("recordId") or sid
        if record != subject_record:
            records.setdefault(record, stmt)
    arrangement_ids = {m["statement_id"] for m in _trust_matches(bods)}
    arrangements = sum(
        1 for stmt in records.values() if _statement_id(stmt) in arrangement_ids
    )
    codes: set[str] = set()
    unstated = 0
    for stmt in records.values():
        code = ((_entity_jurisdiction(stmt) or {}).get("code") or "").strip().upper()
        if code:
            codes.add(code)
        else:
            unstated += 1
    return {
        "structure_entities": len(records),
        "structure_arrangements": arrangements,
        "structure_jurisdictions": sorted(codes),
        "structure_jurisdiction_unstated": unstated,
    }


def _downstream_entity_ids(
    subject_id: str, bods: list[dict[str, Any]], *, current_only: bool = False
) -> set[str]:
    """Every statementId reachable from ``subject_id`` by walking *down* the
    ownership graph — its subsidiaries, theirs, and so on. The mirror of
    ``_upstream_entity_ids``, with the same Phase 220 ended-link rule."""
    children: dict[str, set[str]] = {}
    ended = _ended_relationship_ids(bods) if current_only else set()
    _resolve = _refs_resolver(bods)
    for stmt in bods:
        if _stmt_kind(stmt) != "relationship":
            continue
        if current_only and _statement_id(stmt) in ended:
            continue
        subj, ip, _ = _relationship_endpoints(stmt, _resolve)
        if subj and ip:
            children.setdefault(ip, set()).add(subj)
    seen: set[str] = set()
    frontier = [subject_id]
    while frontier:
        node = frontier.pop()
        for child in children.get(node, ()):
            if child not in seen:
                seen.add(child)
                frontier.append(child)
    return seen


@dataclass
class _ChainScope:
    """Where each entity in a bundle sits relative to the subject (Phase 273).

    ``above`` and ``below`` exclude the subject; an entity reachable both ways
    (an ownership cycle) counts as ``above``, the stronger claim. Anything in
    none of the three is a side branch and is not reported at all.
    """

    subject_ids: set[str]
    above: set[str]
    below: set[str]
    above_via_ended_only: set[str]
    below_via_ended_only: set[str]


def _subject_statement_ids(hit_id: str, bods: list[dict[str, Any]]) -> set[str]:
    """Every entity statement that IS the subject, not just the first.

    A bundle can describe the subject more than once — MEIP files one
    statement per group membership, so a company in two groups appears twice,
    each with its own group head above it. ``_subject_entity_id`` picks one;
    this adds every other entity statement carrying ``hit_id`` as an
    identifier, so the chain above each of them is walked.
    """
    first = _subject_entity_id(hit_id, bods)
    if first is None:
        return set()
    out = {first}
    if hit_id:
        for stmt in bods:
            if _stmt_kind(stmt) != "entity":
                continue
            for ident in _record_details(stmt).get("identifiers") or []:
                if isinstance(ident, dict) and ident.get("id") == hit_id:
                    out.add(_statement_id(stmt))
                    break
    return out


def _chain_scope(hit_id: str, bods: list[dict[str, Any]]) -> _ChainScope | None:
    subjects = _subject_statement_ids(hit_id, bods)
    if not subjects:
        return None

    def walk(fn, *, current_only: bool = False) -> set[str]:
        seen: set[str] = set()
        for sid in subjects:
            seen |= fn(sid, bods, current_only=current_only)
        return seen - subjects

    above = walk(_upstream_entity_ids)
    above_cur = walk(_upstream_entity_ids, current_only=True)
    below = walk(_downstream_entity_ids) - above
    below_cur = walk(_downstream_entity_ids, current_only=True)
    return _ChainScope(
        subject_ids=subjects,
        above=above,
        below=below,
        above_via_ended_only=above - above_cur,
        below_via_ended_only=below - below_cur,
    )


def _listed_entity_hits(
    bods: list[dict[str, Any]], ids: set[str], codes: frozenset[str]
) -> list[dict[str, Any]]:
    """Entity statements in ``ids`` registered in one of ``codes``."""
    out: list[dict[str, Any]] = []
    for stmt in bods:
        if _stmt_kind(stmt) != "entity":
            continue
        sid = _statement_id(stmt)
        if sid not in ids:
            continue
        j = _entity_jurisdiction(stmt)
        if not j:
            continue
        code = _list_code(j.get("code"))
        if code and code in codes:
            out.append({"statement_id": sid, "code": code, "name": j.get("name") or ""})
    return out


def _ended_ids_reaching(
    bods: list[dict[str, Any]],
    scope: _ChainScope,
    nodes: set[str],
    *,
    upward: bool,
) -> list[str]:
    """Ended relationship ids on the way to ``nodes`` (reached only that way).

    Upward: an ended link whose owner is one of ``nodes`` and whose subject
    is the subject or another owner. Downward: an ended link whose subsidiary
    is one of ``nodes`` and whose owner is the subject or another subsidiary.
    """
    if not nodes:
        return []
    ended = _ended_relationship_ids(bods)
    _resolve = _refs_resolver(bods)
    region = (scope.above if upward else scope.below) | scope.subject_ids
    out: list[str] = []
    for stmt in bods:
        if _stmt_kind(stmt) != "relationship" or _statement_id(stmt) not in ended:
            continue
        subj, ip, _ = _relationship_endpoints(stmt, _resolve)
        far, near = (ip, subj) if upward else (subj, ip)
        if far in nodes and near in region:
            out.append(_statement_id(stmt))
    return out


def _chain_list_hits(
    bods: list[dict[str, Any]], scope: _ChainScope, codes: frozenset[str]
) -> tuple[list[dict[str, Any]], list[str]]:
    """List hits on the subject and the chain above it, with positions.

    Each hit carries ``position`` (``"subject"`` / ``"above"``) and, only
    when true, ``via_ended_only``. Returns the hits and the ended relationship
    ids that qualify them — non-empty only when some country is reached
    through ended links alone (the Phase 259 rule).
    """
    hits = _listed_entity_hits(bods, scope.subject_ids | scope.above, codes)
    for h in hits:
        h["position"] = "subject" if h["statement_id"] in scope.subject_ids else "above"
        if h["statement_id"] in scope.above_via_ended_only:
            h["via_ended_only"] = True
    ended_ids: list[str] = []
    if _ended_only_codes(hits):
        ended_only_nodes = {
            h["statement_id"] for h in hits if h.get("via_ended_only")
        }
        ended_ids = _ended_ids_reaching(bods, scope, ended_only_nodes, upward=True)
    return hits, ended_ids


def _country_names(hits: Iterable[dict[str, Any]]) -> dict[str, str]:
    """One display name per country code.

    Sources spell the same country differently ("Russia", "Russian
    Federation"), and a bundle merged from several says both; joining every
    distinct name read "registered in Russia, Russian Federation". The most
    frequent spelling wins, ties going to the shorter; the code stands in
    when no source names it.
    """
    counts: dict[str, dict[str, int]] = {}
    for h in hits:
        code = h.get("code") or ""
        if not code:
            continue
        bucket = counts.setdefault(code, {})
        if h.get("name"):
            bucket[h["name"]] = bucket.get(h["name"], 0) + 1
    return {
        code: (min(names, key=lambda n: (-names[n], len(n), n)) if names else code)
        for code, names in counts.items()
    }


def _place_label(hits: list[dict[str, Any]]) -> str:
    return ", ".join(sorted(_country_names(hits).values()))


def _chain_location(hits: list[dict[str, Any]], *, qualified: bool) -> str:
    """"The company is registered in X, and its ownership chain reaches into Y".

    The subject's own registration is said as such (Phase 273, Stephen's
    decision 2: the subject's jurisdiction counts) — where a company *is* is
    not somewhere its chain *reaches*. A country that is both is said once,
    as the subject's.
    """
    at_subject = [h for h in hits if h.get("position") == "subject"]
    subject_codes = {h["code"] for h in at_subject}
    above = [
        h for h in hits
        if h.get("position") == "above" and h["code"] not in subject_codes
    ]
    qualifier = f" ({INCLUDING_ENDED})" if qualified else ""
    parts: list[str] = []
    if at_subject:
        parts.append(f"The company is registered in {_place_label(at_subject)}")
    if above:
        lead = "its" if parts else "Its"
        parts.append(
            f"{lead} ownership chain{qualifier} reaches into {_place_label(above)}"
        )
    return ", and ".join(parts)


_FATF_TAILS = {
    FATF_BLACK_LIST: (
        "a jurisdiction on the FATF High-Risk list "
        "(Call for Action / black list, October 2026)."
    ),
    FATF_GREY_LIST: (
        "a jurisdiction under FATF Increased Monitoring "
        "(grey list, October 2026)."
    ),
}


def _fatf_summary(code: str, hits: list[dict[str, Any]], *, qualified: bool) -> str:
    return (
        f"{_chain_location(hits, qualified=qualified)}, {_FATF_TAILS[code]}"
        + _eu_pending_sentence(hits, "addition")
    )


def _eu_hrtc_summary(hits: list[dict[str, Any]], *, qualified: bool) -> str:
    summary = (
        f"{_chain_location(hits, qualified=qualified)}, on the EU list of "
        "high-risk third countries with strategic AML/CFT "
        f"deficiencies ({EU_HRTC_INSTRUMENT}). EU-listed "
        "jurisdictions attract mandatory enhanced due diligence."
    ) + _eu_pending_sentence(hits, "removal")
    section_iv = [h for h in hits if h.get("annex_section") == "IV"]
    if section_iv:
        iv_names = sorted(
            {n for n in _country_names(section_iv).values() if n}
        )
        iv_label = ", ".join(iv_names) or ", ".join(
            sorted({h["code"] for h in section_iv})
        )
        verb = "is" if len({h["code"] for h in section_iv}) == 1 and len(iv_names) <= 1 else "are"
        summary += (
            f" {iv_label} {verb} listed under Section IV of the Annex — "
            "not identified by the FATF for a call for action or increased "
            "monitoring, but suspended from FATF membership."
        )
    return summary


def _eu_tax_summary(hits: list[dict[str, Any]], *, qualified: bool) -> str:
    return (
        f"{_chain_location(hits, qualified=qualified)}, on the EU list of "
        f"non-cooperative jurisdictions for tax purposes ({EU_TAX_LIST_INSTRUMENT}). "
        "This is a tax-governance list: it does not by itself require AML "
        "enhanced due diligence."
    )


def _fatf_jurisdiction_signals(
    source_id: str, hit_id: str, bods: list[dict[str, Any]]
) -> list[RiskSignal]:
    """FATF_BLACK_LIST / FATF_GREY_LIST when the subject, or an entity on the
    ownership chain ABOVE it, is registered in a FATF-listed jurisdiction.

    Phase 273: until now this walked every entity statement in the bundle, so
    a group parent with one subsidiary in a grey-listed country was told its
    ownership chain reached that country — the defect Phase 153 fixed for
    ``NON_EU_JURISDICTION`` and Phase 170 for the layer count. Subsidiaries
    now go to the ``SUBSIDIARY_LISTED_JURISDICTION`` context note instead;
    side branches (neither above nor below) are not reported. Ended links
    are kept and said (Phase 220).

    Two separate signals — one per list — so the UI can present them with
    different severities. Lists current as of the October 2026 plenary. Update
    ``FATF_BLACK_LIST_CODES`` and ``FATF_GREY_LIST_CODES`` at each FATF
    plenary (typically February, June, October).
    """
    scope = _chain_scope(hit_id, bods)
    if scope is None:
        return []
    out: list[RiskSignal] = []
    for code, codes, confidence, list_name in (
        (FATF_BLACK_LIST, FATF_BLACK_LIST_CODES, "high", "black"),
        (FATF_GREY_LIST, FATF_GREY_LIST_CODES - FATF_BLACK_LIST_CODES, "medium", "grey"),
    ):
        hits, ended_ids = _chain_list_hits(bods, scope, codes)
        if not hits:
            continue
        pending = _mark_eu_pending(hits, EU_HRTC_PENDING_ADDITIONS, "addition")
        out.append(
            RiskSignal(
                code=code,
                confidence=confidence,
                summary=_fatf_summary(code, hits, qualified=bool(ended_ids)),
                source_id=source_id,
                hit_id=hit_id,
                evidence={
                    "jurisdictions": hits,
                    "list": list_name,
                    **({"eu_pending_amendment": _eu_pending_evidence()} if pending else {}),
                    **_ended_evidence(ended_ids),
                },
            )
        )
    return out


def _eu_high_risk_third_country_signals(
    source_id: str, hit_id: str, bods: list[dict[str, Any]]
) -> list[RiskSignal]:
    """Fire EU_HIGH_RISK_THIRD_COUNTRY for the EU's own Article 29 list.

    Scoped like the FATF signals since Phase 273: the subject and the chain
    above it only; subsidiaries go to ``SUBSIDIARY_LISTED_JURISDICTION``.

    Separate from the FATF signals by design — see the comment on
    ``EU_HIGH_RISK_THIRD_COUNTRY_CODES``. Confidence is ``high`` because,
    unlike a FATF listing, an EU designation is a binding legal trigger
    for enhanced due diligence rather than an international assessment.

    One signal per bundle, aggregating every matching entity, so the
    graph can badge each node from ``evidence.jurisdictions``.

    Each hit carries ``annex_section`` — ``"I-III"`` or ``"IV"``. Section IV
    (currently Russia alone) is the one section with no FATF counterpart, so
    the generic "strategic AML/CFT deficiencies" clause would misdescribe it;
    a trailing sentence names the suspension instead. Still one signal code:
    Article 29 attaches the same obligation to the whole Annex. See the
    comment on ``EU_HRTC_SECTION_IV_CODES``.
    """
    scope = _chain_scope(hit_id, bods)
    if scope is None:
        return []
    hits, ended_ids = _chain_list_hits(bods, scope, EU_HIGH_RISK_THIRD_COUNTRY_CODES)
    if not hits:
        return []
    for h in hits:
        h["annex_section"] = "IV" if h["code"] in EU_HRTC_SECTION_IV_CODES else "I-III"
    pending = _mark_eu_pending(hits, EU_HRTC_PENDING_REMOVALS, "removal")

    summary = _eu_hrtc_summary(hits, qualified=bool(ended_ids))

    return [
        RiskSignal(
            code=EU_HIGH_RISK_THIRD_COUNTRY,
            confidence="high",
            summary=summary,
            source_id=source_id,
            hit_id=hit_id,
            evidence={
                "jurisdictions": hits,
                "instrument": EU_HRTC_INSTRUMENT,
                **({"eu_pending_amendment": _eu_pending_evidence()} if pending else {}),
                **_ended_evidence(ended_ids),
            },
        )
    ]


def _eu_tax_non_cooperative_signals(
    source_id: str, hit_id: str, bods: list[dict[str, Any]]
) -> list[RiskSignal]:
    """Fire EU_TAX_NON_COOPERATIVE for Annex I of the EU tax list (Phase 319).

    Scoped like the FATF and EU AML signals since Phase 273: the subject and
    the chain above it; subsidiaries go to ``SUBSIDIARY_LISTED_JURISDICTION``,
    labelled "EU tax list". Ended links are kept and said (Phase 220).

    Its own code and instrument, never a widening of
    ``EU_HIGH_RISK_THIRD_COUNTRY`` — see ``EU_TAX_NON_COOPERATIVE_CODES``.
    A jurisdiction on both lists (Russia, Vanuatu) fires both, each naming
    its instrument. Confidence is ``medium``: the listing is an EU Council
    decision, but on tax cooperation, and it creates no AML obligation, so
    the summary says so in as many words.
    """
    scope = _chain_scope(hit_id, bods)
    if scope is None:
        return []
    hits, ended_ids = _chain_list_hits(bods, scope, EU_TAX_NON_COOPERATIVE_CODES)
    if not hits:
        return []
    summary = _eu_tax_summary(hits, qualified=bool(ended_ids))
    return [
        RiskSignal(
            code=EU_TAX_NON_COOPERATIVE,
            confidence="medium",
            summary=summary,
            source_id=source_id,
            hit_id=hit_id,
            evidence={
                "jurisdictions": hits,
                "instrument": EU_TAX_LIST_INSTRUMENT,
                "annex": "I",
                **_ended_evidence(ended_ids),
            },
        )
    ]


_LIST_SUMMARIES = {
    FATF_BLACK_LIST: lambda hits, q: _fatf_summary(FATF_BLACK_LIST, hits, qualified=q),
    FATF_GREY_LIST: lambda hits, q: _fatf_summary(FATF_GREY_LIST, hits, qualified=q),
    EU_HIGH_RISK_THIRD_COUNTRY: lambda hits, q: _eu_hrtc_summary(hits, qualified=q),
    EU_TAX_NON_COOPERATIVE: lambda hits, q: _eu_tax_summary(hits, qualified=q),
}

#: The four list signals ``merge_listed_jurisdiction`` pools.
LIST_SIGNAL_CODES: frozenset[str] = frozenset(_LIST_SUMMARIES)

_CONFIDENCE_RANK = {"low": 0, "medium": 1, "high": 2}


def merge_listed_jurisdiction(
    incumbent: dict[str, Any], new: dict[str, Any]
) -> dict[str, Any]:
    """Collapse two sources' copies of one list signal into one.

    ``FATF_BLACK_LIST``, ``FATF_GREY_LIST``, ``EU_HIGH_RISK_THIRD_COUNTRY``
    and ``EU_TAX_NON_COOPERATIVE`` fired once per source that mapped the
    subject's jurisdiction: Rosneft carried each EU list five times (GLEIF,
    MEIP, GEM, OpenSanctions, Wikidata) with the same sentence. The same terms
    as ``merge_non_eu_jurisdiction`` (Phase 259): every source's jurisdictions
    are pooled, one entry per statement, so every graph badge stays; the
    sources ride along in ``evidence.reported_by``; "including ended
    relationships" survives only while some country is reached through ended
    links alone in every source that reached it. The summary is rebuilt from
    the pooled entries with the code's own sentence, so a country one source
    reached and another did not is named once. The list fields of the
    evidence (``list``, ``instrument``, ``annex``) are the code's and are
    kept; confidence is the higher of the two (the rule gives one per code).
    """
    code = incumbent.get("code") or new.get("code")
    seen: set[str] = set()
    pooled: list[dict[str, Any]] = []
    reported_by: list[str] = []
    ended_ids: set[str] = set()
    for sig in (incumbent, new):
        ev = sig.get("evidence") or {}
        for src in ev.get("reported_by") or [sig.get("source_id") or ""]:
            if src and src not in reported_by:
                reported_by.append(src)
        for m in ev.get("jurisdictions") or ():
            sid = m.get("statement_id") if isinstance(m, dict) else None
            if sid and sid not in seen:
                seen.add(sid)
                pooled.append(dict(m))
        ended_ids.update(ev.get("ended_relationship_statement_ids") or ())
    render = _LIST_SUMMARIES.get(code or "")
    if not pooled or render is None:
        return new
    qualified = bool(_ended_only_codes(pooled)) and bool(ended_ids)
    merged = dict(incumbent)
    merged["confidence"] = max(
        (incumbent.get("confidence"), new.get("confidence")),
        key=lambda c: _CONFIDENCE_RANK.get(c or "", -1),
    )
    merged["summary"] = render(pooled, qualified)
    list_fields = {
        k: v
        for k, v in (incumbent.get("evidence") or {}).items()
        if k not in {
            "jurisdictions", "reported_by",
            "includes_ended_relationships", "ended_relationship_statement_ids",
            "eu_pending_amendment",
        }
    }
    # Either side's hits may name a country the Commission's pending update
    # moves; the pooled entries decide, not the incumbent's evidence.
    if any(m.get("eu_pending_change") for m in pooled):
        list_fields["eu_pending_amendment"] = _eu_pending_evidence()
    merged["evidence"] = {
        **list_fields,
        "jurisdictions": pooled,
        "reported_by": reported_by,
        **_ended_evidence(ended_ids if qualified else ()),
    }
    return merged


#: Every jurisdiction on any of the four lists, for the subsidiary note.
#: Not narrowed by ``OPENCHECK_HIGH_RISK_JURISDICTION_LISTS`` — that setting
#: governs the Phase 272 complexity element only, like the standalone signals.
#: Phase 319 added Annex I of the EU tax list (Stephen, 10 Oct 2026), named
#: "EU tax list" beside the AML lists.
_ALL_LISTED_CODES: frozenset[str] = (
    EU_HIGH_RISK_THIRD_COUNTRY_CODES
    | FATF_BLACK_LIST_CODES
    | FATF_GREY_LIST_CODES
    | EU_TAX_NON_COOPERATIVE_CODES
)

_LIST_DISPLAY = {
    HIGH_RISK_LIST_EU: "EU high-risk list",
    HIGH_RISK_LIST_FATF_BLACK: "FATF black list",
    HIGH_RISK_LIST_FATF_GREY: "FATF grey list",
    HIGH_RISK_LIST_EU_TAX: "EU tax list",
}


def _all_lists_for(code: str) -> list[str]:
    return [lid for lid in KNOWN_HIGH_RISK_LISTS if code in _HIGH_RISK_LIST_CODES[lid]]


def _subsidiary_listed_summary(
    jurisdictions: list[dict[str, Any]], *, qualified: bool
) -> str:
    names = _country_names(jurisdictions)
    lists = {j["code"]: j.get("lists") or [] for j in jurisdictions}
    places = ", ".join(
        f"{name} ({', '.join(_LIST_DISPLAY[l] for l in lists[code])})"
        for code, name in sorted(names.items(), key=lambda kv: kv[1])
    )
    qualifier = f" ({INCLUDING_ENDED})" if qualified else ""
    return (
        f"Subsidiaries{qualifier} registered in listed jurisdictions: {places}. "
        "Structural context, not a risk finding — a subsidiary's jurisdiction "
        "is not the company's ownership chain, though exposure through "
        "operations there may matter for review."
    )


def _subsidiary_listed_jurisdiction_signal(
    source_id: str, hit_id: str, bods: list[dict[str, Any]]
) -> RiskSignal | None:
    """Context note for subsidiaries in FATF-, EU AML- or EU tax-listed jurisdictions.

    Below the subject only — never the subject, never an owner (those are the
    list signals' business), never a side branch. Each hit names every list it
    is on. Phase 220 rule for ended links: a former subsidiary still counts,
    and the note says so while some country is reached only that way.
    """
    scope = _chain_scope(hit_id, bods)
    if scope is None or not scope.below:
        return None
    hits = _listed_entity_hits(bods, scope.below, _ALL_LISTED_CODES)
    if not hits:
        return None
    for h in hits:
        h["lists"] = _all_lists_for(h["code"])
        if h["statement_id"] in scope.below_via_ended_only:
            h["via_ended_only"] = True
    ended_ids: list[str] = []
    if _ended_only_codes(hits):
        nodes = {h["statement_id"] for h in hits if h.get("via_ended_only")}
        ended_ids = _ended_ids_reaching(bods, scope, nodes, upward=False)
    return RiskSignal(
        code=SUBSIDIARY_LISTED_JURISDICTION,
        confidence="low",
        kind="context",
        summary=_subsidiary_listed_summary(hits, qualified=bool(ended_ids)),
        source_id=source_id,
        hit_id=hit_id,
        evidence={"jurisdictions": hits, **_ended_evidence(ended_ids)},
    )


def merge_subsidiary_listed_jurisdiction(
    incumbent: dict[str, Any], new: dict[str, Any]
) -> dict[str, Any]:
    """Collapse two sources' subsidiary notes into one, pooling per node.

    Same terms as ``merge_non_eu_jurisdiction`` (Phase 259): every source's
    jurisdictions are pooled (one entry per statement, so every graph badge
    stays), the sources ride along in ``evidence.reported_by``, and
    "including ended relationships" survives only while some country is
    reached through ended links alone.
    """
    seen: set[str] = set()
    pooled: list[dict[str, Any]] = []
    reported_by: list[str] = []
    ended_ids: set[str] = set()
    for sig in (incumbent, new):
        ev = sig.get("evidence") or {}
        for src in ev.get("reported_by") or [sig.get("source_id") or ""]:
            if src and src not in reported_by:
                reported_by.append(src)
        for m in ev.get("jurisdictions") or ():
            sid = m.get("statement_id") if isinstance(m, dict) else None
            if sid and sid not in seen:
                seen.add(sid)
                pooled.append(dict(m))
        ended_ids.update(ev.get("ended_relationship_statement_ids") or ())
    if not pooled:
        return new
    qualified = bool(_ended_only_codes(pooled)) and bool(ended_ids)
    merged = dict(incumbent)
    merged["summary"] = _subsidiary_listed_summary(pooled, qualified=qualified)
    merged["evidence"] = {
        "jurisdictions": pooled,
        "reported_by": reported_by,
        **_ended_evidence(ended_ids if qualified else ()),
    }
    return merged


def _possible_obfuscation_signal(
    source_id: str, hit_id: str, signals: list[RiskSignal]
) -> RiskSignal | None:
    """Advisory: withheld or unidentified parties combined with layering.

    Fires ``low`` when ``OPAQUE_OWNERSHIP`` and ``COMPLEX_OWNERSHIP_LAYERS``
    are both present. Phase 272 reframed it. It used to mirror condition (d)
    of the consultation-draft AMLA RTS ("obfuscates … with no legitimate
    economic rationale") as a CDD condition, and fired on the composite or
    on layers plus a non-EU entity or a nominee. The final draft dropped
    that condition from CDD; the question survives only as an optional
    enhanced due diligence measure (Art 21(d): an analysis or expert opinion
    on the rationale behind a structure, where its complexity contributes to
    high risk). Non-EU status no longer counts towards anything, and
    opacity on a layered chain is the pattern the advisory is about — so
    the trigger is now exactly those two signals.

    The code is unchanged so stored reports and watch snapshots stay
    comparable; the label and sentence say what it now is.
    """
    codes = {s.code for s in signals}
    if not (OPAQUE_OWNERSHIP in codes and COMPLEX_OWNERSHIP_LAYERS in codes):
        return None
    return RiskSignal(
        code=POSSIBLE_OBFUSCATION,
        confidence="low",
        summary=(
            "Advisory: the structure combines withheld or unidentified "
            "parties with layered ownership. Whether it has a legitimate "
            "economic, legal or other rationale cannot be judged from data; "
            "where its complexity contributes to a high-risk assessment, an "
            "analysis of that rationale is a recognised enhanced due "
            "diligence step."
        ),
        source_id=source_id,
        hit_id=hit_id,
        evidence={
            "triggered_by": sorted(
                codes & {OPAQUE_OWNERSHIP, COMPLEX_OWNERSHIP_LAYERS}
            )
        },
    )
