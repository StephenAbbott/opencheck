"""Shared name normalisation (Phase B of the rigour adoption plan).

Before this module, five hand-rolled name normalisers lived across the
codebase with subtly different behaviour — ``cross_check._normalise`` and a
verbatim ``icij_check`` duplicate (each with its own copy of a
non-decomposable fold table), ``reconcile._normalise_name`` (no folds, so the
same name could bridge in one module and not another), ``sources/openaleph``
(the only one using casefold) and ``nz_associations`` (lowercase+split only).
Non-Latin scripts fell through all of them: NFKD leaves Cyrillic/Greek intact
and the downstream regexes either kept them as unmatched opaque tokens or
stripped them entirely.

This module is the one place name normalisation happens. Design constraints:

* **Deterministic across environments.** Production builds pyicu (Docker
  installs the ICU toolchain for followthemoney), dev usually doesn't — and
  ``normality.ascii_text`` output differs between the two (ICU-less fallback
  renders ``Ø`` as ``O/``). Every transform here is a plain table or stdlib
  Unicode operation, so prod, CI and ICU-less dev produce identical strings.
  rigour 2.x (unlocked by the bods-ftm followthemoney-4.x upgrade, PR #89)
  adds a Rust-cored ``maybe_ascii`` — deterministic wherever rigour installs,
  no ICU — which extends the pipeline to Armenian and Georgian (see the
  hybrid note above ``_RIGOUR_TRANSLIT_RUNS``). The curated Cyrillic/Greek
  tables deliberately remain the authority for those two scripts: rigour's
  scheme is ISO-9-flavoured (``Чехов`` → ``Cehov``, ``ЛУКОЙЛ`` → ``LUKOJL``)
  and systematically diverges from the BGN/PCGN-style Latin forms
  OpenSanctions publishes, which would push native ↔ published-Latin pairs
  below the 0.88 screening threshold (``lukojl`` ↔ ``lukoil`` scores 0.83).
* **Comparable forms, not display forms.** Output feeds matching, merge keys
  and screening comparisons; it is never shown to users. Original names are
  always preserved in hits/statements.

Layers (compose in this order):

1. ``fold_non_decomposable`` — stand-alone non-ASCII Latin letters NFKD
   leaves in place (``ø``, ``ł``, ``æ``, ``ß``…). Superset of the two
   deleted ``_NON_DECOMPOSABLE_FOLDS`` tables.
2. NFKD + combining-mark strip (``é`` → ``e``).
3. ``fold_script`` — bounded per-character Cyrillic/Greek → Latin tables
   (BGN/PCGN-flavoured, matching the Latin forms OpenSanctions publishes:
   ``Газпром`` → ``gazprom``, ``ЛУКОЙЛ`` → ``lukoil``), so native and
   transliterated forms of the same name finally score as similar instead
   of ~0. Other scripts (CJK, Arabic…) pass through unchanged — matching
   them via lossy romanisation would manufacture noise.
4. rigour 2.x ``maybe_ascii`` over Armenian/Georgian runs only (``ftm``
   extra installed; no-op otherwise) — the scripts the tables never
   covered. See ``_RIGOUR_TRANSLIT_RUNS`` for why the pass is bounded.
5. Punctuation → space, lowercase, squash.

``fold_homoglyphs`` is separate and serves *identifiers*: uppercase Greek and
Cyrillic letters that are visual homoglyphs of Latin capitals (Cyprus company
numbers arrive as Greek ``ΗΕ 489243``; the same number from GLEIF is Latin
``HE 489243`` — without the fold they canonicalise to different keys in every
environment, ICU or not).
"""

from __future__ import annotations

import difflib
import re
import unicodedata
from typing import Iterable

try:  # pragma: no cover - exercised via the ftm extra in CI/prod
    from rigour.names import remove_org_types as _rigour_remove_org_types
    from rigour.names import remove_person_prefixes as _rigour_remove_person_prefixes
    from rigour.names import replace_org_types_compare as _rigour_org_compare
    from rigour.text import levenshtein_similarity as _rigour_lev_sim
    from rigour.text.scripts import is_dense_script as _rigour_is_dense
    from rigour.text.translit import maybe_ascii as _rigour_maybe_ascii

    _HAS_RIGOUR_NAMES = True
except ImportError:  # pragma: no cover - base install without the ftm extra
    _rigour_remove_org_types = None  # type: ignore[assignment]
    _rigour_remove_person_prefixes = None  # type: ignore[assignment]
    _rigour_org_compare = None  # type: ignore[assignment]
    _rigour_lev_sim = None  # type: ignore[assignment]
    _rigour_is_dense = None  # type: ignore[assignment]
    _rigour_maybe_ascii = None  # type: ignore[assignment]
    _HAS_RIGOUR_NAMES = False

# --- The FollowTheMoney "names" group ---------------------------------------
# Which properties of an FtM record may legitimately carry *a name of this
# party*. Read by ``sources/openaleph._bears_name`` (a precision gate: a hit
# that does not bear the searched name is dropped) and by
# ``openaleph_check._best_name_score`` (which name to score the similarity
# against). It lives here, once, because the two of them disagreeing is a
# silent recall bug in one and not the other — the same second-copy failure
# that kept a wrong Companies House RA map alive in ``sources/gleif.py``.
#
# ``abbreviation`` is new (OpenSanctions changelog #39): FtM added it at the
# ``LegalEntity`` level to hold acronyms and short forms — ANC, IKEA — apart
# from full names, so they can be matched precisely rather than fuzzily.
# Until 2026-09-15 every value was also copied into ``weakAlias`` for
# backwards compatibility; after that it lives only here. Reading it is what
# lets an acronym-only surface form clear the gate at all.
FTM_NAME_PROPS: tuple[str, ...] = ("name", "alias", "previousName", "abbreviation")

# Name-type FtM properties OpenCheck deliberately does NOT treat as bearing
# the party's name. ``weakAlias`` is weak *by construction* — upstream files a
# name there precisely when it should not be trusted on its own — and the
# gate above exists to reject hits that merely rank well. Widening it to weak
# aliases would defeat the thing it is for. Kept as an explicit set rather
# than an omission so the drift check can tell "considered and declined"
# apart from "never noticed": scripts/check_ftm_names.py fails the build when
# the model grows a name property that appears in neither collection.
FTM_NAME_PROPS_EXCLUDED: frozenset[str] = frozenset({"weakAlias"})


def display_name_key(text: str | None) -> str:
    """Collapse a name to a key for deduplicating a *display* list.

    Case and spacing only: "ROSNEFT OIL COMPANY", "Rosneft Oil Company" and
    "Rosneft  Oil  Company" are one name, and the spelling that survives is
    whichever the source wrote first.

    **Not ``normalise_name``**, which folds Cyrillic and Greek into Latin —
    that is what it is for, and it is exactly wrong here: it makes "Газпром"
    and "Γκαζπρόμ" and "Gazprom" a single key, so deduplicating on it deletes
    the cross-script forms a name list exists to carry. Using it cost three
    test failures (a Wikidata multilingual entity, an Aeroflot transliteration
    that vanished as a "duplicate" of its own Cyrillic original, and an ABR
    trading name) before that was obvious. Matching keys and display keys are
    different things.
    """
    return " ".join((text or "").casefold().split())

# --- Layer 1: non-decomposable Latin letters --------------------------------
# NFKD does not decompose these; both deleted _NON_DECOMPOSABLE_FOLDS tables
# (cross_check, icij_check) are strict subsets. Lowercase only — callers fold
# case first (casefold maps ẞ→ß, İ→i̇ etc. before we get here).
_LATIN_FOLDS = {
    "ø": "o",
    "æ": "ae",
    "œ": "oe",
    "ł": "l",
    "ð": "d",
    "đ": "d",
    "þ": "th",
    "ß": "ss",
    "ħ": "h",
    "ı": "i",
    "ŋ": "n",
    "ƒ": "f",
    "ĸ": "k",
}

# --- Layer 3a: Cyrillic → Latin (BGN/PCGN-flavoured, lowercase) -------------
# Covers Russian plus the Ukrainian/Belarusian/Serbian letters that appear in
# the registries and screening lists OpenCheck touches.
_CYRILLIC = {
    "а": "a", "б": "b", "в": "v", "г": "g", "д": "d", "е": "e", "ё": "e",
    "ж": "zh", "з": "z", "и": "i", "й": "i", "к": "k", "л": "l", "м": "m",
    "н": "n", "о": "o", "п": "p", "р": "r", "с": "s", "т": "t", "у": "u",
    "ф": "f", "х": "kh", "ц": "ts", "ч": "ch", "ш": "sh", "щ": "shch",
    "ъ": "", "ы": "y", "ь": "", "э": "e", "ю": "yu", "я": "ya",
    # Ukrainian / Belarusian
    "і": "i", "ї": "yi", "є": "ye", "ґ": "g", "ў": "u",
    # South Slavic
    "ј": "j", "љ": "lj", "њ": "nj", "ђ": "dj", "ћ": "c", "џ": "dz",
}

# --- Layer 3b: Greek → Latin (lowercase) ------------------------------------
_GREEK = {
    "α": "a", "β": "v", "γ": "g", "δ": "d", "ε": "e", "ζ": "z", "η": "i",
    "θ": "th", "ι": "i", "κ": "k", "λ": "l", "μ": "m", "ν": "n", "ξ": "x",
    "ο": "o", "π": "p", "ρ": "r", "σ": "s", "ς": "s", "τ": "t", "υ": "y",
    "φ": "f", "χ": "ch", "ψ": "ps", "ω": "o",
}

_SCRIPT_FOLDS = {**_CYRILLIC, **_GREEK}

# --- Layer 4: rigour 2.x transliteration for the scripts the tables never
# covered (SWITCH POINT — cashed in 2026-08-01, hybrid form) -----------------
#
# rigour 2.x's Rust-cored ``maybe_ascii`` admits Latin, Cyrillic, Greek,
# Armenian, Georgian and Hangul. We run it over **Armenian and Georgian runs
# only**:
#
# * Cyrillic/Greek stay on the curated tables above. rigour's scheme is
#   ISO-9-flavoured and diverges from the BGN/PCGN-style forms OpenSanctions
#   publishes (``Чехов`` → ``Cehov`` vs ``chekhov``, ``ЛУКОЙЛ`` → ``LUKOJL``
#   vs ``lukoil``, ``Ельцин`` → ``El'cin`` whose apostrophe splits the
#   token) — a full replacement pushes native ↔ published-Latin pairs below
#   the 0.88 screening threshold. Product decision 2026-08-01: tables remain
#   authoritative for those two scripts.
# * Hangul is deliberately excluded. Its Revised-Romanization output
#   (``김정은`` → ``gimjeong-eun``) does not resemble the published Latin
#   form (``Kim Jong-un``), so it buys no matches — and romanising would
#   turn single-token Hangul names Latin, silently re-breaking the
#   ``is_matchable_name`` dense-script guard Phase D fixed.
# * CJK/kana keep passing through (dense-script guard, same as before;
#   rigour does not admit them either).
#
# Armenian/Georgian names therefore gain a Latin comparable form in
# ``ftm``-extra environments (``Ամերիաբանկ`` → ``ameriabank``); base installs
# keep pass-through — an accepted degradation, pinned in tests/test_names.py.
_RIGOUR_TRANSLIT_RUNS = re.compile(
    "["
    "\\u0530-\\u058F\\uFB13-\\uFB17"  # Armenian + Armenian ligatures
    "\\u10A0-\\u10FF\\u2D00-\\u2D2F\\u1C90-\\u1CBF"  # Georgian, Nuskhuri, Mtavruli
    "]+"
)


def _rigour_translit_runs(text: str) -> str:
    """Apply rigour's ``maybe_ascii`` to Armenian/Georgian runs only."""
    if not _HAS_RIGOUR_NAMES:
        return text
    return _RIGOUR_TRANSLIT_RUNS.sub(
        lambda m: _rigour_maybe_ascii(m.group(0)), text
    )

# --- Homoglyphs (uppercase, for identifiers) --------------------------------
# Greek and Cyrillic capitals that are visual homoglyphs of Latin capitals.
# Deliberately NOT phonetic: Greek Η romanises as "i" in names, but in an
# identifier the registry's own Latin form uses the lookalike letter
# (Cyprus ΗΕ ↔ HE).
_HOMOGLYPHS = {
    # Greek
    "Α": "A", "Β": "B", "Ε": "E", "Ζ": "Z", "Η": "H", "Ι": "I", "Κ": "K",
    "Μ": "M", "Ν": "N", "Ο": "O", "Ρ": "P", "Τ": "T", "Υ": "Y", "Χ": "X",
    # Cyrillic
    "А": "A", "В": "B", "Е": "E", "К": "K", "М": "M", "Н": "H", "О": "O",
    "Р": "P", "С": "C", "Т": "T", "У": "Y", "Х": "X", "І": "I",
}

_PUNCT_TO_SPACE = re.compile(r"[^\w\s]")
_SQUASH = re.compile(r"\s+")


def fold_homoglyphs(text: str) -> str:
    """Map Greek/Cyrillic lookalike capitals to their Latin twins.

    For identifier canonicalisation only (see ``matching.canonical_identifier``)
    — apply BEFORE any case folding, since the table is keyed on capitals.
    """
    if not text:
        return text
    return "".join(_HOMOGLYPHS.get(ch, ch) for ch in text)


def fold_ascii(text: str) -> str:
    """Casefold + fold to a deterministic lowercase quasi-ASCII form.

    Latin diacritics stripped, non-decomposables folded, Cyrillic/Greek
    transliterated (tables), Armenian/Georgian transliterated (rigour 2.x,
    ``ftm`` extra only); other scripts pass through unchanged. No punctuation
    or whitespace handling — compose via ``normalise_name``.
    """
    if not text:
        return ""
    folded = text.casefold()
    folded = "".join(_LATIN_FOLDS.get(ch, ch) for ch in folded)
    decomposed = unicodedata.normalize("NFKD", folded)
    stripped = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return _rigour_translit_runs(
        "".join(_SCRIPT_FOLDS.get(ch, ch) for ch in stripped)
    )


def normalise_name(name: str | None) -> str:
    """THE shared comparable form for names, replacing all five old
    normalisers: ``fold_ascii`` then punctuation → space, squash, strip.

    For any Latin-script name the output is identical to what
    ``cross_check._normalise`` / ``icij_check._normalise`` produced (their
    fold tables are subsets of ours), so match scores there are unchanged.
    ``reconcile`` / ``openaleph`` / ``nz_associations`` gain the fold layers
    their local normalisers lacked — that is the Phase B fix, pinned by
    tests/test_names.py.
    """
    if not name:
        return ""
    cleaned = _PUNCT_TO_SPACE.sub(" ", fold_ascii(name))
    return _SQUASH.sub(" ", cleaned).strip()


def org_comparable_name(name: str | None, *, generic: bool = True) -> str:
    """Comparable form for ORGANISATION names (Phase C).

    Runs rigour's curated org-type normalisation over the casefolded raw name
    BEFORE the shared fold pipeline (org types must be recognised before
    punctuation-stripping mangles them): spelled-out legal forms collapse to
    their abbreviation and, with ``generic=True``, to a cross-language class —
    "Unilever Public Limited Company" ≡ "Unilever PLC", "ооо газпром" ≡
    "gazprom llc"-class. Without rigour (base install) this degrades to plain
    ``normalise_name`` — dev-only divergence, same caveat as ``matching.py``.

    Note: "A/S" is NOT in rigour's alias data (re-verified in 2.3.1,
    2026-08-01 — canary in tests/test_names.py), so Danish suffixes are
    handled by the despaced secondary key (``despace``), not org-type
    replacement.
    """
    if not name:
        return ""
    text = name
    if _HAS_RIGOUR_NAMES:
        text = _rigour_org_compare(text.casefold(), generic=generic)
    return normalise_name(text)


def org_name_residue(name: str | None) -> str:
    """What is left of an ORGANISATION name once every recognised legal-form
    token is removed (rigour's ``remove_org_types``) and the residue is run
    through the shared fold pipeline.

    An **empty** residue means the name consists of nothing but legal-form
    boilerplate — "Общество с ограниченной ответственностью", "Limited
    Liability Company", "OOO" — and therefore cannot be meaningfully matched
    *as a name*: any similarity it scores is similarity between legal forms,
    not between organisations. Callers use that as a match guard (first:
    the OpenAleph percolation screen, Phase 119, where a Canadian-list
    record named only by the bare Russian legal form matched nineteen
    distinct subsidiaries at 0.88+).

    Distinct from :func:`org_comparable_name`, which REPLACES legal forms
    with a comparable class token ("llc") — correct for equality keys, but
    it leaves boilerplate-only names non-empty, which is exactly what a
    guard must not do. Without rigour (base install) this degrades to plain
    ``normalise_name`` — the guard becomes a no-op, same dev-only
    divergence as ``org_comparable_name``.
    """
    if not name:
        return ""
    text = name
    if _HAS_RIGOUR_NAMES:
        text = _rigour_remove_org_types(text.casefold())
    return normalise_name(text)


# High-frequency filler tokens in organisation names — tokens that survive
# rigour's legal-form removal but carry no identifying power on their own.
# Seeded from the ICIJ false-positive corpus (every collision PR #86 could
# not kill shares only these plus legal forms) and validated by token
# frequency over the Phase 120 eval corpus (14 subjects / ~350 chain names /
# ~9k ICIJ result names — see the eval doc). Deliberately small: a token
# missing from this list makes the gate STRICTER (the token counts as
# distinctive and must then agree), so omissions fail safe.
_GENERIC_ORG_TOKENS = frozenset(
    {
        "holding",
        "holdings",
        "holdco",
        "international",
        "group",
        "company",
        "co",
        "corporate",
        "services",
        "service",
        "investment",
        "investments",
        "finance",
        "financial",
        "trading",
        "capital",
        "management",
        "ventures",
        "partners",
        "enterprise",
        "enterprises",
        "global",
        "worldwide",
        "industries",
        # Corpus-frequency additions (Phase 120 `tokens` measurement over
        # 14 subjects' chains + ICIJ result names): corporate-structure
        # nouns and connectors that survive legal-form stripping but
        # identify nothing. "energy" and "bank" are deliberately NOT here
        # despite ranking high — dropping them would readmit measured
        # collisions (ENERGEN BIOGAS ↔ BIOGAS ENERGY).
        "corporation",
        "corp",
        "trust",
        "fund",
        "the",
        "and",
        "of",
        "de",
    }
)


def _distinctive_tokens(residue: str) -> list[str]:
    """Residue tokens minus filler, with runs of single-letter tokens joined.

    Acronym handling matters: legal-form stripping recognises "B.S.C." but
    not the dot-less "B.S.C" — and recognises the "S.C." *inside* the
    dotted form, stranding a lone "b" — so "Gulf International Bank B.S.C"
    vs "… B.S.C." (an exact real-world match, found by the eval harness on
    the first corpus pass) tokenises to ``… b s c`` on one side and ``… b``
    on the other. Two rules recover it without weakening the gate: runs of
    two or more single-letter tokens join into an ordinary token ("bsc"),
    and an ISOLATED single letter is dropped — one stray letter identifies
    nothing and mostly records where legal-form stripping tore an acronym.
    Digits are untouched: "Hornsea 1" keeps its discriminator."""
    tokens: list[str] = []
    run: list[str] = []

    def flush() -> None:
        if len(run) >= 2:
            tokens.append("".join(run))
        run.clear()

    for t in residue.split():
        if len(t) == 1 and t.isalpha():
            run.append(t)
            continue
        flush()
        tokens.append(t)
    flush()
    return [t for t in tokens if t not in _GENERIC_ORG_TOKENS]


def _token_agrees(token: str, candidates: list[str]) -> bool:
    """Exact match, or a SINGLE-edit typo (rigour's Levenshtein with
    ``max_edits=1``). One edit forgives 'GAZPRM'≈'GAZPROM'; rigour's default
    budget (≤4 edits, ≤20% of the shorter token) would also forgive
    'ENERGEN'≈'ENERGY' — the exact collision this predicate exists to kill —
    because ceil(6 × 0.2) = 2 edits. Stricter fails safe: a genuinely
    matching pair that differs by more than one edit per token still has the
    whole-string similarity gate speaking for it, and the eval corpus showed
    no true match lost to this budget. Tokens shorter than four characters
    must match exactly — one edit in a short acronym is a different acronym
    ("U.K." vs "S.K."), not a typo."""
    if token in candidates:
        return True
    if _HAS_RIGOUR_NAMES and len(token) >= 4:
        return any(_rigour_lev_sim(token, c, 1) > 0.0 for c in candidates)
    return False


def has_org_form_tokens(name: str | None) -> bool:
    """True when the name carries at least one recognised legal-form token.

    The Phase 120 gate's kind test: BODS person statements sometimes hold
    corporate officers — "CSC CORPORATE SERVICES (UK) LIMITED" screened as
    a person matched "HMSA CORPORATE SERVICES (UK) LIMITED" at 0.925 on
    the eval corpus, and a person-kind bypass would wave it through. A
    "person" whose name carries a legal form is an organisation for
    matching purposes; a real personal name never is.
    """
    if not name:
        return False
    return org_name_residue(name) != normalise_name(name)


def screens_as_organisation(
    target_is_person: bool, a: str | None, b: str | None
) -> bool:
    """Is this pair compared as organisation names?

    The one classifier the three name screens share — ICIJ (Phase 120),
    the OpenSanctions cross-check and the OpenAleph percolation screen — so
    they cannot route the same pair differently. An entity target always
    is; a person target is only when either name carries a legal form,
    because BODS person statements sometimes hold corporate officers ("CSC
    CORPORATE SERVICES (UK) LIMITED") and those are organisations for
    matching purposes. A real personal name is all distinctive tokens and
    goes to the person gates instead.
    """
    return not target_is_person or has_org_form_tokens(a) or has_org_form_tokens(b)


def distinctive_token_agreement(a: str | None, b: str | None) -> bool:
    """Do two ORGANISATION names agree on their distinctive tokens?

    The false positives no threshold can kill all share one shape: the
    generic tokens match and the distinctive token differs — "CASTROL
    Holdings International Ltd" vs "COSCO International Holdings Ltd"
    scores 0.92 on shared filler alone, indistinguishable by whole-string
    similarity from "BIFFA CORPORATE HOLDINGS LIMITED" vs "BIFFA CORPORATE
    HOLDINGS LTD". This predicate compares only what identifies the
    organisation: legal forms are stripped (``org_name_residue``), filler
    is dropped (``_GENERIC_ORG_TOKENS``), and the residues must agree.

    Rules, each earning its keep on a named case from the ICIJ corpus:

    * **Empty residue on either side → no agreement.** "PJLS HOLDINGS
      LIMITED" vs "HOLDINGS LIMITED" shares everything except a name.
    * **Numeric / single-character discriminators must be identical on
      both sides.** "HORNSEA 1 LIMITED" vs "HORNSEA LIMITED" (and
      "HORNSEA 2") differ precisely in the token a subset rule would
      forgive.
    * **Every distinctive token of the shorter residue must agree with one
      of the longer** — exact or within a strict typo budget. Subset
      direction matters: "MOET HENNESSY INTERNATIONAL" vs "HENNESSY
      INTERNATIONAL LIMITED" (a true match PR #86 lost) passes because
      {hennessy} ⊆ {moet, hennessy}; "ENERGEN BIOGAS" vs "BIOGAS ENERGY"
      fails because 'energen' agrees with nothing ('energy' is 2 edits
      over 7 characters — outside the budget).

    Person names carry no legal forms and MUST NOT be routed through this
    predicate — callers gate on the target's kind. Without rigour (base
    install), legal-form stripping degrades and typo tolerance is exact
    match only — dev-only divergence, same caveat as
    ``org_comparable_name``.
    """
    ra, rb = org_name_residue(a), org_name_residue(b)
    if not ra or not rb:
        return False
    ta, tb = _distinctive_tokens(ra), _distinctive_tokens(rb)
    if not ta or not tb:
        return False

    def discriminators(tokens: list[str]) -> set[str]:
        return {t for t in tokens if len(t) == 1 or t.isdigit()}

    if discriminators(ta) != discriminators(tb):
        return False
    small, large = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    return all(_token_agrees(t, large) for t in small)


def organisation_names_match(a: str | None, b: str | None) -> bool:
    """Whether two ORGANISATION names are close enough for a sanctions or
    exclusion screen to say one may be the other (24 Dec 2026).

    :func:`distinctive_token_agreement` alone is not enough after a whole-name
    score. A long legal form fills both: "Товариство з обмеженою
    відповідальністю «Центр»" and "… «Баварія Центр»" score 0.88 on the form,
    and the token rule accepts a subset and a one-letter edit. 101 of 700
    Ukrainian companies read as possibly sanctioned that way. So the names
    must also reach :data:`NAME_MATCH_THRESHOLD` without their legal forms.
    The ICIJ screen keeps the subset rule on purpose."""
    return (
        distinctive_token_agreement(a, b)
        and name_similarity(org_name_residue(a), org_name_residue(b)) >= NAME_MATCH_THRESHOLD
    )


# --- Phase 282: person names --------------------------------------------------

#: Honorifics stripped when rigour is not installed (base install). rigour's
#: ``remove_person_prefixes`` is the real list; this covers the forms the UK
#: registers actually print, so dev and prod agree on the common cases.
_FALLBACK_PERSON_PREFIXES = re.compile(
    r"^(?:(?:mr|mrs|ms|miss|mx|dr|prof|sir|dame|lord|lady|rev)\.?\s+)+",
    re.IGNORECASE,
)


#: The honorifics Companies House files after the forenames ("ROXBURGH, Charles
#: Fergusson, Sir"). A closed list, read only as a whole comma-separated part
#: or at the start of one, and never the first part, which is the surname:
#: "LORD, James" keeps it.
_COMMA_TITLES = re.compile(
    r"^(?:(?:the|rt|right|hon|honourable|mr|mrs|ms|miss|mx|dr|doctor|prof|professor|"
    r"sir|dame|lord|lady|baron|baroness|rev|reverend)\b\.?\s*)+(?=\S|$)",
    re.IGNORECASE,
)


def _strip_comma_titles(text: str) -> str:
    surname, *rest = (p.strip() for p in text.split(","))
    if not surname or not rest:
        return text
    kept = [p for p in (_COMMA_TITLES.sub("", r).strip() for r in rest) if p]
    # "SMITH, Sir" gives no forename: the title is all that says who it is.
    return ", ".join([surname, *kept]) if kept else text


def strip_person_prefixes(name: str | None) -> str:
    """The person's name without honorifics: leading ones ("Mr.", "Dame",
    "Dr"), and those filed after a comma ("ROXBURGH, Charles Fergusson, Sir").

    Honorifics are shared filler, and in a short name they carry real weight
    in a character score: "Mr. Robert Frederick Smith" vs "Mr. Robert
    Frederick White" scores 0.880 (over the ICIJ bar of 0.87) where the same
    names without "Mr." score 0.864 (Phase 282, Regulatory DataCorp).
    """
    text = (name or "").strip()
    if not text:
        return ""
    if _rigour_remove_person_prefixes is not None:
        stripped = _rigour_remove_person_prefixes(text).strip()
    else:
        stripped = _FALLBACK_PERSON_PREFIXES.sub("", text).strip()
    return _strip_comma_titles(stripped or text)


def person_name_key(name: str | None) -> str:
    """An order-invariant comparable key for a person's name.

    Registers print the same person surname-first ("FIORE, Norman Benito",
    Companies House) or given-name-first ("NORMAN BENITO FIORE",
    OpenCorporates); a key that kept the order split one director into two
    parties and doubled every signal (Phase 282, Quantexa). Honorifics are
    dropped, the rest normalised and the tokens sorted.
    """
    return " ".join(sorted(normalise_name(strip_person_prefixes(name)).split()))


def _person_token_agrees(token: str, candidates: list[str]) -> bool:
    """Exact, or within rigour's default edit budget (≤20% of the shorter
    token) for tokens of four or more characters. Looser than the
    organisation rule's single edit on purpose: transliterated given names
    differ by two ("Mohammed"/"Muhammad", 8 characters), while different
    surnames differ by far more ("Smith"/"White" is four edits). Without
    rigour, exact match only."""
    if token in candidates:
        return True
    if _HAS_RIGOUR_NAMES and len(token) >= 4:
        if any(_rigour_lev_sim(token, c) > 0.0 for c in candidates):
            return True
    # A patronymic agrees with the same father's name spelt the other way:
    # "volodimirovich" (ВОЛОДИМИРОВИЧ) with "vladimirovich" is five edits
    # apart, past any edit budget, and is one father (the ЄДР name-gate
    # ticket). ``_father_key`` is the fold ``patronymics_conflict`` uses.
    mine = _PATRONYMIC.match(token)
    if mine:
        key = _father_key(mine.group(1))
        for c in candidates:
            theirs = _PATRONYMIC.match(c)
            if theirs and _father_keys_agree(key, _father_key(theirs.group(1))):
                return True
    return False


def person_token_agreement(a: str | None, b: str | None) -> bool:
    """Do two PERSON names agree token by token?

    The person counterpart of ``distinctive_token_agreement``. A character
    score cannot see that "Robert Frederick Smith" and "Robert Frederick
    White" are different people: the shared given names dominate the
    comparison. This asks the question directly — every name token of the
    shorter name must agree with a token of the longer one.

    * Honorifics are stripped first (``strip_person_prefixes``).
    * Single letters (initials) are ignored on both sides, so "Michael
      Gordon" and "Michael R. Gordon" agree. Whether initials conflict is
      left to the caller's other gates.
    * Order does not matter: "FIORE, Norman Benito" agrees with "NORMAN
      BENITO FIORE", and "JONES, Christopher Paul" with "CHRISTOPHER JONES"
      (the shorter name's tokens are a subset).
    * A name with no token of two or more letters agrees with nothing.
    """
    def tokens(name: str | None) -> list[str]:
        return [
            t for t in normalise_name(strip_person_prefixes(name)).split()
            if len(t) > 1
        ]

    ta, tb = tokens(a), tokens(b)
    if not ta or not tb:
        return False
    small, large = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    return all(_person_token_agrees(t, large) for t in small)



# ----------------------------------------------------------------------
# Patronymics (the ЄДР name-gate ticket, 31 Oct 2026)
# ----------------------------------------------------------------------
# A Ukrainian, Russian or Belarusian name carries the father's given name as
# a patronymic: ШЕВЧЕНКО ОЛЕКСАНДР ВОЛОДИМИРОВИЧ. The ЄДР publishes no birth
# date, so a name is all its persons can be matched on — and two people who
# share a surname and a given name but not a father are different people.
#
# The one trap: OpenSanctions often spells a Ukrainian person's patronymic in
# its Russian form ("Vladimirovich" for ВОЛОДИМИРОВИЧ, 0.59 similar), so a
# rule that demanded the strings agree would drop true sanctions matches.
# Stephen's decision: reject only a *clear* conflict — both sides carry a
# patronymic, and none of the record's forms names the same father once the
# Ukrainian/Russian spellings of one name are folded together. A record with
# no patronymic cannot refute anything and keeps the match.

#: Patronymic endings on a normalised (Latin, lower-case) token. The stem is
#: everything before the ending; three letters at least, so a short surname
#: such as "Lovich" is not read as one.
_PATRONYMIC = re.compile(r"^([a-z]{3,}?)(ovych|evych|ovich|evich|ivna|ovna|evna)$")

#: Ukrainian spellings of a given name's opening, folded onto the Russian one,
#: applied after the letter folds below. Only openings that differ beyond a
#: letter or two: the rest the similarity floor absorbs.
_FATHER_OPENINGS = (
    ("volodi", "vladi"),   # Володимир / Владимир
    ("olek", "alek"),      # Олександр, Олексій / Александр, Алексей
    ("mikol", "nikol"),    # Микола / Николай
)

#: Two father keys this close are the same name spelt two ways.
_FATHER_KEY_FLOOR = 0.85


def _father_key(stem: str) -> str:
    """Fold a father's given name to a key its Ukrainian and Russian
    spellings share: Volodymyr / Vladimir → "vladimir", Serhii / Sergei →
    "serg", Mykola / Nikolai → "nikol", Yevhen / Evgenii → "evgen"."""
    s = stem.lower()
    # h → g (Ukrainian Г romanised as h), keeping the digraphs kh zh sh ch.
    s = re.sub(r"(?<![kzsc])h", "g", s)
    s = s.replace("y", "i")
    s = re.sub(r"^ie", "e", s)        # Yevhen / Evgenii
    for ua, ru in _FATHER_OPENINGS:
        if s.startswith(ua):
            s = ru + s[len(ua):]
            break
    s = re.sub(r"(.)\1+", r"\1", s)  # Kyrylo / Kirill, Danylo / Daniil
    s = re.sub(r"[aeiou]+$", "", s)   # Serhii / Sergei, Yurii / Yuri
    return s


def patronymic_keys(name: str | None) -> set[str]:
    """The father keys of every patronymic in *name* (usually one).

    A surname with a patronymic's ending (Abramovich) is read as one too;
    that only ever makes two names *more* likely to agree, never a conflict
    out of nothing, since the same surname is on both sides of a match.
    """
    keys: set[str] = set()
    for token in normalise_name(name).split():
        m = _PATRONYMIC.match(token)
        if m:
            keys.add(_father_key(m.group(1)))
    return keys


def father_name_keys(value: str | None) -> set[str]:
    """Keys from a record's own patronymic field (FtM ``fatherName``), which
    holds either the patronymic ("Volodymyrovych") or the father's given
    name ("Volodymyr")."""
    keys = patronymic_keys(value)
    if keys:
        return keys
    tokens = normalise_name(value).split()
    return {_father_key(t) for t in tokens if len(t) >= 3}


def _father_keys_agree(a: str, b: str) -> bool:
    if a == b:
        return True
    return difflib.SequenceMatcher(None, a, b).ratio() >= _FATHER_KEY_FLOOR


def patronymics_conflict(
    ours: str | None,
    their_names: Iterable[str | None],
    their_father_names: Iterable[str | None] = (),
) -> bool:
    """True only when the two parties clearly have different fathers.

    *ours* is the related party's name; *their_names* every name the matched
    record carries (caption, aliases, previous names) and *their_father_names*
    its patronymic field. A conflict needs a patronymic on both sides and no
    agreement between any of ours and any of theirs. Anything less — our name
    has none, the record has none — is not a conflict, and the match stands
    on the gates it already passed.
    """
    mine = patronymic_keys(ours)
    if not mine:
        return False
    theirs: set[str] = set()
    for n in their_names:
        theirs |= patronymic_keys(n)
    for f in their_father_names:
        theirs |= father_name_keys(f)
    if not theirs:
        return False
    return not any(_father_keys_agree(a, b) for a in mine for b in theirs)

# ----------------------------------------------------------------------
# Given names (the Bulgarian PEP ticket, 19 Nov 2026)
# ----------------------------------------------------------------------
# A token-sort score ignores order, so two three-part names that share two
# tokens clear the gate whatever the third says: "Елица Петрова Рускова"
# scored 0.905 against "НЕЛИ РУСКОВА ПЕТРОВА" — the patronymic and family
# name swapped, the given names (Елица, Нели) different. In Bulgarian order
# they are two people with different fathers, and a Bulgarian patronymic
# (-ов / -ова, -ев / -ева) is shaped like a surname, so the patronymic gate
# cannot see it. The rule here is order-free: two names conflict when each
# carries a name token that agrees with nothing in the other. A shorter name
# whose tokens all appear in the longer one ("Anna Ivanova" beside "Anna
# Petrova Ivanova") is a subset, never a conflict.

#: Whole-token similarity above which two given names are spellings of one
#: name for this gate ("Mohammed" / "Muhammad" 0.75). Deliberately loose: the
#: gate drops a match only when a token on *each* side has no near partner.
_GIVEN_NAME_FLOOR = 0.75


#: Longest token the one-letter rule below reads. Past it, one letter is a
#: small share of the name and the edit budget is the better judge.
_SHORT_GIVEN_NAME = 5

_VOWELS = frozenset("aeiouy")

#: Letter pairs that spell one sound, so a swap between them is a spelling of
#: one name (Mark / Marc, Erik / Eric, Carl / Karl), never a second name.
_SAME_SOUND = frozenset(
    frozenset(p) for p in ("ck", "kq", "cq", "sz", "iy", "vw")
)


def _one_consonant_apart(a: str, b: str) -> bool:
    """Two short given names that differ in one consonant at one place —
    Glyn / Gwyn, Ivan / Ivar, John / Joan — are two names, not two
    spellings of one (the Glyn / Gwyn ticket, 23 Nov 2026).

    Both share three of four letters, so the 0.75 similarity floor passed
    them as near partners and a debarment record for "Gwyn Jones" reached a
    director named "Glyn JONES". A swap between two vowels (Jane / Jana,
    Elena / Alena) or between two letters that spell one sound (Mark /
    Marc) is still a spelling and is not read here.
    """
    if a == b or len(a) != len(b) or len(a) > _SHORT_GIVEN_NAME:
        return False
    diffs = [(x, y) for x, y in zip(a, b) if x != y]
    if len(diffs) != 1:
        return False
    x, y = diffs[0]
    if x in _VOWELS and y in _VOWELS:
        return False
    return frozenset((x, y)) not in _SAME_SOUND


def _loosely_agrees(token: str, candidates: list[str]) -> bool:
    key = _father_key(token)
    distinct = {
        c for c in candidates
        if _one_consonant_apart(token, c)
        and not (len(key) >= 3 and key == _father_key(c))
    }
    candidates = [c for c in candidates if c not in distinct]
    if _person_token_agrees(token, candidates):
        return True
    for c in candidates:
        if len(token) >= 3 and len(c) >= 3 and (
            c.startswith(token) or token.startswith(c)
        ):
            return True  # Alex / Alexander
        if difflib.SequenceMatcher(None, token, c).ratio() >= _GIVEN_NAME_FLOOR:
            return True
        # Ukrainian and Russian spellings of one given name (Serhii / Sergei,
        # Kyrylo / Kirill) — the fold the patronymic gate uses.
        if len(key) >= 3 and key == _father_key(c):
            return True
    return False


def _name_tokens(name: str | None) -> list[str]:
    return [
        t for t in normalise_name(strip_person_prefixes(name)).split() if len(t) > 1
    ]


def person_names_conflict(ours: str | None, their_names: Iterable[str | None]) -> bool:
    """True when *ours* and every multi-part name the record carries each
    hold a name token the other side lacks — two different people who share
    the rest of their names.

    Names of fewer than two tokens (initials ignored) cannot conflict and are
    skipped; a record with no multi-part name keeps the match. One record
    name that does not conflict keeps it too.
    """
    mine = _name_tokens(ours)
    if len(mine) < 2:
        return False
    compared = False
    for name in their_names:
        theirs = _name_tokens(name)
        if len(theirs) < 2:
            continue
        compared = True
        only_mine = any(not _loosely_agrees(t, theirs) for t in mine)
        only_theirs = any(not _loosely_agrees(t, mine) for t in theirs)
        if not (only_mine and only_theirs):
            return False
    return compared

# ----------------------------------------------------------------------
# Family names (the Ahrens / Åhrén ticket, 23 Dec 2026)
# ----------------------------------------------------------------------
# DZ Bank's "Thomas Ahrens" and "Thomas Arendt" both matched Thomas Åhrén of
# the Sami Parliament, and BPCE's "Benoit Pellerin" matched Benoît Pellegrin,
# mayor of Terminiers, each time as a confirmed match because the birth year
# agreed. A shared birth year is weak evidence: it can confirm a name, never
# rescue a different one. A family name is the same name here only when it is
# equal after a fixed set of spelling folds (accents, umlauts written out,
# transliteration pairs). One letter more or less is a different family name.

#: Arabic names whose Latin spellings differ by vowels, which no letter fold
#: below can join without also joining Hansen and Hanson. Keyed on the folded
#: spelling (``_spelling_key``'s letter folds already applied).
_ARABIC_SPELLINGS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"^m[uo]h[ae]m[ae]d$"), "mohamed"),
    (re.compile(r"^a(?:h|ch)m[ae]d$"), "ahmed"),
    (re.compile(r"^h[uo]sein$"), "husein"),
    (re.compile(r"^[uo]mar$"), "omar"),
    (re.compile(r"^[uo][st]man$"), "osman"),
    (re.compile(r"^ius[ue]f$"), "iusuf"),
    (re.compile(r"^abd[ua]lah?$"), "abdulah"),
    (re.compile(r"^hal[ei]d$"), "haled"),
)

#: Letter folds applied in order to a normalised token. Each joins two
#: spellings of one sound; none adds or drops a consonant.
_SPELLING_FOLDS: tuple[tuple[re.Pattern[str], str], ...] = tuple(
    (re.compile(pattern), replacement)
    for pattern, replacement in (
        (r"ph", "f"),
        (r"tch", "ch"),
        (r"sch", "sh"),
        (r"kh", "h"),
        (r"gh", "g"),
        (r"th", "t"),             # Thorsen / Torsen
        (r"dzh|dj", "j"),
        (r"c(?=k)", ""),          # Becker / Beker
        (r"c(?!h)", "k"),         # Carlsen / Karlsen
        (r"q", "k"),
        (r"ks", "x"),             # Alekseev / Alexeev
        (r"w", "v"),
        (r"off$", "ov"),          # Romanoff / Romanov
        (r"eff$", "ev"),
        (r"tz|ts(?=[aeiouy])|z", "s"),  # Schultz / Schulz, Lopez / Lopes
        (r"[yj]", "i"),
        (r"ai", "ei"),            # Maier / Meier / Meyer
        (r"ou", "u"),
        (r"ae|aa", "a"),          # Åkesson / Aakesson
        (r"oe", "o"),             # Schröder / Schroeder
        (r"ue", "u"),             # Müller / Mueller
        (r"ie", "e"),             # Medvedyev / Medvedev
        (r"(.)\1+", r"\1"),       # Hoffmann / Hofmann
    )
)

#: Slavic family-name endings, after the folds above. Ukrainian Г is written
#: h or g (Hryhorenko / Grigorenko); only names of this shape fold the two.
_SLAVIC_FAMILY_NAME = re.compile(r"(?:enko|[oe]va?|ski|ska|ch?uk)$")

_APOSTROPHES = re.compile(r"['’‘`´ʼ]")


def _spelling_key(token: str) -> str:
    """One key for the known spellings of one name token."""
    m = _PATRONYMIC.match(token)
    if m:
        return "patronymic:" + _father_key(m.group(1))
    key = token
    for pattern, replacement in _SPELLING_FOLDS:
        key = pattern.sub(replacement, key)
    if _SLAVIC_FAMILY_NAME.search(key):
        key = re.sub(r"(?<!c)h", "g", key)
    for pattern, replacement in _ARABIC_SPELLINGS:
        if pattern.match(key):
            return replacement
    return key


def _spelling_tokens(name: str | None) -> list[str]:
    """Spelling keys of the name's tokens, initials left out. An apostrophe
    joins rather than splits, so O'Brien and Obrien are one token."""
    text = _APOSTROPHES.sub("", strip_person_prefixes(name))
    return [_spelling_key(t) for t in normalise_name(text).split() if len(t) > 1]


def _unmatched(mine: list[str], theirs: list[str]) -> tuple[list[str], list[str]]:
    """The tokens of each name with no equal in the other, each used once."""
    rest = list(theirs)
    only_mine: list[str] = []
    for token in mine:
        if token in rest:
            rest.remove(token)
        else:
            only_mine.append(token)
    # "Abdel Aziz" / "Abdelaziz", "van der Berg" / "Vanderberg".
    if only_mine and rest and "".join(only_mine) == "".join(rest):
        return [], []
    return only_mine, rest


def person_name_differs(
    ours: str | None,
    their_names: Iterable[str | None],
    *,
    given_names: Iterable[str | None] = (),
) -> bool:
    """True when no name the record carries is *ours* in another spelling, so
    a shared birth year or nationality does not make the two one person.

    Stricter than :func:`person_names_conflict`, which decides whether a match
    is dropped: this decides whether anything can confirm it. *their_names*
    starts with the record's caption. A pair of names is the same name when
    every token of one is in the other after the spelling folds (order,
    initials and a missing middle name do not count), or when all that differs
    is a given name close enough to be a spelling of ours (Mohammed /
    Muhammad, Alex / Alexander). *given_names* is the record's own list of its
    given names; without one, every token of the caption but the last is
    read as given. Anything else that differs is a family name.

    Names of one token are skipped, as in ``person_names_conflict``.
    """
    candidates = [n for n in their_names if n]
    mine = _spelling_tokens(ours)
    if len(mine) < 2:
        return False
    given = {t for g in given_names for t in _spelling_tokens(g)}
    # With no list of given names, a name written last on either side is read
    # as a family name.
    guessed = not given
    if guessed and candidates:
        caption = str(candidates[0])
        if "," in caption:
            given = set(_spelling_tokens(caption.split(",", 1)[1]))
        else:
            given = set(_spelling_tokens(caption)[:-1])
    compared = False
    for name in candidates:
        theirs = _spelling_tokens(name)
        if len(theirs) < 2:
            continue
        compared = True
        only_mine, only_theirs = _unmatched(mine, theirs)
        if not only_mine or not only_theirs:
            return False
        if guessed and "," not in str(ours) and mine[-1] in only_mine:
            continue
        if all(t in given for t in only_theirs) and not person_names_conflict(ours, [name]):
            return False
    return compared


def _initials_conflict(a: str | None, b: str | None) -> bool:
    """Michael R. Gordon and Michael E. Gordon (or Michael Edward Gordon):
    an initial that no unmatched token or initial of the other starts with."""

    def parts(name: str | None) -> tuple[list[str], list[str]]:
        tokens = normalise_name(strip_person_prefixes(name)).split()
        return [t for t in tokens if len(t) == 1], [t for t in tokens if len(t) > 1]

    ia, ta = parts(a)
    ib, tb = parts(b)
    extra_a = ia + [t for t in ta if t not in tb]
    extra_b = ib + [t for t in tb if t not in ta]
    if not (ia or ib) or not extra_a or not extra_b:
        return False
    return not {t[0] for t in extra_a} & {t[0] for t in extra_b}


def are_different_people(a: str | None, b: str | None) -> bool:
    """Do two names in one company's records clearly name two people?

    Deliberately slow to say so: one director is often spelt two ways by two
    sources, and those are one person. Only a clear conflict counts."""
    return (
        person_names_conflict(a, [b])
        or patronymics_conflict(a, [b])
        or _initials_conflict(a, b)
    )


def same_name_as_written(a: str | None, b: str | None) -> bool:
    """Whether two names read the same apart from case, order, punctuation
    and honorifics. Accents count: a reader sees "Åhrén" and "Ahren" as two
    spellings, and a sentence that compares them should print both."""

    def key(name: str | None) -> list[str]:
        text = _PUNCT_TO_SPACE.sub(" ", strip_person_prefixes(name).casefold())
        return sorted(unicodedata.normalize("NFC", text).split())

    return key(a) == key(b)


def despace(comparable: str) -> str:
    """Space-stripped variant of an already-comparable form, used as a
    secondary merge key so tokenisation artefacts still collide
    ("ørsted … a/s" → "…a s" vs "… AS" → "…as" ⇒ both "…as")."""
    return comparable.replace(" ", "")


# --- Phase D: the shared name-similarity scorer -----------------------------

#: The name-match gate — similarity at or above which two names are treated as
#: the same party. ONE value product-wide: related-party screening
#: (``cross_check``, ``openaleph_check``), BackgroundCheck's strong match
#: (``routers/person_check``), the watchlist's OpenSanctions tier and the
#: register adapters' name checks all import it from here. Never restate the
#: number elsewhere — ``tests/test_name_match_threshold.py`` fails on a 0.88
#: literal in any other module (issue #302). ICIJ's ``_MIN_NAME_SIM`` (0.87)
#: is tuned separately and is not this concept.
NAME_MATCH_THRESHOLD = 0.88


def name_similarity(a: str | None, b: str | None) -> float:
    """Similarity in [0.0, 1.0] between two raw names — THE scorer behind
    RELATED_PEP / RELATED_SANCTIONED and BackgroundCheck person screening
    (threshold 0.88, one concept product-wide).

    Composition (max of):

    * ``difflib.SequenceMatcher`` on the shared comparable forms — the
      historical scorer, unchanged, so every pair that matched before still
      matches with at least its old score;
    * the same ratio on TOKEN-SORTED forms — name-order invariance
      ("Doe, John" ↔ "John Doe", NZ Companies Office "LastName First"),
      deterministic in every environment;
    * rigour's ``levenshtein_similarity`` when installed (edit-budgeted:
      ≤4 edits and ≤20% of length — strict, so it only ever adds
      near-typo matches like "Jóhn Smíth" spelled slightly differently).

    Scores can only rise relative to the old scorer — a deliberate
    recall-first choice for a "possibly related, human reviews it" surface;
    scripts/eval_name_matching.py quantifies the movement on the demo corpus.
    """
    na, nb = normalise_name(a or ""), normalise_name(b or "")
    if not na or not nb:
        return 0.0
    if na == nb:
        return 1.0
    score = difflib.SequenceMatcher(a=na, b=nb).ratio()
    sa, sb = " ".join(sorted(na.split())), " ".join(sorted(nb.split()))
    if (sa, sb) != (na, nb):
        score = max(score, difflib.SequenceMatcher(a=sa, b=sb).ratio())
    if _HAS_RIGOUR_NAMES:
        score = max(score, _rigour_lev_sim(na, nb))
    return score


# Unicode blocks whose scripts write names without spaces — a "single token"
# guard calibrated for space-separated scripts must not apply to them.
# SWITCH POINT (cashed 2026-08-01): with rigour 2.x installed this is
# ``rigour.text.scripts.is_dense_script`` (Unicode script properties, so it
# also covers blocks the ranges below miss); the ranges remain as the
# extra-less fallback, extended with the blocks whose omission the switch
# exposed — most importantly conjoining Jamo: ``normalise_name`` NFKD-
# decomposes Hangul syllables to Jamo, so the old syllables-only ranges made
# ``is_matchable_name`` silently reject every normalised Korean name.
_DENSE_RANGES = (
    (0x1100, 0x11FF),   # Hangul Jamo (NFKD output of Hangul syllables)
    (0x3040, 0x30FF),   # Hiragana + Katakana
    (0x3130, 0x318F),   # Hangul Compatibility Jamo
    (0x3400, 0x4DBF),   # CJK Extension A
    (0x4E00, 0x9FFF),   # CJK Unified Ideographs
    (0xA960, 0xA97F),   # Hangul Jamo Extended-A
    (0xAC00, 0xD7AF),   # Hangul syllables
    (0xD7B0, 0xD7FF),   # Hangul Jamo Extended-B
    (0xF900, 0xFAFF),   # CJK Compatibility Ideographs
    (0xFF65, 0xFF9F),   # Halfwidth Katakana
    (0x20000, 0x2FA1F),  # CJK Extensions B–F + Compatibility Supplement
    (0x30000, 0x3134F),  # CJK Extension G
)



def register_names_agree(
    a: str | None, b: str | None, *, threshold: float = NAME_MATCH_THRESHOLD
) -> bool:
    """Does a register's company name agree with the name the lookup holds?

    The one name gate the register adapters share (``acra_singapore``,
    ``cr_hongkong``, ``ct_sots``, ``dlcp_dc``, ``ny_dos``, ``sunbiz_florida``,
    ``pa_dos``, ``rues_colombia`` and ``opencorporates`` each kept a copy until the codebase review
    of 20 Nov 2026; ``registro_sociedades_argentina`` joined it after the
    audit of 7 Dec 2026, its own legal-form words set aside first). Agreement is any of: the same comparable form (legal-form
    words set aside), the same form with spaces removed, distinctive tokens
    agreeing, or ``name_similarity`` at or above ``threshold``. An empty
    name on either side does not agree; each adapter decides beforehand
    what a missing name means for it.
    """
    if not a or not b:
        return False
    ca, cb = org_comparable_name(a), org_comparable_name(b)
    if ca and ca == cb:
        return True
    if ca and despace(ca) == despace(cb):
        return True
    if distinctive_token_agreement(a, b):
        return True
    return name_similarity(a, b) >= threshold

def has_dense_script(text: str) -> bool:
    """True when the text contains characters from a script that does not
    separate name parts with spaces (CJK, kana, Hangul).

    rigour 2.x path and range fallback agree on every case pinned in
    tests/test_names.py; the rigour path additionally covers any block the
    ranges above still miss, since it asks Unicode script properties.
    """
    if not text:
        return False
    if _HAS_RIGOUR_NAMES:
        return _rigour_is_dense(text)
    return any(
        lo <= ord(ch) <= hi for ch in text for lo, hi in _DENSE_RANGES
    )


# --- Phase E: transliterated alternates + language codes --------------------

def transliterate_display(text: str | None) -> str | None:
    """A case-preserving Latin form of a Cyrillic/Greek (or, with rigour 2.x
    installed, Armenian/Georgian) name, or ``None`` when the text contains
    nothing transliterable (nothing worth adding).

    Unlike the lowercase comparable forms above this is emitted into BODS
    output (entity ``alternateNames`` strings, person ``names`` entries with
    ``type: transliteration``), so casing is preserved character-wise:
    ``Газпром`` → ``Gazprom``, ``ЛУКОЙЛ`` → ``LUKOIL``. Cyrillic/Greek use
    the same deterministic tables as the comparable pipeline — no ICU
    dependence; Armenian/Georgian use rigour's Rust-cored ``maybe_ascii``
    (``Ամերիաբանկ`` → ``Ameriabank``), which also preserves case and is
    absent-without-the-extra by design (same hybrid rationale as
    ``_RIGOUR_TRANSLIT_RUNS``; Hangul stays excluded).
    """
    if not text:
        return None
    if not any(ch.casefold() in _SCRIPT_FOLDS for ch in text):
        rigoured = _rigour_translit_runs(text)
        return rigoured if rigoured != text else None
    out: list[str] = []
    for ch in text:
        low = ch.casefold()
        mapped = _SCRIPT_FOLDS.get(low)
        if mapped is None and low not in _SCRIPT_FOLDS:
            # Accented Greek/Cyrillic (ά, ё́…) arrive precomposed — map the
            # decomposed base letter and drop the accent; anything genuinely
            # non-Greek/Cyrillic (Latin é, CJK…) passes through unchanged.
            base = unicodedata.normalize("NFD", low)[:1]
            if base in _SCRIPT_FOLDS:
                mapped = _SCRIPT_FOLDS[base]
        if mapped is None:
            out.append(ch)
        elif ch != low:  # source char was uppercase
            out.append(mapped[:1].upper() + mapped[1:])
        else:
            out.append(mapped)
    # Mixed-script edge: any Armenian/Georgian runs alongside the
    # Cyrillic/Greek still get their rigour pass.
    return _rigour_translit_runs("".join(out))


def normalise_language_code(code: str | None) -> str | None:
    """Normalise a language identifier to an ISO 639-2/3 alpha-3 code.

    Prefers rigour's ``iso_639_alpha3`` (accepts 2/3-letter codes, some
    names, BCP-47 tags like ``zh-Hans``); falls back to pycountry — a hard
    dependency already — for base installs. ``None`` when unrecognised.
    """
    if not code or not str(code).strip():
        return None
    raw = str(code).strip()
    try:  # pragma: no cover - exercised via the ftm extra in CI/prod
        from rigour.langs import iso_639_alpha3

        # SWITCH POINT (cashed 2026-08-01): rigour 2.x parses BCP-47 tags
        # natively (``zh-Hans`` → ``zho``), so the 0.x-era primary-subtag
        # retry is dead code and gone. The pycountry fallback below still
        # does its own subtag split for base installs.
        resolved = iso_639_alpha3(raw)
        if resolved:
            return resolved
    except ImportError:  # pragma: no cover - base install
        pass
    import pycountry

    key = raw.lower().split("-")[0].split("_")[0]
    try:
        lang = (
            pycountry.languages.get(alpha_2=key)
            or pycountry.languages.get(alpha_3=key)
        )
    except LookupError:
        return None
    return getattr(lang, "alpha_3", None) if lang else None


def best_ftm_name(target_name: str, item: dict) -> tuple[str, float]:
    """Best ``(name, similarity)`` of ``target_name`` against an FtM record's
    names group (``FTM_NAME_PROPS``) and its caption.

    A record's caption is one of its names, chosen for display. Scoring a
    party against the caption alone missed OpenSanctions' Rosneftegaz record
    (caption "Rosneftegaz") for the party its own data names "Rosneftegaz
    JSC" — 0.846, under the gate — while the record lists "Rosneftegaz JSC"
    among its names (the Rosneftegaz ticket, 10 Nov 2026). A name good enough
    to file on the record is a name good enough to score against. ``weakAlias``
    stays out (``FTM_NAME_PROPS_EXCLUDED``). Ties keep the caption, so a hit
    whose caption already scores best reports the same name as before.
    """
    props = item.get("properties") or {}
    candidates: list[str] = []
    caption = item.get("caption")
    if caption:
        candidates.append(str(caption))
    for prop in FTM_NAME_PROPS:
        values = props.get(prop) or []
        if isinstance(values, str):
            values = [values]
        candidates.extend(str(v) for v in values if v)
    best_name, best_score = "", 0.0
    for cand in candidates:
        s = name_similarity(target_name, cand)
        if s > best_score:
            best_name, best_score = cand, s
    return best_name, best_score
