"""Phase B of the rigour adoption plan: the shared name normaliser.

Two contracts are pinned here:

1. **Latin-script names normalise exactly as before** — the deleted
   ``cross_check``/``icij_check`` normaliser is re-implemented below as a
   reference, and every name in the committed demo corpus must produce the
   same output unless it contains a character the shared module newly folds
   (extended Latin non-decomposables, Cyrillic, Greek). Match scores and
   thresholds therefore do not move for the corpus that exists today.

2. **The new fold layers behave as designed** — Cyrillic/Greek names gain a
   Latin comparable form, ``reconcile``/``openaleph``/``nz_associations``
   gain the diacritic handling their local normalisers lacked, and Greek
   homoglyph identifiers (Cyprus ``ΗΕ``) canonicalise to the Latin key.
"""

from __future__ import annotations

import difflib
import json
import pathlib
import re
import unicodedata

import pytest

from opencheck import names
from opencheck.matching import canonical_identifier, is_matchable_name

# --- Reference: the deleted cross_check/icij_check normaliser --------------

_OLD_FOLDS = {
    "ł": "l", "Ł": "L",
    "ø": "o", "Ø": "O",
    "æ": "ae", "Æ": "Ae",
    "œ": "oe", "Œ": "Oe",
    "ð": "d", "Ð": "D",
    "þ": "th", "Þ": "Th",
    "ß": "ss",
}


def _old_normalise(name: str) -> str:
    if not name:
        return ""
    folded = "".join(_OLD_FOLDS.get(c, c) for c in name)
    decomposed = unicodedata.normalize("NFKD", folded)
    ascii_only = "".join(c for c in decomposed if not unicodedata.combining(c))
    cleaned = re.sub(r"[^\w\s]", " ", ascii_only.lower())
    return re.sub(r"\s+", " ", cleaned).strip()


def _newly_folded(name: str) -> bool:
    """True when the name contains a character the shared module folds and
    the old normaliser did not (extended Latin, Cyrillic, Greek, or a
    casefold-only expansion)."""
    lowered = name.casefold()
    extended = set(names._LATIN_FOLDS) - {k.casefold() for k in _OLD_FOLDS}
    if any(ch in names._SCRIPT_FOLDS for ch in lowered):
        return True
    if any(ch in extended for ch in lowered):
        return True
    # casefold vs lower differ (e.g. dotted İ)
    return lowered != name.lower()


# --- Contract 1: corpus parity ---------------------------------------------


def test_demo_corpus_latin_names_unchanged():
    demo = pathlib.Path(__file__).resolve().parents[2] / "data" / "demo"
    checked = 0
    changed: list[tuple[str, str, str]] = []
    for path in sorted(demo.glob("*.jsonl")):
        for line in path.read_text().splitlines():
            if not line.strip():
                continue
            stmt = json.loads(line)
            rd = stmt.get("recordDetails") or {}
            raws = [
                (block.get("fullName") or "").strip()
                for block in rd.get("names") or []
            ]
            raws += [str(n).strip() for n in rd.get("alternateNames") or []]
            for raw in raws:
                if not raw:
                    continue
                checked += 1
                old, new = _old_normalise(raw), names.normalise_name(raw)
                if old != new:
                    changed.append((raw, old, new))
    assert checked > 30, "demo corpus should contain a real number of names"
    unexplained = [c for c in changed if not _newly_folded(c[0])]
    assert not unexplained, f"unexplained normaliser drift: {unexplained[:5]}"


def test_latin_names_identical_to_old_normaliser():
    for name in [
        "Ørsted Wind Power A/S",
        "HORNSEA 1 LIMITED",
        "Unilever PLC",
        "Anne-Marie O'Brien",
        "Müller & Söhne GmbH",
        "Łukasz Kowalski",
        "Kraków Development S.A.",
        "ÆGIR INSURANCE",
    ]:
        assert names.normalise_name(name) == _old_normalise(name), name


# --- Contract 2: the new fold layers ---------------------------------------


def test_cyrillic_names_gain_latin_comparable_form():
    assert names.normalise_name("Газпром") == "gazprom"
    assert names.normalise_name("ЛУКОЙЛ") == "lukoil"
    assert names.normalise_name("ООО Газпром Экспорт") == "ooo gazprom eksport"
    # native vs transliterated forms of the same name now score high
    a = names.normalise_name("Газпром Экспорт")
    b = names.normalise_name("Gazprom Export")
    assert difflib.SequenceMatcher(a=a, b=b).ratio() > 0.85


def test_greek_names_gain_latin_comparable_form():
    assert names.normalise_name("Ελλάς") == "ellas"
    assert names.normalise_name("ΑΛΦΑ ΤΡΑΠΕΖΑ") == "alfa trapeza"


def test_cjk_passes_through_unchanged():
    # Lossy CJK romanisation would manufacture noise — deliberately untouched.
    assert names.normalise_name("株式会社日立製作所") == "株式会社日立製作所"


# --- Switch point cashed 2026-08-01: rigour 2.x maybe_ascii (hybrid) --------


@pytest.mark.skipif(
    not names._HAS_RIGOUR_NAMES, reason="rigour not installed (ftm extra)"
)
def test_armenian_georgian_gain_latin_comparable_form():
    # rigour 2.x maybe_ascii covers the scripts the curated tables never did.
    assert names.normalise_name("Ամերիաբանկ") == "ameriabank"
    assert names.normalise_name("ԱՄԵՐԻԱԲԱՆԿ") == "ameriabank"
    assert names.normalise_name("թիվի կոմպանի") == names.normalise_name(
        "Թիվի Կոմպանի"
    )
    # rigour 2.6 reads Georgian ი as a vowel of the word ("banki"); 2.3.1
    # split it off ("bank i").
    assert names.normalise_name("თიბისი ბანკი") == "tibisi banki"
    # Native and published-Latin forms of the same bank now collide.
    assert names.name_similarity("Ամերիաբանկ", "Ameriabank") == 1.0


def test_armenian_georgian_pass_through_without_rigour(monkeypatch):
    # Base install (no ftm extra): accepted degradation — pass-through,
    # exactly the pre-switch behaviour. Pinned so the parity question stays
    # "acceptable degradation", never silent drift.
    monkeypatch.setattr(names, "_HAS_RIGOUR_NAMES", False)
    assert names.normalise_name("Ամերիաբանկ") == "ամերիաբանկ"
    assert names.transliterate_display("Ամերիաբանկ") is None


def test_cyrillic_greek_stay_on_curated_tables():
    # Product decision 2026-08-01: Cyrillic/Greek remain table-driven in BOTH
    # paths. rigour's ISO-9-flavoured scheme diverges from the
    # OpenSanctions-published Latin forms the tables target — a full
    # maybe_ascii replacement would score ЛУКОЙЛ ↔ Lukoil at 0.83 (< 0.88).
    assert names.normalise_name("ЛУКОЙЛ") == "lukoil"  # not "lukojl"
    assert names.normalise_name("Чехов") == "chekhov"  # not "cehov"
    assert names.normalise_name("Ельцин") == "eltsin"  # not "el cin"


@pytest.mark.skipif(
    not names._HAS_RIGOUR_NAMES, reason="rigour not installed (ftm extra)"
)
def test_rigour_translit_scheme_still_diverges():
    # Canary for the hybrid decision: if rigour ever switches its Cyrillic
    # scheme to BGN/PCGN-style output, this fails — revisit whether the
    # tables can retire. rigour 2.6.2 (17 Nov 2026) now gives LUKOIL and
    # Eltsin, but still Chehov and Hrushchyov where the tables give
    # Chekhov and Khrushchev, so the tables stay.
    from rigour.text.translit import maybe_ascii

    assert maybe_ascii("Чехов") != "Chekhov"


@pytest.mark.skipif(
    not names._HAS_RIGOUR_NAMES, reason="rigour not installed (ftm extra)"
)
def test_rigour_org_type_gaps_still_hold():
    # Switch points re-verified and KEPT 2026-08-01 (rigour 2.3.1). Canaries:
    # when a future rigour closes either gap, the failing assertion is the
    # signal to cash in the corresponding simplification.
    from rigour.names import replace_org_types_compare

    # Gap 1 — bare "COMPANY"/"CO" untouched, so sec_edgar keeps its local
    # trailing-token strip (delete it when this fails).
    assert (
        replace_org_types_compare("the walt disney company", generic=True)
        == "the walt disney company"
    )
    assert (
        replace_org_types_compare("walt disney co", generic=True)
        == "walt disney co"
    )
    # Gap 2 — "A/S" not aliased (bare "AS" is), so reconcile's despaced key
    # keeps using the PLAIN normalised form (simplify when this fails).
    assert (
        replace_org_types_compare("ørsted a/s", generic=True) == "ørsted a/s"
    )
    assert replace_org_types_compare("orsted as", generic=True) != "orsted as"


def test_hangul_stays_dense_not_romanised():
    # Deliberately excluded from the rigour pass: RR romanisation
    # (김정은 → gimjeong-eun) mismatches the published Latin form
    # (Kim Jong-un) and would re-break the dense-script matchability guard.
    # (NFKD decomposes Hangul syllables to conjoining Jamo — same glyphs,
    # different codepoints — which is pre-existing normalise_name behaviour.)
    assert names.normalise_name("김정은") == unicodedata.normalize(
        "NFKD", "김정은"
    )
    assert is_matchable_name("김정은")


def test_extended_latin_folds():
    assert names.normalise_name("Đorđe Straße") == "dorde strasse"
    assert names.normalise_name("İstanbul Holding") == "istanbul holding"


def test_empty_and_none():
    assert names.normalise_name(None) == ""
    assert names.normalise_name("") == ""
    assert names.normalise_name("  ") == ""


# --- Delegation: all five call sites share this normaliser ------------------


def test_all_call_sites_delegate():
    from opencheck import cross_check, icij_check, nz_associations, reconcile
    from opencheck.sources import openaleph

    probe = "Łukasz Ørsted-Экспорт"
    expected = names.normalise_name(probe)
    assert cross_check._normalise(probe) == expected
    assert icij_check._normalise(probe) == expected
    assert reconcile._normalise_name(probe) == expected
    assert openaleph._normalise_name(probe) == expected
    assert nz_associations._norm_name(probe) == expected


def test_fold_tables_deleted():
    import opencheck.cross_check as cc
    import opencheck.icij_check as ic

    assert not hasattr(cc, "_NON_DECOMPOSABLE_FOLDS")
    assert not hasattr(ic, "_NON_DECOMPOSABLE_FOLDS")


# --- Homoglyph identifiers --------------------------------------------------


def test_homoglyph_fold_for_identifiers():
    assert names.fold_homoglyphs("ΗΕ 489243") == "HE 489243"  # Greek Eta/Epsilon
    assert names.fold_homoglyphs("АВ123") == "AB123"  # Cyrillic А/В
    assert names.fold_homoglyphs("HE 489243") == "HE 489243"  # Latin unchanged


def test_canonical_identifier_folds_cyprus_greek_numbers():
    # Greek-script and Latin-script forms of the same Cyprus HE number must
    # produce the same canonical key (previously: fallback stripped the Greek
    # letters entirely; the rigour path produced a different key).
    greek = canonical_identifier("ΗΕ 489243")
    latin = canonical_identifier("HE 489243")
    assert greek is not None
    assert greek == latin


def test_canonical_identifier_latin_behaviour_unchanged():
    assert canonical_identifier("GB-12 345 678") == "GB12345678"
    assert canonical_identifier("short", min_len=7) is None


# --- Phase C: org-type-aware merge keys -------------------------------------


from opencheck.reconcile import possibly_same_entities  # noqa: E402


def _ent(sid: str, name: str, jur: str = "DK", founding: str | None = None):
    rd = {"name": name, "jurisdiction": {"code": jur}}
    if founding:
        rd["foundingDate"] = founding
    return {
        "recordType": "entity",
        "statementId": sid,
        "recordDetails": rd,
        "source": {"description": f"src-{sid}"},
    }


@pytest.mark.skipif(
    not names._HAS_RIGOUR_NAMES, reason="rigour not installed (ftm extra)"
)
def test_org_comparable_name_equivalences():
    assert names.org_comparable_name("Unilever Public Limited Company") == (
        names.org_comparable_name("Unilever PLC")
    )
    assert names.org_comparable_name("Tesco Stores Limited") == (
        names.org_comparable_name("TESCO STORES LTD")
    )
    # cross-language generic class: Russian ооо ≡ German GmbH ≡ Ltd
    assert names.org_comparable_name("Acme GmbH") == names.org_comparable_name(
        "Acme Limited"
    )


def test_despace():
    assert names.despace("orsted wind power a s") == "orstedwindpoweras"
    assert names.despace("") == ""


@pytest.mark.skipif(
    not names._HAS_RIGOUR_NAMES, reason="rigour not installed (ftm extra)"
)
def test_org_name_residue_empty_for_boilerplate_only_names():
    """A name that is nothing but legal-form tokens must erode to empty —
    that emptiness is the Phase 119 match guard. Contrast
    org_comparable_name, which REPLACES the form with a class token ("llc")
    and so leaves these names non-empty."""
    for boilerplate in (
        "Общество с ограниченной ответственностью",  # the production case
        "Limited Liability Company",
        "OOO",
        "GmbH",
    ):
        assert names.org_name_residue(boilerplate) == "", boilerplate
        assert names.org_comparable_name(boilerplate) != ""  # the contrast


@pytest.mark.skipif(
    not names._HAS_RIGOUR_NAMES, reason="rigour not installed (ftm extra)"
)
def test_org_name_residue_keeps_the_distinctive_part():
    # The fold pipeline transliterates the Cyrillic residue.
    assert names.org_name_residue('Общество с ограниченной ответственностью "РН-Капитал"') == "rn kapital"
    assert names.org_name_residue("OJSC RN HOLDING") == "rn holding"
    assert names.org_name_residue("Rosneft Finance S.A.") == "rosneft finance"


def test_org_name_residue_person_names_pass_through():
    """Person names carry no legal forms — the residue is the whole name,
    so a guard built on emptiness can never misfire on people."""
    assert names.org_name_residue("Igor Sechin") == "igor sechin"
    assert names.org_name_residue("") == ""
    assert names.org_name_residue(None) == ""


@pytest.mark.skipif(
    not names._HAS_RIGOUR_NAMES, reason="rigour not installed (ftm extra)"
)
def test_distinctive_token_agreement_kills_the_six_collisions():
    """The false positives no threshold could kill (the Phase 120 ticket's
    table): generic tokens match, distinctive token differs. Each pair
    scores 0.86–0.94 on whole-string similarity — the gate is what
    separates them from true matches."""
    for a, b in (
        ("HORNSEA 1 LIMITED", "HORNSEA LIMITED"),
        ("ENERGEN BIOGAS LIMITED", "BIOGAS ENERGY LIMITED"),
        ("Maersk Denizcilik Anonim Sirketi", "MARINSA Denizcilik Anonim Sirketi"),
        ("CASTROL Holdings International Ltd", "COSCO International Holdings Ltd"),
        ("BIFFA Holdco Limited", "Barb Holdco Limited"),
        ("CARE UK Holdings Limited", "ALU. Care Holdings Limited"),
        # Found by the corpus re-measurement — same shapes, new instances,
        # both ABOVE the old 0.93 threshold:
        ("WIGMORE 1 LIMITED", "WIGMORE LIMITED"),
        ("PRACTICE PLUS GROUP HOLDINGS LIMITED", "PRACTICE PLAN GROUP (HOLDINGS) LIMITED"),
        # A one-edit acronym is a different acronym, not a typo:
        ("UNILEVER U.K. HOLDINGS LIMITED", "UNILEVER S.K. HOLDINGS LIMITED"),
    ):
        assert not names.distinctive_token_agreement(a, b), (a, b)


@pytest.mark.skipif(
    not names._HAS_RIGOUR_NAMES, reason="rigour not installed (ftm extra)"
)
def test_distinctive_token_agreement_passes_true_matches():
    for a, b in (
        ("BIFFA CORPORATE HOLDINGS LIMITED", "BIFFA CORPORATE HOLDINGS LTD"),
        # The LVMH recovery: subset agreement on the distinctive residue.
        ("MOET HENNESSY INTERNATIONAL", "HENNESSY INTERNATIONAL LIMITED"),
        ("GLENCORE PLC", "Glencore plc"),
        ("GLENCORE GROUP FUNDING AG", "Glencore Group Funding Ltd."),
        # Acronym torn by legal-form stripping ("S.C." inside "B.S.C.") —
        # runs of single letters join, an isolated leftover letter drops:
        ("Gulf International Bank B.S.C", "Gulf International Bank B.S.C."),
        ("DAILY MAIL AND GENERAL TRUST P L C", "Daily Mail and General Trust plc"),
        # Typo tolerance: one edit in a token of ≥4 characters.
        ("Gazprom Export LLC", "GAZPRM EXPORT"),
    ):
        assert names.distinctive_token_agreement(a, b), (a, b)


@pytest.mark.skipif(
    not names._HAS_RIGOUR_NAMES, reason="rigour not installed (ftm extra)"
)
def test_distinctive_token_agreement_empty_residue_never_agrees():
    """Nothing distinctive on either side means nothing to agree ON —
    "no match", never "perfect match" (the ticket's PJLS question)."""
    assert not names.distinctive_token_agreement(
        "PJLS HOLDINGS LIMITED", "HOLDINGS LIMITED"
    )
    assert not names.distinctive_token_agreement(
        "HOLDINGS LIMITED", "HOLDINGS LIMITED"
    )
    assert not names.distinctive_token_agreement("", "ACME LTD")


def test_has_org_form_tokens_separates_orgs_from_people():
    if names._HAS_RIGOUR_NAMES:
        assert names.has_org_form_tokens("CSC CORPORATE SERVICES (UK) LIMITED")
        assert names.has_org_form_tokens("Acme GmbH")
    assert not names.has_org_form_tokens("NICHOLAS PAUL RATCLIFFE")
    assert not names.has_org_form_tokens("")
    assert not names.has_org_form_tokens(None)


def test_possibly_same_merges_org_type_variants():
    if not names._HAS_RIGOUR_NAMES:
        pytest.skip("rigour not installed (ftm extra)")
    pairs = possibly_same_entities(
        [_ent("s1", "Tesco Stores Limited", "GB"), _ent("s2", "TESCO STORES LTD", "GB")]
    )
    assert len(pairs) == 1
    assert {pairs[0].a, pairs[0].b} == {"s1", "s2"}


def test_possibly_same_merges_danish_as_variants():
    # A/S vs AS collide via the despaced plain-form key — no rigour needed.
    pairs = possibly_same_entities(
        [_ent("s1", "Ørsted Wind Power A/S"), _ent("s2", "ORSTED WIND POWER AS")]
    )
    assert len(pairs) == 1


def test_possibly_same_still_requires_jurisdiction_match():
    pairs = possibly_same_entities(
        [_ent("s1", "Tesco Stores Limited", "GB"), _ent("s2", "Tesco Stores Limited", "IE")]
    )
    assert pairs == []


def test_possibly_same_exact_name_pairs_unchanged():
    pairs = possibly_same_entities(
        [_ent("s1", "Acme Widgets", "GB"), _ent("s2", "Acme Widgets", "GB")]
    )
    assert len(pairs) == 1


# --- Phase D: shared scorer + dense-script matchability ---------------------




def test_name_similarity_order_invariant():
    assert names.name_similarity("Doe, John", "John Doe") >= 0.99
    # NZ Companies Office order: "LastName First Middle"
    assert names.name_similarity("SMITH John Andrew", "John Andrew Smith") >= 0.99


def test_name_similarity_never_below_old_scorer():
    import difflib as _d

    cases = [
        ("Vladimir Putin", "Vladimir Putln"),
        ("Gazprom Export", "Газпром Экспорт"),
        ("Jane O'Brien", "Jane OBrien"),
        ("Acme Widgets Ltd", "Acme Widgets Limited"),
    ]
    for a, b in cases:
        na, nb = names.normalise_name(a), names.normalise_name(b)
        old = 1.0 if na == nb else _d.SequenceMatcher(a=na, b=nb).ratio()
        assert names.name_similarity(a, b) >= old, (a, b)


@pytest.mark.skipif(
    not names._HAS_RIGOUR_NAMES, reason="rigour not installed (ftm extra)"
)
def test_name_similarity_rigour_typo_component():
    # Edit-budgeted Levenshtein: one substitution in a long name scores high.
    assert names.name_similarity("Konstantin Ernstov", "Konstantin Ernstev") >= 0.88


def test_name_similarity_distinct_names_stay_low():
    assert names.name_similarity("HORNSEA 1 LIMITED", "Unilever PLC") < 0.5
    assert names.name_similarity("", "anything") == 0.0


def test_has_dense_script():
    assert names.has_dense_script("田中太郎")
    assert names.has_dense_script("株式会社日立")
    assert names.has_dense_script("김민준")
    assert not names.has_dense_script("John Smith")
    assert not names.has_dense_script("Газпром")


# Cases both the rigour 2.x path and the range fallback must agree on —
# including the blocks the pre-switch ranges missed (Jamo, halfwidth
# katakana, CJK Extension B).
_DENSE_AGREEMENT_CASES = [
    ("田中太郎", True),
    ("김민준", True),
    (unicodedata.normalize("NFKD", "김정은"), True),  # conjoining Jamo
    ("ㄱㄴ", True),          # compatibility Jamo
    ("ｷﾑｼﾞｮﾝｳﾝ", True),      # halfwidth katakana
    ("\U00020000", True),   # CJK Extension B
    ("John Smith", False),
    ("Газпром", False),
    ("ไทยยูเนี่ยน", False),   # Thai: spaceless but not in DENSE_SCRIPTS either
    ("", False),
]


def test_has_dense_script_switch_point_agreement(monkeypatch):
    # Switch point cashed 2026-08-01: rigour's is_dense_script and the
    # extra-less range fallback must give the same answer on every pinned
    # case, so "identical output everywhere" holds for the corpus we care
    # about and the fallback question stays acceptable degradation.
    for text, expected in _DENSE_AGREEMENT_CASES:
        assert names.has_dense_script(text) is expected, (text, "current path")
    monkeypatch.setattr(names, "_HAS_RIGOUR_NAMES", False)
    for text, expected in _DENSE_AGREEMENT_CASES:
        assert names.has_dense_script(text) is expected, (text, "fallback")


def test_normalised_korean_names_are_matchable():
    # The latent bug the switch exposed: normalise_name NFKD-decomposes
    # Hangul syllables to conjoining Jamo, which the old syllables-only
    # ranges did not recognise — so every normalised Korean name silently
    # failed is_matchable_name. Both paths now get this right.
    assert is_matchable_name(names.normalise_name("김정은"))


def test_is_matchable_name_dense_script_fix():
    # Previously blocked: CJK names have no internal spaces.
    assert is_matchable_name("田中太郎")
    assert is_matchable_name("김민준")
    # Still blocked: single Latin/Cyrillic tokens are too generic.
    assert not is_matchable_name("Ivanov")
    assert not is_matchable_name("fernandez")
    # Unchanged: multi-token names match, empty doesn't.
    assert is_matchable_name("john smith")
    assert not is_matchable_name("")
    assert not is_matchable_name(None)
    # A single dense character is still too generic.
    assert not is_matchable_name("金")


# --- Phase E: transliterated alternates + language codes --------------------

from opencheck.bods.mapper import make_entity_statement, make_person_statement  # noqa: E402
from opencheck.sources.wikidata import _summarise_bindings  # noqa: E402


def test_transliterate_display():
    assert names.transliterate_display("Газпром") == "Gazprom"
    assert names.transliterate_display("ЛУКОЙЛ") == "LUKOIL"
    assert names.transliterate_display("ΑΛΦΑ Τράπεζα") == "ALFA Trapeza"
    # No Cyrillic/Greek → nothing to add
    assert names.transliterate_display("Plain Latin Ltd") is None
    assert names.transliterate_display("Café Sté") is None
    assert names.transliterate_display("") is None
    assert names.transliterate_display(None) is None


@pytest.mark.skipif(
    not names._HAS_RIGOUR_NAMES, reason="rigour not installed (ftm extra)"
)
def test_transliterate_display_armenian_georgian():
    # Switch point cashed 2026-08-01: rigour's maybe_ascii preserves case,
    # so Armenian/Georgian names gain display alternates too.
    assert names.transliterate_display("Ամերիաբանկ") == "Ameriabank"
    # Mixed script: Cyrillic via the tables, Armenian via rigour, one pass.
    assert names.transliterate_display("Банк Ամերիաբանկ") == "Bank Ameriabank"
    # Hangul: still nothing worth adding (excluded from the rigour pass).
    assert names.transliterate_display("김정은") is None


def test_normalise_language_code():
    assert names.normalise_language_code("en") == "eng"
    assert names.normalise_language_code("el") == "ell"
    assert names.normalise_language_code("zh-Hans") == "zho"
    assert names.normalise_language_code("zh_Hant") == "zho"
    assert names.normalise_language_code("pt-BR") == "por"
    assert names.normalise_language_code("xx") is None
    assert names.normalise_language_code("") is None
    assert names.normalise_language_code(None) is None


def test_normalise_language_code_fallback_without_rigour(monkeypatch):
    # Switch point cashed 2026-08-01: rigour 2.x parses BCP-47 natively, so
    # the 0.x-era primary-subtag retry is gone. Base installs still resolve
    # subtagged codes — the pycountry fallback does its own subtag split.
    import sys

    monkeypatch.setitem(sys.modules, "rigour.langs", None)
    assert names.normalise_language_code("zh-Hans") == "zho"
    assert names.normalise_language_code("en-GB") == "eng"
    assert names.normalise_language_code("en") == "eng"
    assert names.normalise_language_code("xx-YY") is None


def test_entity_statement_gains_transliterated_alternate():
    stmt = make_entity_statement(
        source_id="wikidata", local_id="Q102673", name="Аэрофлот"
    )
    assert "Aeroflot" in stmt["recordDetails"]["alternateNames"]
    # Latin names: no alternateNames key manufactured
    plain = make_entity_statement(
        source_id="wikidata", local_id="Q1", name="Plain Ltd"
    )
    assert "alternateNames" not in plain["recordDetails"]


def test_person_statement_gains_typed_transliteration():
    stmt = make_person_statement(
        source_id="wikidata", local_id="Q000", full_name="Алексей Миллер"
    )
    entries = stmt["recordDetails"]["names"]
    assert entries[0] == {"type": "legal", "fullName": "Алексей Миллер"}
    assert {"type": "transliteration", "fullName": "Aleksei Miller"} in entries
    # Latin person: only the legal entry
    plain = make_person_statement(
        source_id="wikidata", local_id="Q001", full_name="Jane Smith"
    )
    assert plain["recordDetails"]["names"] == [
        {"type": "legal", "fullName": "Jane Smith"}
    ]


def _label_row(label: str, lang: str) -> dict:
    return {
        "label": {"value": label},
        "labelLang": {"value": lang},
        "instance": {"value": "http://www.wikidata.org/entity/Q4830453"},
        "instanceLabel": {"value": "business"},
    }


def test_wikidata_summary_captures_multilingual_labels():
    rows = [
        _label_row("Газпром", "ru"),
        _label_row("Gazprom", "en"),
        _label_row("Γκαζπρόμ", "el"),
    ]
    summary = _summarise_bindings("Q102180", rows)
    assert summary["label"] == "Gazprom"  # English preferred for display
    langs = {e["language"]: e["label"] for e in summary["labels"]}
    assert langs == {"ru": "Газпром", "en": "Gazprom", "el": "Γκαζπρόμ"}


def test_wikidata_summary_reads_the_mul_label_when_there_is_no_english_one():
    """Wikidata's "mul" label stands for every language. Marschall Runge
    (Q105798427), an Eli Lilly director, carries only that one, and read as
    his Q-id until 8 Dec 2026, so he was screened under "Q105798427"."""
    rows = [_label_row("Marschall Stevens Runge", "mul"), _label_row("Маршалл Рунге", "ru")]
    summary = _summarise_bindings("Q105798427", rows)
    assert summary["label"] == "Marschall Stevens Runge"
    both = [_label_row("Gazprom", "mul"), _label_row("Gazprom PJSC", "en")]
    assert _summarise_bindings("Q102180", both)["label"] == "Gazprom PJSC"


def test_every_wikidata_label_query_falls_back_to_mul():
    from opencheck.sources import wikidata

    source = __import__("inspect").getsource(wikidata)
    assert source.count('wikibase:language "en,mul"') == 3
    assert 'wikibase:language "en" }' not in source


def test_wikidata_summary_single_language_unchanged():
    # Old-shape fixtures (label rows without labelLang) still work.
    rows = [{
        "label": {"value": "Acme Corp"},
        "instance": {"value": "http://www.wikidata.org/entity/Q4830453"},
        "instanceLabel": {"value": "business"},
    }]
    summary = _summarise_bindings("Q1", rows)
    assert summary["label"] == "Acme Corp"
    assert summary["labels"] == []


def test_map_wikidata_multilingual_alternate_names():
    from opencheck.bods import map_wikidata

    bundle = {
        "source_id": "wikidata",
        "qid": "Q102180",
        "summary": {
            "qid": "Q102180",
            "label": "Gazprom",
            "labels": [
                {"language": "el", "label": "Γκαζπρόμ"},
                {"language": "en", "label": "Gazprom"},
                {"language": "ru", "label": "Газпром"},
            ],
            "is_person": False,
            "is_entity": True,
            "instance_of": [{"qid": "Q4830453", "label": "business"}],
            "identifiers": {},
            "positions": [],
            "citizenships": [],
            "parent_orgs": [],
        },
    }
    result = map_wikidata(bundle)
    ent = next(s for s in result.statements if s["recordType"] == "entity")
    alts = ent["recordDetails"]["alternateNames"]
    assert "Γκαζπρόμ" in alts and "Газпром" in alts
    assert "Gazprom" not in alts  # the display label is not its own alternate


def test_screens_as_organisation_is_the_one_classifier_for_all_three_screens():
    """ICIJ, the OpenSanctions cross-check and OpenAleph all route a pair to
    the organisation gate through this predicate, so they cannot diverge."""
    import ast
    from pathlib import Path

    assert names.screens_as_organisation(False, "Gazprom", "Gazprom PJSC")
    assert not names.screens_as_organisation(True, "Igor Sechin", "Igor SECHIN")
    # A corporate officer filed as a person statement is an organisation.
    assert names.screens_as_organisation(
        True, "CSC CORPORATE SERVICES (UK) LIMITED", "Jane Smith"
    )
    assert names.screens_as_organisation(
        True, "Jane Smith", "HMSA CORPORATE SERVICES (UK) LIMITED"
    )

    pkg = Path(names.__file__).resolve().parent
    # ICIJ accepts a subset of the words; the two list screens do not.
    gates = {
        "cross_check.py": "organisation_names_match",
        "openaleph_check.py": "organisation_names_match",
        "icij_check.py": "distinctive_token_agreement",
    }
    for module, gate in gates.items():
        tree = ast.parse((pkg / module).read_text())
        calls = {
            node.func.attr
            for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        }
        assert "screens_as_organisation" in calls, module
        assert gate in calls, module
