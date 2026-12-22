"""Per-jurisdiction beneficial ownership regimes — the legal rules registry.

Phase B deliverable of the ``beneficialOwnershipOrControl`` audit (Notion:
"Audit of beneficialOwnershipOrControl property", 2026-08-28).

BODS embeds NO intrinsic definition of "beneficial owner": the flag marks an
interest known to constitute beneficial ownership *under the applicable
jurisdiction's definition* (standard.openownership.org, primer/datamodel).
That makes the applicable definition a per-source fact this codebase must
carry.  This module is the single place it lives — the mapper, the tests,
the docs page (``docs/bo-regimes.md``, generated from this file) and future
audits all read from here.

Two levels of rule interact:

* **BODS-level (jurisdiction-independent):** a beneficial owner is a natural
  person, so a relationship whose interested party is an ENTITY never carries
  ``beneficialOwnershipOrControl: true`` — Open Ownership's own UK PSC and
  GLEIF pipelines emit ``false`` on every entity-party relationship (verified
  against data/demo/*.jsonl, 2026-08-28: 2,471 entity rows all false, 44
  person rows all true).
* **Regime-level (this registry):** whether a given RECORD KIND in a given
  source is a beneficial ownership declaration (assert ``true``), a
  registered/legal holding the register makes no BO claim about (OMIT the
  flag — "not stated"), or a verbatim copy of someone else's BODS output.

``review_status``: entries were manually checked by Stephen against the
current legislation on 2026-08-30 ("to the best of my ability" — treat as a
good-faith confirmation, not legal advice).  ``last_verified`` records when a
human last confirmed an entry against primary sources — treat entries older
than ~6 months as stale (several EU frameworks are moving through AMLD6/AMLR
alignment; see ``EU_AML_PACKAGE``).  WATCH ITEM (Stephen, 2026-08-30): whether
Estonia and Latvia amend their definitions from "more than 25 %" to the
AMLR's "25 % or more" ahead of, or at, the 10 July 2027 application date.
"""

from __future__ import annotations

from dataclasses import dataclass, field


# ----------------------------------------------------------------------
# EU horizon — the package that will move most of the thresholds below
# ----------------------------------------------------------------------
# AMLR (Regulation (EU) 2024/1624) Arts 51–54: beneficial ownership through
# ownership interest becomes "25 % or more" (>= 25, NOT the AMLD4 "more than
# 25 %"), assessed via multiplication of holdings at each level of the chain
# and addition across chains "unless Article 54 applies"; control (Art 53) is
# assessed independently of ownership.  Art 54: where a chain mixes the two,
# a person who controls a 25 % holder, or holds 25 % of a controller, is a
# beneficial owner whatever the product comes to (computed for
# ``opencheck_owners`` in ``amlr_control.py``).  Where no BO is identified, ALL senior managing officials are
# recorded (Arts 22, 63).  The AMLR applies directly from 10 July 2027 — the
# EE/LV thresholds below (currently "more than 25 %") change on that date
# unless amended earlier; Slovakia is already at "at least 25 %".
#
# AMLD6 (Directive (EU) 2024/1640) governs the registers: staggered
# deadlines — certain register-access provisions from 10 July 2025 (the
# European Commission opened infringement procedures on 25 Sep 2025 against
# BE, DK, DE, EE, GR, IT, CY, HR, PL, SK and SE over comprehensive access),
# legitimate-interest access articles (Arts 11–13, 15) from 10 July 2026,
# full transposition by 10 July 2027.  (Dates confirmed in Stephen's manual
# pass, 2026-08-30.)  On 25 Sep 2026 the Commission sent letters of formal
# notice to 18 member states (AT, BE, BG, HR, CY, CZ, EE, FI, FR, DE, GR,
# LT, LU, NL, PL, PT, RO, ES) for not fully transposing parts of AMLD6
# (presscorner inf_26_1834) — EE is in; LV and SK are NOT.
EU_AML_PACKAGE: dict[str, str] = {
    "amlr": "Regulation (EU) 2024/1624 (AMLR), Arts 22, 51-54, 63",
    "amlr_threshold": "25 % or more (>=), multiplied through chains, summed across chains, unless Art 54 applies",
    "amlr_ownership_and_control": (
        "Art 54: where a chain mixes ownership and control, whoever controls a holder of 25 % or "
        "more, or holds 25 % or more of a controller, whatever the multiplied share"
    ),
    "amlr_applies_from": "2027-07-10",
    "amld6": "Directive (EU) 2024/1640 (AMLD6), register + access provisions",
    "amld6_access_phase1": "2025-07-10",
    "amld6_access_phase2_arts_11_12_13_15": "2026-07-10",
    "amld6_full_transposition": "2027-07-10",
}


@dataclass(frozen=True)
class BORegime:
    """The beneficial ownership rules that govern one OpenCheck source.

    ``record_kinds`` maps each kind of record the adapter emits to the
    ``beneficialOwnershipOrControl`` policy for it:

    * ``"assert_true"``     — the record IS a BO declaration under this regime
    * ``"assert_false"``    — the record can never constitute BO (definitional:
                              entity interested parties)
    * ``"omit"``            — the register makes no BO claim; emit no FLAG.
                              The statement itself is still emitted — ``omit``
                              governs ``beneficialOwnershipOrControl`` only,
                              which BODS then reads as "not stated".
    * ``"copy_verbatim"``   — upstream BODS data; the flag passes through
    * ``"per_statement_code"`` — PSC-statement style: depends on the code
    """

    source_id: str
    jurisdiction: str
    jurisdiction_code: str | None
    register_name: str
    regime_kind: str  # bo_register | securities_disclosure | consolidation | company_register | crowdsourced
    legal_basis: tuple[str, ...]
    bo_definition: str
    threshold_wording: str | None   # exact statutory wording, quoted
    threshold_operator: str | None  # ">" or ">="
    threshold_value: float | None   # percent
    reporting_basis: str            # what the register actually records
    natural_person_only: bool       # does the REGIME require a natural person?
    fallback: str | None
    record_kinds: dict[str, str]
    pending_changes: tuple[str, ...] = ()
    notes: tuple[str, ...] = ()
    sources: tuple[str, ...] = ()
    last_verified: str = "2026-08-30"
    review_status: str = "verified"  # manually checked by Stephen against current legislation, 2026-08-30


REGIMES: dict[str, BORegime] = {}


def _add(regime: BORegime) -> None:
    REGIMES[regime.source_id] = regime


# ----------------------------------------------------------------------
# United Kingdom — PSC regime (live Companies House adapter)
# ----------------------------------------------------------------------
_add(BORegime(
    source_id="companies_house",
    jurisdiction="United Kingdom",
    jurisdiction_code="GB",
    register_name="Companies House register of People with Significant Control (PSC)",
    regime_kind="bo_register",
    legal_basis=(
        "Companies Act 2006, Part 21A and Schedule 1A (inserted by SBEEA 2015)",
        "The Register of People with Significant Control Regulations 2016 (SI 2016/339)",
        "Economic Crime and Corporate Transparency Act 2023 (identity verification; central-register reforms)",
        "The Register of People with Significant Control (Amendment) Regulations 2025 (SI 2025/1036)",
    ),
    bo_definition=(
        "A PSC meets any of five conditions: (1) holds, directly or indirectly, "
        "more than 25 % of shares; (2) more than 25 % of voting rights; (3) the "
        "right to appoint or remove a majority of the board; (4) significant "
        "influence or control; (5) significant influence or control over a "
        "trust or firm that itself meets a condition."
    ),
    threshold_wording="more than 25 %",
    threshold_operator=">",
    threshold_value=25.0,
    reporting_basis=(
        "FIRST QUALIFYING LINK, not necessarily the ultimate natural person: a "
        "company records the first registrable person OR registrable relevant "
        "legal entity (RLE) in each chain. A chain therefore legitimately stops "
        "at a corporate PSC — the UK register is not an ultimate-BO register."
    ),
    natural_person_only=False,  # RLEs are registrable PSCs
    fallback="Statement codes (no PSC identified / steps not completed / super-secure etc.), not senior management",
    record_kinds={
        "psc_individual": "assert_true",
        "psc_corporate_rle": "assert_false",   # entity interested party — definitional
        "psc_statement": "per_statement_code",
        "officer_director": "omit",            # decision 2026-08-28: was assert_false
    },
    pending_changes=(
        "ECCTA is delivered through ~50 statutory instruments, many still pending "
        "(see Stephen's Notion tracker 'Track implementation of ECCTA', 1b57f3dc292880a5a6c6fef6d927638e)",
        "Identity verification: voluntary from 8 Apr 2025; mandatory rollout from 18 Nov 2025 with a "
        "12-month transition for existing directors and PSCs (~4M verified by Jun 2026); no threshold change",
        "PSC statutory guidance on 'significant influence or control' reissued 4 Mar 2026 "
        "(2026 company + LLP statutory guidance; laid in Parliament in draft Jan 2026, formally "
        "adopted Mar 2026, superseding the June 2017 version — IN FORCE) — condition-4 interpretation source",
        "Register of Overseas Entities: not to be solely relied on for verifying BO (Reg 28, ECCTA "
        "Consequential Provisions Regs 2025); ROE brought into the discrepancy-reporting regime (Reg 30A)",
        "English Limited Partnership PSC loophole NOT fixed by ECCTA (BBC/Finance Uncovered, Nov 2023)",
        "UK is outside the EU AML package — AMLR >=25 % does NOT apply",
    ),
    notes=(
        "UK government has formally adopted BODS as its open standard for BO data",
        "OpenCheck matches Open Ownership's bulk-pipeline behaviour: individual PSC -> true, RLE -> false",
    ),
    sources=(
        "https://www.legislation.gov.uk/ukpga/2006/46/schedule/1A",
        "https://www.gov.uk/guidance/people-with-significant-control-pscs",
        "https://www.legislation.gov.uk/uksi/2025/1036/note/made",
    ),
    last_verified="2026-10-01",
))

# The Open Ownership UK PSC bulk dataset: same regime, flag copied verbatim.
_add(BORegime(
    source_id="bods_uk_psc",
    jurisdiction="United Kingdom",
    jurisdiction_code="GB",
    register_name="Open Ownership UK PSC bulk BODS dataset (register v2 pipeline)",
    regime_kind="bo_register",
    legal_basis=("As companies_house — OO republishes the CH PSC register as BODS",),
    bo_definition="As companies_house.",
    threshold_wording="more than 25 %",
    threshold_operator=">",
    threshold_value=25.0,
    reporting_basis="As companies_house; OO pipeline emits true only for natural-person interested parties",
    natural_person_only=False,
    fallback="As companies_house",
    record_kinds={"relationship": "copy_verbatim"},
    notes=(
        "Verified 2026-08-28 on data/demo: person->true (44), entity->false (1,899), no exceptions",
    ),
    sources=("https://bods-data.openownership.org/",),
))


# ----------------------------------------------------------------------
# Estonia — äriregister (e-Business Register) kasusaajad
# ----------------------------------------------------------------------
_add(BORegime(
    source_id="ariregister",
    jurisdiction="Estonia",
    jurisdiction_code="EE",
    register_name="e-äriregister — tegelikud kasusaajad (beneficial owners) alongside shareholders/officers",
    regime_kind="bo_register",
    legal_basis=(
        "Rahapesu ja terrorismi rahastamise tõkestamise seadus (RahaPTS) § 9 (definition)",
        "RahaPTS §§ 76-77 (duty to submit BO data to the business register)",
    ),
    bo_definition=(
        "The natural person who, taking advantage of their influence, ultimately "
        "owns or controls the legal person. Direct ownership: shareholding/"
        "ownership interest of more than 25 % held by the natural person. "
        "Indirect ownership: a company controlled by the natural person (alone "
        "or together) holds more than 25 %."
    ),
    threshold_wording="more than 25 % (üle 25 %)",
    threshold_operator=">",
    threshold_value=25.0,
    reporting_basis="ULTIMATE beneficial owner (through chains), with control-mechanism code per BO",
    natural_person_only=True,
    fallback="Senior management (juhatus) recorded where no qualifying person is identified — manner-of-control codes J / C on the BO list, mapped with beneficialOwnershipOrControl false",
    record_kinds={
        "kasusaaja_bo": "assert_true",
        # J / C rows: a board or council member named because no owner was
        # identified — on the BO list, not a beneficial owner (20 Oct 2026).
        "kasusaaja_fallback": "assert_false",
        "shareholder": "omit",
        "officer": "omit",
        "corporate_shareholder": "omit",  # entity party; register makes no BO claim on the holding itself
    },
    pending_changes=(
        "Public-access restriction (legitimate-interest regime) drafted to start 10 July 2026; "
        "Justice Minister refused to endorse the bill 25 June 2026; change POSTPONED, no new date (ERR, err.ee/1610074771). "
        "Re-confirmed 2026-10-01: still no news — register remains open and usable; Stephen has asked TEKSA how "
        "future access-rule changes will be announced",
        "EC infringement procedure opened 25 Sept 2025 over 6AMLD register-access compliance; letter of formal "
        "notice 25 Sept 2026 — EE among 18 member states cited for not fully transposing parts of AMLD6 "
        "(presscorner inf_26_1834)",
        "AMLR >=25 % + chain multiplication applies from 10 July 2027",
    ),
    notes=(
        "Adapter carries include_beneficial_owners kill-switch for the day access is restricted",
        "Stephen's tracking ticket: 'Track EU legitimate interest changes' (Notion 38b7f3dc...)",
        "Reconciled 2026-10-01: legitimate-interest access is NOT in place — the LIA plans are on hold and the "
        "register remains public (the 'EU BO LIA tracker' sheet entry citing abiinfo.rik.ee/en/node/367 was ahead of reality)",
    ),
    sources=(
        "https://www.riigiteataja.ee/akt/114032025023",
        "https://abiinfo.rik.ee/en/node/367",
        "https://www.err.ee/1610074771/tegelike-kasusaajate-andmete-varjamine-lukkub-edasi",
        "https://news.err.ee/1610074816/estonia-s-regulation-to-hide-beneficial-owners-postponed",
    ),
    last_verified="2026-10-01",
))


# ----------------------------------------------------------------------
# Ukraine — ЄДР (Unified State Register)
# ----------------------------------------------------------------------
_add(BORegime(
    source_id="edr_ukraine",
    jurisdiction="Ukraine",
    jurisdiction_code="UA",
    register_name=(
        "ЄДР — Unified State Register of Legal Entities, Individual "
        "Entrepreneurs and Public Organisations"
    ),
    regime_kind="bo_register",
    legal_basis=(
        "Law of Ukraine No. 361-IX, Art 1(1)(30) (definition of кінцевий "
        "бенефіціарний власник)",
        "Law of Ukraine No. 755-IV 'On state registration of legal entities, "
        "individual entrepreneurs and public organisations', Art 9(2)(9) "
        "(duty to record the beneficial owner or the reason for absence)",
        "Law of Ukraine No. 4576-IX (open-data republication, in force 2025-08-21)",
    ),
    bo_definition=(
        "The natural person who ultimately exercises decisive influence over "
        "the legal entity, directly or indirectly: holding 25 % or more of the "
        "authorised capital or voting rights, or exercising decisive influence "
        "over management, activity or the composition of governing bodies. A "
        "person holding a formal right who acts as a commercial agent, nominee "
        "owner, nominee holder or intermediary is NOT a beneficial owner."
    ),
    threshold_wording="25 % or more (25 і більше відсотків)",
    threshold_operator=">=",
    threshold_value=25.0,
    reporting_basis=(
        "ULTIMATE beneficial owner, with the influence type declared per owner "
        "(direct / indirect / both) and separate direct and indirect "
        "percentages; entities must also file an ownership-structure diagram"
    ),
    natural_person_only=True,
    # No senior-management fallback: where no qualifying person exists the
    # register records a stated REASON, not the directors.
    fallback=None,
    record_kinds={
        "beneficiary": "assert_true",       # 690,421 — the BO declaration
        "beneficiary_absence": "omit",      # 117,266 — unspecified party + reason
        "founder": "omit",                  # 2,924,268 — equity, filed in UAH
        "corporate_founder": "omit",        # 346,140 — entity party, never BO
        "signer": "omit",                   # 2,800,002 — seniorManagingOfficial
        "member": "omit",                   # 6,390 — boardChair / boardMember
        "executive_power": "omit",          # 19,575 — state control by statute
    },
    pending_changes=(
        "Location fields (addresses, precise locations, KVED activity codes) "
        "withheld during martial law and for one year after under Law 4576-IX "
        "— expect them to RETURN, not to disappear",
    ),
    notes=(
        "Open data suspended 24 Feb 2022 after the full-scale invasion; "
        "restored 19 Jan 2026",
        "Every one of the 117,266 absence records carries a stated reason, "
        "mapped across four unspecifiedReason values: noBeneficialOwners for a "
        "finding that no natural person qualifies, subjectExemptFromDisclosure "
        "for the 13,726 (11.7 %) citing a statutory or legal-form exemption, "
        "and unknown where the reason itself was left blank. The registrar's "
        "own wording is kept verbatim in the description — see data-standard "
        "issue #389 on representing missing information",
        "The nominee exclusion is explicit in the definition: a declared owner "
        "is a claim about ultimate influence, not about the registered holder",
        "Founder holdings are hryvnia amounts, never percentages — a share is "
        "derived only where the holdings reconcile to the declared authorised "
        "capital, and is annotated as OpenCheck's arithmetic",
        "Ukraine is outside the EU, so the AMLR 10 July 2027 threshold change "
        "does not apply; the register is already at 25 % or more",
    ),
    sources=(
        "https://data.gov.ua/dataset/a1799820-195b-4982-8141-6e84f58103e7",
        "https://zakon.rada.gov.ua/laws/show/361-20",
        "https://zakon.rada.gov.ua/laws/show/755-15",
    ),
    # Drafted from the statute and secondary summaries on 2026-09-14;
    # confirmed by Stephen on 2026-10-29 when the source was wired into the
    # lookup (the ticket's one open item).
    last_verified="2026-10-29",
    review_status="verified",
))


# ----------------------------------------------------------------------
# Bulgaria — Commercial Register (Registry Agency)
# ----------------------------------------------------------------------
_add(BORegime(
    source_id="bg_tr",
    jurisdiction="Bulgaria",
    jurisdiction_code="BG",
    register_name=(
        "Commercial Register and Register of Non-Profit Legal Entities "
        "(Registry Agency)"
    ),
    regime_kind="bo_register",
    legal_basis=(
        "Закон за мерките срещу изпирането на пари (ЗМИП — Law on Measures "
        "against Money Laundering), Supplementary Provisions § 2 (definition "
        "of действителен собственик)",
        "ЗМИП Art. 63 (entry of beneficial owners in the Commercial Register "
        "and the Register of Non-Profit Legal Entities)",
        "ЗМИП Art. 63b (access restricted to persons with a legitimate "
        "interest, in force June 2025)",
    ),
    bo_definition=(
        "The natural person who ultimately owns or controls the legal entity: "
        "directly or indirectly holding a sufficient percentage of the shares, "
        "votes or capital — at least 25 per cent — or exercising control by "
        "other means. Where no such person is identified, the person holding "
        "a senior management position is named instead."
    ),
    threshold_wording="at least 25 per cent (най-малко 25 на сто)",
    threshold_operator=">=",
    threshold_value=25.0,
    reporting_basis=(
        "ULTIMATE beneficial owner, entered as a list on the company's file "
        "with coded rights (control through ownership, voting rights, other "
        "means, senior management position) and the owner's own description"
    ),
    natural_person_only=True,
    fallback="senior managing official (SENIOR_MANAGEMENT_POSITION)",
    record_kinds={
        "actual_owner": "assert_true",                # ActualOwners
        "actual_owner_senior_manager": "assert_false",  # named because no owner was identified (the Estonian J/C rule)
        "sole_owner": "omit",                         # SoleCapitalOwner — equity
        "partner": "omit",                            # Partners — equity or partnership
        "officer": "omit",                            # managers, representatives, liquidators, procurators
        "member": "omit",                             # boards and their chair
        "trader": "omit",                             # the natural person behind a sole trader
    },
    pending_changes=(
        "Access to beneficial owners restricted to a legitimate interest "
        "under Art. 63b from June 2025; the Registry Agency's CC0 open data "
        "still carried them on 18 Nov 2026",
    ),
    notes=(
        "The open data are daily deltas since 1 Jan 2021: an owner list "
        "entered before 2021 and never changed is not in it, so absence is "
        "unknown, never 'none filed'",
        "Republished: name, nationality, country of residence, the coded "
        "rights and the stated extent. Never the birth date, home address, "
        "passport or the register's personal-number hash (Stephen, 18 Nov 2026)",
    ),
    sources=(
        "https://data.egov.bg/data/view/2df0c2af-e769-4397-be33-fcbe269806f3",
        "https://lex.bg/laws/ldoc/2137184200",
    ),
    last_verified="2026-11-18",
    review_status="draft",
))


# ----------------------------------------------------------------------
# Latvia — Uzņēmumu reģistrs (UR)
# ----------------------------------------------------------------------
_add(BORegime(
    source_id="ur_latvia",
    jurisdiction="Latvia",
    jurisdiction_code="LV",
    register_name="Uzņēmumu reģistrs — patiesie labuma guvēji (PLG) register",
    regime_kind="bo_register",
    legal_basis=(
        "Noziedzīgi iegūtu līdzekļu legalizācijas un terorisma un proliferācijas "
        "finansēšanas novēršanas likums (NILLTPFN likums), Art 1(5)(a) (definition)",
        "NILLTPFN likums Ch III.1 (Arts 18.1-18.3, registration with UR)",
    ),
    bo_definition=(
        "The natural person who ultimately owns or directly or indirectly "
        "controls the legal person: 'vairāk nekā 25 % no juridiskās personas "
        "kapitāla daļām vai balsstiesīgajām akcijām' (more than 25 % of capital "
        "shares or voting shares), through direct or indirect participation, or "
        "control by other means."
    ),
    threshold_wording="vairāk nekā 25 % (more than 25 %)",
    threshold_operator=">",
    threshold_value=25.0,
    reporting_basis=(
        "ULTIMATE beneficial owner. UR publishes the BO list WITHOUT the "
        "qualifying mechanism or percentage, and separately publishes members/"
        "shareholders — the two record sets are not linked, which is why the "
        "mapper cannot mark a BO's qualifying shareholding true (audit finding 3)"
    ),
    natural_person_only=True,
    fallback="Board members recorded where BO cannot be established (declaration to that effect)",
    record_kinds={
        "beneficial_owner": "assert_true",
        "member_shareholder": "omit",   # decision 2026-08-28: was assert_false
        "officer": "omit",              # decision 2026-08-28: was assert_false
        "corporate_member": "omit",
    },
    pending_changes=(
        "Register REMAINS public after 1 July 2026; from that date a BO may request case-by-case "
        "restriction where disclosure creates a real crime risk to them or family",
        "Chief State Notary decision No 1-5n/85 of 18 June 2026 on BO registration practice — obtain and review",
        "AMLR >=25 % + chain multiplication applies from 10 July 2027",
    ),
    notes=(
        "Latvia was the first country to publish national BODS data (2021)",
    ),
    sources=(
        "https://www.ur.gov.lv/lv/patieso-labuma-guveju-skaidrojums",
        "https://likumi.lv/ta/id/178987",
        "https://www.err.ee/1610050456/erinevalt-eestist-jatab-lati-tegelike-kasusaajate-registri-avalikuks",
    ),
))


# ----------------------------------------------------------------------
# Slovakia — RPVS (Register partnerov verejného sektora)
# ----------------------------------------------------------------------
_add(BORegime(
    source_id="rpvs_slovakia",
    jurisdiction="Slovakia",
    jurisdiction_code="SK",
    register_name="Register partnerov verejného sektora (RPVS) — konečný užívateľ výhod (KUV)",
    regime_kind="bo_register",
    legal_basis=(
        "Zákon č. 297/2008 Z. z. (AML Act) § 6a (KUV definition)",
        "Zákon č. 315/2016 Z. z. (RPVS Act — registration, verification by oprávnená osoba)",
    ),
    bo_definition=(
        "Always a natural person ('vždy fyzická osoba'): holds 'podiel najmenej "
        "25 % na hlasovacích právach ... alebo na jej základnom imaní' (a share "
        "of AT LEAST 25 % of voting rights or registered capital, direct or "
        "indirect — indirect computed by multiplying stakes through layers); or "
        "right to at least 25 % of profit; or power to appoint/remove governing "
        "bodies; or other decisive influence."
    ),
    threshold_wording="najmenej 25 % (at least 25 %)",
    threshold_operator=">=",
    threshold_value=25.0,
    reporting_basis=(
        "ULTIMATE beneficial owner, VERIFIED by an oprávnená osoba (authorised "
        "professional) who files and legally answers for the identification — "
        "the strongest verification regime of the four"
    ),
    natural_person_only=True,
    fallback="Members of vrcholový manažment (senior management) where no qualifying person exists — exception, requires documented analysis",
    record_kinds={
        "kuv": "assert_true",
        "corporate_party": "omit",
    },
    pending_changes=(
        "NOTE: Slovakia's threshold is ALREADY >=25 % — it differs from UK/EE/LV (>25 %); AMLR alignment is a no-op on the operator",
        "AMLD6 legitimate-interest access rules TRANSPOSED (novela of Act 297/2008, approved Apr 2026; general "
        "effect 1 June 2026, register-access provisions in force 10 July 2026 — eur-lex transposition measure "
        "CELEX:72018L0843SVK_202604009, checked by Stephen 2026-10-01): business-register KUV data moved from the "
        "10 July 2025 restriction-without-LIA (EC infringement 25 Sept 2025) to a legitimate-interest regime "
        "administered by the Ministry of Interior — response within 12 working days, 7 for requesters verified in "
        "the prior 3 years; public data limited to name + identifier. Slovakia was NOT among the 18 member states "
        "sent AMLD6 letters of formal notice on 25 Sept 2026 (presscorner inf_26_1834). RPVS itself remains public "
        "by design (procurement transparency)",
        "Same novela: stricter KUV verification from 1 June 2026 ('multiple reliable sources', not just formal "
        "documents); goAML registration for obliged entities and foreign-trust register filings both due by 30 Nov 2026",
    ),
    notes=(
        "RPVS publishes no mechanism/percentage per KUV — hence unknownInterest with true in the mapper",
        "§6a definition and the 'najmenej 25 %' threshold are UNCHANGED by the 2026 novela",
    ),
    sources=(
        "https://www.slov-lex.sk/pravne-predpisy/SK/ZZ/2008/297/#paragraf-6a",
        "https://rpvs.gov.sk/rpvs",
        "https://www.aksamec.sk/konecny-uzivatel-vyhod/",
        "https://eur-lex.europa.eu/legal-content/SK/TXT/PDF/?uri=CELEX:72018L0843SVK_202604009",
        "https://ec.europa.eu/commission/presscorner/detail/en/inf_26_1834",
    ),
    last_verified="2026-10-01",
))


# ----------------------------------------------------------------------
# Secondary asserting regimes
# ----------------------------------------------------------------------
_add(BORegime(
    source_id="sec_edgar",
    jurisdiction="United States",
    jurisdiction_code="US",
    register_name="SEC EDGAR Schedule 13D/13G filings",
    regime_kind="securities_disclosure",
    legal_basis=(
        "Securities Exchange Act of 1934 §§ 13(d), 13(g)",
        "17 CFR 240.13d-3 (Rule 13d-3 — definition of beneficial owner)",
    ),
    bo_definition=(
        "A DIFFERENT legal concept from AML beneficial ownership: any person "
        "who directly or indirectly has or shares VOTING power and/or "
        "INVESTMENT (dispositive) power over a security. No economic-benefit "
        "test — an adviser voting client shares is a 13d-3 beneficial owner."
    ),
    threshold_wording="more than 5 % of a class of registered voting equity securities",
    threshold_operator=">",
    threshold_value=5.0,
    reporting_basis="Direct disclosure by the filer; both natural persons and entities file",
    natural_person_only=False,
    fallback=None,
    record_kinds={
        "filer_natural_person": "assert_true",   # true UNDER THE SEC DEFINITION — must be labelled as such in details
        "filer_custodial": "omit",               # IA/BD/IC/BK/EP/SA reporting-capacity codes
        "filer_entity": "assert_false",          # entity interested party — definitional
    },
    notes=(
        "Implemented in Phase C (2026-08-30): person filers carry a Rule 13d-3 label in interest.details; "
        "entity filers now get false (was true — entity parties never carry the flag)",
    ),
    sources=(
        "https://www.ecfr.gov/current/title-17/chapter-II/part-240/subject-group-ECFR9dc4a11b1e6d51b/section-240.13d-3",
    ),
))

_add(BORegime(
    source_id="cac_nigeria",
    jurisdiction="Nigeria",
    jurisdiction_code="NG",
    register_name="CAC register of Persons with Significant Control / beneficial ownership (bor.cac.gov.ng)",
    regime_kind="bo_register",
    legal_basis=(
        "Companies and Allied Matters Act (CAMA) 2020, ss. 119-120",
        "Persons with Significant Control Regulations 2022",
    ),
    bo_definition=(
        "Significant control at a 5 % threshold: holding directly or indirectly "
        "at least 5 % of shares or voting rights, right to appoint/remove "
        "directors, or otherwise exercising significant influence or control."
    ),
    threshold_wording="at least 5 %",
    threshold_operator=">=",
    threshold_value=5.0,
    reporting_basis="Direct disclosure of persons with significant control; one of the lowest thresholds globally (EITI-influenced)",
    natural_person_only=False,
    fallback=None,
    record_kinds={
        "psc_natural_person": "assert_true",
        "psc_corporate": "assert_false",
    },
    sources=(
        "https://bor.cac.gov.ng/",
        "https://www.openownership.org/en/blog/nigeria-and-the-beneficial-ownership-data-standard/",
    ),
))

_add(BORegime(
    source_id="corporations_canada",
    jurisdiction="Canada (federal)",
    jurisdiction_code="CA",
    register_name=(
        "Register of individuals with significant control, Corporations "
        "Canada (Federal Corporation API)"
    ),
    regime_kind="bo_register",
    legal_basis=(
        "Canada Business Corporations Act, R.S.C. 1985, c. C-44, s. 21.1 "
        "(the corporation's register) and the provisions under which the "
        "Director makes part of it public",
    ),
    bo_definition=(
        "Individual with significant control: an individual who holds a "
        "significant number of a corporation's shares, individually, jointly "
        "or in concert with others, or who has direct or indirect influence "
        "that, if exercised, would result in control in fact."
    ),
    threshold_wording="An individual who directly or indirectly owns or controls at least 25% of the corporation",
    threshold_operator=">=",
    threshold_value=25.0,
    reporting_basis=(
        "Each corporation files its individuals with significant control; "
        "the register publishes the name, an address, the kind of interest, "
        "a share band (25-50, 51-75, 76-100), direct or indirect, and the "
        "start date. Intermediaries are not published. A corporation may "
        "instead declare that there is none, that none can be identified, or "
        "that it is exempt"
    ),
    natural_person_only=True,
    fallback=None,
    record_kinds={
        "isc_individual": "assert_true",
    },
    notes=(
        "Directors come from the same source and are never beneficial "
        "owners: the mapper states false on them itself",
        "The threshold wording is condensed from FINTRAC's beneficial "
        "ownership guidance (Stephen, 17 Dec 2026), which states the 25% "
        "test for Canada; it is not quoted from the Canada Business "
        "Corporations Act, and the register's lowest published share band "
        "(25-50) agrees with it",
        "Applies to corporations under the Canada Business Corporations Act; "
        "a not-for-profit or cooperative has no statements",
    ),
    sources=(
        "https://api.ised-isde.canada.ca/en/docs?api=corporation",
        "https://laws-lois.justice.gc.ca/eng/acts/C-44/",
        "https://fintrac-canafe.canada.ca/guidance-directives/client-clientele/bor-eng#s2",
    ),
    last_verified="2026-12-17",
    review_status="draft",
))

_add(BORegime(
    source_id="burtgel_mongolia",
    jurisdiction="Mongolia",
    jurisdiction_code="MN",
    register_name=(
        "State Registry of Legal Entities, General Authority for State "
        "Registration (Улсын бүртгэлийн ерөнхий газар), opendata.burtgel.gov.mn"
    ),
    regime_kind="bo_register",
    legal_basis=(
        "Law on State Registration of Legal Entities, art. 10.1.14 (beneficial "
        "owner information registered) and art. 9 (kept up to date)",
        "General Law on State Registration, arts 14.4, 16.1.7, 19.4.1 "
        "(accuracy and verification)",
        "December 2021 amendments to the Law on State Registration and the Law "
        "on Transparency of Public Information (public access from 1 May 2022)",
    ),
    bo_definition=(
        "Ultimate owner (эцсийн өмчлөгч): the natural person who ultimately "
        "owns or controls the legal entity, filed with the state registrar at "
        "registration and on change. The register publishes no percentage and "
        "no nature of control beyond direct or indirect."
    ),
    threshold_wording=None,
    threshold_operator=None,
    threshold_value=None,
    reporting_basis=(
        "Ultimate owners filed with the registrar and published per company "
        "with the chain of legal entities above them (``sequence``); the "
        "register flags people only"
    ),
    natural_person_only=True,
    fallback=None,
    record_kinds={
        "mn_beneficialOwner": "copy_verbatim",   # the register's own flag
        "mn_shareholderOrMember": "omit",        # registered holding
        "mn_founder": "omit",                    # founder's holding
        "mn_governingBody": "omit",              # board
        "mn_executive": "omit",                  # management
    },
    notes=(
        "The register's own beneficialOwnershipOrControl is passed through on "
        "ultimate-owner rows: true on people, false on the legal entities on "
        "the chain (Stephen, 10 Dec 2026)",
        "The statutory threshold is not recorded here: not yet read from the "
        "AML/CFT law, so no threshold is stated",
    ),
    sources=(
        "https://opendata.burtgel.gov.mn/",
    ),
    last_verified="2026-12-10",
    review_status="draft",
))

_add(BORegime(
    source_id="dlcp_dc",
    jurisdiction="United States — District of Columbia",
    jurisdiction_code="US-DC",
    register_name="DC Corporations Division biennial-report owner and controller disclosure (DLCP, opendata.dc.gov)",
    regime_kind="bo_register",
    legal_basis=(
        "D.C. Code § 29-102.11(a)(6) (domestic entities; reports filed on or after 1 Jan 2020)",
        "D.C. Code § 29-102.11(a)(7) (the same test applied one level up, to each foreign entity identified under (a)(6))",
        "D.C. Code § 29-102.11(a)(8) (administrative dissolution / termination of registration for non-compliance)",
        "Form BRA-25, Item 6 (Two-Year Report for Domestic & Foreign Filing Entity)",
    ),
    bo_definition=(
        "Each person whose aggregate share of direct or indirect, legal or "
        "beneficial ownership of a GOVERNANCE or total DISTRIBUTIONAL interest "
        "exceeds 10 %; or does not exceed 10 % provided the person controls the "
        "entity's financial or operational decisions, or has the ability to "
        "direct its day-to-day operations. BRA-25 collects it as one list of "
        "'each person (member, manager, officer, director, shareholder, "
        "partner, trustee, etc.)'."
    ),
    threshold_wording="exceeds 10 %",
    threshold_operator=">",
    threshold_value=10.0,
    reporting_basis=(
        "A COMBINED OWNERSHIP-AND-CONTROL LIST, not a FATF-style beneficial "
        "ownership list. Because a GOVERNANCE interest qualifies on its own, "
        "nonprofit boards are filed wholesale (American University files 27 "
        "trustees, Children's National 18 — measured 2026-09-18). DLCP "
        "publishes a name and an address per row and NO role, NO percentage "
        "and NO owner type, so every interest maps to unknownInterest with "
        "directOrIndirect 'unknown' and no share. The filing is self-declared: "
        "the register performs no verification and collects no identifier."
    ),
    natural_person_only=False,
    fallback=None,
    record_kinds={
        # The owner type is not published; the adapter classifies each row from
        # the legal form in the name (sources/dlcp_dc.classify_owner).
        "bo_person": "assert_true",
        "bo_entity": "assert_false",
    },
    notes=(
        "Separate from, and predating, the federal Corporate Transparency Act "
        "regime — DC's disclosure is public in full, including residence addresses",
        "Filed biennially by 1 April; § 29-102.11(a)(5) separately requires the "
        "name of at least one governor, which the open dataset does not isolate",
        "Roughly 4.5 % of published owner rows are legal entities, not natural "
        "persons (178 of a random 4,000 rows, 2026-09-18)",
    ),
    sources=(
        "https://code.dccouncil.gov/us/dc/council/code/sections/29-102.11",
        "https://catalog.data.gov/dataset/beneficial-owners",
        "https://opendata.dc.gov/datasets/DCGIS::beneficial-owners/about",
    ),
    last_verified="2026-09-18",
))

_add(BORegime(
    source_id="bods_gleif",
    jurisdiction="Global (GLEIF)",
    jurisdiction_code=None,
    register_name="GLEIF Level 2 relationship records via Open Ownership BODS 0.4 dataset",
    regime_kind="consolidation",
    legal_basis=(
        "GLEIF RR-CDF: 'ultimate/direct accounting consolidating parent' per "
        "IFRS 10 / US GAAP consolidation — NOT a beneficial ownership concept",
    ),
    bo_definition="None — accounting consolidation between legal entities; no natural persons appear.",
    threshold_wording=None,
    threshold_operator=None,
    threshold_value=None,
    reporting_basis="Entity-to-entity consolidation links, self-reported by LEI holders",
    natural_person_only=False,
    fallback="Reporting exceptions (with reason codes) where a parent is not reported",
    record_kinds={"relationship": "copy_verbatim"},  # OO emits false on every entity link
    notes=("Native gleif adapter likewise emits false on parent/child links (entity parties)",),
    sources=("https://bods-data.openownership.org/source/gleif_version_0_4/",),
))

_add(BORegime(
    source_id="wikidata",
    jurisdiction="None (crowdsourced)",
    jurisdiction_code=None,
    register_name="Wikidata P127 (owned by) / P749 (parent organization)",
    regime_kind="crowdsourced",
    legal_basis=(),
    bo_definition="None — community-maintained claims with no legal disclosure regime or threshold behind them.",
    threshold_wording=None,
    threshold_operator=None,
    threshold_value=None,
    reporting_basis="Unverified crowdsourced statements, sometimes referenced to press or registers",
    natural_person_only=False,
    fallback=None,
    record_kinds={
        "owner_natural_person": "omit",   # decision 2026-08-28: was assert_true — audit finding 4
        "owner_entity": "assert_false",   # entity interested party — definitional
    },
    notes=("person->true leak fixed in Phase C (2026-08-30): mapper now omits the flag for person owners",),
    sources=("https://www.wikidata.org/wiki/Property:P127",),
))


# ----------------------------------------------------------------------
# Lookups
# ----------------------------------------------------------------------
def get_regime(source_id: str) -> BORegime | None:
    """The BO regime governing *source_id*, or None for non-asserting sources."""
    return REGIMES.get(source_id)


def boc_policy(source_id: str, record_kind: str) -> str:
    """The beneficialOwnershipOrControl policy for one record kind.

    Unknown source or record kind -> ``"omit"`` — the conservative default the
    Phase 102 policy already enforces for commercial registers.
    """
    regime = REGIMES.get(source_id)
    if regime is None:
        return "omit"
    return regime.record_kinds.get(record_kind, "omit")
