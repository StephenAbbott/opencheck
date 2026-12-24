"""The ownership threshold in each country's own beneficial ownership rules,
for countries whose rules no source-keyed regime records.

``bo_regimes`` is keyed by source: a country gets a rule there only when
OpenCheck reads a register that declares beneficial owners. For most EU states
none is read, so ``opencheck_owners`` fell back to the EU AML Regulation's "25%
or more" while the law in force says "more than 25%", and a holder at exactly
25% landed on the wrong side (the national-thresholds ticket, 24 Dec 2026).

Reading rules:

* One row per country: the operator, the number, the words of the text in the
  original language, the provision, and the official page it was read on. No
  law-firm notes and no third-party maps.
* "25% plus one share" and "more than 25%" are both ``>``. Only a text that
  says "at least" is ``>=`` (Hungary and Switzerland).
* ``caveat`` says where the page read is not the current consolidated law, or
  where the rule is narrower than OpenCheck's figure.
* The EU AML Regulation (2024/1624) applies directly in the member states from
  10 July 2027, so ``amlr_in_force`` ends every EU row, and every EU entry in
  ``bo_regimes``, on that date. Norway and Switzerland are not member states.

This is the ownership indication only. Most of these laws also reach people who
control a company by other means, at any share.
"""

from __future__ import annotations

from dataclasses import dataclass

from .bo_regimes import EU_AML_PACKAGE

AMLR_APPLIES_FROM = EU_AML_PACKAGE["amlr_applies_from"]

EU_MEMBERS: frozenset[str] = frozenset(
    "AT BE BG CY CZ DE DK EE ES FI FR GR HR HU IE IT LT LU LV MT NL PL PT RO SE SI SK".split()
)


@dataclass(frozen=True)
class NationalThreshold:
    code: str  # ISO 3166-1 alpha-2
    country: str
    operator: str  # ">" or ">="
    value: float
    provision: str
    wording: str  # the text's own words
    url: str
    last_verified: str = "2026-12-24"
    caveat: str = ""


_ROWS = (
    NationalThreshold(
        "AT", "Austria", ">", 25.0,
        "WiEReG § 2(1)(a)",
        "Anteil von Aktien oder Stimmrechten von mehr als 25 vH oder eine Beteiligung von mehr als 25 vH",
        "https://www.ris.bka.gv.at/GeltendeFassung.wxe?Abfrage=Bundesnormen&Gesetzesnummer=20009980",
    ),
    NationalThreshold(
        "BE", "Belgium", ">", 25.0,
        "Law of 18 Sept 2017, art. 4, 27°(a)",
        "plus de vingt-cinq pour cent des droits de vote ou de plus de vingt-cinq pour cent des actions "
        "ou du capital de la société",
        "https://www.dekamer.be/FLWB/PDF/54/2566/54K2566001.pdf",
        caveat="Read in the bill as tabled; the consolidated law could not be opened. Belgium's page on the "
        "EU e-Justice portal (2022) gives the same threshold.",
    ),
    NationalThreshold(
        "HR", "Croatia", ">", 25.0,
        "ZSPNFT čl. 28(5)",
        "preko 25 % poslovnih udjela, glasačkih ili drugih prava na temelju kojih ostvaruje pravo upravljanja "
        "pravnom osobom ili vlasništvo 25 % plus jedna dionica",
        "https://www.hanfa.hr/media/ndtnqfnk/zspnft-neslu%C5%BEbeni-pro%C4%8Di%C5%A1%C4%87eni-tekst.pdf",
        caveat="Read in the financial regulator's unofficial consolidated text; Narodne novine could not be opened.",
    ),
    NationalThreshold(
        "CY", "Cyprus", ">", 25.0,
        "Law 188(I)/2007, s. 2",
        "a shareholding of 25% plus one share or an ownership interest of more than 25%",
        "https://www.companies.gov.cy/en/business-entities/2-company/5-lifecycle/1-running-a-company/"
        "5-guidance/updating-the-register-of-beneficial-owners/"
        "what-is-the-meaning-of-bo-and-the-obligation-of-submission",
        caveat="The Registrar's own words; the law's text was read on CyLaw, which is not a government site.",
    ),
    NationalThreshold(
        "CZ", "Czechia", ">", 25.0,
        "Act 37/2021 Sb., § 4(1)(a)",
        "má podíl v korporaci nebo podíl na hlasovacích právech větší než 25 %",
        "https://fau.gov.cz/files/zesm.pdf",
    ),
    NationalThreshold(
        "DK", "Denmark", ">", 25.0,
        "Danish Business Authority guidance on beneficial owners",
        "En tilstrækkelig del vil som udgangspunkt sige, at en person har mere end 25 pct.",
        "https://erhvervsstyrelsen.dk/vejledning-reelle-ejere",
        caveat="The Act sets no number: it says \"a sufficient part\" (hvidvaskloven § 2, no. 9). The "
        "register authority's guidance reads that as more than 25% as a starting point, not a fixed limit.",
    ),
    NationalThreshold(
        "FI", "Finland", ">", 25.0,
        "Act 444/2017, ch. 1 § 5",
        "omistaa suoraan tai välillisesti suuremman kuin 25 % osuuden oikeushenkilön osakkeista",
        "https://www.finlex.fi/fi/lainsaadanto/2017/444",
    ),
    NationalThreshold(
        "FR", "France", ">", 25.0,
        "Code monétaire et financier, art. R. 561-1",
        "détiennent, directement ou indirectement, plus de 25 % du capital ou des droits de vote",
        "https://entreprendre.service-public.gouv.fr/vosdroits/F36703?lang=fr",
        caveat="Read on the government's business portal and in the supervisor's guidelines; Légifrance could "
        "not be opened.",
    ),
    NationalThreshold(
        "DE", "Germany", ">", 25.0,
        "GwG § 3(2)",
        "mehr als 25 Prozent der Kapitalanteile hält, 2. mehr als 25 Prozent der Stimmrechte kontrolliert",
        "https://www.gesetze-im-internet.de/gwg_2017/GwG.pdf",
    ),
    NationalThreshold(
        "GR", "Greece", ">", 25.0,
        "Law 4557/2018, art. 3(17)",
        "Η κατοχή ποσοστού μετοχών άνω του 25% ή ιδιοκτησιακού δικαιώματος άνω του 25% μιας εταιρείας "
        "από φυσικό πρόσωπο",
        "https://www.hellenicparliament.gr/UserFiles/bcc26661-143b-4f2d-8916-0e0e66ba4c50/"
        "t-tromokratia-pap-neo-apospasma.pdf",
        caveat="Read in the 2020 amending law as voted by Parliament; the current consolidated text could not "
        "be opened.",
    ),
    NationalThreshold(
        "HU", "Hungary", ">=", 25.0,
        "Act LIII of 2017 (Pmt.), § 3, 38(a)",
        "a szavazati jogok vagy a tulajdoni hányad legalább huszonöt százalékával rendelkezik",
        "https://api-pei.nav.gov.hu/file/shared/files/2555",
        caveat="Read in the tax authority's model anti-money laundering rules, which repeat the Act's words; "
        "the official law database could not be opened.",
    ),
    NationalThreshold(
        "IE", "Ireland", ">", 25.0,
        "S.I. 110/2019, reg. 2(1), applying Directive (EU) 2015/849, art. 3(6)(a)",
        "25 % plus one share or an ownership interest of more than 25 %",
        "https://www.irishstatutebook.ie/eli/2019/si/110/made/en/print",
    ),
    NationalThreshold(
        "IT", "Italy", ">", 25.0,
        "D.Lgs. 231/2007, art. 20(2)",
        "partecipazione superiore al 25 per cento del capitale",
        "https://www.normattiva.it/uri-res/N2Ls?urn:nir:stato:decreto.legislativo:2007-11-21;231~art20",
    ),
    NationalThreshold(
        "LT", "Lithuania", ">", 25.0,
        "Law VIII-275, art. 2(14)",
        "25 procentus ir vieną akciją arba didesnę negu 25 procentų kliento nuosavybės dalį",
        "https://e-seimas.lrs.lt/rs/actualedition/TAIS.41300/AYroUOiFqZ/",
        caveat="Read in the consolidated text of 2018; the current official text could not be opened.",
    ),
    NationalThreshold(
        "LU", "Luxembourg", ">", 25.0,
        "Law of 12 Nov 2004, art. 1(7)",
        "25 pour cent des actions plus une ou une participation au capital de plus de 25 pour cent",
        "https://legilux.public.lu/eli/etat/leg/loi/2004/11/12/n1/consolide/20260808",
    ),
    NationalThreshold(
        "MT", "Malta", ">", 25.0,
        "S.L. 373.01, reg. 2",
        "twenty-five per centum (25%) plus one (1) or more of the shares or more than twenty-five per centum "
        "(25%) of the voting rights",
        "https://legislation.mt/eli/sl/373.1/eng/pdf",
    ),
    NationalThreshold(
        "NL", "Netherlands", ">", 25.0,
        "Uitvoeringsbesluit Wwft 2018, art. 3(1)(a)",
        "meer dan 25 procent van de aandelen, van de stemrechten of van het eigendomsbelang in de vennootschap",
        "https://wetten.overheid.nl/BWBR0041193/",
    ),
    NationalThreshold(
        "PL", "Poland", ">", 25.0,
        "AML/CFT Act of 1 Mar 2018, art. 2(2)(1)(a)",
        "więcej niż 25 % ogólnej liczby udziałów lub akcji",
        "https://api.sejm.gov.pl/eli/acts/DU/2025/644/text.pdf",
    ),
    NationalThreshold(
        "PT", "Portugal", ">", 25.0,
        "Lei 83/2017, art. 30(2)(a)",
        "participações representativas de mais de 25 % do capital social",
        "https://www.pgdlisboa.pt/leis/lei_mostra_articulado.php?nid=2750&tabela=leis",
    ),
    NationalThreshold(
        "RO", "Romania", ">", 25.0,
        "Law 129/2019, art. 4(2)(a)",
        "Deţinerea a 25% plus unu acţiuni sau participare în capital al unei societăţi într-un procent de "
        "peste 25% de către o persoană fizică",
        "https://onpcsb.ro/uploads/articole/attachments/6a0c6299350f9816132801.pdf",
        caveat="Read in the financial intelligence unit's guide, which quotes the law; the legislation portal "
        "could not be opened.",
    ),
    NationalThreshold(
        "SI", "Slovenia", ">", 25.0,
        "ZPPDFT-2, čl. 42(2)",
        "več kot 25 odstotkov poslovnega deleža, glasovalnih ali drugih pravic oziroma lastništvo "
        "25 odstotkov in ene delnice",
        "https://www.gov.si/novice/2026-11-02-vpis-v-register-dejanskih-lastnikov/",
        caveat="Read on the government's page of Nov 2026; the law itself could not be opened, so the "
        "article number is not confirmed on an official page.",
    ),
    NationalThreshold(
        "ES", "Spain", ">", 25.0,
        "Ley 10/2010, art. 4(2)(b)",
        "un porcentaje superior al 25 por ciento del capital o de los derechos de voto",
        "https://www.boe.es/buscar/act.php?id=BOE-A-2010-6737",
    ),
    NationalThreshold(
        "SE", "Sweden", ">", 25.0,
        "Lag (2017:631), 1 kap. 4 §",
        "kontrollerar mer än 25 procent av det totala antalet röster",
        "https://www.riksdagen.se/sv/dokument-och-lagar/dokument/svensk-forfattningssamling/"
        "lag-2017631-om-registrering-av-verkliga-huvudman_sfs-2017-631/",
        caveat="The law counts votes, not shares; OpenCheck's calculated figure is a share.",
    ),
    NationalThreshold(
        "NO", "Norway", ">", 25.0,
        "Hvitvaskingsloven § 14",
        "eier mer enn 25 prosent av eierandelene",
        "https://lovdata.no/dokument/NL/lov/2018-06-01-23",
        caveat="Applied to the register by § 4 of the Act on the register of beneficial owners (2019-03-01-2). "
        "Not an EU member state.",
    ),
    NationalThreshold(
        "CH", "Switzerland", ">=", 25.0,
        "AMLA (SR 955.0), art. 2a(3)",
        "mit mindestens 25 Prozent des Kapitals oder des Stimmenanteils",
        "https://www.fedlex.admin.ch/eli/cc/1998/892_892_892/de",
        caveat="Not an EU member state.",
    ),
)

NATIONAL_THRESHOLDS: dict[str, NationalThreshold] = {r.code: r for r in _ROWS}


def _country(jurisdiction: str | None) -> str:
    return (jurisdiction or "").strip().upper().split("-", 1)[0]


def national_threshold(jurisdiction: str | None) -> NationalThreshold | None:
    """The row for a jurisdiction code; a subdivision reads its country's."""
    return NATIONAL_THRESHOLDS.get(_country(jurisdiction))


def amlr_in_force(jurisdiction: str | None, day: str) -> bool:
    """Whether the EU AML Regulation has replaced this country's own rule on
    ``day`` (``YYYY-MM-DD``)."""
    return _country(jurisdiction) in EU_MEMBERS and day >= AMLR_APPLIES_FROM


def render_markdown() -> str:
    """``docs/national-thresholds.md``."""
    head = [
        "# National ownership thresholds",
        "",
        "<!-- GENERATED from backend/opencheck/bods/national_thresholds.py: edit that file, then run",
        "     python3 backend/scripts/generate_national_thresholds_doc.py -->",
        "",
        "The share at which each country's own rules point to a beneficial owner, for countries that have no",
        "entry with a threshold in [bo-regimes.md](bo-regimes.md). `opencheck_owners` applies them by default.",
        "From 10 July 2027 the EU AML Regulation (2024/1624) applies directly in every EU member state and",
        "`opencheck_owners` switches to its 25% or more. Norway and Switzerland are not member states.",
        "",
        "| Country | Rule | Provision | Words of the text | Checked | Caveat |",
        "|---|---|---|---|---|---|",
    ]
    rows = [
        f"| {r.country} | {'more than' if r.operator == '>' else 'at least'} {r.value:g}% "
        f"| [{r.provision}](<{r.url}>) | {r.wording} | {r.last_verified} | {r.caveat} |"
        for r in sorted(_ROWS, key=lambda r: r.country)
    ]
    return "\n".join([*head, *rows]) + "\n"
