"""Smoke tests for Phase 0 source adapter stubs."""

from __future__ import annotations

import pytest

from opencheck.config import get_settings
from opencheck.sources import REGISTRY, SearchKind


@pytest.fixture(autouse=True)
def _isolated_data_root(monkeypatch, tmp_path):
    """Point the cache at a tmp dir so the shipped demo fixtures
    don't shadow the stub path under test."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


# Adapter modules that deliberately do NOT register in REGISTRY: bulk-data,
# offline, or auxiliary adapters that don't fit the live search/fetch flow.
# Removing an entry here means the module must be registered (or deleted).
_DELIBERATELY_UNREGISTERED = {
    "bods_gleif",       # Open Ownership bulk BODS — wired via lookup pipeline only
    "bods_uk_psc",      # Open Ownership bulk BODS (UK PSC)
    "brightquery",      # paid source, not enabled
}


def test_every_adapter_module_is_registered() -> None:
    """Discovery replaces the old hand-maintained expected-source list:
    every module under opencheck/sources/ that defines a concrete
    SourceAdapter subclass must either be in REGISTRY or be explicitly
    listed in _DELIBERATELY_UNREGISTERED."""
    import importlib
    import inspect
    import pkgutil

    import opencheck.sources as sources_pkg
    from opencheck.sources.base import SourceAdapter

    adapter_modules: dict[str, type] = {}
    for mod_info in pkgutil.iter_modules(sources_pkg.__path__):
        if mod_info.ispkg or mod_info.name == "base":
            continue
        module = importlib.import_module(f"opencheck.sources.{mod_info.name}")
        for _, obj in inspect.getmembers(module, inspect.isclass):
            if (
                issubclass(obj, SourceAdapter)
                and obj is not SourceAdapter
                and not inspect.isabstract(obj)
                and obj.__module__ == module.__name__
            ):
                adapter_modules[mod_info.name] = obj

    registered_ids = set(REGISTRY.keys())
    for mod_name, cls in sorted(adapter_modules.items()):
        if mod_name in _DELIBERATELY_UNREGISTERED:
            continue
        adapter_id = getattr(cls, "id", None)
        assert adapter_id in registered_ids, (
            f"sources/{mod_name}.py defines {cls.__name__} (id={adapter_id!r}) "
            "but it is not in REGISTRY — register it in sources/__init__.py "
            "or add it to _DELIBERATELY_UNREGISTERED with a reason"
        )

    # Stale allowlist entries are errors too.
    for mod_name in _DELIBERATELY_UNREGISTERED:
        assert mod_name in adapter_modules, (
            f"_DELIBERATELY_UNREGISTERED lists {mod_name!r} but no such "
            "adapter module exists"
        )
        assert mod_name not in registered_ids, (
            f"{mod_name!r} is registered AND listed as deliberately "
            "unregistered — remove it from _DELIBERATELY_UNREGISTERED"
        )

    # Registry ids follow the module-name convention.
    module_names = set(adapter_modules)
    assert registered_ids <= module_names, (
        f"registry ids without a module: {sorted(registered_ids - module_names)}"
    )


def test_source_info_fields_are_populated() -> None:
    for adapter in REGISTRY.values():
        info = adapter.info
        assert info.id == adapter.id
        assert info.name
        assert info.homepage.startswith("http")
        assert info.license
        assert info.attribution
        assert info.supports, f"{adapter.id} declares no supported kinds"


# Adapters that are entered via a specific identifier (e.g. LEI, ocid) rather
# than free-text search. Their search() method intentionally returns [] because
# they are called directly via fetch() in the LEI-lookup flow (app.py).
# ``gemi_greece`` is a partial case: it is entered via the LEI flow and DOES
# support live name search, but its search has no stub tier — the Greek
# register is key-gated and rate-limited to 20 requests/minute, so there is no
# offline fixture path to return hits from. ``cr_hongkong`` is the same partial
# case: LEI-flow entry plus live name search, and no stub tier to search.
# ``acra_singapore`` is entered via the LEI flow only: its search returns [] by
# design (see the adapter docstring).
_IDENTIFIER_KEYED = {
    # anaf_romania: ANAF's public service takes a list of fiscal codes and
    # nothing else — it has no name search to stub.
    # asp_moldova: name search reads the local index, which a fresh test
    # process does not have — the cr_hongkong partial case, with no stub tier.
    # onrc_romania: the same. Its name search is a LIKE over the SQLite index,
    # so with no index file there is nothing to return and nothing to stub.
    # apr_serbia: the same — name search reads the local register index.
    # dlcp_dc: entered via the LEI flow only. DC company names are not
    # searched — the register is reached from the file number GLEIF files
    # under RA000601 (see the adapter docstring); its one name query is an
    # internal recovery path behind a failed identifier, not a search.
    # ny_dos: the same — reached from the DOS ID GLEIF files under RA000628;
    # it has no name search at all.
    "apr_serbia", "dlcp_dc", "ny_dos",
    # rues_colombia: name search is a live SODA query; with live calls off
    # (as here) it returns nothing and has no stub tier — the ny_dos case.
    "rues_colombia",
    # burtgel_mongolia: name search is a live, Cyrillic-only query with no
    # stub tier; with live calls off it returns nothing (the rues case).
    "burtgel_mongolia",
    # ct_sots: reached from the business ID GLEIF files under RA000600; no
    # name search (the ny_dos case).
    "ct_sots",
    # pa_dos: the same — name search is a live SODA query with no stub tier.
    "pa_dos",
    # ruz_slovakia: reached from the IČO GLEIF files under RA000526; no name
    # search (RÚZ holds sole traders under their own names).
    "ruz_slovakia",
    "asp_moldova", "onrc_romania",
    # chilecompra: reached from the RUT GLEIF files; procurement records are
    # not name-searchable here.
    "chilecompra",
    # austender: reached from the ABN / ACN GLEIF files; contracts are not
    # name-searchable here.
    "austender",
    # compras_gov_br: reached from the CNPJ GLEIF files; awards are not
    # name-searchable here.
    "compras_gov_br",
    # bg_ppa: reached from the ЕИК GLEIF files; contracts are not
    # name-searchable here.
    "bg_ppa",
    # seao_quebec: reached from the NEQ GLEIF files; awards are not
    # name-searchable here.
    "seao_quebec",
    # dgcp_dominican: reached from the RNC or Registro Mercantil number GLEIF
    # files; contracts are not name-searchable here.
    "dgcp_dominican",
    # mtender_moldova: reached from the IDNO GLEIF files; awards are not
    # name-searchable here.
    "mtender_moldova",
    # prozorro_ukraine: reached from the EDRPOU GLEIF files; contracts are
    # not name-searchable here.
    "prozorro_ukraine",
    # find_tender_uk: the same — reached from the Companies House number.
    "find_tender_uk",
    # kimdis_greece: reached from the ΑΦΜ ΓΕΜΗ publishes; contracts are not
    # name-searchable here.
    "kimdis_greece",
    # jar_lithuania (Phase 325): name search is a LIKE over the local index,
    # the onrc_romania case. The scraper it replaced returned an invented
    # "<query> (stub)" row naming a real company's code; nothing does now.
    "jar_lithuania",
    # bce_belgium (the Belgium wiring): an FTS5 search over the local index;
    # a fresh test process has none. The invented "<query> (stub)" row is gone.
    "bce_belgium",
    # edr_ukraine: the same shape over the ЄДР index, reached from the EDRPOU
    # GLEIF files under three authorities; no stub row without an index.
    "edr_ukraine",
    # bg_tr (the Bulgaria wiring): a LIKE over the local index; none in tests.
    "bg_tr",
    # cyprus_drcor (the Cyprus wiring): the same LIKE over the local index;
    # a fresh test process has none.
    "cyprus_drcor",
    # borme (the BORME ticket): an FTS5 search over the local index; a
    # fresh test process has none.
    "borme",
    # ccew (the CCEW charities wiring): a LIKE over the local index.
    "ccew",
    # asic_companies (the ASIC companies wiring): no name search at all —
    # the index is read by number only.
    "asic_companies",
    # req_quebec (the Quebec REQ wiring): an FTS5 search over the local
    # index; a fresh test process has none.
    "req_quebec",
    # ccni (the CCNI charities wiring): the same LIKE over the local index.
    "ccni",
    # hatvp_lobbying (the HATVP lobbying wiring): a LIKE over the local index.
    "hatvp_lobbying",
    # audiencias_argentina (the Argentina lobbying-meetings wiring): read by
    # CUIT only; the register is not a directory of companies.
    "audiencias_argentina",
    # grants_canada (the Grants & Contributions wiring): read by Business
    # Number only; the file is not a directory of companies.
    "grants_canada",
    # fintrac_msb (the FINTRAC MSB ticket): reached by jurisdiction and
    # incorporation number only.
    "fintrac_msb",
    # ica_israel (the Israel wiring): the same LIKE over the local index.
    "ica_israel",
    # si_prs (the Slovenia wiring): a LIKE over the local index, legal
    # persons only.
    "si_prs",
    # nta_japan (the NTA Japan wiring): a trigram FTS5 search over the local
    # index; a fresh test process has none.
    "nta_japan",
    # registro_sociedades_argentina (the Argentina wiring): an FTS5 search
    # over the local index; a fresh test process has none.
    "registro_sociedades_argentina",
    # oece_rnp (the Peru RNP wiring): a RUC search over the local index; a
    # fresh test process has none.
    "oece_rnp",
    # sii_chile (the Chile SII + RES wiring): a RUT search over the local
    # index; a fresh test process has none.
    "sii_chile",
    # corporations_canada (the Canada index ticket): an FTS5 search over the
    # open-data index; the gateway plan has none, so no stub row without it.
    "corporations_canada",
    # sunbiz_florida (the Florida wiring): an FTS5 search over the local
    # index; a fresh test process has none.
    "sunbiz_florida",
    # dart_korea: name search reads the crosswalk index; a fresh test
    # process has none, and there is no stub row.
    "dart_korea",
    # sirene: API Sirene's search would spend the 30-a-minute allowance a
    # lookup needs, so the adapter offers none (and has no stub row).
    "sirene",
    # gcis_taiwan: a live register with no stub tier; offline its search
    # returns nothing rather than an invented row.
    "gcis_taiwan",
    # estma: LEI-keyed through a reviewed crosswalk; the ESTMA file has no
    # name search worth offering and no stub row.
    "estma",
    # nrgi_noc: LEI-keyed through a reviewed crosswalk; NRGI names companies
    # by a short name, so there is no name search worth offering.
    "nrgi_noc",
    "anaf_romania", "acra_singapore", "eiti", "eiti_assessment", "eiti_bo", "eiti_soe", "eiti_zambia", "cac_nigeria", "ariregister", "bolagsverket",
    "cnpj_brazil", "cr_hongkong", "cvr_denmark", "firmenbuch", "gemi_greece", "krs_poland",
    "malta_mbr", "meip", "nz_companies", "opencorporates", "inpi", "kvk",
    "rpo_slovakia", "sudreg_croatia", "ted_eu", "wikirate", "zefix",
}


@pytest.mark.parametrize(
    "source_id",
    [sid for sid in REGISTRY if sid not in _IDENTIFIER_KEYED],
)
async def test_adapter_search_returns_stubs_for_supported_kinds(source_id: str) -> None:
    adapter = REGISTRY[source_id]
    for kind in adapter.info.supports:
        hits = await adapter.search("Rosneft", kind)
        assert hits, f"{source_id} returned no stub hits for {kind}"
        for hit in hits:
            assert hit.source_id == source_id
            assert hit.is_stub is True
            assert hit.name


async def test_entity_only_adapter_rejects_person_search() -> None:
    # GLEIF is entity-only; EveryPolitician is person-only.
    gleif = REGISTRY["gleif"]
    assert await gleif.search("Alice Example", SearchKind.PERSON) == []

    ep = REGISTRY["everypolitician"]
    assert await ep.search("Acme Ltd", SearchKind.ENTITY) == []


async def test_fetch_returns_stub_payload() -> None:
    adapter = REGISTRY["companies_house"]
    payload = await adapter.fetch("00000000")
    assert payload["is_stub"] is True
    assert payload["source_id"] == "companies_house"
    assert payload["hit_id"] == "00000000"
