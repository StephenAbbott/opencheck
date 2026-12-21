"""Source adapters.

Each module in this package exposes an adapter that implements
``SourceAdapter``. Adapters are registered in ``REGISTRY`` for discovery
by the FastAPI app.

``REGISTRY`` holds the sources this instance runs; ``ALL_SOURCES`` every
adapter the code has. They differ only when ``OPENCHECK_SOURCES_ONLY`` or
``OPENCHECK_SOURCES_OFF`` is set (a provider's own instance, Step 2 of the
"OpenCheck Out" ticket). A switched-off source is absent from ``REGISTRY``, so
everything that reads the registry — dispatch, search, the derivers, register
hops, ``/sources``, the counts — leaves it out by construction. Read a source
with ``REGISTRY.get(id)`` and handle ``None``; ``REGISTRY[id]`` is only safe for
GLEIF (``REQUIRED_SOURCES``).
"""

from __future__ import annotations

from collections.abc import Iterable

from .abr_australia import AbrAustraliaAdapter
from .anaf_romania import AnafRomaniaAdapter
from .apr_serbia import AprSerbiaAdapter
from .onrc_romania import OnrcRomaniaAdapter
from .ariregister import AriregisterAdapter
from .asp_moldova import AspMoldovaAdapter
from .ares import AresAdapter
from .bce_belgium import BceBelgiumAdapter
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .bolagsverket import BolagsverketAdapter
from .brreg import BrregAdapter
from .burtgel_mongolia import BurtgelMongoliaAdapter
from .cac_nigeria import CacNigeriaAdapter
from .austender import AusTenderAdapter
from .mtender_moldova import MTenderMoldovaAdapter
from .prozorro_ukraine import ProzorroUkraineAdapter
from .chilecompra import ChileCompraAdapter
from .compras_gov_br import ComprasGovBrAdapter
from .seao_quebec import SeaoQuebecAdapter
from .dgcp_dominican import DgcpDominicanAdapter
from .find_tender_uk import FindTenderUkAdapter
from .cnpj_brazil import CnpjBrazilAdapter
from .acra_singapore import AcraSingaporeAdapter
from .cvr_denmark import CvrDenmarkAdapter
from .dlcp_dc import DlcpDcAdapter
from .ny_dos import NyDosAdapter
from .ct_sots import CtSotsAdapter
from .rues_colombia import RuesColombiaAdapter
from .pa_dos import PaDosAdapter
from .climatetrace import ClimateTRACEAdapter
from .companies_house import CompaniesHouseAdapter
from .corporations_canada import CorporationsCanadaAdapter
from .cr_hongkong import CrHongKongAdapter
from .dart_korea import DartKoreaAdapter
from .gcis_taiwan import GcisTaiwanAdapter
from .cro import CroAdapter
from .eiti import EitiAdapter
from .eiti_assessment import EitiAssessmentAdapter
from .eiti_bo import EitiBoAdapter
from .eiti_soe import EitiSoeAdapter
from .eiti_zambia import EitiZambiaAdapter
from .estma import EstmaAdapter
from .nrgi_noc import NrgiNocAdapter
from .audiencias_argentina import AudienciasArgentinaAdapter
from .grants_canada import GrantsCanadaAdapter
from .fintrac_msb import FintracMsbAdapter
from .everypolitician import EveryPoliticianAdapter
from .firmenbuch import FirmenbuchAdapter
from .kimdis_greece import KimdisGreeceAdapter
from .gemi_greece import GemiGreeceAdapter
from .gleif import GleifAdapter
from .inpi import InpiAdapter
from .sirene import SireneAdapter
from .edr_ukraine import EdrUkraineAdapter
from .bg_ppa import BgPpaAdapter
from .bg_tr import BgTrAdapter
from .jar_lithuania import JarLithuaniaAdapter
from .cyprus_drcor import CyprusDrcorAdapter
from .borme import BormeAdapter
from .ccew import CcewAdapter
from .asic_companies import AsicCompaniesAdapter
from .req_quebec import ReqQuebecAdapter
from .ccni import CcniAdapter
from .hatvp_lobbying import HatvpLobbyingAdapter
from .ica_israel import IcaIsraelAdapter
from .si_prs import SiPrsAdapter
from .nta_japan import NtaJapanAdapter
from .registro_sociedades_argentina import RegistroSociedadesArgentinaAdapter
from .oece_rnp import OeceRnpAdapter
from .sii_chile import SiiChileAdapter
from .sunbiz_florida import SunbizFloridaAdapter
from .krs_poland import KrsPolandAdapter
from .kvk import KvKAdapter
from .malta_mbr import MaltaMbrAdapter
from .meip import MeipAdapter
from .mca_india import McaIndiaAdapter
from .nz_companies import NzCompaniesAdapter
from .openaleph import OpenAlephAdapter
from .opencorporates import OpenCorporatesAdapter
from .opensanctions import OpenSanctionsAdapter
from .prh import PrhAdapter
from .rpo_slovakia import RpoSlovakiaAdapter
from .rpvs_slovakia import RpvsSlovakiaAdapter
from .ruz_slovakia import RuzSlovakiaAdapter
from .sec_edgar import SecEdgarAdapter
from .sudreg_croatia import SudregCroatiaAdapter
from .ted_eu import TedEuAdapter
from .ur_latvia import UrLatviaAdapter
from .wikidata import WikidataAdapter
from .wikirate import WikirateAdapter
from .zefix import ZefixAdapter

REGISTRY: dict[str, SourceAdapter] = {
    "abr_australia": AbrAustraliaAdapter(),
    "acra_singapore": AcraSingaporeAdapter(),
    "anaf_romania": AnafRomaniaAdapter(),
    "apr_serbia": AprSerbiaAdapter(),
    "onrc_romania": OnrcRomaniaAdapter(),
    "ares": AresAdapter(),
    "ariregister": AriregisterAdapter(),
    "asp_moldova": AspMoldovaAdapter(),
    "austender": AusTenderAdapter(),
    "bce_belgium": BceBelgiumAdapter(),
    "bolagsverket": BolagsverketAdapter(),
    "brreg": BrregAdapter(),
    "burtgel_mongolia": BurtgelMongoliaAdapter(),
    "cac_nigeria": CacNigeriaAdapter(),
    "chilecompra": ChileCompraAdapter(),
    "find_tender_uk": FindTenderUkAdapter(),
    "climatetrace": ClimateTRACEAdapter(),
    "cnpj_brazil": CnpjBrazilAdapter(),
    "compras_gov_br": ComprasGovBrAdapter(),
    "bg_ppa": BgPpaAdapter(),
    "seao_quebec": SeaoQuebecAdapter(),
    "dgcp_dominican": DgcpDominicanAdapter(),
    "corporations_canada": CorporationsCanadaAdapter(),
    "cr_hongkong": CrHongKongAdapter(),
    "companies_house": CompaniesHouseAdapter(),
    "cro": CroAdapter(),
    "cvr_denmark": CvrDenmarkAdapter(),
    "dlcp_dc": DlcpDcAdapter(),
    "ny_dos": NyDosAdapter(),
    "ct_sots": CtSotsAdapter(),
    "rues_colombia": RuesColombiaAdapter(),
    "pa_dos": PaDosAdapter(),
    "eiti": EitiAdapter(),
    "eiti_assessment": EitiAssessmentAdapter(),
    "eiti_bo": EitiBoAdapter(),
    "eiti_soe": EitiSoeAdapter(),
    "eiti_zambia": EitiZambiaAdapter(),
    "estma": EstmaAdapter(),
    "nrgi_noc": NrgiNocAdapter(),
    "audiencias_argentina": AudienciasArgentinaAdapter(),
    "grants_canada": GrantsCanadaAdapter(),
    "fintrac_msb": FintracMsbAdapter(),
    "firmenbuch": FirmenbuchAdapter(),
    "gemi_greece": GemiGreeceAdapter(),
    "kimdis_greece": KimdisGreeceAdapter(),
    "gcis_taiwan": GcisTaiwanAdapter(),
    "dart_korea": DartKoreaAdapter(),
    "gleif": GleifAdapter(),
    "inpi": InpiAdapter(),
    "sirene": SireneAdapter(),
    "jar_lithuania": JarLithuaniaAdapter(),
    "edr_ukraine": EdrUkraineAdapter(),
    "bg_tr": BgTrAdapter(),
    "cyprus_drcor": CyprusDrcorAdapter(),
    "borme": BormeAdapter(),
    "asic_companies": AsicCompaniesAdapter(),
    "req_quebec": ReqQuebecAdapter(),
    "ccew": CcewAdapter(),
    "ccni": CcniAdapter(),
    "hatvp_lobbying": HatvpLobbyingAdapter(),
    "ica_israel": IcaIsraelAdapter(),
    "si_prs": SiPrsAdapter(),
    "nta_japan": NtaJapanAdapter(),
    "registro_sociedades_argentina": RegistroSociedadesArgentinaAdapter(),
    "oece_rnp": OeceRnpAdapter(),
    "sii_chile": SiiChileAdapter(),
    "sunbiz_florida": SunbizFloridaAdapter(),
    "krs_poland": KrsPolandAdapter(),
    "kvk": KvKAdapter(),
    "malta_mbr": MaltaMbrAdapter(),
    "meip": MeipAdapter(),
    "mca_india": McaIndiaAdapter(),
    "mtender_moldova": MTenderMoldovaAdapter(),
    "prozorro_ukraine": ProzorroUkraineAdapter(),
    "nz_companies": NzCompaniesAdapter(),
    "opencorporates": OpenCorporatesAdapter(),
    "openaleph": OpenAlephAdapter(),
    "opensanctions": OpenSanctionsAdapter(),
    "everypolitician": EveryPoliticianAdapter(),
    "wikidata": WikidataAdapter(),
    "prh": PrhAdapter(),
    "rpo_slovakia": RpoSlovakiaAdapter(),
    "rpvs_slovakia": RpvsSlovakiaAdapter(),
    "ruz_slovakia": RuzSlovakiaAdapter(),
    "sec_edgar": SecEdgarAdapter(),
    "sudreg_croatia": SudregCroatiaAdapter(),
    "ted_eu": TedEuAdapter(),
    "ur_latvia": UrLatviaAdapter(),
    "wikirate": WikirateAdapter(),
    "zefix": ZefixAdapter(),
}

# Sources a provider ships as its own package (Step 4 of the "OpenCheck Out"
# ticket, ``opencheck/plugins.py``): read from the ``opencheck.sources``
# entry points, checked, and taken in beside the built-in adapters. A plugin
# that cannot load, or reuses an id, stops the app here.
from .. import plugins as _plugins  # noqa: E402

_PLUGINS = _plugins.load_plugins(REGISTRY)
_plugins.install(_PLUGINS)
REGISTRY.update({sid: plugin.adapter for sid, plugin in _PLUGINS.items()})

#: Every adapter the code has, whether or not this instance runs it.
ALL_SOURCES: dict[str, SourceAdapter] = dict(REGISTRY)
#: The source ids that came from an installed plugin, not from OpenCheck.
PLUGIN_SOURCES: frozenset[str] = frozenset(_PLUGINS)

#: Sources an instance may never switch off: GLEIF anchors every lookup.
REQUIRED_SOURCES: frozenset[str] = frozenset({"gleif"})


class SourceSelectionError(ValueError):
    """``OPENCHECK_SOURCES_ONLY`` / ``OPENCHECK_SOURCES_OFF`` named something
    the code cannot do. Raised at start-up: a typo must never quietly leave a
    source running, or switch one off nobody meant to."""


def _ids(value: str | None) -> list[str]:
    return [part.strip() for part in (value or "").split(",") if part.strip()]


def select_sources(
    available: Iterable[str], *, only: str | None = "", off: str | None = ""
) -> frozenset[str]:
    """The source ids this instance runs (the instance-settings ticket,
    Step 2). ``only`` blank = every available source; ``off`` is taken away
    after. An unknown id, or switching GLEIF off, raises."""
    known = set(available)
    only_ids, off_ids = _ids(only), _ids(off)
    unknown = sorted({sid for sid in only_ids + off_ids if sid not in known})
    if unknown:
        raise SourceSelectionError(
            "No source has the id " + ", ".join(repr(sid) for sid in unknown)
            + " (OPENCHECK_SOURCES_ONLY / OPENCHECK_SOURCES_OFF). "
            "GET /sources on a default instance lists every id."
        )
    chosen = set(only_ids) | set(REQUIRED_SOURCES) if only_ids else set(known)
    refused = sorted(set(off_ids) & set(REQUIRED_SOURCES))
    if refused:
        raise SourceSelectionError(
            ", ".join(refused) + " cannot be switched off: GLEIF anchors every lookup."
        )
    return frozenset(chosen - set(off_ids))


def _configured_selection() -> frozenset[str]:
    from ..config import get_settings

    settings = get_settings()
    return select_sources(
        ALL_SOURCES,
        only=getattr(settings, "sources_only", ""),
        off=getattr(settings, "sources_off", ""),
    )


_RUNNING = _configured_selection()
#: The sources this instance has switched off, named on ``GET /instance``.
SWITCHED_OFF: frozenset[str] = frozenset(ALL_SOURCES) - _RUNNING
REGISTRY = {sid: adapter for sid, adapter in ALL_SOURCES.items() if sid in _RUNNING}


def _check_share_proprietary() -> None:
    """``OPENCHECK_SHARE_PROPRIETARY`` is read on every export; a wrong id
    stops the app here, at start-up, rather than on the first download."""
    from ..config import get_settings
    from ..proprietary import select_withheld

    select_withheld(REGISTRY, getattr(get_settings(), "share_proprietary", ""))


_check_share_proprietary()


def _check_paid_sources() -> None:
    """``OPENCHECK_ON_DEMAND`` and ``OPENCHECK_CALL_BUDGETS`` (Step 6,
    ``opencheck.paid_sources``): a wrong id or budget stops the app here, so
    a paid source never runs on every lookup, or uncapped, by a typo."""
    from ..config import get_settings
    from ..paid_sources import check_settings

    settings = get_settings()
    check_settings(
        REGISTRY,
        on_demand=getattr(settings, "on_demand", ""),
        call_budgets=getattr(settings, "call_budgets", ""),
    )


_check_paid_sources()

# Tell the SourceHit serializer which sources must not have their raw payload
# redistributed (licence permits derived/BODS output, not bulk raw re-publication).
from . import base as _base  # noqa: E402

_base.RAW_SUPPRESSED_SOURCE_IDS = frozenset(
    sid for sid, adapter in ALL_SOURCES.items() if not adapter.republish_raw
)

#: Display names for source ids that are not registered adapters but do reach
#: user-facing prose. ``icij`` is the one that matters: the Offshore Leaks
#: reconciliation endpoint produces signals without being an adapter, so
#: ``REGISTRY`` cannot name it.
_UNREGISTERED_NAMES = {
    "icij": "ICIJ Offshore Leaks",
    "opencheck": "OpenCheck",
}


def source_display_name(source_id: str) -> str:
    """The registry's own name for a source, for a sentence a reader will see.

    Adapter ids are snake_case slugs, and several of them are wrong as brand
    names however they are prettified — the registry says "OpenSanctions",
    "OpenAleph", "Global Energy Monitor / Climate TRACE". A related-party
    signal read "shares a name with a record on openaleph"; the id belongs in
    ``source_id``, which the same signal already carries, not in the sentence.

    Falls back to the id, which is at least true, rather than to a guess.
    """
    # ALL_SOURCES: a saved report may name a source this instance switched off.
    info = getattr(ALL_SOURCES.get(source_id), "info", None)
    name = getattr(info, "name", None)
    if isinstance(name, str) and name:
        return name
    return _UNREGISTERED_NAMES.get(source_id, source_id)


__all__ = [
    "ALL_SOURCES",
    "PLUGIN_SOURCES",
    "REGISTRY",
    "SWITCHED_OFF",
    "SearchKind",
    "SourceAdapter",
    "SourceHit",
    "SourceInfo",
    "source_display_name",
]
