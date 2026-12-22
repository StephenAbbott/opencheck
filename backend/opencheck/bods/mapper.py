"""Map source payloads to BODS v0.4 statements.

BODS v0.4 statements come in three kinds — entity, person, relationship —
each wrapped in a ``recordDetails`` object. OpenCheck uses deterministic
statement IDs derived from the source adapter ID plus a stable local key,
so re-mapping the same payload always produces the same IDs. This matters
for deduplication across runs and for the visualisation library, which
keys on statement IDs.

Reference: https://standard.openownership.org/en/0.4.0/
"""

from __future__ import annotations

import copy
import re
from typing import Any, Iterator

import pycountry

from ..elf import elf_code, resolve_elf
from ..identifiers import (
    argentine_cuit,
    colombian_nit,
    format_cuit,
    japanese_corporate_number,
    peruvian_ruc,
)
from . import former_names as _former_names
from . import gleif_events as _gleif_events
from . import lifecycle as _lifecycle
from . import liveness as _liveness
from .unique import unique_statements
from .source_ids import SOURCE_ID_KEY
from .annotations import annotate, commenting, pointer, transformation

# Phase 168 moved the statement factories and the two largest per-source
# sections into their own modules; Phase 246 moved every other source's
# section to ``bods/mappers/<country or source>.py``, leaving here only the
# GLEIF mapper (the anchor every lookup starts from), its RA-code and US-state
# tables and the Open Ownership / MEIP passthroughs. Everything is re-exported
# here — including the
# private helpers — because 62 files import them from `bods.mapper`, and
# `sources/probes.py` resolves a mapper by `getattr(mapper, name)`. Moving
# code is not the same as moving its address.
from .statements import (  # noqa: F401  (re-exported: see the module docstring)
    content_addressed,
    BODSBundle,
    SOURCE_NAMES,
    _BO_ASSERTING_SOURCES,
    _CH_UK_COUNTRY_STRINGS,
    _INTEREST_PREFIX,
    _SHARE_BAND_RE,
    _addr,
    _birth_date_precision_note,
    _country_code,
    _country_obj,
    _parse_nature,
    _publication_details_block,
    _source_block,
    _stable_id,
    _statement_date,
    _today,
    is_majority_stake,
    make_entity_statement,
    make_person_statement,
    make_relationship_statement,
    set_beneficial_ownership,
    source_may_assert_beneficial_ownership,
)

from .mappers.ftm import (  # noqa: F401  (re-exported: see the module docstring)
    _FTM_BO_ASSERTING_DATASETS,
    _FTM_EDGE_SCHEMAS,
    _FTM_ENTITY_SCHEMAS,
    _FTM_PERSON_SCHEMAS,
    _FTM_ROLE_TO_INTEREST_TYPE,
    _FTM_SUBJECT,
    _ftm_addresses,
    _ftm_asserts_beneficial_ownership,
    _ftm_edge_interest,
    _ftm_edge_relationships,
    _ftm_entity_statement,
    _ftm_identifiers,
    _ftm_jurisdiction,
    _ftm_percentage,
    _ftm_person_statement,
    _ftm_resolve_nationality,
    _ftm_statement,
    map_everypolitician,
    map_ftm,
    map_openaleph,
    map_opensanctions,
)

from .mappers.wikidata import (  # noqa: F401  (re-exported: see the module docstring)
    _OC_POSITION_TO_INTEREST_TYPE,
    _OC_RELATIONSHIP_TYPE_TO_INTEREST,
    _emit_wikidata_owner,
    _normalise_wikidata_date,
    _oc_build_interests_from_relationship,
    _oc_match_position,
    _oc_parse_network_relationships,
    _wikidata_jurisdiction,
    map_opencorporates,
    map_wikidata,
    retype_oc_officer_interests,
)

from .mappers.companies_house import (  # noqa: F401  (re-exported, Phase 246)
    _CH_PUBLIC,
    CH_OOR,
    CH_TYPE_ELF,
    ch_company_elf,
    _CH_REGISTER,
    _COUNTRY_TEXT_ALIASES,
    _ChCompany,
    _ChPscHop,
    _MANAGING_OFFICIAL_ROLES,
    _PSC_STATEMENT_NO_BO,
    _PSC_STATEMENT_REASON,
    _annotate_verified_people,
    _ch_company_active,
    _ch_add_residence,
    _ch_appointments_are_corporate,
    _ch_appointments_nationalities,
    _ch_appointments_residence,
    _ch_corporate_officer_entity,
    _ch_corporate_officer_statements,
    _ch_director_statements,
    _ch_officer_grouping_note,
    _ch_officer_id,
    _ch_officer_local_id,
    _ch_officer_person_local_id,
    _ch_officer_url,
    _ch_psc_item_identifier,
    _ch_psc_item_note,
    _ch_psc_local_id,
    _ch_psc_statement_statements,
    _corporate_officer_registration_number,
    _country_in_text,
    _country_name,
    _country_text_index,
    _emit_company_statements,
    _map_companies_house_officer,
    _map_corporate_psc,
    _map_individual_psc,
    _profile_addresses,
    _rollup_ch_chains,
    PSC_ITEM_SCHEME,
    PSC_ITEM_SCHEME_NAME,
    map_companies_house,
)
from .mappers.greece import (  # noqa: F401  (re-exported, Phase 246)
    _GEMI_CATEGORY_INTERESTS,
    _GEMI_ISO_DATE,
    _GEMI_MANAGER_TOKENS,
    _GEMI_PARTNER_CLASSES,
    _gemi,
    _gemi_addresses,
    _gemi_date,
    _gemi_identifiers,
    _gemi_interests,
    _gemi_is_past,
    _gemi_partner_class,
    _gemi_person_local_id,
    map_gemi_greece,
)
from .mappers.switzerland import (  # noqa: F401  (re-exported, Phase 246)
    _ZEFIX_CANTON_TO_NAME,
    _ZEFIX_UID_RE,
    _re,
    _zefix_address,
    _zefix_format_uid,
    ehraid_note,
    map_zefix,
)
from .mappers.netherlands import (  # noqa: F401  (re-exported, Phase 246)
    map_kvk,
)
from .mappers.france import (  # noqa: F401  (re-exported, Phase 246)
    _INPI_OTHER_INFLUENCE_CODES,
    _INPI_REGISTER,
    _INPI_ROLE_LABELS,
    _inpi_address,
    _inpi_individu_statements,
    _inpi_residence_country,
    _inpi_role_interest_type,
    _rna,
    _rna_note,
    _SIRENE_STATE_BODY_PREFIXES,
    _sirene,
    _sirene_category_labels,
    _sirene_name,
    map_inpi,
    map_sirene,
    sirene_category_label,
    FR_FORM_ELF,
    FR_OOR,
    inpi_company_elf,
)
from .mappers.sweden import (  # noqa: F401  (re-exported, Phase 246)
    _bv_address,
    map_bolagsverket,
)
from .mappers.croatia import (  # noqa: F401  (re-exported, Phase 246)
    _SUDREG_SOURCE_URL,
    _sudreg_address,
    map_sudreg_croatia,
)
from .mappers.eiti import (  # noqa: F401  (re-exported, Phase 246)
    _EITI_MATCH_METHODS,
    _EITI_SCHEME_BY_COUNTRY,
    _EITI_SOE_URL,
    _EITI_ZAMBIA_PORTAL,
    _eiti_assessment_latest_year,
    _eiti_assessment_lei_match,
    _norm_for_compare,
    _zmw,
    ZM_TPIN_SCHEME,
    map_eiti,
    map_eiti_assessment,
    map_eiti_soe,
    map_eiti_zambia,
    _map_eiti_soe,
    _map_eiti_assessment,
)
from .mappers.estma import (  # noqa: F401  (re-exported)
    ESTMA_SCHEME,
    _map_estma,
    _ESTMA_NRCAN_URL,
    _estma_year_span,
    map_estma,
)
from .mappers.nrgi_noc import (  # noqa: F401  (re-exported)
    NRGI_HOMEPAGE,
    map_nrgi_noc,
    nrgi_year_span,
)
from .mappers.wikirate import (  # noqa: F401  (re-exported, Phase 246)
    _WIKIRATE_IDENTIFIER_SCHEMES,
    map_wikirate,
)
from .mappers.ted import (  # noqa: F401  (re-exported, Phase 246)
    map_ted_eu,
)
from .mappers.find_tender import (  # noqa: F401  (re-exported)
    map_find_tender_uk,
)
from .mappers.greece import (  # noqa: F401  (re-exported, ΚΗΜΔΗΣ)
    _kimdis_eur,
    map_kimdis_greece,
)
from .mappers.australia import (  # noqa: F401  (re-exported, AusTender)
    _austender_aud,
    map_austender,
)
from .mappers.chile import (  # noqa: F401  (re-exported, Phase 280)
    _chilecompra_clp,
    map_chilecompra,
)
from .mappers.estonia import (  # noqa: F401  (re-exported, Phase 246)
    _EE_BO_CONTROL_MAP,
    EE_FORM_ELF,
    EE_OOR,
    ee_company_elf,
    _EE_COUNTRY_FIXUPS,
    _EE_FOREIGN_CODE_SHAPES,
    _EE_HISTORY_DATE,
    _EE_HISTORY_JOIN_NOTES,
    _EE_NO_COUNTRY,
    _EE_OFF_CARD_FOUNDER_LABELS,
    _EE_OFF_CARD_OTHER_LABELS,
    _EE_OFF_CARD_ROLE_MAP,
    _EE_OFF_CARD_SHAREHOLDER_ROLES,
    _EE_OFFICER_ROLE_MAP,
    _EE_STATE_BODY_FORMS,
    _ee_country,
    _ee_country_entry,
    _ee_date,
    _ee_bo_interest,
    _ee_company_parties,
    _ee_company_statement,
    _ee_company_url,
    _ee_foreign_entity,
    _ee_foreign_register_identifier,
    _ee_founder_note,
    _ee_full_name,
    _ee_history_row,
    _ee_history_statements,
    _ee_nationalities,
    _ee_party_key,
    _ee_party_statements,
    _ee_person_id,
    _ee_person_identifiers,
    _ee_residence,
    _ee_scheme_name,
    _ee_share_value,
    _ee_shareholding_interest,
    _ee_status,
    _map_ariregister,
    EE_BO_FALLBACK_CODES,
    EE_STATUS_LABELS,
    EE_ACTIVITY_PERIOD_LABELS,
    EE_STATUS_CHANGE_LABELS,
    EE_SUCCESSION_LABELS,
    EE_RULING_LABELS,
    EE_RULING_SHORT,
    _EE_ORDINALS,
    ee_ruling_label,
    _ee_ruling_note,
    _ee_pledgee_words,
    _ee_pledge_notes,
    _ee_amount,
    _ee_general_notes,
    _ee_general_statements,
    _ee_partner_notes,
    _EE_ACCOUNT_PREFIX,
    _EE_ACCOUNT_WORDS,
    ee_strip_account_prefix,
    _ee_account_prefix_note,
    _ee_strip_statement_name,
    _EE_LIST_WORDS,
    _EE_NAME_DISPLAY,
    _EE_NAME_KEY,
    _EE_NAME_LISTS,
    _ee_add_note,
    _ee_merge_page_people,
    _ee_name_merge_note,
    ee_name_key,
    ee_bo_is_fallback,
    EE_SOLE_TRADER_FORMS,
    ee_is_sole_trader,
    ee_person_role_label,
    map_ariregister,
)
from .mappers.brightquery import (  # noqa: F401  (re-exported, Phase 246)
    _BQ_IDENTIFIER_MAP,
    _BQ_SOURCE_URL,
    _bq_features,
    _bq_get_feature,
    _bq_get_value,
    _bq_other_ids,
    map_brightquery,
)
from .mappers.sec_edgar import (  # noqa: F401  (re-exported, Phase 246)
    _SEC_CUSTODIAL_REPORTER_CODES,
    _iso2_to_country_name,
    _pycountry,
    _join_names,
    _sec_beneficial_ownership,
    map_sec_edgar,
    reports_exit,
)
from .mappers.norway import (  # noqa: F401  (re-exported, Phase 246)
    _BRREG_ROLE_MAP,
    _brreg_address,
    _brreg_full_name,
    _brreg_person_local_id,
    _brreg_unit_role_statements,
    _company_url_brreg,
    map_brreg,
    NO_FORM_ELF,
    NO_OOR,
)
from .mappers.ireland import (  # noqa: F401  (re-exported, Phase 246)
    _CRO_ENTITY_TYPES,
    _CRO_RESOURCE,
    _cro_address,
    _cro_entity_type,
    cro_record_url,
    map_cro,
)
from .mappers.malta import (  # noqa: F401  (re-exported, Phase 246)
    map_malta_mbr,
)
from .mappers.hong_kong import (  # noqa: F401  (re-exported, Phase 246)
    map_cr_hongkong,
)
from .mappers.taiwan import (  # noqa: F401  (re-exported)
    _tw,
    TW_STATUS_LIVENESS,
    TW_FOREIGN_PREFIXES,
    TW_LEGAL_FORMS,
    TW_POSITIONS,
    TW_HOLDINGS_CAVEAT,
    TW_VACANCY_WORDS,
    _TW_BRACKETS,
    tw_vacant_seat,
    tw_vacant_rows,
    tw_foreign_prefix,
    tw_legal_form,
    tw_is_limited_company,
    tw_position,
    tw_holding_denominator,
    tw_holders,
    tw_percentages,
    _tw_holding_details,
    _tw_seat_interest,
    _tw_shareholding_interest,
    _tw_percentage_note,
    _tw_no_percentage_note,
    _tw_entity_details,
    _tw_suspension_note,
    tw_resolved_holder,
    tw_holder_ubn_note,
    map_gcis_taiwan,
)
from .mappers.korea import (  # noqa: F401  (re-exported)
    _kr,
    KR_ORG_TOKENS,
    _LATIN_ORG,
    _ENTITY_RELATIONS,
    KR_RELATION_WORDS,
    _TOTAL_ROWS,
    _SPECIAL_ACCOUNT,
    KR_EXECUTIVE_KINDS,
    KR_SHAREHOLDER_CAVEAT,
    kr_number,
    kr_has_org_token,
    kr_holder_name,
    kr_shareholder_is_entity,
    kr_reporter_is_person,
    kr_name_key,
    kr_relation_words,
    kr_birth_month,
    kr_korean_date,
    kr_executive_kind,
    kr_executive_interests,
    kr_shareholder_rows,
    kr_largest_shareholder,
    kr_latest_major_reports,
    kr_listing_words,
    _type_note,
    map_dart_korea,
)
from .mappers.dominican_republic import (  # noqa: F401  (re-exported)
    DGCP_STATUS_WORDS,
    _dgcp_dop,
    dgcp_status_words,
    map_dgcp_dominican,
)
from .mappers.brazil import (  # noqa: F401  (re-exported, Phase 246)
    _compras_brl,
    map_compras_gov_br,
    _BR_OWNER_KEYWORDS,
    _br_country_code,
    _br_country_index,
    _br_fold,
    _br_interest_type,
    _br_partner_is_entity,
    map_cnpj_brazil,
)
from .mappers.new_zealand import (  # noqa: F401  (re-exported, Phase 246)
    NZ_OOR,
    NZ_TYPE_ELF,
    _nz_ids,
    map_nz_companies,
)
from .mappers.finland import (  # noqa: F401  (re-exported, Phase 246)
    _PRH_ENTITY_TYPES,
    _prh_address,
    _prh_current_name,
    _prh_entity_type,
    map_prh,
    _prh_post_office,
    _prh_company_form,
    _prh_business_lines,
)
from .mappers.latvia import (  # noqa: F401  (re-exported, Phase 246)
    _LV_ENTITY_TYPES,
    _LV_GOVERNING_BODY_INTEREST,
    _lv_date,
    _lv_nationality,
    map_ur_latvia,
)
from .mappers.climatetrace import (  # noqa: F401  (re-exported, Phase 246)
    _GEM_ENTITY_TYPE_MAP,
    _GEM_UNIDENTIFIED_OWNERS,
    _GEM_UNIDENTIFIED_OWNER_IDS,
    _GEM_UNIDENTIFIED_REASON,
    GEM_IMPUTED_SHARE_NOTE,
    _emit_gem_interested_party,
    _gem_entity_type,
    _gem_share,
    _gem_status_note,
    _gem_unidentified_owner,
    _note_imputed_share,
    map_climatetrace,
)
from .mappers.austria import (  # noqa: F401  (re-exported, Phase 246)
    _AT_GMBH,
    _AT_KG,
    _AT_PRIVATSTIFTUNG,
    _at_date_iso,
    map_firmenbuch,
    AT_FORM_ELF,
    AT_OOR,
    at_company_elf,
)
from .mappers.nigeria import (  # noqa: F401  (re-exported, Phase 246)
    _CAC_UNNAMED_DETAILS,
    _CAC_UNNAMED_OWNER,
    _cac_interests,
    _cac_merge_interests,
    _cac_owner_statements,
    map_cac_nigeria,
)
from .mappers.lithuania import (  # noqa: F401  (re-exported, Phase 246)
    _jar_entity_type,
    _map_jar_lithuania,
    map_jar_lithuania,
)
from .mappers.czechia import (  # noqa: F401  (re-exported, Phase 246)
    _ares_party_key,
    _ares_person,
    _ares_stake_number,
    map_ares,
)
from .mappers.poland import (  # noqa: F401  (re-exported, Phase 246)
    map_krs_poland,
)
from .mappers.slovakia import (  # noqa: F401  (re-exported, Phase 246)
    _rpvs_country,
    map_rpo_slovakia,
    map_rpvs_slovakia,
    map_ruz_slovakia,
)
from .mappers.belgium import (  # noqa: F401  (re-exported, Phase 246)
    _BE_SCHEME,
    _BE_SCHEME_NAME,
    map_bce_belgium,
)
from .mappers.canada import (  # noqa: F401  (re-exported, Phase 246)
    _CC_DECLARATIONS,
    _CC_DIRECTNESS,
    _CC_HELD,
    _CC_REASONS,
    _cc_api_names,
    _cc_corp_url,
    _cc_isc_interest,
    _cc_isc_statements,
    _cc_number,
    _cc_party_ref,
    _cc_current_name,
    _cc_index_address,
    map_corporations_canada,
    GRANTS_CANADA_NOTE,
    _GC_SOURCE,
    _gc_cad,
    grants_canada_names_note,
    grants_canada_note,
    map_grants_canada,
    FINTRAC_MSB_NOTE,
    _FM_SCHEMES,
    _FM_SOURCE,
    _fm_registration_sentence,
    _FM_EXPIRY_WORDS,
    _stop,
    fintrac_msb_names_note,
    map_fintrac_msb,
    CA_ACT_ELF,
    CA_OOR,
    ca_act_elf,
)
from .mappers.singapore import (  # noqa: F401  (re-exported, Phase 246)
    _ACRA_LIVE_LABELS,
    _ACRA_PENDING_LABELS,
    _ACRA_TERMINAL_LABELS,
    _acra_address,
    _acra_liveness,
    map_acra_singapore,
)
from .mappers.denmark import (  # noqa: F401  (re-exported, Phase 246)
    CVR_PARTICIPANT_DETAILS,
    CVR_PARTICIPANT_SCHEME,
    CVR_PARTICIPANT_SCHEME_NAME,
    _cvr_participants,
    map_cvr_denmark,
)
from .mappers.cyprus import (  # noqa: F401  (re-exported, Phase 246)
    _CY_ORG_OFFICIAL_TOKENS,
    _CY_POSITION_INTERESTS,
    _CY_SCHEME,
    _CY_SCHEME_NAME,
    _cy_interest,
    _cy_official_is_org,
    map_cyprus_drcor,
)
from .mappers.spain import (  # noqa: F401  (re-exported; the BORME wiring)
    _ES_ENTRY_FIELD,
    _ES_REGISTER,
    ES_SHEET_SCHEME,
    ES_SHEET_SCHEME_NAME,
    _ES_ROLE_INTERESTS,
    _officer_interest,
    _sole_interest,
    map_borme,
)
from .mappers.ccew import (  # noqa: F401  (re-exported; the CCEW charities wiring)
    CCEW_SCHEME,
    CCEW_SCHEME_NAME,
    CH_DIRECTORS_NOTE,
    LINKED_NOTE,
    _sentence_day,
    map_ccew,
)
from .mappers.ccni import (  # noqa: F401  (re-exported; the CCNI charities wiring)
    CCNI_SCHEME,
    CCNI_SCHEME_NAME,
    CCNI_TRUSTEE_NOTE,
    _ni_sentence_day,
    map_ccni,
)
from .mappers.hatvp import (  # noqa: F401  (re-exported; the HATVP lobbying wiring)
    CEASED_REASONS,
    HATVP_REGISTER_NOTE,
    HATVP_SIREN_SCHEME,
    HATVP_SIREN_SCHEME_NAME,
    _hatvp_day,
    client_note,
    map_hatvp_lobbying,
    registrant_note,
)
from .mappers.japan import (  # noqa: F401  (re-exported; the NTA Japan wiring)
    _JP_LEGAL_ENTITY_KINDS,
    _JP_STATE_BODY_KINDS,
    _jp_entity_type,
    _jp_identifier,
    map_nta_japan,
)
from .mappers.israel import (  # noqa: F401  (re-exported; the Israel wiring)
    _FOREIGN_TYPE_CODE,
    _IL_SCHEME,
    _IL_SCHEME_NAME,
    _il_address,
    map_ica_israel,
)
from .mappers.slovenia import (  # noqa: F401  (re-exported; the Slovenia wiring)
    _SI_SCHEME,
    _SI_SCHEME_NAME,
    _si_address,
    map_si_prs,
)
from .mappers.argentina import (  # noqa: F401  (re-exported; the Argentina wiring)
    _AR_ADDRESS_UNKNOWN,
    _AR_SOURCE,
    _ar_address_text,
    _ar_fold,
    _ar_igj_note,
    map_registro_sociedades_argentina,
    AUDIENCIAS_REGISTER_NOTE,
    _AUD_SOURCE,
    audiencias_note,
    map_audiencias_argentina,
)
from .mappers.peru import (  # noqa: F401  (re-exported; the Peru RNP wiring)
    PE_SELF_DECLARATION_NOTE,
    _PE_UNSPECIFIED_REASON,
    _PE_SOURCE,
    _map_oece_rnp,
    _pe_interest,
    _pe_note,
    _pe_since_clause,
    map_oece_rnp,
)
from .mappers.chile import (  # noqa: F401  (re-exported; the Chile SII + RES wiring)
    _CL_RES_FORM_GLOSSES,
    _CL_RES_PARTNERSHIP_FORMS,
    _CL_RES_SHARE_FORMS,
    _CL_SOURCE,
    CL_COMPOSITION_NOTE,
    CL_RES_NOTE,
    _cl_entity_type,
    _cl_interest,
    _cl_interest_kind,
    _cl_jurisdiction,
    _cl_notes,
    _cl_percent,
    _map_sii_chile,
    map_sii_chile,
)
from .mappers.us_fl import (  # noqa: F401  (re-exported; the Florida wiring)
    _FL_SOURCE,
    _fl_address,
    _fl_entity_details,
    _fl_officer_interest,
    map_sunbiz_florida,
    sunbiz_officer_record_id,
)
from .mappers.australia import (  # noqa: F401  (re-exported, Phase 246)
    map_abr_australia,
)
from .mappers.australia import (  # noqa: F401  (re-exported; the ASIC companies wiring)
    ASIC_ARBN_NOTE,
    ASIC_SCHEME,
    ASIC_SCHEME_NAME,
    _asic_day,
    asic_ban_sentence,
    asic_entity_details,
    map_asic_companies,
)
from .mappers.quebec import (  # noqa: F401  (re-exported; the Quebec REQ wiring)
    _req_day,
    _seao_cad,
    map_req_quebec,
    map_seao_quebec,
    req_change_sentence,
    req_entity_details,
    req_related_sentence,
)
from .mappers.india import (  # noqa: F401  (re-exported, Phase 246)
    _MCA_LIVE_STATUSES,
    _MCA_PENDING_STATUSES,
    _MCA_TERMINAL_STATUSES,
    map_mca_india,
)
from .mappers.eiti_bo import (  # noqa: F401  (re-exported, Phase 246)
    _AM_ENTITY_SCHEMES,
    _AM_REGISTER_SCHEME,
    _AM_TIN_SCHEME,
    _BODS02_INTEREST_TYPES,
    _DRC_HONORIFIC_RE,
    _DRC_NATIONALITIES,
    _eiti_bo_armenia_subject_orig_id,
    _eiti_bo_date,
    _eiti_bo_map_armenia,
    _eiti_bo_map_drc,
    _eiti_bo_map_nigeria,
    _norm_or_empty,
    map_eiti_bo,
)
from .mappers.ukraine import (  # noqa: F401  (re-exported, Phase 246)
    _UA_CAPITAL_TOLERANCE,
    _UA_CHAIR_TOKENS,
    _UA_DERIVED_SHARE_POINTER,
    _UA_JURISDICTION,
    _UA_PLACEHOLDER_FOUNDER,
    _UA_PLACEHOLDER_REASON,
    _UA_SCHEME,
    _UA_SCHEME_NAME,
    _derived_share_note,
    _ua_bo_interests,
    _ua_derived_shares,
    _ua_person_or_entity,
    _UA_ORG_TOKENS,
    _UA_ORG_TOKEN_SPLIT,
    founder_is_organisation,
    founder_is_placeholder,
    map_edr_ukraine,
    _prozorro_uah,
    map_prozorro_ukraine,
)
from .mappers.bulgaria import (  # noqa: F401  (re-exported: the Bulgaria Commercial Register ticket)
    BG_COVERAGE_NOTE,
    _BG_JOINED_NOTE,
    _BG_JOINED_NOTES,
    _BG_PARTNER_SHARE_NOTE,
    _BG_RIGHT_TYPES,
    _BG_ROLE_INTERESTS,
    _BG_SCHEME,
    _BG_SCHEME_NAME,
    _BG_SENIOR_MANAGER,
    _BG_SOURCE,
    _bg_amount,
    _bg_name_fold,
    _bg_owner_interests,
    _bg_shorter_form_of,
    _bg_party_key,
    _bg_party_statement,
    _bg_ppa_totals,
    _bg_role_interest,
    _bg_share_from_percent,
    bg_join_keyless,
    bg_partner_shares,
    map_bg_ppa,
    map_bg_tr,
)
from .mappers.romania import (  # noqa: F401  (re-exported, Phase 246)
    RO_CUI_SCHEME,
    RO_CUI_SCHEME_NAME,
    RO_ONRC_SCHEME,
    RO_ONRC_SCHEME_NAME,
    RO_ROLE_INTEREST,
    _RO_PENDING_STATUS,
    _RO_TERMINAL_STATUS,
    _anaf_address,
    _anaf_date,
    _ro_address,
    _ro_country_code,
    _ro_country_index,
    _ro_country_name,
    _ro_fold,
    _ro_liveness,
    map_anaf_romania,
    map_onrc_romania,
    _map_onrc_romania,
)
from .mappers.moldova import (  # noqa: F401  (re-exported, Phase 246)
    MD_IDNO_SCHEME,
    MD_IDNO_SCHEME_NAME,
    _MD_JURISDICTION,
    _md_person_key,
    map_asp_moldova,
    _map_asp_moldova,
    _mtender_mdl,
    map_mtender_moldova,
)
from .mappers.serbia import (  # noqa: F401  (re-exported, Phase 246)
    _RS_JURISDICTION,
    map_apr_serbia,
    _map_apr_serbia,
)
from .mappers.us_dc import (  # noqa: F401  (re-exported, Phase 246)
    _DC_INTEREST_DETAILS,
    _DC_JURISDICTION,
    _DC_UNNAMED_OWNER,
    _dc_business_address,
    _dc_epoch_to_date,
    map_dlcp_dc,
)
from .mappers.colombia import (  # noqa: F401  (re-exported, the Colombia RUES ticket)
    _CONNECTIVES,
    _rues_entity_details,
    _rues_role_details,
    map_rues_colombia,
    rues_legal_form_label,
)
from .mappers.us_pa import (  # noqa: F401  (re-exported, the Pennsylvania ticket)
    _PA_SOURCE,
    _pa_entity_details,
    _pa_interest,
    map_pa_dos,
)
from .mappers.us_ny import (  # noqa: F401  (re-exported, Phase 263)
    _NY_LIVE_STATUSES,
    _NY_TERMINAL_STATUSES,
    _ny_entity_details,
    _ny_role_details,
    map_ny_dos,
    ny_ceo_local_id,
    ny_ceo_statement_id,
    NY_OOR,
    NY_TYPE_ELF,
)
from .mappers.us_ct import (  # noqa: F401  (re-exported, the Connecticut wiring)
    UNDESIGNATED_DETAILS,
    _CT_DESIGNATION_INTEREST,
    _CT_SOURCE,
    _ct_entity_details,
    ct_principal_interests,
    ct_principal_local_id,
    ct_principal_record_id,
    map_ct_sots,
)
from .mappers.mongolia import (  # noqa: F401  (re-exported, the Mongolia wiring)
    MN_NATIONALITY_CODES,
    MN_STATUS_LIVE,
    MN_STATUS_PENDING,
    MN_STATUS_TERMINAL,
    _MN_ACTIVE,
    _MN_SOURCE,
    _ROLE_WORDS,
    _mn_interest,
    _mn_is_ended,
    _mn_party_register_number,
    _mn_register_identifiers,
    map_burtgel_mongolia,
    mn_nationality,
)


def ch_person_statement_id(company_number: str, officer: dict[str, Any]) -> str:
    """The ``statementId`` :func:`_ch_director_statements` gives this officer.

    Public because the Time Machine needs it: a board row on the History tab
    addresses the same person the graph draws, and the only safe way to know
    that id is to derive it the way the mapper does (Phase 198). Deriving it
    anywhere else would be two spellings of one identity, which is the class
    of bug Phase 193 spent a phase removing.
    """
    return _stable_id(
        "companies_house", "person", _ch_officer_person_local_id(company_number, officer)
    )


# ----------------------------------------------------------------------
# GLEIF → BODS
# ----------------------------------------------------------------------
#
# Mirrors OpenOwnership's canonical GLEIF → BODS pipeline
# (https://github.com/openownership/bods-gleif-pipeline):
#
# * Subject entity: one ``registeredEntity`` statement, identified by LEI
#   (``XI-LEI``) and by the GLEIF ``RegistrationAuthority`` scheme when
#   the record carries a ``registeredAt.id`` (e.g. ``RA000585`` for UK
#   Companies House).
# * Each accounting consolidation parent (direct / ultimate) → one entity
#   statement for the parent + one relationship statement with an
#   ``otherInfluenceOrControl`` interest. ``beneficialOwnershipOrControl``
#   is always ``false`` — LEI-RR captures accounting consolidation, not
#   beneficial ownership.
# * Reporting exceptions (``NO_LEI``, ``NATURAL_PERSONS``,
#   ``NON_CONSOLIDATING`` etc.) produce a bridging statement
#   (``anonymousEntity`` or ``unknownPerson``) plus a relationship whose
#   interest ``details`` carry the GLEIF exception reason — so companies
#   that report "my parent is a natural person" don't silently disappear.

# ---------------------------------------------------------------------------
# RA code → org-id.guide scheme code
#
# Maps GLEIF Registration Authority codes to org-id.guide list identifiers so
# that national company numbers are emitted with a proper ``scheme`` in BODS
# entity statements rather than with ``scheme: ""``.
#
# Source of truth for RA codes: https://api.gleif.org/api/v1/registration-authorities/<RA>
# Source of truth for org-id codes: https://org-id.guide
#
# Extend this dict as further jurisdictions are confirmed.  Unknown RA codes
# fall through to a blank scheme with schemeName "GLEIF Registration Authorities List".
# ---------------------------------------------------------------------------
_GLEIF_RA_TO_ORG_ID: dict[str, tuple[str, str]] = {
    # Estonia — Commercial Register (Äriregister, RIK). EE-RIK until Phase
    # 239, while the ariregister adapter wrote EE-ARIREGISTER for the same
    # registry code, so the two never corroborated. The scheme follows the
    # adapter (the Hong Kong / DC rule).
    "RA000181": ("EE-ARIREGISTER", "Estonian e-Business Register (Äriregister)"),
    # France — Sirene (INSEE)
    "RA000189": ("FR-INSEE", "Sirene — Institut National de la Statistique et des Études Économiques (France)"),
    # France — Registre du Commerce et des Sociétés (Infogreffe). Its
    # ``registeredAs`` is the same SIREN INSEE issues (8,145 active LEIs,
    # plain or grouped in threes, 2026-09-11), so it takes the same scheme —
    # the Hong Kong and Swiss precedent: the scheme follows the number, not
    # the authority. One scheme also keeps one FullCheck hop for France.
    "RA000192": ("FR-INSEE", "SIREN — Registre du Commerce et des Sociétés, Infogreffe (France)"),
    # France — Registre national des entreprises (INPI), added in GLEIF's RA
    # list v1.9 (30 Sept 2026). The RNE keys every company on the SIREN, so
    # the scheme follows the number again (Phase 265). No LEI files under it
    # yet; claiming it now keeps the first ones from exporting ``RA001129`` as
    # their scheme and missing the INPI corroboration.
    "RA001129": ("FR-INSEE", "SIREN — Registre national des entreprises, INPI (France)"),
    # United States — District of Columbia Corporations Division (DLCP).
    # ``registeredAs`` is the file number on 502 of the 726 US-DC LEI records
    # (2026-09-18). The scheme is the ISO 3166-2 subdivision code, matching
    # what ``_US_STATE_REGISTRY_NAMES`` already stamps on a DC entity reached
    # through GLEIF — one scheme, so the two sources corroborate each other
    # rather than each asserting an identifier the other appears to lack.
    "RA000601": ("US-DC", "District of Columbia Department of Licensing and Consumer Protection"),
    # United States — New York Department of State, Division of Corporations
    # (Phase 263). ``registeredAs`` is the bare DOS ID on 13,442 of the 16,819
    # US-NY LEI records (2026-09-29) — and on 53 records in OTHER
    # jurisdictions: foreign companies authorised in New York, such as
    # Quantexa Inc (US-DE, 5215193). Until this entry the jurisdiction
    # fallback below labelled those numbers ``US-DE``, i.e. as Delaware file
    # numbers. The scheme follows the number, not the jurisdiction.
    "RA000628": ("US-NY", "New York Department of State, Division of Corporations"),
    # United States — Florida Department of State, Division of Corporations
    # (Sunbiz; the Florida wiring, 30 Oct 2026). ``registeredAs`` is the
    # document number on 12,842 US-FL LEI records — and on 43 elsewhere
    # (foreign companies authorised in Florida), which the jurisdiction
    # fallback labelled with their home state's scheme until this entry.
    "RA000603": ("US-FL", "Florida Department of State, Division of Corporations"),
    # United States — Connecticut Secretary of the State, Business Registry
    # (the Connecticut wiring, 12 Nov 2026). ``registeredAs`` is the
    # seven-digit business ID on 2,572 US-CT LEI records — and on 13
    # elsewhere (companies registered to do business in Connecticut, UBS AG
    # among them). The scheme follows the number, not the jurisdiction.
    "RA000600": ("US-CT", "Connecticut Secretary of the State, Business Registry"),
    # Canada — Quebec, the Registraire des entreprises (the Quebec REQ
    # wiring, 1 Dec 2026). ``registeredAs`` is the bare ten-digit NEQ on
    # every one of the 3,526 ISSUED records under it, 550 of them federal
    # (CBCA) corporations registered in Quebec. Scheme ``CA-QC`` (Stephen's
    # decision 4), the US-CT rule; never a ``REG-CA`` alias.
    "RA000081": ("CA-QC", "Registraire des entreprises du Québec"),
    # United States — Pennsylvania Department of State, Bureau of Corporations
    # (the Pennsylvania ticket, 12 Nov 2026). ``registeredAs`` is the filing
    # number on 2,152 of the 2,153 ISSUED records under it (one is US-CT, a
    # Connecticut company registered in Pennsylvania), bare (``676862``) or
    # zero-padded to ten digits; ``_gleif_entity_statement`` writes it bare,
    # the form the ``pa_dos`` mapper writes.
    "RA000632": ("US-PA", "Pennsylvania Department of State, Bureau of Corporations"),
    # United States — New York State Department of Financial Services,
    # Registry of insurance companies. Its ``registeredAs`` is an NAIC company
    # code (ShelterPoint Life, 81434), not a DOS ID, so it must NOT take the
    # jurisdiction fallback's ``US-NY``: that scheme is a register hop to the
    # Department of State since Phase 263, and an NAIC code looked up there
    # either misses or reaches an unrelated entity. It keeps its RA code, the
    # rule for a register with no org-id code (Stephen, 24 Sept 2026).
    "RA000747": ("RA000747", "New York State Department of Financial Services — Registry of insurance companies"),
    # Netherlands — Kamer van Koophandel (KvK)
    "RA000463": ("NL-KVK", "Netherlands Chamber of Commerce (KvK)"),
    # Sweden — Bolagsverket (Swedish Companies Registration Office). SE-ON
    # until Phase 239; the bolagsverket adapter writes SE-BLV.
    "RA000544": ("SE-BLV", "Swedish Companies Registration Office (Bolagsverket)"),
    # Switzerland — Federal Statistical Office UID Register (uid.admin.ch)
    "RA000548": ("CH-FDJP", "Swiss Commercial Register (Federal Office of Justice)"),
    # Switzerland — Handelsregister / ZEFIX (Federal Office of Justice)
    "RA000549": ("CH-FDJP", "Swiss Commercial Register (Federal Office of Justice)"),
    # United Kingdom — Companies House (England & Wales)
    "RA000585": ("GB-COH", "Companies House"),
    # United Kingdom — Companies House (Northern Ireland)
    "RA000586": ("GB-COH", "Companies House"),
    # United Kingdom — Companies House (Scotland). Missing until 2026-08-28,
    # so Scottish entities carried no scheme code on their BODS identifiers.
    "RA000587": ("GB-COH", "Companies House"),
    # RA000591 = The Pensions Regulator (UK) — not a company registry; no org-id code.
    # Belgium — Crossroads Bank for Enterprises (BCE / KBO)
    "RA000025": ("BE-BCE_KBO", "Crossroads Bank for Enterprises (Belgium)"),
    # Hong Kong — both authorities GLEIF files HK companies under carry the
    # Business Registration Number (the Unique Business Identifier since
    # 27 Dec 2023) in ``registeredAs``: RA000388 Companies Registry and
    # RA000389 Business Registration Office (Inland Revenue Department).
    # Verified on 600 live records, 2026-09-10. Not org-id's HK-CR, which is
    # the old seven-character CR No.
    "RA000388": ("HK-BRN", "Hong Kong Business Registration Number (Unique Business Identifier)"),
    "RA000389": ("HK-BRN", "Hong Kong Business Registration Number (Unique Business Identifier)"),
    # Taiwan — Ministry of Economic Affairs. ``registeredAs`` is the bare
    # 8-digit Unified Business Number on every ISSUED record but three (504
    # checked, 29 Oct 2026). RA001009 (Financial Supervisory Commission)
    # files funds, which the company register lacks, and is left unmapped.
    "RA000551": ("TW-CR", "Unified Business Number (統一編號), Ministry of Economic Affairs company register"),
    # South Korea (the Open DART ticket, 10 Nov 2026). GLEIF files the National
    # Tax Service business registration number under RA000657 (790 ISSUED,
    # "124-81-00998") and the court registry's corporate registration number
    # under RA000419 (208 ISSUED, "110111-6981206"); dart_korea writes the same
    # schemes, so the two corroborate. Neither code is in org-id.guide yet.
    "RA000657": ("KR-BRN", "Business registration number (사업자등록번호), National Tax Service"),
    "RA000419": ("KR-CRN", "Corporate registration number (법인등록번호), court registry"),
    # Singapore — ACRA Business Registry. ``registeredAs`` is the Unique Entity
    # Number on 12,292 of 13,326 active SG LEI records (2026-09-10).
    "RA000523": ("SG-ACRA", "Unique Entity Number (UEN) — Accounting and Corporate Regulatory Authority (Singapore)"),
    # Ukraine — all THREE authorities GLEIF files Ukrainian entities under
    # carry the 8-digit EDRPOU in ``registeredAs`` (verified on all 303 live
    # UA legal-address records, 2026-09-14): RA000567 the ЄДР itself,
    # RA001027 the National Bank, RA001026 the securities commission.
    # Romania — the trade register and the tax register file DIFFERENT
    # numbers, so unlike Hong Kong or Ukraine these two RA codes do NOT
    # share a scheme. RA000497 files the ONRC registration number or the
    # fiscal code with nothing to mark which; RA000719 files a fiscal code,
    # 51/51 in the live sample. Verified on 1,200 records, 2026-09-14.
    "RA000497": ("RO-ONRC", "Registrul Comerțului — National Trade Register Office (Romania)"),
    "RA000719": ("RO-CUI", "Cod Unic de Înregistrare — fiscal code (Romania)"),
    # Moldova — every Moldovan LEI record files the 13-digit IDNO, whichever
    # authority it names (55 legal-address MD records, 2026-09-15): RA000451
    # the State Register of Legal Entities itself, RA000950 the National
    # Commission for Financial Markets, RA000951 the National Bank.
    "RA000451": ("MD-IDNO", "IDNO — State Register of Legal Entities (Moldova)"),
    "RA000950": ("MD-IDNO", "IDNO — State Register of Legal Entities (Moldova)"),
    "RA000951": ("MD-IDNO", "IDNO — State Register of Legal Entities (Moldova)"),
    # Serbia — RA000517 is the Business Registers Agency (APR) and files the
    # 8-digit matični broj: 295 of the 304 RS records, 2026-09-17. RA000518
    # (entrepreneurs) and RA000684 (securities regulator fund numbers) do not
    # file a number APR's company register holds.
    "RA000517": ("RS-APR", "Matični broj — Business Registers Agency (Serbia)"),
    "RA000567": ("UA-EDR", "EDRPOU — Unified State Register (Ukraine)"),
    "RA001026": ("UA-EDR", "EDRPOU — Unified State Register (Ukraine)"),
    "RA001027": ("UA-EDR", "EDRPOU — Unified State Register (Ukraine)"),
    # Bulgaria — the Commercial Register (RA000065), BULSTAT (RA000730, the
    # same number) and the public-benefit non-profit register (RA000731) all
    # file the 9-digit ЕИК. RA000066 (the Financial Supervision Commission)
    # files funds' codes and keeps its own RA code as the scheme.
    "RA000065": ("BG-EIK", "ЕИК — Unified Identification Code (Bulgaria, Registry Agency)"),
    "RA000730": ("BG-EIK", "ЕИК — Unified Identification Code (Bulgaria, Registry Agency)"),
    "RA000731": ("BG-EIK", "ЕИК — Unified Identification Code (Bulgaria, Registry Agency)"),
    # ── Phase 239: every RA code an OpenCheck adapter dispatches on ──────
    # Until then these fell through to ``scheme: ""`` — Equinor exported
    # ``{"id": "923 609 016", "scheme": ""}`` — so a GLEIF record and the
    # register's own record could not corroborate by identifier and FullCheck
    # had no register hop for them. Each scheme is the one the adapter's own
    # mapper writes for the number GLEIF files in ``registeredAs``, so the two
    # meet (the rule RA000192 and the Hong Kong pair already follow). RA codes
    # are the table in CLAUDE.md, verified live against GLEIF 2026-08-28.
    # Norway — Register of Business Enterprises (Foretaksregisteret), and the
    # Central Coordinating Register (Enhetsregisteret), which files the same
    # nine-digit organisation number.
    "RA000472": ("NO-BRC", "Brønnøysund Register Centre — organisation number (Norway)"),
    "RA000473": ("NO-BRC", "Brønnøysund Register Centre — organisation number (Norway)"),
    # Denmark — Central Business Register (Erhvervsstyrelsen)
    "RA000170": ("DK-CVR", "Central Business Register — CVR number (Denmark)"),
    # Ireland — Companies Registration Office
    "RA000402": ("IE-CRO", "Companies Registration Office (Ireland)"),
    # Latvia — Register of Enterprises (Uzņēmumu reģistrs)
    "RA000423": ("LV-UR", "Latvian Register of Enterprises (UR)"),
    # Lithuania — Register of Legal Entities (Registrų centras)
    "RA000430": ("LT-JAR", "Register of Legal Entities (Lithuania)"),
    # Austria — Firmenbuch (BM für Justiz)
    "RA000017": ("AT-FB", "Firmenbuch (Austrian Commercial Register)"),
    # Poland — National Court Register (KRS)
    "RA000484": ("PL-KRS", "National Court Register — KRS number (Poland)"),
    # Slovakia — Business Register; ``registeredAs`` is the IČO, which the
    # rpo_slovakia mapper writes as org-id's SK-ICO (Phase 257; was SK-RPO).
    "RA000526": ("SK-ICO", "Organisation identification number — IČO (Slovakia)"),
    # Canada — federal Corporate Registry (Corporations Canada). The
    # provincial registries (RA000073–RA000085) number differently and take
    # the RA-code fallback below. org-id's CA-CC ("should be used for the
    # Canada Corporation Number"; Phase 257, was CA-CORP).
    "RA000072": ("CA-CC", "Canada Corporation Number (Corporations Canada)"),
    # The CRA's List of Charities files the Business Number with its program
    # account (``119430577RT0001``); the grants_canada wiring, 21 Dec 2026.
    "RA001121": ("CA-BN", "Canada Revenue Agency Business Number"),
    # Croatia — Court Registry (Sudski registar); ``registeredAs`` is the MBS.
    "RA000156": ("HR-MBS", "Court Registry — MBS (Croatia)"),
    # Czechia — Commercial Register (Ministerstvo spravedlnosti); the IČO.
    "RA000163": ("CZ-ICO", "Identification number — IČO (Czechia)"),
    # Slovenia — the Slovenian Business Register (AJPES); ``registeredAs`` is
    # the bare ten-digit registration number on all 3,077 ISSUED records
    # (12 Nov 2026). org-id's SI-PRS, the scheme si_prs's mapper writes.
    "RA000529": ("SI-PRS", "Slovenian Business Register (Poslovni register Slovenije, AJPES)"),
    # England and Wales — the Charity Commission's register; ``registeredAs``
    # is the charity number, with a linked charity's suffix (``1089464-1``),
    # the key the ccew mapper writes (the CCEW charities wiring).
    "RA000589": ("GB-CHC", "Charity Commission for England and Wales"),
    # Northern Ireland — the Charity Commission for Northern Ireland's
    # register; ``registeredAs`` is the bare six-digit charity number on all
    # 146 records (1 Dec 2026), the key the ccni mapper writes. Kept apart
    # from GB-CHC: the two registers' number ranges overlap.
    "RA000701": ("GB-NIC", "Charity Commission for Northern Ireland"),
    # Cyprus — Department of Registrar of Companies and Intellectual Property
    "RA000161": ("CY-DRCOR", "Registrar of Companies (Cyprus)"),
    # Finland — Business Information System (PRH / YTJ); the Y-tunnus.
    "RA000188": ("FI-PRH", "Finnish Patent and Registration Office — Business ID (Y-tunnus)"),
    # Malta — Malta Business Registry
    "RA000443": ("MT-MBR", "Malta Business Registry"),
    # Australia — ASIC's Register of Companies files the ACN; the Australian
    # Business Register (ATO) files the ABN.
    "RA000014": ("AU-ACN", "Australian Company Number (ASIC)"),
    "RA000013": ("AU-ABN", "Australian Business Number (Australian Business Register)"),
    # New Zealand — Companies Office
    "RA000466": ("NZ-COH", "New Zealand Companies Register"),
    # Brazil — Receita Federal CNPJ register; org-id's BR-CNPJ (Phase 257,
    # was BR-RFB, named after the authority rather than the number).
    "RA000681": ("BR-CNPJ", "National Registry of Legal Entities — CNPJ (Brazil)"),
    # India — Ministry of Corporate Affairs (MCA21); the CIN.
    "RA000394": ("IN-MCA", "Ministry of Corporate Affairs — CIN (India)"),
    # Nigeria — Corporate Affairs Commission; the RC number.
    "RA000469": ("NG-CAC", "Corporate Affairs Commission — RC number (Nigeria)"),
    # Greece — General Commercial Registry (ΓΕΜΗ)
    "RA000685": ("GR-GEMI", "General Commercial Registry (ΓΕΜΗ)"),
    # Phase 255: registers GLEIF files numbers under that have an org-id.guide
    # code but no OpenCheck adapter. Until now they fell back to the bare RA
    # code, which libcove reports as an unknown scheme (the five-network
    # check of 28 Sept 2026: Malaysia, the Philippines, Italy, Israel,
    # Panama, Sri Lanka, Pakistan, Japan and Mexico). No adapter claims these
    # RA codes, so no FullCheck register hop follows (``register_hops``).
    # Hamburg's Handelsregister (RA000259) stays on its RA code: org-id's
    # DE-CR wants the court prefix, which ``registeredAs`` does not carry.
    "RA000439": ("MY-SSM", "Companies Commission of Malaysia (SSM)"),
    "RA000483": ("PH-SEC", "Securities and Exchange Commission (Philippines)"),
    "RA000407": ("IT-RI", "Business Register of the Italian Chambers of Commerce (InfoCamere)"),
    "RA000406": ("IL-ROC", "Registrar of Companies (Israel Corporations Authority)"),
    "RA000478": ("PA-PRP", "Public Registry of Panama"),
    "RA000540": ("LK-DRC", "Department of the Registrar of Companies (Sri Lanka)"),
    "RA000475": ("PK-SEC", "Securities and Exchange Commission of Pakistan"),
    "RA001075": ("JP-JCN", "National Tax Agency Corporate Number Publication Site (Japan)"),
    "RA000449": ("MX-RFC", "Federal Taxpayers Registry (Mexico, SAT)"),
}

#: GLEIF's two "no Registration Authority List entry" codes — ``RA999999``
#: (an authority not on the list, named in ``registeredAt.other``) and
#: ``RA888888`` (none available). They take the RA-code fallback like any
#: other unmapped code, with ``other`` as the scheme name where GLEIF gives one.
_GLEIF_UNLISTED_RA_CODES: frozenset[str] = frozenset({"RA999999", "RA888888"})


#: Chilean registration authorities (Phase 280) — see gleif_registration_scheme.
_CL_RA_CODES: frozenset[str] = frozenset(
    {"RA000787", "RA000090", "RA000091", "RA000785", "RA000846"}
)
CL_RUT_SCHEME = "CL-RUT"
CL_RUT_SCHEME_NAME = "RUT — Rol Único Tributario (Chile)"

#: Colombian registration authorities (the Colombia RUES ticket): the RUE
#: (RA000093), the 58 chambers of commerce (RA000094–RA000150) and the
#: Superintendencia Financiera (RA000848). Their issuers file a NIT for most
#: records and a chamber's matrícula number for the rest, so ``CO-RUE`` is
#: asserted only for a value whose DIAN check digit agrees.
_CO_RA_CODES: frozenset[str] = frozenset(
    {f"RA{n:06d}" for n in range(93, 151)} | {"RA000848"}
)
CO_RUE_SCHEME = "CO-RUE"
CO_RUE_SCHEME_NAME = "NIT — Registro Único Empresarial y Social (RUES), Colombia"

#: Argentine registration authorities (the Argentina wiring, 11 Nov 2026):
#: ARCA (RA000009), the Registro Nacional de Sociedades (RA000010) and the
#: CNV (RA000800). All three file the CUIT, bare or hyphenated; about 30
#: RA000010 records file an IGJ number, a provincial number or free text, so
#: ``AR-CUIT`` is asserted only for a value whose check digit agrees.
_AR_RA_CODES: frozenset[str] = frozenset({"RA000009", "RA000010", "RA000800"})
AR_CUIT_SCHEME = "AR-CUIT"
AR_CUIT_SCHEME_NAME = "CUIT — Clave Única de Identificación Tributaria (Argentina)"

#: Peruvian registration authorities (the Peru RNP wiring, 12 Nov 2026):
#: SUNAT (RA000689), SUNARP (RA000482), the SMV (RA000979) and the SBS
#: (RA000980). All four file the RUC for some records; SUNARP also files a
#: partida and the SMV and SBS their own codes, so ``PE-RUC`` is asserted
#: only for an 11-digit value whose check digit agrees.
_PE_RA_CODES: frozenset[str] = frozenset({"RA000689", "RA000482", "RA000979", "RA000980"})
PE_RUC_SCHEME = "PE-RUC"
PE_RUC_SCHEME_NAME = "RUC — Registro Único de Contribuyentes (SUNAT, Peru)"

#: Japan's Legal Affairs Bureau (RA000412, the NTA Japan wiring) files the
#: 12-digit 会社法人等番号 (``0210-01-021865``); the 13-digit corporate number
#: (``JP-JCN``) is that number with a check digit in front, which OpenCheck
#: computes. Asserted only for a value of that shape; anything else keeps the
#: RA code. RA001075 files the 13 digits itself and is in the table above.
_JP_RA_CODES: frozenset[str] = frozenset({"RA000412"})
JP_JCN_SCHEME = "JP-JCN"
JP_JCN_SCHEME_NAME = "National Tax Agency Corporate Number Publication Site (Japan)"

#: Spanish registration authorities (the BORME wiring, 30 Nov 2026): the
#: Registro Mercantil (RA000533) files the Registradores' 13-digit id, the
#: Registro Mercantil Central (RA000780) and the Agencia Tributaria
#: (RA000535) the NIF. BORME publishes neither — it keys a company on its
#: register sheet and name — so the ``borme`` adapter joins on the name and
#: no scheme here may alias to it. Each keeps its RA code as the scheme
#: (the fallback below); listed here, absent from ``_GLEIF_RA_TO_ORG_ID``, so
#: no FullCheck register hop is built from them.
_ES_RA_CODES: frozenset[str] = frozenset({"RA000533", "RA000780", "RA000535"})

#: Mongolian registration authorities (the Mongolia wiring, 10 Dec 2026): the
#: State Registration Office (RA000454) and the Financial Regulatory Commission
#: (RA000952). Both file the 7-digit register number for most records and the
#: 10-digit state registration number for some, so ``MN-REG`` is asserted only
#: for seven digits and ``MN-SRN`` for ten; anything else keeps the RA code.
_MN_RA_CODES: frozenset[str] = frozenset({"RA000454", "RA000952"})
MN_REG_SCHEME = "MN-REG"
MN_SRN_SCHEME = "MN-SRN"

#: RA codes whose scheme is decided by the value, not the code (Phase 280) —
#: so they are absent from ``_GLEIF_RA_TO_ORG_ID`` on purpose.
_GLEIF_VALUE_SCHEMED_RA: frozenset[str] = (
    _CL_RA_CODES | _CO_RA_CODES | _AR_RA_CODES | _PE_RA_CODES | _JP_RA_CODES | _ES_RA_CODES
    | _MN_RA_CODES
)


def chilean_rut(value: str | None) -> str | None:
    """A valid RUT written as Chilean documents print it (``76.338.588-4``),
    or None. The check digit is mod 11 over weights 2..7 from the right."""
    text = re.sub(r"[.\s]", "", str(value or "")).upper()
    match = re.fullmatch(r"(\d{6,9})-?([\dK])", text)
    if not match:
        return None
    body, dv = match.group(1).lstrip("0"), match.group(2)
    if not body:
        return None
    total, weight = 0, 2
    for digit in reversed(body):
        total += int(digit) * weight
        weight = 2 if weight == 7 else weight + 1
    expected = 11 - total % 11
    if {11: "0", 10: "K"}.get(expected, str(expected)) != dv:
        return None
    return f"{int(body):,}".replace(",", ".") + f"-{dv}"


def normalise_registered_as(value: Any) -> str:
    """GLEIF's ``registeredAs`` as a register writes it (Phase 239).

    GLEIF files what each LEI issuer typed: "923 609 016" for a Norwegian
    organisation number, "542 051 180" for a SIREN, "052 266 823" for an ACN.
    A number that is all digits once its spaces go is written without them —
    the form every one of those registers publishes, so a spaced copy never
    met its own register's record. Anything else keeps single spaces, because
    for some registers the space is part of the number (Malta's "C 83807").
    """
    text = " ".join(str(value or "").split())
    compact = text.replace(" ", "")
    return compact if compact.isdigit() else text


def gleif_registration_scheme(
    ra_id: str,
    jurisdiction_code: str | None,
    other: str | None = None,
    registered_as: str = "",
) -> tuple[str, str]:
    """``(scheme, schemeName)`` for a number GLEIF files under ``ra_id``.

    0. New Zealand's Companies Office (RA000466) files the 13-digit NZBN on
       most records and the company number on the rest; the value says
       which (sampled live, 24 Sept 2026). Chile is the same shape (Phase
       280): every Chilean RA files the RUT for some records, and RA000090 /
       RA000091 file Registro de Comercio inscriptions ("fojas … número …")
       for others, so ``CL-RUT`` is asserted only for a value that passes the
       RUT check digit. Deliberately **not** in ``_GLEIF_RA_TO_ORG_ID``: that
       table also drives ``register_hops``, and the one adapter keyed on the
       RUT (``chilecompra``) is procurement, not a register to hop through.

    1. An RA code in ``_GLEIF_RA_TO_ORG_ID`` → its org-id scheme.
    2. An unmapped RA in a US state → the ISO 3166-2 subdivision code
       (org-id.guide has no per-state entries; see ``_US_STATE_REGISTRY_NAMES``).
    3. Anything else → **the RA code itself** (Stephen, 24 Sept 2026). A blank
       scheme told a reader nothing and let no two statements corroborate;
       ``REG-<country>`` was rejected because ``register_hops`` aliases it to
       the country's one register, and a fund code or a provincial number
       would then be looked up on a register that did not issue it. The RA
       code is exactly what GLEIF asserts — which authority issued the number
       — and cannot alias to anything.
    """
    ra = (ra_id or "").strip().upper()
    if ra == "RA000466" and re.fullmatch(r"94\d{11}", registered_as or ""):
        return "NZ-NZBN", "New Zealand Business Number"
    if ra in _CL_RA_CODES and chilean_rut(registered_as):
        return CL_RUT_SCHEME, CL_RUT_SCHEME_NAME
    if ra in _CO_RA_CODES and colombian_nit(registered_as):
        return CO_RUE_SCHEME, CO_RUE_SCHEME_NAME
    if ra in _AR_RA_CODES and argentine_cuit(registered_as):
        return AR_CUIT_SCHEME, AR_CUIT_SCHEME_NAME
    if ra in _PE_RA_CODES and peruvian_ruc(registered_as):
        return PE_RUC_SCHEME, PE_RUC_SCHEME_NAME
    if ra in _JP_RA_CODES and japanese_corporate_number(registered_as):
        return JP_JCN_SCHEME, JP_JCN_SCHEME_NAME
    if ra in _MN_RA_CODES and re.fullmatch(r"\d{7}|\d{10}", registered_as or ""):
        from ..sources.burtgel_mongolia import (
            MN_REG_SCHEME_NAME,
            MN_SRN_SCHEME_NAME,
        )

        if len(registered_as) == 7:
            return MN_REG_SCHEME, MN_REG_SCHEME_NAME
        return MN_SRN_SCHEME, MN_SRN_SCHEME_NAME
    if ra in _GLEIF_RA_TO_ORG_ID:
        return _GLEIF_RA_TO_ORG_ID[ra]
    jur = (jurisdiction_code or "").strip().upper()
    if jur.startswith("US-") and ra not in _GLEIF_UNLISTED_RA_CODES:
        return jur, _US_STATE_REGISTRY_NAMES.get(jur, f"{jur} company registry")
    other_name = (other or "").strip()
    if ra in _GLEIF_UNLISTED_RA_CODES and other_name:
        return ra, other_name
    return ra, f"GLEIF Registration Authorities List — {ra}"

# ---------------------------------------------------------------------------
# US state company registries
#
# org-id.guide does not carry per-state entries for US company registries.
# GLEIF uses state-level ISO 3166-2 subdivision codes as jurisdiction codes
# (e.g. "US-DE" for Delaware) and assigns a separate RA code to each state
# registry (e.g. RA000602 for Delaware Division of Corporations).
#
# Rather than enumerate all 50+ GLEIF RA codes in _GLEIF_RA_TO_ORG_ID, we
# resolve US-jurisdiction entities by cross-referencing the entity's
# ``jurisdiction`` field: when the RA code is unknown and the jurisdiction
# starts with "US-", we use the ISO 3166-2 subdivision code itself as the
# BODS identifier ``scheme`` and look up the official registry name here.
#
# Scheme example:  {"id": "3954875", "scheme": "US-DE",
#                   "schemeName": "Delaware Division of Corporations"}
# ---------------------------------------------------------------------------
_US_STATE_REGISTRY_NAMES: dict[str, str] = {
    "US-AL": "Alabama Secretary of State",
    "US-AK": "Alaska Division of Corporations, Business & Professional Licensing",
    "US-AZ": "Arizona Corporation Commission",
    "US-AR": "Arkansas Secretary of State",
    "US-CA": "California Secretary of State",
    "US-CO": "Colorado Secretary of State",
    "US-CT": "Connecticut Secretary of State",
    "US-DC": "District of Columbia Department of Licensing and Consumer Protection",
    "US-DE": "Delaware Division of Corporations",
    "US-FL": "Florida Division of Corporations",
    "US-GA": "Georgia Secretary of State",
    "US-HI": "Hawaii Department of Commerce and Consumer Affairs",
    "US-ID": "Idaho Secretary of State",
    "US-IL": "Illinois Secretary of State",
    "US-IN": "Indiana Secretary of State",
    "US-IA": "Iowa Secretary of State",
    "US-KS": "Kansas Secretary of State",
    "US-KY": "Kentucky Secretary of State",
    "US-LA": "Louisiana Secretary of State",
    "US-ME": "Maine Secretary of State",
    "US-MD": "Maryland Department of Assessments and Taxation",
    "US-MA": "Massachusetts Secretary of State",
    "US-MI": "Michigan Department of Licensing and Regulatory Affairs",
    "US-MN": "Minnesota Secretary of State",
    "US-MS": "Mississippi Secretary of State",
    "US-MO": "Missouri Secretary of State",
    "US-MT": "Montana Secretary of State",
    "US-NE": "Nebraska Secretary of State",
    "US-NV": "Nevada Secretary of State",
    "US-NH": "New Hampshire Secretary of State",
    "US-NJ": "New Jersey Division of Revenue and Enterprise Services",
    "US-NM": "New Mexico Secretary of State",
    "US-NY": "New York Department of State",
    "US-NC": "North Carolina Secretary of State",
    "US-ND": "North Dakota Secretary of State",
    "US-OH": "Ohio Secretary of State",
    "US-OK": "Oklahoma Secretary of State",
    "US-OR": "Oregon Secretary of State",
    "US-PA": "Pennsylvania Department of State",
    "US-PR": "Puerto Rico Department of State",
    "US-RI": "Rhode Island Department of State",
    "US-SC": "South Carolina Secretary of State",
    "US-SD": "South Dakota Secretary of State",
    "US-TN": "Tennessee Secretary of State",
    "US-TX": "Texas Secretary of State",
    "US-UT": "Utah Division of Corporations and Commercial Code",
    "US-VT": "Vermont Secretary of State",
    "US-VA": "Virginia State Corporation Commission",
    "US-WA": "Washington Secretary of State",
    "US-WV": "West Virginia Secretary of State",
    "US-WI": "Wisconsin Department of Financial Institutions",
    "US-WY": "Wyoming Secretary of State",
}

# Reporting-exception reasons — GLEIF Level 2 Reporting Exceptions Format 2.1
# (https://www.gleif.org/en/lei-data/access-and-use-lei-data/level-2-data-reporting-exceptions-2-1-format)
# and the GLEIF Reporting Exception Ontology
# (https://www.gleif.org/ontology/v1.0/ReportingException/).
#
# Modelling follows the Open Ownership / Open Data Services GLEIF → BODS
# pipeline (https://github.com/openownership/bods-gleif-pipeline): each
# exception produces a bridging person/entity statement plus a relationship
# whose interest ``details`` carry the exception reason, and every statement
# created from an exception carries a ``commenting`` annotation naming the
# reason — so companies that report "my parent is a natural person" don't
# silently disappear, and consumers can tell an exception bridge from a
# real party.
#
# BODS types are chosen per reason:
# * ``unknownPerson`` — NATURAL_PERSONS / NO_KNOWN_PERSON: any controlling
#   party is a natural person GLEIF does not identify (only entities carry
#   LEIs), or no controlling person is known at all.
# * ``unknownEntity`` — NO_LEI / NON_CONSOLIDATING: a parent entity exists
#   but is not identified in GLEIF (no LEI, or outside the accounting
#   consolidation net). Not *anonymised* — merely not identified here.
# * ``anonymousEntity`` — NON_PUBLIC and its five deprecated variants: a
#   consolidating parent exists and is known but is deliberately withheld
#   from publication. This is the only genuinely opacity-relevant family
#   (see ``risk._opaque_ownership_signals``).
#
# Exception reason → (interested_party_type, person_type or entity_type,
#                     bridge display name, human-readable details).
_GLEIF_EXCEPTION_REASONS = {
    "NATURAL_PERSONS": (
        "person",
        "unknownPerson",
        "Natural person(s) (GLEIF reporting exception)",
        "GLEIF reporting exception NATURAL_PERSONS: the entity is controlled"
        " by natural person(s) without any intermediate legal entity meeting"
        " the definition of accounting consolidating parent",
    ),
    "NO_KNOWN_PERSON": (
        "person",
        "unknownPerson",
        "No known controlling person (GLEIF reporting exception)",
        "GLEIF reporting exception NO_KNOWN_PERSON: there is no known person"
        " controlling the entity (e.g. diversified shareholding)",
    ),
    "NO_LEI": (
        "entity",
        "unknownEntity",
        "Parent without an LEI (GLEIF reporting exception)",
        "GLEIF reporting exception NO_LEI: a parent exists but does not"
        " consent to have an LEI, so it is not identified in GLEIF",
    ),
    "NON_CONSOLIDATING": (
        "entity",
        "unknownEntity",
        "Non-consolidating parent (GLEIF reporting exception)",
        "GLEIF reporting exception NON_CONSOLIDATING: the entity is"
        " controlled by legal entities not subject to preparing consolidated"
        " financial statements",
    ),
    "NON_PUBLIC": (
        "entity",
        "anonymousEntity",
        "Undisclosed parent (GLEIF reporting exception)",
        "GLEIF reporting exception NON_PUBLIC: a parent exists but the"
        " relationship is non-public and is not disclosed",
    ),
    # The five reasons below were deprecated in Reporting Exceptions Format
    # 2.1 and consolidated under NON_PUBLIC from 2022-03-01; they are kept
    # for records that still carry the old codes.
    "BINDING_LEGAL_COMMITMENTS": (
        "entity",
        "anonymousEntity",
        "Undisclosed parent (GLEIF reporting exception)",
        "GLEIF reporting exception BINDING_LEGAL_COMMITMENTS (deprecated,"
        " now NON_PUBLIC): binding legal commitments prevent disclosure of"
        " the parent",
    ),
    "LEGAL_OBSTACLES": (
        "entity",
        "anonymousEntity",
        "Undisclosed parent (GLEIF reporting exception)",
        "GLEIF reporting exception LEGAL_OBSTACLES (deprecated, now"
        " NON_PUBLIC): obstacles in laws or regulations prevent disclosure"
        " of the parent",
    ),
    "DISCLOSURE_DETRIMENTAL": (
        "entity",
        "anonymousEntity",
        "Undisclosed parent (GLEIF reporting exception)",
        "GLEIF reporting exception DISCLOSURE_DETRIMENTAL (deprecated, now"
        " NON_PUBLIC): disclosure would be detrimental to the entity or its"
        " parent",
    ),
    "DETRIMENT_NOT_EXCLUDED": (
        "entity",
        "anonymousEntity",
        "Undisclosed parent (GLEIF reporting exception)",
        "GLEIF reporting exception DETRIMENT_NOT_EXCLUDED (deprecated, now"
        " NON_PUBLIC): detriment to the parent from disclosure could not be"
        " excluded",
    ),
    "CONSENT_NOT_OBTAINED": (
        "entity",
        "anonymousEntity",
        "Undisclosed parent (GLEIF reporting exception)",
        "GLEIF reporting exception CONSENT_NOT_OBTAINED (deprecated, now"
        " NON_PUBLIC): the parent's consent to disclose the relationship"
        " was not obtained",
    ),
}

#: Reasons whose bridge party is deliberately withheld (a parent exists,
#: consolidates, and is known — but is not published). Imported by
#: ``risk.py`` to drive the OPAQUE_OWNERSHIP classification.
# GLEIF's entity category FUND, said in ``entityType.details`` of the GLEIF
# entity statement (the unit-trust ticket, 7 Dec 2026). The risk engine reads
# it: a subject GLEIF files as a fund draws no TRUST_OR_ARRANGEMENT about its
# own legal form ("Unit Trust"). ``entityType.subtype`` is a closed codelist
# with no fund value, so the words go in ``details``.
GLEIF_FUND_DETAILS = "Fund (GLEIF entity category FUND)"


GLEIF_UNDISCLOSED_REASONS: frozenset[str] = frozenset(
    {
        "NON_PUBLIC",
        "BINDING_LEGAL_COMMITMENTS",
        "LEGAL_OBSTACLES",
        "DISCLOSURE_DETRIMENTAL",
        "DETRIMENT_NOT_EXCLUDED",
        "CONSENT_NOT_OBTAINED",
    }
)

_EXCEPTION_DETAILS = re.compile(r"^GLEIF reporting exception:?\s*([A-Z_]+)")


def gleif_reporting_exception(rel: dict[str, Any]) -> dict[str, Any] | None:
    """Read back a relationship :func:`_gleif_exception_statements` wrote.

    Returns ``{"level", "reason", "meaning", "undisclosed"}`` for a GLEIF
    reporting-exception bridge, ``None`` for any other relationship. A bridge
    is a filing that GLEIF has no parent to name, never a party: a reader that
    draws parties (the MCP ownership map) states it in words instead.
    Recognised from what OpenCheck itself wrote — a GLEIF statement whose
    interest details open with the exception sentence — so another
    publisher's unknown-party statements are never mistaken for one.
    """
    if rel.get("recordType") != "relationship":
        return None
    src = rel.get("source") or {}
    from_gleif = src.get("opencheckSourceId") == "gleif"
    if not from_gleif and src.get("description") != SOURCE_NAMES.get("gleif"):
        return None
    for interest in (rel.get("recordDetails") or {}).get("interests") or []:
        m = _EXCEPTION_DETAILS.match(str(interest.get("details") or ""))
        if not m:
            continue
        reason = m.group(1)
        meaning = _GLEIF_EXCEPTION_REASONS.get(reason, (None, None, None, ""))[3]
        meaning = meaning.split(": ", 1)[1] if ": " in meaning else meaning
        return {
            "level": "direct" if interest.get("directOrIndirect") == "direct" else "ultimate",
            "reason": reason,
            "meaning": meaning,
            "undisclosed": reason in GLEIF_UNDISCLOSED_REASONS,
        }
    return None


@content_addressed
def map_gleif(bundle: dict[str, Any]) -> BODSBundle:
    """Map a GLEIF adapter bundle to BODS v0.4 statements.

    Input shape matches ``GleifAdapter.fetch`` output:

        {
          "lei": ...,
          "record": {...},                            # Level 1 CDF
          "direct_parent": {...} | None,              # Level 2 RR
          "ultimate_parent": {...} | None,            # Level 2 RR
          "direct_parent_exception": {...} | None,    # Reporting exception
          "ultimate_parent_exception": {...} | None,  # Reporting exception
        }
    """
    result = BODSBundle()

    record = bundle.get("record") or {}
    subject_attrs = record.get("attributes") or record
    subject_entity_block = subject_attrs.get("entity") or {}
    lei = (
        bundle.get("lei")
        or subject_attrs.get("lei")
        or record.get("id")
        or ""
    )
    if not lei:
        return result

    subject_url = f"https://www.gleif.org/lei/{lei}"
    # The subject record's own last-update date. Since Phase 313 a Level 2
    # relationship is dated by its own RR record; this is the fallback for a
    # parent edge (the subject reports it) when no RR record was read, and the
    # date of the reporting-exception statements, which have no record of
    # their own.
    subject_statement_date = _gleif_registration_date(subject_attrs)
    subject_statement = _gleif_entity_statement(
        lei, subject_entity_block, subject_url, attrs=subject_attrs
    )
    result.statements.append(subject_statement)
    subject_sid = subject_statement["recordId"]

    for kind, parent, exception in (
        (
            "direct",
            bundle.get("direct_parent"),
            bundle.get("direct_parent_exception"),
        ),
        (
            "ultimate",
            bundle.get("ultimate_parent"),
            bundle.get("ultimate_parent_exception"),
        ),
    ):
        if parent:
            result.extend(
                _gleif_parent_statements(
                    lei, subject_sid, kind, parent, subject_statement_date,
                    rr=bundle.get(f"{kind}_parent_relationship"),
                )
            )
        elif exception:
            result.extend(
                _gleif_exception_statements(
                    lei, subject_sid, kind, exception, subject_statement_date
                )
            )

    head_office = bundle.get("head_office")
    if head_office:
        result.extend(
            _gleif_head_office_statements(
                lei, subject_sid, head_office, subject_statement_date,
                rr=bundle.get("head_office_relationship"),
            )
        )

    child_rrs = bundle.get("direct_child_relationships") or {}
    for child in bundle.get("direct_children") or []:
        child_attrs = child.get("attributes") or child
        child_lei = (child_attrs.get("lei") or child.get("id") or "").upper()
        result.extend(
            _gleif_child_statements(
                lei, subject_sid, child, rr=child_rrs.get(child_lei)
            )
        )

    # When the direct and the ultimate parent are the same LEI (John Swire &
    # Sons for Swire Pacific, DBS Group Holdings for DBS Bank), both passes
    # emit that parent's statement under the same statementId. The two
    # relationships already point at it; keep one party statement for both
    # (Phase 235). Reporting-exception bridges are keyed by kind and stay two:
    # GLEIF does not say a direct and an ultimate exception are one party.
    result.statements = unique_statements(result.statements)
    return result


def _gleif_parent_statements(
    lei: str,
    subject_sid: str,
    kind: str,
    parent: dict[str, Any],
    subject_statement_date: str | None = None,
    *,
    rr: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Emit entity + relationship statements for one GLEIF Level 2 parent.

    ``rr`` is the relationship (RR) record (Phase 313): its
    ``registration.lastUpdateDate`` dates the statement and its
    ``RELATIONSHIP_PERIOD`` the interest. GLEIF's parent endpoints return the
    *parent's* Level 1 record, which says nothing about the relationship, so
    without an RR record the statement falls back to
    ``subject_statement_date`` — the subject's own Level 1 date, since the
    subject is the start node that reports the relationship.
    """
    parent_attrs = parent.get("attributes") or parent
    parent_entity_block = parent_attrs.get("entity") or {}
    parent_lei = parent_attrs.get("lei") or parent.get("id") or ""
    if not parent_lei:
        return []

    parent_url = f"https://www.gleif.org/lei/{parent_lei}"
    parent_statement = _gleif_entity_statement(
        parent_lei, parent_entity_block, parent_url, attrs=parent_attrs
    )
    rel = _gleif_child_relationship(
        local_id=f"{lei}:{kind}-parent:{parent_lei}",
        child_sid=subject_sid,
        parent_sid=parent_statement["recordId"],
        direct=kind == "direct",
        details=f"GLEIF Level 2 {kind}-parent (accounting consolidation)",
        rr=rr,
        source_url=parent_url,
        fallback_statement_date=subject_statement_date,
    )
    return [parent_statement, rel]


#: The interest details of a branch's head-office relationship. Read back by
#: :func:`gleif_head_office` (and through it the disclosure status), so the
#: opening words are the marker.
GLEIF_HEAD_OFFICE_DETAILS = (
    "GLEIF head office: the subject is an international branch of this legal "
    "entity, part of it rather than a separate company (IS_INTERNATIONAL_BRANCH_OF)"
)


def gleif_head_office(rel: dict[str, Any]) -> bool:
    """Whether ``rel`` is a branch's head-office relationship OpenCheck wrote."""
    if rel.get("recordType") != "relationship":
        return False
    src = rel.get("source") or {}
    if src.get("opencheckSourceId") != "gleif" and src.get("description") != SOURCE_NAMES.get("gleif"):
        return False
    return any(
        str(i.get("details") or "").startswith("GLEIF head office:")
        for i in (rel.get("recordDetails") or {}).get("interests") or []
        if isinstance(i, dict)
    )


#: How a GLEIF Level 2 edge says it is one: OpenCheck's own details sentence,
#: or GLEIF's relationship type as Open Ownership's GLEIF files quote it.
_GLEIF_CONSOLIDATION = re.compile(
    r"^GLEIF Level 2 (direct|ultimate)-(?:parent|child)\b|\bIS_(DIRECTLY|ULTIMATELY)_CONSOLIDATED_BY\b"
)


def gleif_consolidation_levels(rel: dict[str, Any]) -> list[str]:
    """The parent levels of a GLEIF Level 2 accounting consolidation
    relationship (``["direct"]``, ``["ultimate"]`` or both), ``[]`` for any
    other relationship — a head office or a reporting exception included.

    The interest is typed ``otherInfluenceOrControl`` because BODS has no
    consolidation type, so a reader that words an edge from the type alone
    calls it "Controls" (the ownership-map tickets, 22 Dec 2026).
    """
    if rel.get("recordType") != "relationship":
        return []
    src = rel.get("source") or {}
    if (
        src.get("opencheckSourceId") not in ("gleif", "bods_gleif")
        and src.get("description") not in (SOURCE_NAMES.get("gleif"), SOURCE_NAMES.get("bods_gleif"))
    ):
        return []
    levels: set[str] = set()
    for interest in (rel.get("recordDetails") or {}).get("interests") or []:
        details = str(interest.get("details") or "") if isinstance(interest, dict) else ""
        m = _GLEIF_CONSOLIDATION.search(details)
        if not m:
            continue
        levels.add(m.group(1) or ("direct" if m.group(2) == "DIRECTLY" else "ultimate"))
        if "also its ultimate consolidating parent" in details:
            levels.add("ultimate")
    return sorted(levels)


def _gleif_head_office_statements(
    lei: str,
    subject_sid: str,
    head_office: dict[str, Any],
    subject_statement_date: str | None = None,
    *,
    rr: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Entity + relationship statements for a branch's head office.

    GLEIF files a ``BRANCH`` record's head office as an
    ``IS_INTERNATIONAL_BRANCH_OF`` relationship, not a consolidating parent.
    The branch is part of the head office: ``otherInfluenceOrControl`` with
    details that say so and no beneficial ownership flag — the rule the
    Estonian mapper follows for a foreign company's branch. Dated by the RR
    record like the parent edges (Phase 313).
    """
    attrs = head_office.get("attributes") or head_office
    head_lei = (attrs.get("lei") or head_office.get("id") or "").upper()
    if not head_lei or head_lei == lei:
        return []
    head_url = f"https://www.gleif.org/lei/{head_lei}"
    head_statement = _gleif_entity_statement(
        head_lei, attrs.get("entity") or {}, head_url, attrs=attrs
    )
    rel = _gleif_child_relationship(
        local_id=f"{lei}:head-office:{head_lei}",
        child_sid=subject_sid,
        parent_sid=head_statement["recordId"],
        direct=True,
        details=GLEIF_HEAD_OFFICE_DETAILS,
        rr=rr,
        source_url=head_url,
        fallback_statement_date=subject_statement_date,
    )
    return [head_statement, rel]


def _gleif_child_statements(
    lei: str,
    subject_sid: str,
    child: dict[str, Any],
    *,
    rr: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Emit entity + relationship statements for one GLEIF direct subsidiary.

    Relationship direction (mirrors the parent case but inverted):
    * ``subject``           = child entity  (the one being controlled)
    * ``interestedParty``   = queried entity (the one doing the controlling)

    Dated by the child's RR record when one was read (Phase 313), else by the
    **child's** own Level 1 ``lastUpdateDate``: the child is the start node
    that reports the relationship. Until Phase 313 these statements carried
    the looked-up parent's date, which says nothing about the child's filing.

    Only the first page of children is passed in here; the total count is
    surfaced separately via the bundle's ``direct_children_total`` field
    (stored in the GLEIF hit's ``raw`` dict for the frontend to read).
    """
    child_attrs = child.get("attributes") or child
    child_entity_block = child_attrs.get("entity") or {}
    child_lei = child_attrs.get("lei") or child.get("id") or ""
    if not child_lei:
        return []

    child_url = f"https://www.gleif.org/lei/{child_lei}"
    child_statement = _gleif_entity_statement(
        child_lei, child_entity_block, child_url, attrs=child_attrs
    )
    rel = _gleif_child_relationship(
        local_id=f"{lei}:direct-child:{child_lei}",
        child_sid=child_statement["recordId"],
        parent_sid=subject_sid,
        direct=True,
        details="GLEIF Level 2 direct-child (accounting consolidation)",
        rr=rr,
        source_url=child_url,
        fallback_statement_date=_gleif_registration_date(child_attrs),
    )
    return [child_statement, rel]


@content_addressed
def map_gleif_subsidiaries(
    subject_lei: str,
    subject_attrs: dict[str, Any],
    children: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Map a subject entity + its merged direct/ultimate children to BODS.

    Used by the lazy ``/subsidiaries`` reveal. ``children`` is a list of
    ``{"record": <GLEIF L1 data object>, "relations": ["direct"|"ultimate", …],
    "rels": {"direct"|"ultimate": <RR data object>}, "direct_parent":
    {"lei", "rel"}}`` — the last two optional (Phase 255).

    **One relationship per pair (Phase 255).** A child that is both a direct
    and an ultimate child of the subject gets a single ``direct`` statement
    whose details say the subject is also its ultimate consolidating parent.
    Until Phase 255 it got two (``direct`` and ``indirect``) for the same pair
    — 221 of 541 relationship statements across the five networks checked on
    28 Sept 2026 were that duplicate.

    **Ultimate-only children get their path where GLEIF gives one.** When the
    child's direct parent is itself in the network, the ``child → parent``
    direct edge is emitted (local id ``{parent}:direct-child:{child}``, the id
    the parent's own network would give it) beside the ``indirect`` edge to the
    subject — the graph draws the direct edge and hides the ultimate one
    behind it. A direct parent outside the network (often a lapsed LEI of a
    merged holding company) is named in a ``commenting`` annotation on the
    indirect edge rather than drawn, since only its LEI is held.

    **Dates come from the relationship record.** ``statementDate`` is the RR
    registration's ``lastUpdateDate`` and the interest carries
    ``startDate``/``endDate`` from its ``RELATIONSHIP_PERIOD``. Without an RR
    record the interests are undated and ``statementDate`` is the child's own
    Level 1 ``lastUpdateDate`` (Phase 313) — the child reports the
    relationship — rather than the day OpenCheck read it.
    """
    if not subject_lei:
        return []
    subj_url = f"https://www.gleif.org/lei/{subject_lei}"
    subj = _gleif_entity_statement(
        subject_lei, (subject_attrs or {}).get("entity") or {}, subj_url,
        attrs=subject_attrs,
    )
    subject_name = (
        (((subject_attrs or {}).get("entity") or {}).get("legalName") or {}).get("name")
        or subject_lei
    )
    out: list[dict[str, Any]] = [subj]
    subj_sid = subj["recordId"]
    seen: set[str] = set()
    child_sids: dict[str, str] = {}
    child_dates: dict[str, str | None] = {}
    deferred: list[tuple[str, str, dict[str, Any]]] = []
    for c in children:
        rec = c.get("record") or {}
        attrs = rec.get("attributes") or rec
        child_lei = attrs.get("lei") or rec.get("id") or ""
        if not child_lei or child_lei in seen:
            continue
        seen.add(child_lei)
        child_url = f"https://www.gleif.org/lei/{child_lei}"
        child_stmt = _gleif_entity_statement(
            child_lei, attrs.get("entity") or {}, child_url, attrs=attrs
        )
        out.append(child_stmt)
        child_sids[child_lei] = child_stmt["recordId"]
        child_date = _gleif_registration_date(attrs)
        child_dates[child_lei] = child_date
        relations = set(c.get("relations") or [])
        rels = c.get("rels") or {}
        if "direct" in relations:
            details = "GLEIF Level 2 direct-child (accounting consolidation)"
            if "ultimate" in relations:
                details += "; also its ultimate consolidating parent"
            out.append(_gleif_child_relationship(
                local_id=f"{subject_lei}:direct-child:{child_lei}",
                child_sid=child_stmt["recordId"],
                parent_sid=subj_sid,
                direct=True,
                details=details,
                rr=rels.get("direct"),
                source_url=child_url,
                fallback_statement_date=child_date,
            ))
        elif "ultimate" in relations:
            rel = _gleif_child_relationship(
                local_id=f"{subject_lei}:ultimate-child:{child_lei}",
                child_sid=child_stmt["recordId"],
                parent_sid=subj_sid,
                direct=False,
                details="GLEIF Level 2 ultimate-child (accounting consolidation)",
                rr=rels.get("ultimate"),
                source_url=child_url,
                fallback_statement_date=child_date,
            )
            out.append(rel)
            if c.get("direct_parent"):
                deferred.append((child_lei, child_url, {**c["direct_parent"], "_rel": rel}))

    # Direct parents are placed after every child statement exists, so a
    # parent listed later in GLEIF's page still resolves.
    for child_lei, child_url, dp in deferred:
        parent_lei = dp.get("lei") or ""
        parent_sid = child_sids.get(parent_lei)
        if parent_sid and parent_lei != child_lei:
            out.append(_gleif_child_relationship(
                local_id=f"{parent_lei}:direct-child:{child_lei}",
                child_sid=child_sids[child_lei],
                parent_sid=parent_sid,
                direct=True,
                details="GLEIF Level 2 direct-child (accounting consolidation)",
                rr=dp.get("rel"),
                source_url=child_url,
                fallback_statement_date=child_dates.get(child_lei),
            ))
        elif parent_lei and parent_lei != subject_lei:
            annotate(dp["_rel"], commenting(
                "/recordDetails",
                f"GLEIF names {parent_lei} as this entity's direct consolidating "
                f"parent. That LEI is not among {subject_name}'s consolidated "
                "subsidiaries in GLEIF, so the path through it is not shown.",
            ))
    return out


def _gleif_rr_periods(rr: dict[str, Any] | None) -> list[dict[str, Any]]:
    """The ``periods`` of an RR record as a list of dicts, whatever GLEIF sent.

    GLEIF normally serialises ``periods`` as a JSON array, but at least one
    live record (the ultimate-parent relationship of ``213800XGI5VTUFBD4932``
    under HSBC Holdings, seen 5 Oct 2026) arrives as an object keyed
    ``"0"``, ``"2"``, ``"1"`` — an array with a gap, written as a map.
    Iterating that yields the keys, and one such child took HSBC's whole
    465-child network down with ``'str' object has no attribute 'get'``.
    Anything that is not a dict is dropped rather than guessed at.
    """
    rel = ((rr or {}).get("attributes") or {}).get("relationship") or {}
    raw = rel.get("periods")
    if isinstance(raw, dict):
        raw = [raw[k] for k in sorted(raw, key=lambda k: (len(str(k)), str(k)))]
    if not isinstance(raw, list):
        return []
    return [p for p in raw if isinstance(p, dict)]


def _gleif_rr_period(rr: dict[str, Any] | None) -> tuple[str | None, str | None]:
    """``(startDate, endDate)`` of an RR record's ``RELATIONSHIP_PERIOD``."""
    for period in _gleif_rr_periods(rr):
        if period.get("type") == "RELATIONSHIP_PERIOD":
            # GLEIF stores the filer's local midnight as UTC: read the day
            # with event_day, never a [:10] trim (see gleif_events).
            start = _gleif_events.event_day(period.get("startDate"))
            end = _gleif_events.event_day(period.get("endDate"))
            return start, end
    return None, None


def _gleif_child_relationship(
    *,
    local_id: str,
    child_sid: str,
    parent_sid: str,
    direct: bool,
    details: str,
    rr: dict[str, Any] | None,
    source_url: str,
    fallback_statement_date: str | None = None,
) -> dict[str, Any]:
    """One GLEIF Level 2 consolidation relationship, dated from its RR record.

    ``statementDate`` is the RR's ``registration.lastUpdateDate``; without an
    RR record (or one GLEIF filed with no date) it is
    ``fallback_statement_date`` — the reporting child's Level 1 date — and
    only past that the retrieval date.
    """
    interest: dict[str, Any] = {
        "type": "otherInfluenceOrControl",
        "directOrIndirect": "direct" if direct else "indirect",
        "beneficialOwnershipOrControl": False,
        "details": details,
    }
    start, end = _gleif_rr_period(rr)
    if start:
        interest["startDate"] = start
    if end:
        interest["endDate"] = end
    return make_relationship_statement(
        source_id="gleif",
        local_id=local_id,
        subject_statement_id=child_sid,
        interested_party_statement_id=parent_sid,
        interested_party_type="entity",
        interests=[interest],
        source_url=source_url,
        statement_date=(
            _gleif_registration_date((rr or {}).get("attributes"))
            or fallback_statement_date
        ),
    )


def _gleif_exception_statements(
    lei: str,
    subject_sid: str,
    kind: str,
    exception: dict[str, Any],
    subject_statement_date: str | None = None,
) -> list[dict[str, Any]]:
    """Emit a bridging person/entity statement + relationship for an exception.

    Mirrors the Open Ownership GLEIF pipeline's reporting-exception handling:
    the bridge and relationship each carry a ``commenting`` annotation naming
    the exception reason, and the relationship interest ``details`` carry the
    reason's meaning plus the exception category (and the legal
    ``ExceptionReference`` when the entity supplied one).
    """
    attrs = exception.get("attributes") or exception
    # Live GLEIF API uses "reason"; OO SQLite dump uses "exceptionReason".
    reason = (attrs.get("reason") or attrs.get("exceptionReason") or "").upper()
    category = (attrs.get("category") or attrs.get("exceptionCategory") or "").upper()
    reference = attrs.get("reference") or attrs.get("exceptionReference") or ""
    ip_type, ip_subtype, bridge_name, details = _GLEIF_EXCEPTION_REASONS.get(
        reason,
        (
            "entity",
            "unknownEntity",
            "Unknown parent (GLEIF reporting exception)",
            f"GLEIF reporting exception: {reason or 'unspecified reason'}",
        ),
    )
    if category:
        details += f" (ExceptionCategory: {category})"
    if reference:
        details += f"; legal reference: {reference}"

    exception_note = commenting(
        "/recordDetails",
        (
            f"This statement was created due to a {reason or 'GLEIF'}"
            f" GLEIF Reporting Exception for {lei}. Reporting exceptions are"
            " permitted reasons, defined by the LEI ROC policy, for an entity"
            " not to report an accounting consolidation parent."
        ),
        creation_date=_today(),
    )

    bridge_local_id = f"{lei}:{kind}-parent-exception:{reason or 'unspecified'}"
    if ip_type == "person":
        bridge = make_person_statement(
            source_id="gleif",
            local_id=bridge_local_id,
            full_name=bridge_name,
            person_type=ip_subtype,
            source_url=f"https://www.gleif.org/lei/{lei}",
            # Phase 313: the bridge and its relationship are one claim, filed
            # with the subject's record — dated the same, never the day read.
            statement_date=subject_statement_date,
        )
    else:
        bridge = make_entity_statement(
            source_id="gleif",
            local_id=bridge_local_id,
            name=bridge_name,
            entity_type=ip_subtype,
            source_url=f"https://www.gleif.org/lei/{lei}",
            statement_date=subject_statement_date,
        )
    annotate(bridge, dict(exception_note))

    rel = make_relationship_statement(
        source_id="gleif",
        local_id=f"{lei}:{kind}-parent-exception-rel:{reason or 'unspecified'}",
        subject_statement_id=subject_sid,
        interested_party_statement_id=bridge["recordId"],
        interested_party_type=ip_type,
        interests=[
            {
                "type": "otherInfluenceOrControl",
                "directOrIndirect": "direct" if kind == "direct" else "indirect",
                "beneficialOwnershipOrControl": False,
                "details": details,
            }
        ],
        source_url=f"https://www.gleif.org/lei/{lei}",
        statement_date=subject_statement_date,
    )
    annotate(rel, dict(exception_note))
    return [bridge, rel]


def _gleif_scalar(value: Any) -> str:
    """Coerce a GLEIF attribute expected to be a single string.

    GLEIF returns ``ocid`` / ``qcc`` as scalar strings. Guard against a list
    (take the first non-empty element) or ``None`` so a schema quirk can never
    put a Python list into a BODS identifier ``id``. Returns ``""`` when empty.
    """
    if isinstance(value, list):
        value = next((v for v in value if v), None)
    if value is None:
        return ""
    return str(value).strip()


def _gleif_id_values(value: Any) -> list[str]:
    """Normalise a GLEIF multi-valued identifier field to a list of strings.

    ``bic`` / ``mic`` / ``spglobal`` are arrays in the live GLEIF API — an
    entity can hold many BICs (Deutsche Bank carries 70+) and an exchange
    operator several MICs (London Stock Exchange has ``["ECHO", "XLON"]``) —
    but GLEIF has historically returned a bare string for single-valued cases.
    Accept ``str``, ``list`` or ``None``; return de-duplicated,
    order-preserving, non-empty trimmed strings so *every* available
    identifier is linked to the LEI, not just the first.
    """
    if value is None:
        return []
    items = value if isinstance(value, list) else [value]
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        if item is None:
            continue
        s = str(item).strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def _gleif_registration_date(attrs: dict[str, Any] | None) -> str | None:
    """GLEIF ``registration.lastUpdateDate`` as a plain ISO date.

    GLEIF publishes it with a time component (e.g. "2023-03-31T07:01:00Z");
    BODS date fields want ``YYYY-MM-DD``, so take the date portion.
    """
    registration = (attrs or {}).get("registration") or {}
    last_update = registration.get("lastUpdateDate") or ""
    return last_update[:10] or None


def _gleif_entity_statement(
    lei: str,
    entity_block: dict[str, Any],
    source_url: str,
    *,
    attrs: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a BODS entity statement from a GLEIF Level 1 entity block.

    ``attrs`` is the full ``record.attributes`` dict (one level above
    ``entity``). It carries the cross-reference identifiers that GLEIF
    publishes via its LEI Mapping programme:

    * ``ocid``     — OpenCorporates identifier (e.g. ``"gb/00102498"``)
    * ``qcc``      — QCC Global Enterprise Identifier / QCC Code (e.g. ``"QGBVC89DTN"``)
    * ``mic``      — Market Identifier Code ISO 10383 (e.g. ``"XLON"``)
    * ``bic``      — Bank Identifier Code ISO 9362 (e.g. ``"BARCGB22"``)
    * ``spglobal`` — S&P CIQ Company ID (e.g. ``"32307"`` for NVIDIA). Published
                     via GLEIF's LEI Mapping programme; S&P Global is not currently
                     listed on org-id.guide so the scheme is recorded as
                     ``"S&P CIQ Company ID"``.

    These are mapped to BODS identifiers when non-null, enabling
    downstream adapters to use them for additional cross-source queries.
    """
    legal_name = (entity_block.get("legalName") or {}).get("name") or f"LEI {lei}"
    jurisdiction_code = entity_block.get("jurisdiction")
    jurisdiction: tuple[str, str] | None = None
    if jurisdiction_code:
        jurisdiction = _gleif_jurisdiction(jurisdiction_code)

    identifiers: list[dict[str, str]] = [
        {
            "id": lei,
            "scheme": "XI-LEI",
            "schemeName": "Global Legal Entity Identifier Index",
        }
    ]

    # GLEIF records the registration authority in ``entity.registeredAt``:
    #   {"id": "RA000585", "other": null}   # standard RA code
    #   {"id": "RA999999", "other": "My Authority"}   # free-text authority
    #
    # Resolution priority:
    #  1. Known RA code in _GLEIF_RA_TO_ORG_ID → use the mapped org-id scheme.
    #  2. Unknown RA code + US-* jurisdiction → use the ISO 3166-2 subdivision
    #     code as scheme (e.g. "US-DE") and look up the registry name in
    #     _US_STATE_REGISTRY_NAMES.  org-id.guide has no per-state US entries
    #     but ISO 3166-2 codes are unambiguous and machine-readable.
    #  3. Anything else → the RA code itself (Phase 239; was a blank scheme).
    #     See ``gleif_registration_scheme``; the number is written the way the
    #     register writes it — ``normalise_registered_as``.
    registered_as = normalise_registered_as(entity_block.get("registeredAs"))
    registered_at = entity_block.get("registeredAt") or {}
    ra_id = registered_at.get("id")
    jcn_note: dict[str, Any] | None = None
    if registered_as and ra_id:
        org_id_scheme, org_id_name = gleif_registration_scheme(
            ra_id, jurisdiction_code, registered_at.get("other"), registered_as
        )
        if org_id_scheme == CL_RUT_SCHEME:
            # One written form for a RUT, so GLEIF's and ChileCompra's
            # statements carry the same id: LEI issuers file it with and
            # without the dots (``76.338.588-4`` / ``77299208-4``).
            registered_as = chilean_rut(registered_as) or registered_as
        elif org_id_scheme == CO_RUE_SCHEME:
            # The same for a NIT (``900.396.759 - 5``, ``9003967595``): one
            # written form, the one the RUES mapper writes.
            registered_as = colombian_nit(registered_as) or registered_as
        elif ra_id == "RA000632" and registered_as.isdigit():
            # Pennsylvania: some issuers pad the filing number to ten digits
            # (``0015735802``); one written form, the bare one.
            registered_as = registered_as.lstrip("0") or registered_as
        elif org_id_scheme == AR_CUIT_SCHEME:
            # The same for a CUIT (``30500001735``, ``33-67913936-9``): the
            # hyphenated form the register mapper writes.
            cuit = argentine_cuit(registered_as)
            registered_as = format_cuit(cuit) if cuit else registered_as
        elif org_id_scheme == PE_RUC_SCHEME:
            # A RUC is written bare, the way the RNP mapper writes it.
            registered_as = peruvian_ruc(registered_as) or registered_as
        elif org_id_scheme == JP_JCN_SCHEME:
            # The 13-digit corporate number, the NTA mapper's spelling. Under
            # RA000412 GLEIF files the 12-digit 会社法人等番号 and OpenCheck
            # adds the check digit, so the statement says what was filed.
            filed = registered_as
            registered_as = japanese_corporate_number(filed) or filed
            if registered_as.replace("-", "") != filed.replace("-", ""):
                jcn_note = transformation(
                    pointer("recordDetails", "identifiers", len(identifiers), "id"),
                    f"GLEIF files the company registration number {filed} under "
                    f"{ra_id} (Legal Affairs Bureau). OpenCheck writes the "
                    "13-digit corporate number, which is that number with its "
                    "check digit in front (法人番号の指定等に関する省令 第2条).",
                )
        identifiers.append(
            {
                "id": registered_as,
                "scheme": org_id_scheme,
                "schemeName": org_id_name,
            }
        )

    # GLEIF LEI Mapping cross-reference identifiers (from ``record.attributes``).
    # GLEIF surfaces its BIC-to-LEI, MIC-to-LEI and OpenCorporates / S&P Global /
    # QCC mapping programmes inline on every LEI record. ``ocid`` and ``qcc`` are
    # single strings; ``bic``, ``mic`` and ``spglobal`` are arrays (an entity can
    # hold dozens of BICs and an exchange operator several MICs). We emit one
    # BODS identifier per value so *all* available identifiers are linked to the
    # LEI — the richer the identifier graph, the more datasets the LEI connects.
    # Each is only included when the GLEIF API returns a non-null value.
    if attrs:
        ocid = _gleif_scalar(attrs.get("ocid"))
        if ocid:
            identifiers.append(
                {
                    "id": ocid,
                    "scheme": "OpenCorporates",
                    "schemeName": "OpenCorporates company ID",
                    "uri": f"https://opencorporates.com/companies/{ocid}",
                }
            )

        qcc = _gleif_scalar(attrs.get("qcc"))
        if qcc:
            identifiers.append(
                {
                    "id": qcc,
                    "scheme": "QCC Code",
                    "schemeName": "QCC Global Enterprise Identifier (QCC Code)",
                }
            )

        # MIC — one identifier per Market Identifier Code (ISO 10383).
        for mic_val in _gleif_id_values(attrs.get("mic")):
            identifiers.append(
                {
                    "id": mic_val,
                    "scheme": "ISO-10383",
                    "schemeName": "Market Identifier Code (ISO 10383)",
                }
            )

        # BIC — one identifier per Bank Identifier Code (ISO 9362).
        for bic_val in _gleif_id_values(attrs.get("bic")):
            identifiers.append(
                {
                    "id": bic_val,
                    "scheme": "ISO-9362",
                    "schemeName": "Bank Identifier Code (ISO 9362)",
                }
            )

        # S&P CIQ Company ID — one identifier per value. S&P Global is not
        # currently listed on org-id.guide so the scheme is recorded as a
        # descriptive string per BODS v0.4 guidance.
        for spglobal_val in _gleif_id_values(attrs.get("spglobal")):
            identifiers.append(
                {
                    "id": spglobal_val,
                    "scheme": "S&P CIQ Company ID",
                    "schemeName": "S&P CIQ Company ID",
                }
            )

    # LSEG PermID and Global Energy Monitor entity id: GLEIF's two newest
    # mapping programmes, inlined on the record (and filled from GLEIF's
    # mapping files on a store-served anchor). The GEM scheme is the one
    # the climatetrace mapper writes, so the two corroborate.
    if attrs:
        permid = _gleif_scalar(attrs.get("permid"))
        if permid:
            identifiers.append(
                {
                    "id": permid,
                    "scheme": "PERMID",
                    "schemeName": "LSEG Permanent Identifier (PermID)",
                    "uri": f"https://permid.org/1-{permid}",
                }
            )
        gem = _gleif_scalar(attrs.get("gem"))
        if gem:
            identifiers.append(
                {
                    "id": gem,
                    "scheme": "GEM-ENTITY",
                    "schemeName": "Global Energy Monitor Entity ID",
                }
            )

    addresses = _gleif_addresses(entity_block)

    # Collect alternate names from otherNames and transliteratedOtherNames,
    # deduplicating and excluding the primary legal name.
    seen_names: set[str] = {legal_name}
    alternate_names: list[str] = []
    # Phase 309: GLEIF types its other names; a PREVIOUS_LEGAL_NAME is said
    # as former on the statement (an annotation on its alternateNames entry),
    # a trading or translated name stays a plain alternate.
    former_legal_names: list[tuple[str, Any, Any]] = []
    for name_block in (
        *(entity_block.get("otherNames") or []),
        *(entity_block.get("transliteratedOtherNames") or []),
    ):
        n = (name_block.get("name") or "").strip()
        if n and n not in seen_names:
            seen_names.add(n)
            alternate_names.append(n)
            if str(name_block.get("type") or "").upper() == "PREVIOUS_LEGAL_NAME":
                former_legal_names.append((n, None, None))

    # GLEIF's registration.lastUpdateDate is when GLEIF last asserted this
    # record's contents — the source's own declaration date, so it is a
    # statementDate. It is NOT a publicationDate: publicationDetails describes
    # OpenCheck's publication of this statement, and OpenCheck published it now.
    gleif_statement_date = _gleif_registration_date(attrs)

    # entity.creationDate → foundingDate. GLEIF stores the filer's local
    # midnight as UTC ("2019-07-25T22:00:00Z" is 26 July in Germany), so the
    # day is read with event_day — a [:10] trim gave the day before for
    # every filer east of UTC (EIGHTCAP GROUP PTY LTD: 27 Aug 2020, the ABR
    # says 28 Aug).
    founding_date = _gleif_events.event_day(entity_block.get("creationDate"))

    # entity.status (ACTIVE / INACTIVE) is the LEI system's view of whether the
    # legal entity still exists; entity.expiration.date/.reason say when and
    # why it stopped (dissolved, merged, ...). Both go through the shared
    # liveness path (Phase 151): INACTIVE without an expiration date is now
    # visible as a status annotation rather than lost. ``registration.status``
    # (ISSUED / LAPSED / RETIRED / ...) is a different question — whether the
    # LEI *record* is maintained — and is deliberately not read as liveness.
    expiration = entity_block.get("expiration") or {}
    expiration_date = _gleif_events.event_day(expiration.get("date"))
    entity_status = str(entity_block.get("status") or "")

    # Phase 305: GLEIF's Legal Entity Events. GLEIF no longer fills
    # ``expiration`` (null on every INACTIVE record, 7 Oct 2026), so a
    # COMPLETED terminal event is the only date it gives for an entity
    # ceasing — read only when GLEIF itself says INACTIVE, and never over an
    # ``expiration.date`` it does give. See ``bods/gleif_events.py``.
    gleif_events = _gleif_events.events_of(entity_block)
    ended_by: dict[str, Any] | None = None
    if not expiration_date and entity_status.upper() == "INACTIVE":
        found = _gleif_events.dissolution_event(gleif_events)
        if found:
            expiration_date, ended_by = found

    stmt = make_entity_statement(
        source_id="gleif",
        local_id=lei,
        name=legal_name,
        jurisdiction=jurisdiction,
        identifiers=identifiers,
        addresses=addresses,
        alternate_names=alternate_names,
        founding_date=founding_date,
        source_url=source_url,
        statement_date=gleif_statement_date,
        entity_details=(
            GLEIF_FUND_DETAILS
            if str(entity_block.get("category") or "").upper() == "FUND"
            else None
        ),
    )
    gleif_liveness = _liveness.classify(
        entity_status, live=("ACTIVE",), terminal=("INACTIVE",)
    )
    if gleif_liveness == _liveness.UNKNOWN and expiration_date:
        # An expiration date with no status field (older cached records)
        # still means the entity ended.
        gleif_liveness = _liveness.TERMINAL
    raw_status = entity_status
    if expiration.get("reason"):
        raw_status = f"{entity_status} ({expiration['reason']})" if entity_status else str(expiration["reason"])
    _liveness.apply_register_status(
        stmt,
        source_label=SOURCE_NAMES["gleif"],
        liveness=gleif_liveness,
        raw=raw_status or None,
        since=expiration_date,
    )

    # Resolve GLEIF's ISO 20275 legal-form code (entity.legalForm.id, e.g.
    # "2JZ4" = "Foundation") to a human label carried as the non-schema
    # `legalFormLabel` annotation. This is what the AMLA trust/arrangement risk
    # signal keys off, so a GLEIF-only foundation/trust (no national-register
    # hit) is still caught — matching the legal form, never the entity name.
    legal_form_label = _gleif_legal_form_label(entity_block.get("legalForm"))
    if legal_form_label:
        stmt["recordDetails"]["legalFormLabel"] = legal_form_label
    # The code itself, beside its label (the ELF-code ticket, 13 Nov 2026).
    # An extension, never an ``identifiers`` entry: v0.4 identifiers are
    # "assigned to a person or entity", an ELF code names a form thousands
    # share, and every identifier key merges entities in the reconciler.
    legal_form_code = elf_code((entity_block.get("legalForm") or {}).get("id"))
    if legal_form_code:
        stmt["recordDetails"]["legalFormCode"] = legal_form_code

    # Phase 255: the LEI record's own registration status, when it is not
    # ISSUED. 60 of the 320 subsidiaries in five networks checked on 28 Sept
    # 2026 had LAPSED LEIs and nothing in the BODS said so. Worded by the
    # Phase 242 module, which ends every sentence on "the status of the LEI
    # record, not of the company" — a lapsed LEI is not a dissolved company,
    # and ``liveness`` above stays the only reader of entity status.
    from ..lei_registration import from_gleif_record

    lei_reg = from_gleif_record({"attributes": attrs or {}})
    if lei_reg and lei_reg.get("flag"):
        annotate(stmt, commenting(pointer("recordDetails"), lei_reg["sentence"]))

    # Phase 305: one annotation per material Legal Entity Event, any status —
    # an IN_PROGRESS liquidation is visible without asserting dissolution.
    annotate(stmt, *_gleif_events.event_annotations(gleif_events, dissolution=ended_by))
    annotate(stmt, *_former_names.former_name_annotations(alternate_names, former_legal_names))
    annotate(stmt, jcn_note)
    annotate(stmt, _gleif_branch_jurisdiction_note(entity_block))

    return stmt


def _gleif_branch_jurisdiction_note(entity_block: dict[str, Any]) -> dict[str, Any] | None:
    """Why a branch's jurisdiction is not where it is: GLEIF files an
    international branch under its head office's jurisdiction, so CHUBB
    EUROPEAN GROUP SE - UK BRANCH reads FR with a legal address in GB. Said
    only when the two differ."""
    if str(entity_block.get("category") or "").upper() != "BRANCH":
        return None
    jur = str(entity_block.get("jurisdiction") or "").strip().upper()
    country = str((entity_block.get("legalAddress") or {}).get("country") or "").strip().upper()
    if not jur or not country or jur.split("-")[0] == country:
        return None
    return commenting(
        pointer("recordDetails", "jurisdiction"),
        f"{GLEIF_BRANCH_JURISDICTION_NOTE} ({jur}); this branch's legal address is in {country}.",
    )


#: The opening of the note :func:`_gleif_branch_jurisdiction_note` writes;
#: :func:`gleif_branch_address_country` reads it back.
GLEIF_BRANCH_JURISDICTION_NOTE = "GLEIF files an international branch under its head office's jurisdiction"


def gleif_branch_address_country(stmt: dict[str, Any]) -> str | None:
    """The legal-address country of a GLEIF branch whose jurisdiction is its
    head office's, or ``None`` for any other statement.

    Read back from the statement OpenCheck wrote: the branch note on
    ``/recordDetails/jurisdiction`` marks it (the mapper writes the note only
    for a ``BRANCH`` whose legal address is in another country), and the
    registered address gives the country. Enercon GmbH Germany Filial
    (``529900P7WTPRNZT26P36``): jurisdiction DE, legal address SE, registered
    by Bolagsverket in Sweden — the consistency check reads that as the branch
    and its head office, not a disagreement (the branch-jurisdiction ticket).
    """
    target = pointer("recordDetails", "jurisdiction")
    marked = any(
        a.get("statementPointerTarget") == target
        and str(a.get("description") or "").startswith(GLEIF_BRANCH_JURISDICTION_NOTE)
        for a in stmt.get("annotations") or []
        if isinstance(a, dict)
    )
    if not marked:
        return None
    for addr in (stmt.get("recordDetails") or {}).get("addresses") or []:
        if not isinstance(addr, dict) or addr.get("type") != "registered":
            continue
        code = str((addr.get("country") or {}).get("code") or "").strip().upper()
        if code:
            return code
    return None


def _gleif_legal_form_label(legal_form: dict[str, Any] | None) -> str | None:
    """The legal-form label for a GLEIF ``entity.legalForm`` block.

    The ISO 20275 code's Latin-script name where the ELF list has one;
    otherwise (``9999`` "no ELF code", ``8888`` "legacy", or a code the
    vendored list lacks) the free-text ``legalForm.other`` GLEIF carries
    beside it. Before Phase 255 the second branch was dropped, and 26 of 320
    subsidiaries checked on 28 Sept 2026 — every Arabic, Hebrew and Ukrainian
    one among them — had no label at all.
    """
    block = legal_form or {}
    label = resolve_elf(block.get("id"))
    if label:
        return label
    other = str(block.get("other") or "").strip()
    return other or None


def _gleif_jurisdiction(code: str) -> tuple[str, str]:
    """Resolve a GLEIF jurisdiction code to ``(name, code)``.

    GLEIF uses ISO 3166-1 alpha-2 codes at the country level and
    ISO 3166-2 codes (e.g. ``GB-ENG``) at the subdivision level.
    """
    upper = code.upper()
    alpha_2 = upper.split("-")[0]
    country = pycountry.countries.get(alpha_2=alpha_2)
    if not country:
        return (code, code)
    if "-" in upper:
        subdivision = pycountry.subdivisions.get(code=upper)
        if subdivision:
            return (f"{subdivision.name}, {country.name}", upper)
    return (country.name, alpha_2)


def _gleif_addresses(entity_block: dict[str, Any]) -> list[dict[str, str]]:
    addresses: list[dict[str, str]] = []
    legal_address = entity_block.get("legalAddress")
    if legal_address:
        addresses.append(_gleif_address(legal_address, address_type="registered"))
    hq_address = entity_block.get("headquartersAddress")
    if hq_address:
        addresses.append(_gleif_address(hq_address, address_type="business"))
    return addresses


def _gleif_address(block: dict[str, Any], *, address_type: str) -> dict[str, Any]:
    parts = [
        *(block.get("addressLines") or []),
        block.get("city"),
        block.get("region"),
        block.get("postalCode"),
        block.get("country"),
    ]
    joined = ", ".join([p for p in parts if p])
    return _addr(address_type, joined, block.get("country", ""))


# ----------------------------------------------------------------------
# Open Ownership BODS bulk data — passthrough mappers
# ----------------------------------------------------------------------
# The bods_gleif and bods_uk_psc adapters already reconstruct full BODS
# v0.4 statements inside their fetch() method and return them under the
# ``bods_statements`` key. These mapper functions are simple passthroughs
# so the _MAPPERS dispatch in app.py can route to them uniformly.
# ----------------------------------------------------------------------


_OO_RECORD_TYPES = {
    "entityStatement": "entity",
    "personStatement": "person",
    "relationshipStatement": "relationship",
}


def _oo_reference(value: Any) -> Any:
    """A v0.3-style ``{"describedBy…Statement": id}`` reference as the plain
    recordId v0.4 uses; anything else unchanged."""
    if isinstance(value, dict):
        for key in ("describedByEntityStatement", "describedByPersonStatement"):
            if value.get(key):
                return value[key]
    return value


def _oo_republish(statements: Any, source_id: str) -> Iterator[dict[str, Any]]:
    """Open Ownership bulk statements, republished by OpenCheck (Phase 317).

    Stephen's decision on the dates audit (Q3): the ``bods_gleif`` and
    ``bods_uk_psc`` passthroughs are an **OpenCheck publication** of Open
    Ownership's data, not a verbatim republication (that is what the curated
    ``data/cache/bods_data`` override is). Until this phase they were neither:
    OO's ``publicationDate`` beside an OpenCheck publisher, no
    ``publicationDate`` at all on relationships, a hand-built ``source`` with
    no ``retrievedAt``, and v0.3 shapes (``statementType``,
    ``describedByEntityStatement``) the v0.4 schema rejects.

    Each statement now:

    * is a new statement — OpenCheck is its publisher, so it has its own
      ``statementId`` (stable, from OO's) while keeping OO's ``recordId``,
      which is what relationships reference;
    * keeps OO's ``statementDate`` (the claim's date) and ``recordDetails``;
    * gets OpenCheck's ``publicationDetails`` and ``source`` block (with the
      ``retrievedAt`` of the local Parquet extract and ``opencheckSourceId``);
    * is ``closed`` when every interest has ended, as every relationship is;
    * says where it came from, in a ``commenting`` annotation naming OO's
      statementId and publication date — the republication chain (#464).
    """
    for st in statements or []:
        if not isinstance(st, dict):
            continue
        record_type = st.get("recordType") or _OO_RECORD_TYPES.get(str(st.get("statementType") or ""))
        if record_type not in ("entity", "person", "relationship"):
            continue
        oo_statement_id = str(st.get("statementId") or "")
        oo_published = (st.get("publicationDetails") or {}).get("publicationDate")
        record_id = str(st.get("recordId") or oo_statement_id)
        details = copy.deepcopy(st.get("recordDetails") or {})
        status = str(st.get("recordStatus") or "new")
        if record_type == "relationship":
            for key in ("subject", "interestedParty"):
                details[key] = _oo_reference(details.get(key))
            interests = [i for i in details.get("interests") or [] if isinstance(i, dict)]
            if status == "new" and _lifecycle.relationship_lifecycle(interests, False).ended:
                status = "closed"
        statement_id = (
            _stable_id(source_id, record_type, oo_statement_id)
            if status == "new"
            else _stable_id(source_id, record_type, oo_statement_id, status)
        )
        out: dict[str, Any] = {
            "statementId": statement_id,
            "declarationSubject": (
                details.get("subject") if record_type == "relationship" else record_id
            ),
            "recordId": record_id,
            "recordType": record_type,
            "recordStatus": status,
            "statementDate": _statement_date(st.get("statementDate")),
            "publicationDetails": _publication_details_block(),
            "recordDetails": details,
            "source": _source_block(source_id, (st.get("source") or {}).get("url")),
        }
        annotate(out, commenting(
            pointer("source"),
            "Republished by OpenCheck from Open Ownership's bulk BODS data"
            + (f": Open Ownership statement {oo_statement_id}" if oo_statement_id else "")
            + (f", published {str(oo_published)[:10]}" if oo_published else "")
            + ".",
        ))
        yield out


@content_addressed
def map_bods_gleif(bundle: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """The Open Ownership GLEIF bulk data, republished by OpenCheck.

    The adapter reconstructs Open Ownership's statements from its Parquet
    extract under ``bods_statements``; :func:`_oo_republish` makes each a v0.4
    OpenCheck statement (Phase 317).
    """
    return _oo_republish(bundle.get("bods_statements", []), "bods_gleif")


@content_addressed
def map_bods_uk_psc(bundle: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """The Open Ownership UK PSC bulk data, republished by OpenCheck — the
    same republication as :func:`map_bods_gleif` (Phase 317)."""
    return _oo_republish(bundle.get("bods_statements", []), "bods_uk_psc")


def _with_meip_source_id(statement: Any) -> Any:
    """A copy of an OECD statement with ``source.opencheckSourceId`` added."""
    if not isinstance(statement, dict):
        return statement
    src = statement.get("source")
    out = dict(statement)
    out["source"] = {**src, SOURCE_ID_KEY: "meip"} if isinstance(src, dict) else {SOURCE_ID_KEY: "meip"}
    return out


@content_addressed
def map_meip(bundle: dict[str, Any]) -> BODSBundle:
    """Passthrough mapper for the OECD-UNSD MEIP register (Phase 208).

    The OECD publishes the register in BODS v0.4 itself, so the adapter
    returns its statements verbatim under ``bods_statements`` — the OECD's
    ``statementId`` / ``recordId`` / ``source`` / ``publicationDetails`` and
    the one annotation the file carries. Nothing is re-mapped: the first
    source whose statements reach the graph as the publisher wrote them.

    Phase 255: the statements are **ordered** — every entity and person before
    any relationship, each group in the order published. BODS asks that a
    relationship's parties precede it in a dataset (libcovebods:
    ``relationship_interested_party_not_before_relationship_in_dataset``), and
    the OECD's own file does not always do so. Reordering changes no
    statement; the ids stay the OECD's.

    Phase 267: each statement's ``source`` block gains one key,
    ``opencheckSourceId: "meip"``, so the licence lookups (RDF, Senzing, a
    FullCheck network's ``LICENSES.md``) can name the source. The OECD's own
    description matches no OpenCheck display name, and before this every MEIP
    statement shipped with no licence attribution. Nothing the OECD wrote is
    changed; the statements are copied, never mutated in the store.
    """
    statements = [_with_meip_source_id(s) for s in bundle.get("bods_statements", [])]
    parties = [s for s in statements if (s or {}).get("recordType") != "relationship"]
    relationships = [s for s in statements if (s or {}).get("recordType") == "relationship"]
    return iter(parties + relationships)
_DC_COUNTRY = {"name": "United States", "code": "US"}
