"""Which list an OpenSanctions trade-risk tag comes from, and who publishes it.

OpenSanctions tags a record ``export.risk`` ("Trade risk"). The tag is not an
export-control listing: that is ``export.control``, a different topic. On
22 Dec 2026 the verdict still called it an "export-control finding" on
Volkswagen, Glencore and SEB, whose tag comes from a campaign group's register
of companies said to do business with Iran, and no surface named the register.

A record names every dataset it was merged from but not which one set a topic,
so the list is read from the datasets that are known to set this one. The
seven below are every OpenSanctions crawler that writes ``export.risk``,
checked against each dataset's published ``entities.ftm.json`` on 23 Dec 2026.
A record on none of them gets no list: the sentence then says the record does
not show it, never a guess.

A list no government publishes is context, not a finding (Stephen, 24 Dec
2026: "Campaign lists should be context"). It has codes of its own,
``TRADE_RISK_REPORTED`` and ``RELATED_TRADE_RISK_REPORTED``; ``EXPORT_RISK``
and ``RELATED_EXPORT_RISK`` stay risk, for a government's list and for a tag
whose list the record does not show. ``claims`` makes the split.

Titles and publishers are OpenSanctions' own (its dataset catalogue), with the
brackets taken out of two titles because the verdict puts the list in brackets.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any, NamedTuple


class TradeRiskList(NamedTuple):
    title: str
    publisher: str
    #: What being on the list means, completing "It lists …".
    covers: str
    #: Published by a government (OpenSanctions' ``publisher.official``).
    official: bool = False
    #: OpenSanctions' own title, where ``title`` differs. OpenAleph names its
    #: copy of a list by it.
    catalogue_title: str = ""


class TradeRiskClaim(NamedTuple):
    """One signal's worth of a trade-risk tag."""

    #: The lists behind it (``lists_for``'s rows); empty when none is known.
    lists: list[dict[str, str]]
    #: Only campaign or research groups publish them: context, never a finding.
    context: bool


TRADE_RISK_LISTS: dict[str, TradeRiskList] = {
    "ir_uani_business_registry": TradeRiskList(
        "Iran UANI Business Registry",
        "United Against Nuclear Iran",
        "companies reported to have done business with or in Iran, "
        "including some that have since stopped",
    ),
    "us_bis_oac": TradeRiskList(
        "US Office of Antiboycott Compliance Requester List",
        "the US Bureau of Industry and Security",
        "parties reported for making boycott-related requests in US transactions",
        official=True,
    ),
    "us_bis_antiboycott": TradeRiskList(
        "US BIS Alleged Antiboycott Violations",
        "the US Bureau of Industry and Security",
        "US companies alleged to have broken US antiboycott rules",
        official=True,
    ),
    "us_nk_jointventures": TradeRiskList(
        "US Advisory on North Korean Joint Ventures",
        "US Customs and Border Protection",
        "joint ventures between North Korean entities and partners in other countries",
        official=True,
    ),
    "c4ads_xinjiang": TradeRiskList(
        "C4ADS Long Shadows report on Xinjiang",
        "the Center for Advanced Defense Studies",
        "companies linked to the Xinjiang Production and Construction Corps",
        catalogue_title="C4ADS Long Shadows (Xinjiang)",
    ),
    "c4ads_xinjiang_mining": TradeRiskList(
        "C4ADS Fractured Veins report on Xinjiang mining",
        "the Center for Advanced Defense Studies",
        "mining companies in Xinjiang and their owners",
        catalogue_title="C4ADS Fractured Veins (Xinjiang Mining Industry)",
    ),
    "shu_uyghur_companies": TradeRiskList(
        "Companies Operating in the Uyghur Region list",
        "the Helena Kennedy Centre at Sheffield Hallam University",
        "companies operating in the Uyghur Region",
        catalogue_title="Companies Operating in the Uyghur Region",
    ),
}


def lists_for(datasets: Iterable[Any] | None) -> list[dict[str, str]]:
    """``[{dataset, title, publisher}]`` for the trade-risk lists among a
    record's datasets, in dataset order; empty when it is on none we know."""
    return [
        {
            "dataset": d,
            "title": TRADE_RISK_LISTS[d].title,
            "publisher": TRADE_RISK_LISTS[d].publisher,
        }
        for d in sorted({str(d) for d in datasets or ()} & TRADE_RISK_LISTS.keys())
    ]


def list_phrase(item: Mapping[str, Any]) -> str:
    """"Iran UANI Business Registry, published by United Against Nuclear Iran"."""
    return f"{item['title']}, published by {item['publisher']}"


def claims(datasets: Iterable[Any] | None) -> list[TradeRiskClaim]:
    """What a record's trade-risk tag says, one claim per signal: the
    government lists it is on, then the campaign and research groups' lists.
    A record on none we know makes one claim with no list, which stays a
    finding: nothing shows that it is only a campaign's."""
    lists = lists_for(datasets)
    official = [i for i in lists if TRADE_RISK_LISTS[i["dataset"]].official]
    reported = [i for i in lists if not TRADE_RISK_LISTS[i["dataset"]].official]
    out = []
    if official or not reported:
        out.append(TradeRiskClaim(official, False))
    if reported:
        out.append(TradeRiskClaim(reported, True))
    return out


def datasets_for_collection(label: str) -> list[str]:
    """The dataset an OpenAleph collection is a copy of, by its title.
    OpenAleph keeps each list as a collection and its records name no dataset."""
    return [
        d for d, item in TRADE_RISK_LISTS.items()
        if label and label in (d, item.title, item.catalogue_title)
    ]


def evidence_for(lists: list[dict[str, str]]) -> dict[str, Any]:
    """The evidence keys a trade-risk signal carries, or ``{}``."""
    return {"trade_risk_lists": lists} if lists else {}


def subject_note(claim: TradeRiskClaim) -> str:
    """The sentences after "flags its record of X for trade risk."."""
    lists = claim.lists
    if not lists:
        source = "The record does not show which list the tag comes from."
    elif len(lists) == 1:
        covers = TRADE_RISK_LISTS[lists[0]["dataset"]].covers
        source = f"The tag comes from the {list_phrase(lists[0])}. It lists {covers}."
    else:
        source = (
            f"The record is on {len(lists)} lists that carry the tag: "
            + "; ".join(list_phrase(i) for i in lists)
            + "."
        )
    kind = "a government or export-control listing" if claim.context else "an export-control listing"
    return f"{source} This is not {kind}."


def related_finding(claim: TradeRiskClaim) -> str:
    """The finding clause of a related party's match."""
    if not claim.lists:
        return "flagged for trade risk"
    phrase = "flagged for trade risk on the " + " and the ".join(
        list_phrase(i) for i in claim.lists
    )
    return f"{phrase} (not a government listing)" if claim.context else phrase
