/**
 * Who published the data on each Climate & ESG card, and under what licence.
 *
 * Its own module rather than a const inside `EsgPanel` so that a card living in
 * its own file (`EitiAssessmentCard`) can name its source without importing the
 * panel that renders it — which would be a cycle, and would pull the whole panel
 * into that card's test.
 */
export interface EsgSourceMeta {
  org: string;
  href: string;
  licence: string;
}

export const ESG_SOURCE_META: Record<string, EsgSourceMeta> = {
  climatetrace: {
    org: "Global Energy Monitor · Climate TRACE",
    href: "https://climatetrace.org/",
    licence: "CC BY 4.0",
  },
  eiti: {
    org: "EITI International Secretariat",
    href: "https://eiti.org/",
    licence: "open data, attribution",
  },
  eiti_assessment: {
    // Distinct from `eiti` above on purpose: both are the EITI Secretariat, and
    // two tiles labelled with the same organisation are two tiles a reader
    // cannot tell apart. The full attribution is in the card footer.
    org: "EITI · Company Assessment",
    href: "https://eiti-database.eiti.org/",
    licence: "EITI content-use policy, attribution",
  },
  eiti_zambia: {
    // Zambia's own EITI portal, not EITI International: named for the
    // publisher so its tile is told apart from the two EITI tiles above.
    org: "Zambia EITI portal",
    href: "https://portal.zambiaeiti.org/",
    licence: "ZEITI open data policy",
  },
  estma: {
    // Statistics Canada republishes the reports NRCan collects; the tile names
    // the Act, which is what a reader recognises.
    org: "ESTMA · Statistics Canada",
    href: "https://www150.statcan.gc.ca/n1/pub/71-607-x/71-607-x2022008-eng.htm",
    licence: "Statistics Canada Open Licence",
  },
  nrgi_noc: {
    org: "NRGI · National Oil Company Database",
    href: "https://www.nationaloilcompanydata.org/",
    licence: "CC BY-SA 4.0",
  },
  wikirate: {
    org: "Wikirate",
    href: "https://wikirate.org/",
    licence: "CC BY 4.0",
  },
};
