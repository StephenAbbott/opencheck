---
title: Swedish checks have a register card again, from an index of Bolagsverket's open file.
readme: Swedish companies are read from a weekly index of Bolagsverket's open bulk file, since its firewall refuses OpenCheck's server, and no source's card shows JSON parser text any more.
tests: backend +23
---
Since 22 Dec 2026 every Swedish check has lost its Bolagsverket card to `JSONDecodeError: Expecting value: line 1 column 1 (char 0)`. The firewall in front of Bolagsverket's API and its bulk files answers cloud addresses with HTTP 200 and an HTML page titled "Request Rejected", before any credential is read; the same files open from a home connection.

Stephen chose an index over waiting for the block to lift. `scripts/refresh_bolagsverket_index.sh`, run on a home connection, packs the weekly bulk file into the `bolagsverket-index` release asset, which production downloads at boot. It holds every organisation Bolagsverket has registered, deregistered ones included; sole traders, estates, c/o lines and business descriptions are left out. The card now has a sentence: registered since when, deregistered on which day, or in bankruptcy, liquidation or reorganisation, with the legal form. The register's codes come with no list, so only the certain ones are put into words. A number the index lacks is asked of the API, and if that is refused the card says the number is not in the open data as indexed, with the failure recorded beside it. The API keys are now optional.

For every other source, `describe_exception` turns a JSON parser error into "the source did not return a readable answer".

In production, check that Ericsson (`549300W9JLPW15XIFM52`), Konglo (`657400399AN2Y9FLK038`) and SEB (`F3JS33DEI6XQ4ZBPTN86`) show a Bolagsverket card marked as a snapshot. If they do not, look for "Bolagsverket index warm-up" in the boot log. The index has to be refreshed by hand; the source-health probe goes amber after 21 days.
