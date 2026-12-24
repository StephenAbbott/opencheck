---
title: A Swedish check says why it has no register card.
readme: When Bolagsverket's firewall refuses OpenCheck, the Swedish card says so in words, and no source's card shows JSON parser text any more.
tests: backend +7
---
Since 22 Dec 2026 every Swedish check has lost its Bolagsverket card to `JSONDecodeError: Expecting value: line 1 column 1 (char 0)`. The firewall in front of Bolagsverket's API and its bulk files answers cloud addresses with HTTP 200 and an HTML page titled "Request Rejected", before any credential is read; the same portal opens from a home connection. The adapter now reads every body through one function that logs the status, content type and start of the page (with its support ID), never caches the refusal, and tells the reader "Bolagsverket's firewall refused OpenCheck's request". A token refused with a 401 is replaced once.

For every other source, `describe_exception` turns a JSON parser error into "the source did not return a readable answer". This does not bring the Swedish cards back: that needs Bolagsverket to allow OpenCheck's address, or an index built outside a data centre. In production, check that Ericsson (`549300W9JLPW15XIFM52`) shows the sentence; if it shows the other one, "did not return a readable answer", the log line says what came back.
