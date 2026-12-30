---
title: A UK company at Companies House's default address says so, as context.
readme: A UK company whose registered office is Companies House's own default address now carries a context signal saying so.
tests: backend +28
---
A new context code, `REGISTERED_OFFICE_DEFAULT_ADDRESS` ("Registered office at default address"), fires when a company's registered office is one of the registrar's three default addresses (Cardiff, Edinburgh, Belfast), where the registrar moves a company when satisfied that the address it gave was not appropriate (SI 2024/233). It is read from the company profile already fetched, so it needs no bulk data and no extra call, and it never counts as a finding or enters the verdict. The summary adds an active proposal to strike off when the register shows one. The Companies House card says the same, and the BODS export keeps the address as filed with an annotation saying it is not one the company gave. On the watchlist its appearance is a recheck, the one context code that is not a note (Stephen, 30 Dec 2026), so `MATERIALITY_RULES` is 3 and `SIGNAL_RULES` 16.

Measured on the 30 December 2026 bulk file: 30,682 companies are at one of the three addresses, 79% with a proposal to strike off, and 25 hold an ISSUED LEI. None of nine live records dates the move, so the sentence gives a date only when the filing history has one. In production, check YES CASH LIMITED (98450068A4A100DEYE58).
