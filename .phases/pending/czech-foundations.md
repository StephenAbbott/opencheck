---
title: Founders of Czech foundations are no longer shown as shareholders, and the Czech register's foundations are recognised as foundations.
readme: Founders of Czech foundations, institutes and associations are shown as founders instead of shareholders, with their supervisory boards, and entities on the Czech registers of associations, foundations, institutes and public benefit companies now reach ARES.
tests: backend +22
---
From the live test of the AMLR Chapter IV work (30 Dec 2026): Nadace OSF (3157008E7C7QPNFIV836) had four founders drawn as shareholders and was called "Legal form 117". ARES files founders in the same `spolecnici` list as a company's partners; a `ZAKLADATEL_SEKCE` group is now read as founders, one row each, and never as a shareholding. The legal form table is rebuilt from ARES's own code list: 801 is a municipality and not a foundation, and 205 is a cooperative, which was mapped as a state body.

The supervisory board (Dozorčí rada) and the administrative board are read from `ostatniOrgany` for every Czech entity, companies included, so more people appear on Czech cards and are screened. A foundation's správní rada counts as its management board. The registers of associations (RA000164), foundations (RA000165), institutes (RA000166) and public benefit companies (RA000167) now dispatch to ARES (Stephen, 30 Dec 2026): 464 LEIs, of which ARES answered for 444. Two more faults found on the way: 7 of 558 records read put a closed record first and OpenCheck read that one, and the "Under the EU AML Regulation" sentence counted only the eight rows shown, so a foundation with many founders read "nobody".

Checked on 558 live public register records, across every Czech legal form with an LEI: no foundation, institute, association or union has a shareholder. In production, look up Nadace OSF and Nadace nemocnice v Jablonci nad Nisou (8945001M1TO7MPVE6H47).
