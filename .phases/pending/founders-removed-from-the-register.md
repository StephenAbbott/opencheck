---
title: A founder removed from the register says so, with the date.
readme: In the EU AML Regulation section, a foundation's founder or a trust's settlor who was removed from the register is now listed last with the removal date and counted apart, and a Czech founder who only changed name is one founder.
tests: backend +10
---
The section listed a struck-off founder as plain "Founder", with no date, and counted it with the current ones: three of the eight founders of Nadace nemocnice v Jablonci nad Nisou. It now reads "Founder, removed from the register on 7 Dec 2010", comes after everyone in a position now, and has its own sentence ("Three more founders have been removed from the register."). Settlors of trusts follow the same rule, as do the reports and `opencheck_owners`, whose roles carry `ended`. A closed record with no end date is not called removed, because Estonia closes the founder's shareholding and still names the founder.

Checking 311 saved Czech records showed that 25 of 81 struck founders were the same founder under a new name: a married name, a corrected spelling, or a renamed company with the same IČO. Those would have been called removed, so the ARES adapter now keeps one row for them, from the first entry's date. ARES bundles are rebuilt (bundle-v6).

Check in production: 8945001M1TO7MPVE6H47 should say eight people and five organisations, then three more founders removed, with ZF Automotive Czech a founder since 7 Dec 2010.
