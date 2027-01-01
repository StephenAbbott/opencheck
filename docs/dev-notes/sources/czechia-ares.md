# Czechia (ARES): what the public register record means

## `spolecnici` is not always shareholders (the Czech foundations ticket, 30 Dec 2026)

Read from 558 live public register records of every legal form with an LEI.

- **A `ZAKLADATEL_SEKCE` group holds founders**, of foundations (117, 118),
  institutes (161), public benefit companies (141), trade unions (707) and
  branch associations (736). Only a `SPOLECNIK` group holds a company's
  partners. Founders were drawn as shareholders until 30 Dec 2026. They are
  `otherInfluenceOrControl` with the officer marker "Founder (…)": BODS has no
  founder type, and `settlor` is for trusts.
- **A changed address or name is a struck entry and a new one**, so one founder
  can have several rows, the older ones without a birth date. `_merge_founders`
  keeps one. A struck founder is shown as "removed from the register", so a
  rename must not be left as two: of 81 struck founders in 311 records (1 Jan
  2027), 25 were the same founder renamed (a married name, a corrected spelling,
  "TRW Automotive" to "ZF Automotive"). `_same_founder` has the rule. A successor
  with its own IČO stays a different founder.
- **`ostatniOrgany` mixes boards and auditors.** `DOZORCI_RADA` and
  `SPRAVNI_RADA` are read, for every legal form. `REVIZOR_SEKCE`,
  `KONTROLNI_KOMISE` and `ROZHODCI_KOMISE` are not boards and are left out.
- **The first `zaznamy` entry can be a closed one** (`primarniZaznam: false`),
  after a move between registers: 7 of the 558. The primary record is used.
- **Legal form codes come from ARES's own list**, `POST
  /ciselniky-nazevniky/vyhledat` with `{"kodCiselniku": "PravniForma",
  "zdrojCiselniku": "res"}`. Never write one from memory: 801 is a
  municipality, 205 a cooperative, 301 a state enterprise.
