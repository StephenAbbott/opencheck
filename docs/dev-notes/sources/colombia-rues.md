# Development notes: colombia rues

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Colombia is a live read of RUES on datos.gov.co (the Colombia RUES ticket, 10 Nov 2026)

`sources/rues_colombia.py`, `bods/mappers/colombia.py`, `finding_rues_colombia`,
`_bh_rues_colombia`, `identifiers.colombian_nit`. Measured on the 583 ISSUED
LEIs with a Colombian legal address (10 Nov 2026); Stephen chose to ship under
the dataset's licence, flagged share-alike. Things that will be re-derived
otherwise:

- **One Socrata dataset, `c82u-588k`** (Confecámaras, 9.47M rows, monthly,
  **CC BY-SA 4.0** — `licensing` has a `cc-by-sa-4.0` row; the pattern
  fallback would have read it as not share-alike). One row = one matrícula at
  one chamber. A NIT query answers in under half a second, so there is no
  index tier.
- **Personal data is never asked for.** `_SELECT` names columns and leaves out
  `num_identificacion_representante_legal`, `numero_identificacion` and the
  natural persons' name columns; rows are filtered to the legal-person
  category; `RuesColombiaBundle` refuses either kind. The legal representative
  is a name and a role (`seniorManagingOfficial`, no BO flag); an entity when
  `clase_identificacion_rl` is `NIT`, with no identifier.
- **GLEIF files a NIT or a matrícula under the same RA codes** (RA000093 the
  RUE, RA000094–RA000150 the chambers, RA000848 the Superintendencia
  Financiera). A NIT with a valid DIAN check digit (`colombian_nit`, every
  spelling: `900.396.759 - 5`, `00000900396759 - 5`, `9003967595`) is written
  `CO-RUE` `900396759-5` by the GLEIF mapper and RUES alike — value-schemed
  (`_GLEIF_VALUE_SCHEMED_RA`, the Chile rule); anything else keeps the RA code
  as its scheme. `CO-RUE` is an explicit register hop (the RA table never
  names it). **No name gate on a NIT** (37 of 440 differ, all the same
  company).
- **A matrícula is searched across every chamber and name-gated**: the
  chamber the RA names is unreliable (FIBRATECH files Bogotá's RA with
  Barranquilla's matrícula) and each chamber numbers its own. One agreeing
  company or a note card (`name_mismatch`, `ambiguous`). Medellín writes
  `21-075155-12` for `7515512`; Bogotá pads with zeros.
- **The razón social lists alternative names** ("BANCOLOMBIA S.A, ADEMÁS
  PODRÁ GIRAR BAJO…"): the name is cut there (`legal_name`) and the full text
  kept in a `transformation` annotation. `foundingDate` is the earliest
  matrícula date, annotated. A move between chambers cancels the old
  matrícula "POR TRASLADO" — not terminal; `current_row` prefers ACTIVA.
- **Not in RUES**: funds, patrimonios autónomos, universities, the Banco de la
  República (~31 of 583) — a note card. CO has no row in the knowability
  table yet.
