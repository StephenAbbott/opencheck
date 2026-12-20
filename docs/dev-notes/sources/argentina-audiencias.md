# Argentina's lobbying meetings register (audiencias_argentina)

## Argentina's meetings register is a monthly index of the Ministerio del Interior's yearly files (the Argentina lobbying-meetings ticket, 20 Dec 2026)

- **What it is.** Decreto 1172/2003's Registro Único de Audiencias de Gestión
  de Intereses: senior officials of the national executive publish each
  meeting held at someone's request to influence a decision. One CSV per year
  on `datos.mininterior.gob.ar` (CC BY 4.0), 2004 to 2025; the 2025 file stops
  at 22 Aug 2025. Windows-1252, `;`-separated.
- **Two systems, one index.** 2004–2016 (`id_audiencia`, `es_persona_juridica`,
  `numero_documento_representadoo`, `estado_audiencia`) and 2016 bis onward
  (`persona_juridica_representada_cuit`). The builder reads both by header and
  refuses any other. Old-system meetings count only in state *Realizada* and
  not cancelled; the new system publishes held meetings only.
- **Only legal persons.** A CUIT is kept only with a valid check digit and a
  30/33/34 prefix. People's CUITs (20/23/24/27) appear in the company column
  and are dropped.
- **No person is stored** (Stephen's D3, 18 Dec 2026, "people counted not
  named"): not the official, the requester or the people present. Kept: the
  official's post and body, the day, the stated reason cut to 160 characters,
  and the name the company was entered under.
- **Reached by `ar_cuit`** (`lookup_dispatch_keys`), the key the Argentina
  register's deriver builds. No name gate: the CUIT is the register's key; an
  old-system sample agreed with GLEIF's names.
- **Measured 20 Dec 2026:** 25,511 meetings, 6,400 company CUITs, 121 with an
  ISSUED LEI.
- **Context only:** one entity statement with the CUIT and two notes; no
  signal, no relationship.
- After merge, run `refresh-audiencias-argentina-index.yml` once by hand, or
  the source is never announced.
