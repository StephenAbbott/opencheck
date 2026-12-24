---
title: The person check counts one politician once, and says when only a name agrees.
readme: The person check now gives one PEP signal per politician naming both sources, and keeps matches on the name alone apart from strong ones.
reuser: On /person-check, birth_year_compatible can now be null, strong is true only when a birth year agrees too, and match_level says what each match rests on; the MCP person check lists the rest under name_only_matches.
tests: backend +7
---
Karen Pierce, checked by name, came back with two PEP signals for one record (Wikidata Q6369958), one from OpenSanctions and one from EveryPolitician, which republishes it. `/person-check` now runs its signals through `pep_merge.consolidate_pep_signals`, as a company lookup does, so there is one signal and its summary names both sources. The merge reads the asked-for name from `evidence.match`, which only the person check writes, so company reports do not change.

A match now carries `match_level`. `strong` needs a birth year to agree as well as the name; `same_name` and `similar_name` rest on the name alone; `weak` is unchanged. Before, any exact name was "strong", so a US doctors' registry gave strong matches for a British diplomat. Name-only matches still raise signals, because an exact name on a sanctions list has to be looked at, and each says it is a possible name match only. `birth_year_compatible` is null, with `birth_year_checked` false, unless both sides gave a year; it used to say true. `cross_source_links` on the person check keeps only links between two or more sources.

The BackgroundCheck page and the person report show the new group as "Name matches only", and the MCP tool returns it as `name_only_matches`. To check in production: `opencheck_person_check("Karen Pierce")` gives one PEP signal naming OpenSanctions and EveryPolitician, and no strong matches; with birth year 1959 the diplomat's records that state a birth date become strong.
