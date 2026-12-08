---
title: "From converters to a working pipeline: where standardised beneficial ownership data can go now"
subtitle: ""
published: "2026-12-08T11:06:58.000Z"
medium_url: "https://medium.com/@stephenabbottpugh/from-converters-to-a-working-pipeline-where-standardised-beneficial-ownership-data-can-go-now-37525943e19c"
medium_id: "37525943e19c"
topics:
  - "Open Standards"
  - "Beneficial Ownership"
  - "Beneficial Ownership Data"
  - "Open Data"
image: "/blog/media/from-converters-to-a-working-pipeline-where-standardised-beneficial-ownership-data-can-go-now/01.webp"
image_alt: ""
---

Beneficial ownership data should be easy to use once you have been given access to it.

I [wrote](https://stephenabbottpugh.medium.com/transforming-standardised-beneficial-ownership-data-into-usable-formats-3dcc8c7712c4) in April that once beneficial ownership data is standardised using the [Beneficial Ownership Data Standard](https://standard.openownership.org/en/main/) (BODS), it becomes cheap to turn into whatever format people actually use.

My [first post](https://stephenabbottpugh.medium.com/transforming-standardised-beneficial-ownership-data-into-usable-formats-3dcc8c7712c4) that month listed the open source converters I had built: [BODS to Neo4j](https://github.com/StephenAbbott/bods-neo4j); to [GQL on BigQuery](https://github.com/StephenAbbott/bods-gql); to [FollowTheMoney](https://github.com/StephenAbbott/bods-ftm); to [XML](https://github.com/StephenAbbott/bods-xml); and to [Lance](https://github.com/StephenAbbott/bods-lance). The [second](https://stephenabbottpugh.medium.com/why-transforming-beneficial-ownership-data-into-linked-data-formats-matters-for-ai-4bee2a5e978c) argued that linked data, through the [BODS RDF vocabulary](https://vocab.openownership.org/), gives AI systems meaning rather than just structure.

Those converters were proofs of concept. Eight months on, most of them sit behind a single Export menu in [OpenCheck](https://opencheck.world/), and they run over real data every day.

So this is an update on where the data can go now, what has actually been tested, and what I have learned about how far a format gets you.

## One record, many copies

The rule I keep coming back to: the BODS statements are the record, and every other format is a convenience. A Cypher script, a Parquet file or a set of RDF quads is derived from the BODS file. When the two disagree, the BODS file wins.

That rule sounds pedantic until you load ownership data into a graph database and discover how much the database will cheerfully forget. Which source said this? Has this relationship ended? Is this an ownership interest at all, or a GLEIF accounting consolidation, or a company secretary?

Each OpenCheck export now carries those answers on every edge: the source, its licence, whether it has ended and whether it counts as ownership. The BODS file is where they come from.

## Where to get the data

- **One company**: any OpenCheck lookup exports its whole ownership network as BODS JSON, RDF, Cypher, CSV, Excel, BigQuery GQL, FollowTheMoney, Senzing or Google AML AI tables. AI agents get the same through the [OpenCheck MCP server](https://opencheck.world/).
- **A whole register or investigation**: [dataset releases on GitHub](https://github.com/StephenAbbott/opencheck/releases). One covers [every Estonian company with an LEI](https://github.com/StephenAbbott/opencheck/releases/tag/dataset-estonia-2026-10-25), joined to the e-Business Register. Another is built from the [companies named in the OCCRP *Azerbaijani Laundromat* wire transfers](https://github.com/StephenAbbott/opencheck/releases/tag/dataset-azerbaijani-laundromat-2026-12-04) (non-commercial, because it carries OpenSanctions data).
- **Change over time**: a [monthly BODS series](https://github.com/StephenAbbott/opencheck/releases/tag/bods-series-2026-12) of every LEI and its GLEIF parents (CC0), and a [daily file](https://opencheck.world/changes) of what changed.

## Graph databases: tested, not just promised

![](/blog/media/from-converters-to-a-working-pipeline-where-standardised-beneficial-ownership-data-can-go-now/02.webp)

The Neo4j converter now has company. I have loaded OpenCheck’s Cypher export into:

- [**Neo4j**](https://neo4j.com/) 5, as written, with no plugins.
- [**Relate**](https://relatedb.ai/), Neo4j Labs’ embedded engine. The dataset releases ship a ready-made Relate file that opens with no import step.
- [**FalkorDB**](https://www.falkordb.com/), through its embedded edition. All 2,412 statements of a sample network loaded with no failures in under two seconds, and multi-hop ownership walks came back in a couple of milliseconds.
- [**Memgraph**](https://memgraph.com/), from a pack built on the Laundromat dataset.

What surprised me was not the loading but the querying. A database applies none of the rules that make an ownership answer honest. Report each source separately and never add up shares across sources. Leave GLEIF consolidation out of an ownership question. Treat a band (“more than 25% and up to 50%”) as a band, not a midpoint. Never join two people on a name. Every one of those has to be written into the query. So OpenCheck now publishes the WHERE clauses alongside the data.

## Graph IDEs and timelines

A graph IDE sits on top of one of those databases. gdotv [released version 4.0](https://gdotv.com/blog/gdotv-4-0-release-notes/) last month. It connects to Neo4j, Memgraph, FalkorDB, LadybugDB, BigQuery Graph and others, and adds a timeline that finds date properties and replays a graph over time.

That matters for beneficial ownership because ownership is a story told over time. [Who held what, from when, and when did it end](https://opencheck.world/blog/where-did-this-come-from-and-is-it-still-true)? BODS carries those dates on every interest, and the monthly series records when each change was published. Replaying an ownership network as it changed is exactly the view an investigator wants.

## Whole networks, not one company at a time

Some questions are about the shape of a whole register rather than any one company. How many companies sit three or more layers down a chain? Which parties are in ownership cycles? Who are the hubs?

For those, the [dataset releases](https://github.com/StephenAbbott/opencheck/releases/tag/dataset-estonia-2026-10-25) now include an experimental copy of the network as compressed Parquet (the icebug-disk format). [Icebug](https://github.com/Ladybug-Memory/icebug-format) can measure it in minutes, DuckDB can query it as tables, and [LadybugDB](https://ladybugdb.com/) can mount it as a graph.

On the [Estonian data](https://github.com/StephenAbbott/opencheck/releases/tag/dataset-estonia-2026-10-25) that means 162,418 parties and 186,376 interests, measured in about three and a half minutes. The measures are context, never a risk signal.

## Linked data, as promised

[April’s argument for RDF](https://stephenabbottpugh.medium.com/why-transforming-beneficial-ownership-data-into-linked-data-formats-matters-for-ai-4bee2a5e978c) still holds. OpenCheck’s RDF export puts every BODS statement in its own named graph with its licence attached, and OpenCheck’s own findings go in a separate graph as annotations. So a SPARQL query can always tell the source’s claim from OpenCheck’s reading of it. The dataset releases also ship a file that runs SPARQL with no server at all.

## AI agents: two MCP servers, side by side

The newest pattern is an [AI agent with two tools](https://opencheck.world/blog/the-reader-moved-on-overnight-ownership-data-has-to-keep-up). [OpenCheck’s MCP server](https://opencheck.world/api#mcp) answers a sourced question about one company. A graph database’s MCP server ([FalkorDB](https://docs.falkordb.com/genai-tools/mcpserver) and [gdotv](https://gdotv.com/blog/release-notes-mcp-server-graph-data-science-dashboards/) both ship one) answers multi-hop questions over a loaded dataset. Neither needs to know about the other. The standard is what lets the agent move between them without losing track of which source said what.

## What I have learned

- **Format conversion is the easy part**. The hard part is carrying provenance, dates, licences and the “is this ownership at all?” question through every format.
- **Test against real databases**. Several “should just work” paths needed changes once I ran them, from plugin dependencies to index syntax.
- **Licences travel with the data**. A tool that is free to use with open GLEIF data may still be the wrong place for non-commercial sanctions data.
- **Standards compound**. Every tool above reads the same BODS file. Adding the next one is a loader, not a new data model.

The full list of tools, files and what has been tested is [now on one page](https://opencheck.world/analyse). If you build or run a graph, linked data or analysis tool and want BODS data to try it on, get in touch.

*For four years, I was the product owner of the* [*Beneficial Ownership Data Standard*](https://standard.openownership.org/)*, the world’s leading open standard for beneficial ownership information and continue to advocate to improve beneficial ownership data quality and standardisation. To learn more or if you need technical guidance or consultancy support, contact me via* [*beneficialownership.co.uk*](https://www.beneficialownership.co.uk/)*.*
