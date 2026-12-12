# nemo-io

Import and export for the Nemo rule engine. It reads and writes CSV, TSV and other
delimiter-separated values, RDF (N-Triples, N-Quads, Turtle, TriG, RDF/XML), JSON and Parquet, and
reads the results of SPARQL queries. Files can be local or remote, and gzip-compressed.

Imported data goes into the tables of [nemo-physical](../nemo-physical/README.md). The crate is
used by [nemo](../nemo/README.md) and contains no rule-engine logic.

## Features

- `http`: remote resources, fetched over HTTP(S) with retries.
- `parquet`: Parquet import and export (enables `arrow`).
- `arrow`: the mapping between values and Arrow arrays.
