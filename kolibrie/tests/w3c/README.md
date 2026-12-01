# W3C SPARQL test suite (subset)

These files are a copy of part of the W3C RDF test suite. `w3c_sparql11_syntax_test.rs` uses
them to check Kolibrie's SPARQL 1.1 parser.

- Source: <https://github.com/w3c/rdf-tests>, directories `sparql/sparql10` and
  `sparql/sparql11`
- Commit: `7b5afb91857a9c282c03d2e45d3f76485797c901`
- Copied on 2026-11-14

Only each test directory's `manifest.ttl` and its `.rq` and `.ru` files were copied. Data files
and expected results were left out because the test only checks parsing. The `protocol`,
`graph-store-protocol`, `http-rdf-update` and `service-description` directories test HTTP
behaviour, not the query language, so they were left out too. No copied file was changed.

The files are distributed under the
[W3C Software Notice and License](http://www.w3.org/Consortium/Legal/2002/copyright-software-20021231).
