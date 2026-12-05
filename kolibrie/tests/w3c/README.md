# W3C SPARQL test suite (subset)

These files are a copy of part of the W3C RDF test suite. Two tests use them:

- `w3c_sparql11_syntax_test.rs` checks Kolibrie's SPARQL 1.1 parser.
- `w3c_sparql11_eval_test.rs` runs the evaluation tests and compares Kolibrie's answers with the
  expected results.

Source and version:

- Source: <https://github.com/w3c/rdf-tests>, directories `sparql/sparql10` and
  `sparql/sparql11`
- Commit: `7b5afb91857a9c282c03d2e45d3f76485797c901`
- Copied on 2026-11-14 (queries and manifests) and 2026-12-03 (data and results)

What was copied:

- Each test directory's `manifest.ttl` and its `.rq` and `.ru` files.
- The data and expected-result files the evaluation tests read: `.ttl`, `.rdf`, `.nt`, `.trig`,
  `.srx`, `.srj`, `.tsv` and `.csv`.

What was left out:

- The data of `sparql11/entailment` and `sparql11/service`. Entailment regimes are not run, and
  SERVICE needs network access, which Kolibrie does not perform.
- The `protocol`, `graph-store-protocol`, `http-rdf-update` and `service-description`
  directories. They test HTTP behaviour, not the query language.

No copied file was changed. `.gitattributes` turns off line-ending conversion here: some literals
span lines, and `csvtsv04.csv` must keep its CRLF line endings.

The evaluation tests that do not pass yet are listed in `../w3c_eval/known_failures.txt`.

The files are distributed under the
[W3C Software Notice and License](http://www.w3.org/Consortium/Legal/2002/copyright-software-20021231).
