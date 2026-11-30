# W3C SPARQL 1.2 RL test suite (vendored)

An unmodified copy of `shacl12-test-suite/tests/sparql-rl` from
<https://github.com/w3c/data-shapes>, commit `d865254f6db98d10fb4e7c368678095b287ba9fb`
(branch `gh-pages`), licensed under the
[W3C Software and Document License](https://www.w3.org/copyright/software-license/).

`n3/tests/srl_w3c.rs` runs every manifest here. To refresh the copy, replace this directory with
the upstream one, update the commit above, and run `cargo test -p n3 --test srl_w3c`.

`eval/manifest.ttl` defines `eval-bnodes-04` but leaves it out of `mf:entries`, and
`eval2/manifest.ttl` does the same with `eval-assign-01`; the runner reads only the entries.
