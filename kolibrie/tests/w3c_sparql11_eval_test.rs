/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Runs the W3C SPARQL 1.0 and 1.1 evaluation tests and compares Kolibrie's answers with the
//! expected results
//!
//! Each test loads its data into a fresh store, runs its query or update, and compares the
//! solutions as a bag (and their order under ORDER BY), the boolean, the graph, or the dataset
//! afterwards, with blank nodes matched up to renaming.
//!
//! Tests that do not pass yet are listed in `w3c_eval/known_failures.txt`. The test fails when a
//! test outside the list fails, and when a listed test passes, so the list only ever shrinks. Run
//! with `W3C_WRITE_KNOWN_FAILURES=1` to rewrite the list from the current results.

mod w3c_eval;

use kolibrie::database::KolibrieDB;
use kolibrie::execute_query::{execute_query_results, execute_sparql_update};
use kolibrie::parser::parse_combined_query;
use kolibrie::results::{QueryResults, ResultFormat};
use n3::syntax::Node;
use shared::query::SparqlOperation;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use w3c_eval::compare::{describe_graph, describe_rows, same_bag, same_graph, Row};
use w3c_eval::results::{read_json, read_result_graph, read_tsv, read_xml, Answer};
use w3c_eval::{all_cases, dump, file_iri, load, path_of, read_graph, Case, GraphFile, Kind};

fn known_failures_file() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("w3c_eval")
        .join("known_failures.txt")
}

/// The listed keys; text after `#` on a line is a comment
fn known_failures() -> BTreeSet<String> {
    fs::read_to_string(known_failures_file())
        .unwrap_or_default()
        .lines()
        .map(|line| line.split('#').next().unwrap_or("").trim().to_string())
        .filter(|line| !line.is_empty())
        .collect()
}

/// The request text with the location it was read from as its base IRI, as the protocol does
fn request_text(path: &Path) -> Result<String, String> {
    let text = fs::read_to_string(path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    Ok(format!("BASE <{}>\n{text}", file_iri(path)))
}

/// What the query asks for, read from its parsed form
struct QueryShape {
    form: &'static str,
    /// Sort keys that are plain variables, for checking the order of the answer
    order_variables: Vec<String>,
    /// Graphs the query names with FROM or FROM NAMED, which the test expects to be loadable
    dataset: Vec<String>,
}

fn query_shape(text: &str, request: &Path) -> Result<QueryShape, String> {
    let (_, parsed) =
        parse_combined_query(text).map_err(|error| format!("parse error: {error:?}"))?;
    let (form, query) = match parsed.sparql.as_ref() {
        Some(SparqlOperation::Select(query)) => ("SELECT", query),
        Some(SparqlOperation::Ask(query)) => ("ASK", query),
        Some(SparqlOperation::Construct { query, .. }) => ("CONSTRUCT", query),
        Some(SparqlOperation::Describe { query, .. }) => ("DESCRIBE", query),
        _ => return Err("not a query".to_string()),
    };
    let order_variables = query
        .order_conditions
        .iter()
        .filter_map(|condition| {
            let variable = condition.variable.trim();
            let name = variable.strip_prefix(['?', '$'])?;
            name.chars()
                .all(|c| c.is_alphanumeric() || c == '_')
                .then(|| name.to_string())
        })
        .collect();
    let directory = request.parent().unwrap();
    let dataset = query
        .from
        .iter()
        .chain(query.from_named.iter())
        .filter_map(|graph| {
            let iri = graph.trim().strip_prefix('<')?.strip_suffix('>')?;
            Some(if iri.contains(':') {
                iri.to_string()
            } else {
                file_iri(&directory.join(iri))
            })
        })
        .collect();
    Ok(QueryShape {
        form,
        order_variables,
        dataset,
    })
}

/// The expected answer of a query test, read by the result file's extension
fn expected_answer(path: &Path, form: &str) -> Result<(Answer, bool), String> {
    let text = || {
        fs::read_to_string(path).map_err(|error| format!("cannot read {}: {error}", path.display()))
    };
    match path.extension().and_then(|e| e.to_str()) {
        Some("srx") => read_xml(&text()?).map(|answer| (answer, true)),
        Some("srj") => read_json(&text()?).map(|answer| (answer, true)),
        Some("tsv") => read_tsv(&text()?).map(|answer| (answer, true)),
        Some("ttl") | Some("rdf") => {
            let graph = read_graph(path)?;
            if form == "SELECT" || form == "ASK" {
                read_result_graph(&graph).map(|answer| (answer, true))
            } else {
                Ok((Answer::Graph(graph), false))
            }
        }
        other => Err(format!("no reader for result files of type {other:?}")),
    }
}

/// Runs a query test
fn run_query(case: &Case) -> Result<(), String> {
    let text = request_text(&case.request)?;
    let shape = query_shape(&text, &case.request)?;
    let mut database = KolibrieDB::new();
    load(&mut database, &case.data)?;
    // FROM and FROM NAMED name files next to the query; they are loaded as named graphs, which
    // the query's dataset clause then selects
    let named: Vec<GraphFile> = shape
        .dataset
        .iter()
        .filter(|iri| iri.starts_with("file:") && path_of(iri).is_file())
        .map(|iri| GraphFile {
            file: path_of(iri),
            name: Some(iri.clone()),
        })
        .collect();
    load(&mut database, &named)?;

    let result = case.result.as_ref().ok_or("no mf:result")?;
    let results = execute_query_results(&text, &mut database).map_err(|error| error.to_string())?;
    if case.kind == Kind::CsvResult {
        let written = results.write(ResultFormat::Csv)?;
        let expected = fs::read_to_string(result)
            .map_err(|error| format!("cannot read {}: {error}", result.display()))?;
        let (expected_variables, expected_rows) = read_csv(&expected)?;
        let (variables, rows) = read_csv(&written)?;
        if expected_variables != variables || !same_bag(&expected_rows, &rows) {
            return Err(format!(
                "CSV differs
  expected:
{expected}
  actual:
{written}"
            ));
        }
        return Ok(());
    }
    let (expected, ordered) = expected_answer(result, shape.form)?;

    let solutions = match (results, expected) {
        (QueryResults::Boolean(actual), Answer::Boolean(expected)) => {
            return if actual == expected {
                Ok(())
            } else {
                Err(format!("expected {expected}, answered {actual}"))
            };
        }
        (QueryResults::Graph(triples), Answer::Graph(expected)) => {
            let mut actual = Vec::with_capacity(triples.len());
            for triple in &triples {
                let [subject, predicate, object] = triple.terms();
                actual.push(n3::syntax::Statement::new(
                    w3c_eval::terms::from_kolibrie(subject)?,
                    w3c_eval::terms::from_kolibrie(predicate)?,
                    w3c_eval::terms::from_kolibrie(object)?,
                ));
            }
            return if same_graph(&expected, &actual) {
                Ok(())
            } else {
                Err(format!(
                    "graphs differ
  expected:
{}
  actual:
{}",
                    describe_graph(&expected),
                    describe_graph(&actual)
                ))
            };
        }
        (QueryResults::Solutions(solutions), expected @ Answer::Solutions { .. }) => {
            (solutions, expected)
        }
        (actual, _) => {
            return Err(format!(
                "a {} test answered with the wrong form: {actual:?}",
                shape.form
            ))
        }
    };
    let (
        solutions,
        Answer::Solutions {
            variables: expected_variables,
            rows: expected_rows,
        },
    ) = solutions
    else {
        unreachable!("matched above")
    };

    let mut variables = expected_variables.clone();
    for variable in solutions.variables() {
        if !variables.contains(variable) {
            variables.push(variable.clone());
        }
    }
    let widen = |rows: Vec<Row>, from: &[String]| -> Vec<Row> {
        rows.into_iter()
            .map(|row| {
                variables
                    .iter()
                    .map(|variable| {
                        from.iter()
                            .position(|v| v == variable)
                            .and_then(|column| row[column].clone())
                    })
                    .collect()
            })
            .collect()
    };
    let expected_rows = widen(expected_rows, &expected_variables);
    let mut actual_rows = Vec::new();
    for solution in solutions.iter() {
        let mut row = Vec::new();
        for value in solution.values() {
            row.push(match value {
                Some(spelling) => Some(w3c_eval::terms::from_kolibrie(spelling)?),
                None => None,
            });
        }
        actual_rows.push(row);
    }
    let actual_rows = widen(actual_rows, solutions.variables());

    if !same_bag(&expected_rows, &actual_rows) {
        return Err(format!(
            "solutions differ\n  expected:\n{}\n  actual:\n{}",
            describe_rows(&variables, &expected_rows),
            describe_rows(&variables, &actual_rows)
        ));
    }
    if ordered && !shape.order_variables.is_empty() {
        let keys: Vec<usize> = shape
            .order_variables
            .iter()
            .filter_map(|variable| variables.iter().position(|v| v == variable))
            .collect();
        let key = |row: &Row| -> Vec<Option<Node>> {
            keys.iter()
                .map(|&column| match &row[column] {
                    Some(Node::Blank(_)) => Some(Node::Blank(String::new())),
                    other => other.clone(),
                })
                .collect()
        };
        let in_order = expected_rows
            .iter()
            .zip(&actual_rows)
            .all(|(expected, actual)| key(expected) == key(actual));
        if !in_order {
            return Err("solutions are not in the expected order".to_string());
        }
    }
    Ok(())
}

/// The variables and rows of SPARQL CSV results. CSV does not tell an IRI from a string, so
/// every value reads as a plain literal, a `_:` value as a blank node, an empty field as unbound
fn read_csv(text: &str) -> Result<(Vec<String>, Vec<Row>), String> {
    let mut records: Vec<Vec<String>> = Vec::new();
    let mut record = Vec::new();
    let mut field = String::new();
    let mut quoted = false;
    let mut characters = text.chars().peekable();
    while let Some(character) = characters.next() {
        match character {
            '"' if quoted && characters.peek() == Some(&'"') => {
                characters.next();
                field.push('"');
            }
            '"' => quoted = !quoted,
            ',' if !quoted => record.push(std::mem::take(&mut field)),
            '\r' if !quoted => {}
            '\n' if !quoted => {
                record.push(std::mem::take(&mut field));
                records.push(std::mem::take(&mut record));
            }
            _ => field.push(character),
        }
    }
    if !field.is_empty() || !record.is_empty() {
        record.push(field);
        records.push(record);
    }
    let mut records = records.into_iter();
    let variables = records.next().ok_or("CSV results without a header")?;
    let rows = records
        .map(|record| {
            record
                .into_iter()
                .map(|value| match value.strip_prefix("_:") {
                    _ if value.is_empty() => None,
                    Some(label) => Some(Node::Blank(label.to_string())),
                    None => Some(w3c_eval::terms::literal(&value, None, None)),
                })
                .collect()
        })
        .collect();
    Ok((variables, rows))
}

/// Runs an update test
fn run_update(case: &Case) -> Result<(), String> {
    let text = request_text(&case.request)?;
    let mut database = KolibrieDB::new();
    load(&mut database, &case.data)?;
    execute_sparql_update(&text, &mut database)?;
    let actual = dump(&database)?;
    let mut expected: BTreeMap<Option<String>, Vec<n3::syntax::Statement>> = BTreeMap::new();
    for graph in &case.result_data {
        expected
            .entry(graph.name.clone())
            .or_default()
            .extend(read_graph(&graph.file)?);
    }
    expected.retain(|_, statements| !statements.is_empty());
    let names: BTreeSet<&Option<String>> = expected.keys().chain(actual.keys()).collect();
    for name in names {
        let empty = Vec::new();
        let left = expected.get(name).unwrap_or(&empty);
        let right = actual.get(name).unwrap_or(&empty);
        if !same_graph(left, right) {
            return Err(format!(
                "graph {} differs\n  expected:\n{}\n  actual:\n{}",
                name.as_deref().unwrap_or("(default)"),
                describe_graph(left),
                describe_graph(right)
            ));
        }
    }
    Ok(())
}

fn run(case: &Case) -> Result<(), String> {
    catch_unwind(AssertUnwindSafe(|| match case.kind {
        Kind::Query | Kind::CsvResult => run_query(case),
        Kind::Update => run_update(case),
    }))
    .unwrap_or_else(|_| Err("panicked".to_string()))
}

/// Runs only the tests whose key contains `W3C_ONLY`, printing each failure in full, for
/// investigating a test: `W3C_ONLY=sparql10/sort cargo test --test w3c_sparql11_eval_test --
/// --nocapture`
#[test]
fn only_the_named_w3c_tests() {
    let Some(filter) = std::env::var_os("W3C_ONLY") else {
        return;
    };
    let filter = filter.to_string_lossy().into_owned();
    for case in all_cases().iter().filter(|case| case.key.contains(&filter)) {
        match run(case) {
            Ok(()) => println!("PASS {}", case.key),
            Err(reason) => println!("FAIL {}\n{reason}\n", case.key),
        }
    }
}

#[test]
fn the_engine_answers_the_w3c_sparql_evaluation_tests() {
    if std::env::var_os("W3C_ONLY").is_some() {
        return;
    }
    let cases = all_cases();
    assert!(
        cases.len() > 500,
        "only {} evaluation tests found",
        cases.len()
    );
    let known = known_failures();

    // Silence the panic messages of tests that are expected to fail
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let outcomes: Vec<(&Case, Result<(), String>)> =
        cases.iter().map(|case| (case, run(case))).collect();
    std::panic::set_hook(hook);

    let mut per_directory: BTreeMap<String, (usize, usize)> = BTreeMap::new();
    let mut unexpected = Vec::new();
    let mut fixed = Vec::new();
    let mut failing = Vec::new();
    for (case, outcome) in &outcomes {
        let directory = case.key.rsplit_once('/').unwrap().0.to_string();
        let counts = per_directory.entry(directory).or_default();
        counts.1 += 1;
        match outcome {
            Ok(()) => {
                counts.0 += 1;
                if known.contains(&case.key) {
                    fixed.push(case.key.clone());
                }
            }
            Err(reason) => {
                let first_line = reason.lines().next().unwrap_or_default();
                failing.push(format!("{}  # {first_line}", case.key));
                if !known.contains(&case.key) {
                    unexpected.push(format!("{}: {reason}", case.key));
                }
            }
        }
    }

    for (directory, (passed, total)) in &per_directory {
        println!("{directory:<36} {passed:>4} / {total}");
    }
    let passed: usize = per_directory.values().map(|(passed, _)| passed).sum();
    println!("{passed} of {} evaluation tests passed", outcomes.len());

    if std::env::var_os("W3C_WRITE_KNOWN_FAILURES").is_some() {
        let header = "# W3C evaluation tests that do not pass yet, one `suite/directory/test` per line,\n\
                      # with the first line of the failure after `#`. Rewritten by running the test with\n\
                      # W3C_WRITE_KNOWN_FAILURES=1; the list must only shrink.\n";
        fs::write(
            known_failures_file(),
            format!("{header}{}\n", failing.join("\n")),
        )
        .expect("known failures are writable");
        return;
    }
    assert!(
        unexpected.is_empty() && fixed.is_empty(),
        "{} unexpected failures:\n{}\n\n{} listed failures now pass, remove them from known_failures.txt:\n{}",
        unexpected.len(),
        unexpected.join("\n"),
        fixed.len(),
        fixed.join("\n")
    );
}
