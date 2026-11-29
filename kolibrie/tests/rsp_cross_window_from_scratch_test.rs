/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Cross-window N3 rules that expiration-time reasoning cannot maintain, negation and
//! aggregation, derived again from scratch on every report

use kolibrie::rsp_engine::{
    CrossWindowReasoningMode, OperationMode, QueryExecutionMode, RSPBuilder, RSPEngine,
    ResultConsumer, SimpleR2R,
};
use shared::triple::Triple;
use std::sync::{Arc, Mutex};

type Row = Vec<(String, String)>;

/// Trains used by a journey in `:used`, and readings of trains in the longer `:reads`
const STALE_QUERY: &str = r#"REGISTER RSTREAM <http://out/stream> AS
SELECT *
FROM NAMED WINDOW :used ON :stream1 [RANGE 10 STEP 10]
FROM NAMED WINDOW :reads ON :stream2 [RANGE 20 STEP 10]
WHERE {
    WINDOW :used { ?t <http://test/stale> ?flag . }
}"#;

const LOG: &str = "@prefix log: <http://www.w3.org/2000/10/swap/log#> .\n\
                   @prefix math: <http://www.w3.org/2000/10/swap/math#> .\n";

/// A train in use with no reading in `:reads` is stale, the window named as the scope
const STALE_BY_SCOPE: &str = r#"
{ { ?t <http://test/used> ?j } <urn:kolibrie:window> :used .
  :reads log:notIncludes { ?t <http://test/read> ?r } }
=> { { ?t <http://test/stale> <http://test/yes> } <urn:kolibrie:window> :used } ."#;

/// The same rule with the window graph inside the clause
const STALE_BY_CLAUSE: &str = r#"
{ { ?t <http://test/used> ?j } <urn:kolibrie:window> :used .
  ?scope log:notIncludes { { ?t <http://test/read> ?r } <urn:kolibrie:window> :reads } }
=> { { ?t <http://test/stale> <http://test/yes> } <urn:kolibrie:window> :used } ."#;

fn build(
    query: &str,
    rules: &str,
    mode: Option<CrossWindowReasoningMode>,
) -> Result<(RSPEngine<Triple, Row>, Arc<Mutex<Vec<Row>>>), String> {
    let results = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&results);
    let rules = format!("{LOG}{rules}");
    let builder = RSPBuilder::new()
        .add_rsp_ql_query(query)
        .add_rules(&rules)
        .add_consumer(ResultConsumer {
            function: Arc::new(move |row: Row| sink.lock().unwrap().push(row)),
        })
        .add_r2r(Box::new(SimpleR2R::with_execution_mode(
            QueryExecutionMode::Volcano,
        )))
        .set_operation_mode(OperationMode::SingleThread);
    let builder = match mode {
        Some(mode) => builder.set_cross_window_reasoning_mode(mode),
        None => builder,
    };
    let engine = builder.build()?;
    Ok((engine, results))
}

fn push(engine: &mut RSPEngine<Triple, Row>, stream: &str, data: &str, ts: usize) {
    for triple in engine.parse_data(data) {
        engine.add_to_stream(stream, triple, ts);
    }
}

fn used(engine: &mut RSPEngine<Triple, Row>, train: &str, ts: usize) {
    let data = format!("<http://test/{train}> <http://test/used> <http://test/j> .");
    push(engine, "stream1", &data, ts);
}

fn read(engine: &mut RSPEngine<Triple, Row>, train: &str, ts: usize) {
    let data = format!("<http://test/{train}> <http://test/read> <http://test/r> .");
    push(engine, "stream2", &data, ts);
}

/// The values `variable` takes in the rows reported up to `close`, sorted and distinct
fn report(
    engine: &mut RSPEngine<Triple, Row>,
    results: &Mutex<Vec<Row>>,
    variable: &str,
    close: usize,
) -> Vec<String> {
    engine.advance_time(close);
    let mut values: Vec<String> = results
        .lock()
        .unwrap()
        .drain(..)
        .flat_map(|row| row.into_iter().filter(|(k, _)| k == variable))
        .map(|(_, value)| value)
        .collect();
    values.sort();
    values.dedup();
    values
}

/// Stale trains per report: a reading that leaves `:reads` makes its train stale again, which
/// only reasoning from scratch can derive
fn stale_reports(rules: &str, mode: Option<CrossWindowReasoningMode>) -> Vec<Vec<String>> {
    let (mut engine, results) = build(STALE_QUERY, rules, mode).expect("builds");
    used(&mut engine, "t1", 1);
    used(&mut engine, "t2", 1);
    read(&mut engine, "t1", 2);
    let first = trains(report(&mut engine, &results, "t", 10));
    for train in ["t1", "t2", "t3"] {
        used(&mut engine, train, 11);
    }
    read(&mut engine, "t2", 12);
    let second = trains(report(&mut engine, &results, "t", 20));
    used(&mut engine, "t1", 21);
    used(&mut engine, "t2", 21);
    let third = trains(report(&mut engine, &results, "t", 30));
    vec![first, second, third]
}

/// The trains `report` gave, by their local names
fn trains(values: Vec<String>) -> Vec<String> {
    values
        .into_iter()
        .map(|iri| iri.rsplit('/').next().unwrap_or_default().to_string())
        .collect()
}

fn names(names: &[&[&str]]) -> Vec<Vec<String>> {
    names
        .iter()
        .map(|report| report.iter().map(|name| name.to_string()).collect())
        .collect()
}

/// Negation across windows, with the window named as the scope of log:notIncludes
#[test]
fn negation_over_a_window_named_as_the_scope_is_derived_on_every_report() {
    assert_eq!(
        stale_reports(STALE_BY_SCOPE, None),
        names(&[&["t2"], &["t3"], &["t1"]])
    );
}

/// Negation across windows, with the window graph inside the clause of log:notIncludes
#[test]
fn negation_over_a_window_graph_in_the_clause_is_derived_on_every_report() {
    assert_eq!(
        stale_reports(STALE_BY_CLAUSE, None),
        names(&[&["t2"], &["t3"], &["t1"]])
    );
}

/// Asking for naive reasoning gives the same reports as leaving the mode to the engine
#[test]
fn naive_mode_runs_rules_that_need_reasoning_from_scratch() {
    assert_eq!(
        stale_reports(STALE_BY_SCOPE, Some(CrossWindowReasoningMode::Naive)),
        names(&[&["t2"], &["t3"], &["t1"]])
    );
}

/// Incremental reasoning cannot maintain negation, so asking for it is a build error
#[test]
fn incremental_mode_refuses_negation() {
    let error = build(
        STALE_QUERY,
        STALE_BY_SCOPE,
        Some(CrossWindowReasoningMode::Incremental),
    )
    .expect_err("incremental reasoning cannot maintain negation");
    assert!(
        error.contains("log:notIncludes") && error.contains("Naive"),
        "{error}"
    );
}

/// A scope naming no window of the query is an error, not a silent read of the static data
#[test]
fn a_scope_naming_no_window_is_an_error() {
    let error = build(
        STALE_QUERY,
        &STALE_BY_SCOPE.replace(":reads log:notIncludes", ":nowhere log:notIncludes"),
        None,
    )
    .expect_err("the scope names no window");
    assert!(error.contains("names no window"), "{error}");
}

/// A clause triple outside any window graph reads static data, and follows its changes
#[test]
fn negation_over_static_data_follows_static_changes() {
    let rules = r#"
{ { ?t <http://test/used> ?j } <urn:kolibrie:window> :used .
  ?scope log:notIncludes { ?t <http://test/exempt> <http://test/yes> } }
=> { { ?t <http://test/stale> <http://test/yes> } <urn:kolibrie:window> :used } ."#;
    let (mut engine, results) = build(STALE_QUERY, rules, None).expect("builds");
    engine.add_static_ntriples("<http://test/t2> <http://test/exempt> <http://test/yes> .");
    used(&mut engine, "t1", 1);
    used(&mut engine, "t2", 1);
    read(&mut engine, "t1", 2);
    assert_eq!(trains(report(&mut engine, &results, "t", 10)), ["t1"]);
    engine.remove_static_ntriples("<http://test/t2> <http://test/exempt> <http://test/yes> .");
    used(&mut engine, "t1", 11);
    used(&mut engine, "t2", 11);
    read(&mut engine, "t1", 12);
    assert_eq!(trains(report(&mut engine, &results, "t", 20)), ["t1", "t2"]);
}

/// Aggregation over a window: the total delay of the readings `:reads` holds at each report
#[test]
fn aggregation_over_a_window_is_derived_on_every_report() {
    let query = r#"REGISTER RSTREAM <http://out/stream> AS
SELECT *
FROM NAMED WINDOW :used ON :stream1 [RANGE 10 STEP 10]
FROM NAMED WINDOW :reads ON :stream2 [RANGE 20 STEP 10]
WHERE {
    WINDOW :used { ?all <http://test/totalDelay> ?total . }
}"#;
    let rules = r#"
{ { ?t <http://test/used> ?j } <urn:kolibrie:window> :used .
  ( ?d { ?x <http://test/delay> ?d } ?delays ) log:collectAllIn :reads .
  ?delays math:sum ?total }
=> { { <http://test/all> <http://test/totalDelay> ?total } <urn:kolibrie:window> :used } ."#;
    let (mut engine, results) = build(query, rules, None).expect("builds");
    let delay = |engine: &mut RSPEngine<Triple, Row>, train: &str, minutes: u32, ts: usize| {
        let data = format!(
            "<http://test/{train}> <http://test/delay> \"{minutes}\"^^<http://www.w3.org/2001/XMLSchema#integer> ."
        );
        push(engine, "stream2", &data, ts);
    };
    let total = |values: Vec<String>| -> Vec<String> {
        values
            .into_iter()
            .map(|value| value.split('"').nth(1).unwrap_or(&value).to_string())
            .collect()
    };
    used(&mut engine, "t1", 1);
    delay(&mut engine, "t1", 5, 2);
    delay(&mut engine, "t2", 7, 3);
    assert_eq!(total(report(&mut engine, &results, "total", 10)), ["12"]);
    used(&mut engine, "t1", 11);
    delay(&mut engine, "t3", 3, 12);
    assert_eq!(total(report(&mut engine, &results, "total", 20)), ["15"]);
    used(&mut engine, "t1", 21);
    assert_eq!(total(report(&mut engine, &results, "total", 30)), ["3"]);
}
