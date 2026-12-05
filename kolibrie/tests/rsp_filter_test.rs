/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! FILTER, BIND, UNION and projection in an RSP-QL query, inside and outside its WINDOW blocks

use kolibrie::rsp_engine::{
    OperationMode, QueryExecutionMode, RSPBuilder, RSPEngine, ResultConsumer, SimpleR2R,
};
use shared::triple::Triple;
use std::sync::{Arc, Mutex};

type Row = Vec<(String, String)>;

fn engine(query: &str) -> Result<(RSPEngine<Triple, Row>, Arc<Mutex<Vec<Row>>>), String> {
    let results = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&results);
    let consumer = ResultConsumer {
        function: Arc::new(move |row: Row| sink.lock().unwrap().push(row)),
    };
    let engine = RSPBuilder::new()
        .add_rsp_ql_query(query)
        .add_consumer(consumer)
        .add_r2r(Box::new(SimpleR2R::with_execution_mode(
            QueryExecutionMode::Volcano,
        )))
        .set_operation_mode(OperationMode::SingleThread)
        .build()?;
    Ok((engine, results))
}

fn push(engine: &mut RSPEngine<Triple, Row>, ntriples: &str, ts: usize) {
    for triple in engine.parse_data(ntriples) {
        engine.add_to_stream("stream1", triple, ts);
    }
}

fn values_of(rows: &[Row], variable: &str) -> Vec<String> {
    let mut values: Vec<String> = rows
        .iter()
        .flat_map(|row| {
            row.iter()
                .filter(|(k, _)| k == variable)
                .map(|(_, v)| v.clone())
        })
        .collect();
    values.sort();
    values
}

// Typed numbers: FILTER compares by SPARQL's rules, where a plain string such as "360" is no
// number and comparing it with one is an error
const READINGS: &str = r#"
<http://ex.org/m1> <http://ex.org/value> "240"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://ex.org/m2> <http://ex.org/value> "360"^^<http://www.w3.org/2001/XMLSchema#integer> .
"#;

#[test]
fn outer_filter_on_a_single_window() {
    let (mut engine, results) = engine(
        r#"PREFIX ex: <http://ex.org/>
        REGISTER RSTREAM <http://out/stream> AS
        SELECT *
        FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
        WHERE { WINDOW :w { ?m ex:value ?v . } FILTER(?v > 300) }"#,
    )
    .expect("builds");
    push(&mut engine, READINGS, 0);
    engine.stop();
    assert_eq!(
        values_of(&results.lock().unwrap(), "m"),
        ["http://ex.org/m2"]
    );
}

#[test]
fn outer_filter_across_window_and_static_data() {
    let (mut engine, results) = engine(
        r#"PREFIX ex: <http://ex.org/>
        REGISTER RSTREAM <http://out/stream> AS
        SELECT ?m
        FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
        WHERE {
            WINDOW :w { ?m ex:value ?v . }
            ?m ex:limit ?l .
            FILTER(?v > ?l)
        }"#,
    )
    .expect("builds");
    engine.add_static_ntriples(
        r#"<http://ex.org/m1> <http://ex.org/limit> "300"^^<http://www.w3.org/2001/XMLSchema#integer> .
        <http://ex.org/m2> <http://ex.org/limit> "300"^^<http://www.w3.org/2001/XMLSchema#integer> ."#,
    );
    push(&mut engine, READINGS, 0);
    push(
        &mut engine,
        "<http://ex.org/x> <http://ex.org/other> <http://ex.org/y> .",
        1,
    );
    engine.stop();
    let rows = results.lock().unwrap();
    assert_eq!(values_of(&rows, "m"), ["http://ex.org/m2"]);
    assert!(
        rows.iter().all(|row| row.iter().all(|(k, _)| k == "m")),
        "{rows:?}"
    );
}

#[test]
fn projection_on_a_single_window() {
    let (mut engine, results) = engine(
        r#"PREFIX ex: <http://ex.org/>
        REGISTER RSTREAM <http://out/stream> AS
        SELECT ?m
        FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
        WHERE { WINDOW :w { ?m ex:value ?v . } }"#,
    )
    .expect("builds");
    push(&mut engine, READINGS, 0);
    engine.stop();
    let rows = results.lock().unwrap();
    assert_eq!(
        values_of(&rows, "m"),
        ["http://ex.org/m1", "http://ex.org/m2"]
    );
    assert!(
        rows.iter().all(|row| row.iter().all(|(k, _)| k == "m")),
        "{rows:?}"
    );
}

#[test]
fn istream_compares_the_projection_not_the_full_binding() {
    let (mut engine, results) = engine(
        r#"PREFIX ex: <http://ex.org/>
        REGISTER ISTREAM <http://out/stream> AS
        SELECT ?j
        FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
        WHERE { WINDOW :w { ?e ex:affects ?j . } }"#,
    )
    .expect("builds");
    push(
        &mut engine,
        "<http://ex.org/e1> <http://ex.org/affects> <http://ex.org/j1> .",
        0,
    );
    push(
        &mut engine,
        "<http://ex.org/e2> <http://ex.org/affects> <http://ex.org/j1> .",
        1,
    );
    push(
        &mut engine,
        "<http://ex.org/e3> <http://ex.org/affects> <http://ex.org/j2> .",
        2,
    );
    engine.stop();
    assert_eq!(
        values_of(&results.lock().unwrap(), "j"),
        ["http://ex.org/j1", "http://ex.org/j2"]
    );
}

#[test]
fn bind_after_a_join_is_rejected_not_dropped() {
    let error = engine(
        r#"PREFIX ex: <http://ex.org/>
        REGISTER RSTREAM <http://out/stream> AS
        SELECT *
        FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
        WHERE {
            WINDOW :w { ?m ex:value ?v . }
            ?m ex:limit ?l .
            BIND(STR(?v) AS ?text)
        }"#,
    )
    .err()
    .expect("BIND across a join must not be silently dropped");
    assert!(error.contains("BIND and VALUES"), "{error}");
}

#[test]
fn filter_inside_a_window_block() {
    let (mut engine, results) = engine(
        r#"PREFIX ex: <http://ex.org/>
        REGISTER RSTREAM <http://out/stream> AS
        SELECT *
        FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
        WHERE { WINDOW :w { ?m ex:value ?v . FILTER(?v > 300) } }"#,
    )
    .expect("builds");
    push(&mut engine, READINGS, 0);
    engine.stop();
    assert_eq!(
        values_of(&results.lock().unwrap(), "m"),
        ["http://ex.org/m2"]
    );
}

#[test]
fn filter_inside_a_window_joined_with_static_data() {
    let (mut engine, results) = engine(
        r#"PREFIX ex: <http://ex.org/>
        REGISTER RSTREAM <http://out/stream> AS
        SELECT ?m ?l
        FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
        WHERE {
            WINDOW :w { ?m ex:value ?v . FILTER(?v < 300) }
            ?m ex:limit ?l .
        }"#,
    )
    .expect("builds");
    engine.add_static_ntriples(
        r#"<http://ex.org/m1> <http://ex.org/limit> "300"^^<http://www.w3.org/2001/XMLSchema#integer> .
        <http://ex.org/m2> <http://ex.org/limit> "300"^^<http://www.w3.org/2001/XMLSchema#integer> ."#,
    );
    push(&mut engine, READINGS, 0);
    push(
        &mut engine,
        "<http://ex.org/x> <http://ex.org/other> <http://ex.org/y> .",
        1,
    );
    engine.stop();
    assert_eq!(
        values_of(&results.lock().unwrap(), "m"),
        ["http://ex.org/m1"]
    );
}

#[test]
fn union_inside_a_window_block_evaluates_each_branch() {
    let (mut engine, results) = engine(
        r#"PREFIX ex: <http://ex.org/>
        REGISTER RSTREAM <http://out/stream> AS
        SELECT ?j ?e
        FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
        WHERE {
            WINDOW :w {
                { ?j ex:uses ?s . ?s ex:status ex:Cancelled . }
                UNION
                { ?e ex:kind ex:PlatformChanged . ?e ex:stop ?s . ?j ex:uses ?s . }
            }
        }"#,
    )
    .expect("builds");
    push(
        &mut engine,
        r#"<http://ex.org/j1> <http://ex.org/uses> <http://ex.org/s1> .
        <http://ex.org/s1> <http://ex.org/status> <http://ex.org/Cancelled> .
        <http://ex.org/j2> <http://ex.org/uses> <http://ex.org/s2> .
        <http://ex.org/e1> <http://ex.org/kind> <http://ex.org/PlatformChanged> .
        <http://ex.org/e1> <http://ex.org/stop> <http://ex.org/s2> .
        <http://ex.org/j3> <http://ex.org/uses> <http://ex.org/s3> ."#,
        0,
    );
    engine.stop();
    let rows = results.lock().unwrap();
    assert_eq!(
        values_of(&rows, "j"),
        ["http://ex.org/j1", "http://ex.org/j2"]
    );
    assert_eq!(values_of(&rows, "e"), ["http://ex.org/e1"]);
}
