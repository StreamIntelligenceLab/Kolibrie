/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Each RSP window's pattern and rules see only that window's content

use kolibrie::rsp_engine::{
    OperationMode, QueryExecutionMode, RSPBuilder, RSPEngine, ResultConsumer, SimpleR2R,
};
use shared::triple::Triple;
use std::sync::{Arc, Mutex};

type Row = Vec<(String, String)>;

const TWO_WINDOWS: &str = r#"
    REGISTER RSTREAM <http://out/stream> AS
    SELECT *
    FROM NAMED WINDOW :wind1 ON :stream1 [RANGE 10 STEP 10]
    FROM NAMED WINDOW :wind2 ON :stream2 [RANGE 10 STEP 10]
    WHERE {
        WINDOW :wind1 { ?s <http://test/hot> ?o . }
        WINDOW :wind2 { ?s <http://test/at> ?room . }
    }
"#;

fn engine(
    rules: Option<&str>,
    mode: OperationMode,
) -> (RSPEngine<Triple, Row>, Arc<Mutex<Vec<Row>>>) {
    let results = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&results);
    let mut builder = RSPBuilder::new()
        .add_rsp_ql_query(TWO_WINDOWS)
        .add_consumer(ResultConsumer {
            function: Arc::new(move |row: Row| sink.lock().unwrap().push(row)),
        })
        .add_r2r(Box::new(SimpleR2R::with_execution_mode(
            QueryExecutionMode::Volcano,
        )))
        .set_operation_mode(mode);
    if let Some(rules) = rules {
        builder = builder.add_rules(rules);
    }
    (builder.build().expect("builds"), results)
}

fn push(engine: &mut RSPEngine<Triple, Row>, stream: &str, ntriples: &str, ts: usize) {
    for triple in engine.parse_data(ntriples) {
        engine.add_to_stream(stream, triple, ts);
    }
}

/// Feeds `stream2` content to wind2 over two periods and only an unrelated triple to wind1, so
/// whichever window fires first still finds the other's content from the period before
fn run(rules: Option<&str>, stream2: &str, mode: OperationMode) -> Vec<Row> {
    let (mut engine, results) = engine(rules, mode);
    for start in [1, 11] {
        push(
            &mut engine,
            "stream1",
            "<http://test/x> <http://test/y> <http://test/z> .",
            start,
        );
        push(&mut engine, "stream2", stream2, start + 1);
    }
    engine.advance_time(30);
    engine.stop();
    let rows = results.lock().unwrap().clone();
    rows
}

#[test]
fn a_window_pattern_does_not_match_another_windows_content() {
    for mode in [OperationMode::SingleThread, OperationMode::MultiThread] {
        let rows = run(
            None,
            "<http://test/a> <http://test/hot> <http://test/b> .\n\
             <http://test/a> <http://test/at> <http://test/room1> .",
            mode,
        );
        assert!(rows.is_empty(), "{mode:?}: wind1 matched stream2: {rows:?}");
    }
}

#[test]
fn rules_derive_from_their_own_windows_content() {
    let rules = "{ ?s <http://test/reading> ?v } => { ?s <http://test/hot> ?v } .";
    for mode in [OperationMode::SingleThread, OperationMode::MultiThread] {
        let rows = run(
            Some(rules),
            "<http://test/a> <http://test/reading> \"25\" .\n\
             <http://test/a> <http://test/at> <http://test/room1> .",
            mode,
        );
        assert!(
            rows.is_empty(),
            "{mode:?}: wind1 derived from stream2: {rows:?}"
        );
    }
}

#[test]
fn rules_still_derive_within_a_window() {
    let rules = "{ ?s <http://test/reading> ?v } => { ?s <http://test/hot> ?v } .";
    for mode in [OperationMode::SingleThread, OperationMode::MultiThread] {
        let (mut engine, results) = engine(Some(rules), mode);
        push(
            &mut engine,
            "stream1",
            "<http://test/a> <http://test/reading> \"25\" .",
            1,
        );
        push(
            &mut engine,
            "stream2",
            "<http://test/a> <http://test/at> <http://test/room1> .",
            2,
        );
        engine.advance_time(20);
        engine.stop();
        let rows = results.lock().unwrap();
        assert!(
            rows.iter()
                .any(|row| row.iter().any(|(k, v)| k == "room" && v.contains("room1"))),
            "{mode:?}: {rows:?}"
        );
    }
}
