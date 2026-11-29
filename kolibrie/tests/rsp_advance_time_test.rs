/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Closing RSP windows on time with `RSPEngine::advance_time`, without a later item

use kolibrie::rsp_engine::{
    OperationMode, QueryExecutionMode, RSPBuilder, RSPEngine, ResultConsumer, SimpleR2R,
};
use shared::triple::Triple;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type Row = Vec<(String, String)>;

fn engine(query: &str, mode: OperationMode) -> (RSPEngine<Triple, Row>, Arc<Mutex<Vec<Row>>>) {
    let results = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&results);
    let engine = RSPBuilder::new()
        .add_rsp_ql_query(query)
        .add_consumer(ResultConsumer {
            function: Arc::new(move |row: Row| sink.lock().unwrap().push(row)),
        })
        .add_r2r(Box::new(SimpleR2R::with_execution_mode(
            QueryExecutionMode::Volcano,
        )))
        .set_operation_mode(mode)
        .build()
        .expect("builds");
    (engine, results)
}

fn push(engine: &mut RSPEngine<Triple, Row>, ntriples: &str, ts: usize) {
    for triple in engine.parse_data(ntriples) {
        engine.add_to_stream("stream1", triple, ts);
    }
}

fn values(rows: &[Row], variable: &str) -> Vec<String> {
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

const SENSORS: &str = r#"
    REGISTER RSTREAM <http://out/stream> AS
    SELECT ?sensor
    FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
    WHERE { WINDOW :w { ?sensor a <http://test/Sensor> . } }
"#;

#[test]
fn a_window_reports_as_soon_as_time_passes_its_close() {
    let (mut engine, results) = engine(SENSORS, OperationMode::SingleThread);
    push(&mut engine, "<http://test/s0> a <http://test/Sensor> .", 0);
    assert!(
        results.lock().unwrap().is_empty(),
        "the window is still open"
    );
    engine.advance_time(1);
    assert_eq!(
        values(&results.lock().unwrap(), "sensor"),
        ["http://test/s0"]
    );
}

#[test]
fn a_join_with_static_data_reports_without_waiting_for_the_next_item() {
    let (mut engine, results) = engine(
        r#"REGISTER RSTREAM <http://out/stream> AS
        SELECT ?sensor ?room
        FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
        WHERE {
            WINDOW :w { ?sensor a <http://test/Sensor> . }
            ?sensor <http://test/locatedIn> ?room .
        }"#,
        OperationMode::SingleThread,
    );
    engine.add_static_ntriples("<http://test/s0> <http://test/locatedIn> <http://test/room1> .");
    push(&mut engine, "<http://test/s0> a <http://test/Sensor> .", 0);
    engine.advance_time(1);
    assert_eq!(
        values(&results.lock().unwrap(), "room"),
        ["http://test/room1"]
    );
}

#[test]
fn istream_reports_what_is_newly_true_at_each_tick() {
    let (mut engine, results) = engine(
        r#"REGISTER ISTREAM <http://out/stream> AS
        SELECT ?j
        FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
        WHERE { WINDOW :w { ?j <http://test/atRisk> true . } }"#,
        OperationMode::SingleThread,
    );
    let at_risk = |j: &str| format!("<http://test/{j}> <http://test/atRisk> true .\n");
    let ticks = [vec!["j1"], vec!["j1", "j2"], vec!["j2"], vec!["j1", "j2"]];
    let expected = [
        vec!["http://test/j1"],
        vec!["http://test/j2"],
        vec![],
        vec!["http://test/j1"],
    ];
    for (ts, journeys) in ticks.iter().enumerate() {
        let before = results.lock().unwrap().len();
        let data: String = journeys.iter().map(|j| at_risk(j)).collect();
        push(&mut engine, &data, ts);
        engine.advance_time(ts + 1);
        let rows = results.lock().unwrap();
        assert_eq!(values(&rows[before..], "j"), expected[ts], "tick {ts}");
    }
}

#[test]
fn advance_time_reports_in_multi_threaded_mode() {
    let (mut engine, results) = engine(SENSORS, OperationMode::MultiThread);
    push(&mut engine, "<http://test/s0> a <http://test/Sensor> .", 0);
    engine.advance_time(1);
    let deadline = Instant::now() + Duration::from_secs(5);
    while results.lock().unwrap().is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        values(&results.lock().unwrap(), "sensor"),
        ["http://test/s0"]
    );
    engine.stop();
}
