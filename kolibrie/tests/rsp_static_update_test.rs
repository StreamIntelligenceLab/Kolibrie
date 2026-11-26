/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Static background data changed while an RSP engine runs

use kolibrie::rsp_engine::{
    OperationMode, QueryExecutionMode, RSPBuilder, RSPEngine, ResultConsumer, SimpleR2R,
};
use shared::triple::Triple;
use std::sync::{Arc, Mutex};

type Row = Vec<(String, String)>;

const QUERY: &str = r#"
    REGISTER RSTREAM <http://out/stream> AS
    SELECT ?sensor ?room
    FROM NAMED WINDOW :w ON :stream1 [RANGE 1 STEP 1]
    WHERE {
        WINDOW :w { ?sensor a <http://test/Sensor> . }
        ?sensor <http://test/locatedIn> ?room .
    }
"#;

const ROOM1: &str = "<http://test/s0> <http://test/locatedIn> <http://test/room1> .";
const ROOM2: &str = "<http://test/s0> <http://test/locatedIn> <http://test/room2> .";

fn engine() -> (RSPEngine<Triple, Row>, Arc<Mutex<Vec<Row>>>) {
    let results = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&results);
    let engine = RSPBuilder::new()
        .add_rsp_ql_query(QUERY)
        .add_consumer(ResultConsumer {
            function: Arc::new(move |row: Row| sink.lock().unwrap().push(row)),
        })
        .add_r2r(Box::new(SimpleR2R::with_execution_mode(
            QueryExecutionMode::Volcano,
        )))
        .set_operation_mode(OperationMode::SingleThread)
        .build()
        .expect("builds");
    (engine, results)
}

/// Streams the sensor at `ts`, so earlier windows fire and are joined with the static data
fn tick(engine: &mut RSPEngine<Triple, Row>, ts: usize) {
    for triple in engine.parse_data("<http://test/s0> a <http://test/Sensor> .") {
        engine.add_to_stream("stream1", triple, ts);
    }
}

/// The rooms reported since `from`, in order
fn rooms_since(results: &Arc<Mutex<Vec<Row>>>, from: usize) -> Vec<String> {
    results.lock().unwrap()[from..]
        .iter()
        .flat_map(|row| {
            row.iter()
                .filter(|(k, _)| k == "room")
                .map(|(_, v)| v.clone())
        })
        .collect()
}

/// Streams four ticks from `ts`, returning the row count once earlier static data has drained
fn settle(engine: &mut RSPEngine<Triple, Row>, results: &Arc<Mutex<Vec<Row>>>, ts: usize) -> usize {
    tick(engine, ts);
    tick(engine, ts + 1);
    let seen = results.lock().unwrap().len();
    tick(engine, ts + 2);
    tick(engine, ts + 3);
    seen
}

#[test]
fn removing_static_ntriples_stops_the_join() {
    let (mut engine, results) = engine();
    engine.add_static_ntriples(ROOM1);
    let from = settle(&mut engine, &results, 0);
    assert!(rooms_since(&results, from)
        .iter()
        .all(|r| r.contains("room1")));
    assert!(!rooms_since(&results, from).is_empty());

    assert_eq!(engine.remove_static_ntriples(ROOM1), 1);
    assert_eq!(engine.remove_static_ntriples(ROOM1), 0, "already gone");
    let from = settle(&mut engine, &results, 10);
    assert!(
        rooms_since(&results, from).is_empty(),
        "{:?}",
        rooms_since(&results, from)
    );
}

#[test]
fn update_static_replaces_a_value() {
    let (mut engine, results) = engine();
    engine.add_static_ntriples(ROOM1);
    settle(&mut engine, &results, 0);

    let summary = engine
        .update_static(&format!("DELETE DATA {{ {ROOM1} }}"))
        .expect("delete runs");
    assert_eq!(summary.deleted_quads, 1);
    engine
        .update_static(&format!("INSERT DATA {{ {ROOM2} }}"))
        .expect("insert runs");
    let from = settle(&mut engine, &results, 10);
    let rooms = rooms_since(&results, from);
    assert!(
        !rooms.is_empty() && rooms.iter().all(|r| r.contains("room2")),
        "{rooms:?}"
    );
}

#[test]
fn encoded_static_triples_can_be_added_and_removed() {
    let (mut engine, results) = engine();
    let triples = engine.parse_data(ROOM2);
    engine.add_static_triples(&triples);
    let from = settle(&mut engine, &results, 0);
    let rooms = rooms_since(&results, from);
    assert!(
        !rooms.is_empty() && rooms.iter().all(|r| r.contains("room2")),
        "{rooms:?}"
    );

    assert_eq!(engine.remove_static_triples(&triples), 1);
    let from = settle(&mut engine, &results, 10);
    assert!(rooms_since(&results, from).is_empty());
}
