/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Reclaiming stream terms with `RSPBuilder::reclaim_stream_terms`, checked against an engine that
//! keeps every term

use kolibrie::rsp_engine::{
    OperationMode, QueryExecutionMode, RSPBuilder, RSPEngine, ResultConsumer, SimpleR2R,
    WindowReasoningMode,
};
use shared::quoted_triple_store::QUOTED_TRIPLE_ID_BIT;
use shared::term_encoder::SharedTerms;
use shared::triple::Triple;
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Row = Vec<(String, String)>;

struct Run {
    engine: RSPEngine<Triple, Row>,
    rows: Arc<Mutex<Vec<Row>>>,
    terms: SharedTerms,
}

fn run(query: &str, rules: &str, mode: OperationMode, reclaim: bool, delay: Duration) -> Run {
    run_with(query, rules, mode, reclaim, delay, |_| {})
}

fn run_with(
    query: &str,
    rules: &str,
    mode: OperationMode,
    reclaim: bool,
    delay: Duration,
    prepare: impl FnOnce(&SharedTerms),
) -> Run {
    let rows = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&rows);
    let r2r = SimpleR2R::with_execution_mode(QueryExecutionMode::Volcano);
    let terms = r2r.item.terms();
    prepare(&terms);
    let mut builder = RSPBuilder::new()
        .add_rsp_ql_query(query)
        .add_rules(rules)
        .add_consumer(ResultConsumer {
            function: Arc::new(move |row: Row| {
                std::thread::sleep(delay);
                sink.lock().unwrap().push(row);
            }),
        })
        .add_r2r(Box::new(r2r))
        .set_operation_mode(mode);
    if reclaim {
        builder = builder.reclaim_stream_terms();
    }
    Run {
        engine: builder.build().expect("builds"),
        rows,
        terms,
    }
}

impl Run {
    fn push(&mut self, ntriples: &str, ts: usize) {
        self.push_to("stream1", ntriples, ts);
    }

    fn push_to(&mut self, stream: &str, ntriples: &str, ts: usize) {
        for triple in self.engine.parse_data(ntriples) {
            self.engine.add_to_stream(stream, triple, ts);
        }
    }

    fn values_of(&self, variable: &str) -> Vec<String> {
        let mut values: Vec<String> = self
            .sorted_rows()
            .iter()
            .flat_map(|row| {
                row.iter()
                    .filter(|(k, _)| k == variable)
                    .map(|(_, v)| v.clone())
            })
            .collect();
        values.sort();
        values.dedup();
        values
    }

    fn term_count(&self) -> usize {
        self.terms.read().id_to_string.len()
    }

    fn sorted_rows(&self) -> Vec<Row> {
        let mut rows = self.rows.lock().unwrap().clone();
        for row in &mut rows {
            row.sort();
        }
        rows.sort();
        rows
    }
}

const READINGS: &str = r#"
    REGISTER RSTREAM <http://out/stream> AS
    SELECT ?event ?value
    FROM NAMED WINDOW :w ON :stream1 [RANGE 4 STEP 2]
    WHERE { WINDOW :w { ?event <http://test/value> ?value . } }
"#;

const ALERTS: &str = r#"
    REGISTER RSTREAM <http://out/stream> AS
    SELECT ?event ?level
    FROM NAMED WINDOW :w ON :stream1 [RANGE 4 STEP 2]
    WHERE {
        WINDOW :w { ?event <http://test/alert> <http://test/yes> . ?event <http://test/level> ?level . }
    }
"#;

const ALERT_RULE: &str =
    "{ ?event <http://test/level> <http://test/High> } => { ?event <http://test/alert> <http://test/yes> } .";

fn reading(i: usize) -> String {
    format!("<http://test/event{i}> <http://test/value> \"{i}\" .\n")
}

fn level(i: usize) -> String {
    let level = if i % 3 == 0 { "High" } else { "Low" };
    format!("<http://test/event{i}> <http://test/level> <http://test/{level}> .\n")
}

#[test]
fn a_bounded_window_keeps_the_dictionary_bounded() {
    let events = 20_000;
    let mut kept = run(
        READINGS,
        "",
        OperationMode::SingleThread,
        false,
        Duration::ZERO,
    );
    let mut reclaimed = run(
        READINGS,
        "",
        OperationMode::SingleThread,
        true,
        Duration::ZERO,
    );
    for i in 0..events {
        kept.push(&reading(i), i / 2);
        reclaimed.push(&reading(i), i / 2);
    }
    assert!(
        kept.term_count() >= 2 * events,
        "without reclamation every term stays"
    );
    assert!(
        reclaimed.term_count() < 200,
        "{} terms kept for a window of a few events",
        reclaimed.term_count()
    );
}

/// Leaves room for only `ids` more terms before the id space runs out
fn leave_room_for(ids: u32) -> impl FnOnce(&SharedTerms) {
    move |terms: &SharedTerms| terms.write().next_id = QUOTED_TRIPLE_ID_BIT - ids
}

#[test]
fn a_stream_of_far_more_unique_terms_than_ids_runs_through_a_small_id_space() {
    let room = 10_000;
    let events = 100_000;
    let mut exhausted = run_with(
        READINGS,
        "",
        OperationMode::SingleThread,
        false,
        Duration::ZERO,
        leave_room_for(room),
    );
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        for i in 0..events {
            exhausted.push(&reading(i), i / 10);
        }
    }));
    std::panic::set_hook(hook);
    let payload = outcome.expect_err("without reclamation the id space runs out");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_default();
    assert!(message.contains("ID space exhausted"), "{message}");

    let mut kept = run(
        READINGS,
        "",
        OperationMode::SingleThread,
        false,
        Duration::ZERO,
    );
    let mut reclaimed = run_with(
        READINGS,
        "",
        OperationMode::SingleThread,
        true,
        Duration::ZERO,
        leave_room_for(room),
    );
    for i in 0..events {
        kept.push(&reading(i), i / 10);
        reclaimed.push(&reading(i), i / 10);
    }
    assert!(
        kept.term_count() >= 2 * events,
        "twenty times more terms than ids"
    );
    assert!(!kept.rows.lock().unwrap().is_empty());
    assert_eq!(reclaimed.sorted_rows(), kept.sorted_rows());
}

#[test]
fn results_match_an_engine_that_keeps_every_term_after_every_step() {
    let mut kept = run(
        ALERTS,
        ALERT_RULE,
        OperationMode::SingleThread,
        false,
        Duration::ZERO,
    );
    let mut reclaimed = run(
        ALERTS,
        ALERT_RULE,
        OperationMode::SingleThread,
        true,
        Duration::ZERO,
    );
    for i in 0..3_000 {
        kept.push(&level(i), i / 2);
        reclaimed.push(&level(i), i / 2);
        assert_eq!(
            reclaimed.sorted_rows(),
            kept.sorted_rows(),
            "after event {i}"
        );
    }
    assert!(!kept.rows.lock().unwrap().is_empty());
    assert!(reclaimed.term_count() < 200);
}

#[test]
fn a_stream_term_later_added_to_static_data_is_kept() {
    let query = r#"
        REGISTER RSTREAM <http://out/stream> AS
        SELECT ?sensor ?room
        FROM NAMED WINDOW :w ON :stream1 [RANGE 4 STEP 2]
        WHERE {
            WINDOW :w { ?sensor a <http://test/Sensor> . }
            ?sensor <http://test/locatedIn> ?room .
        }
    "#;
    let mut run = run(query, "", OperationMode::SingleThread, true, Duration::ZERO);
    run.push("<http://test/room42> a <http://test/Room> .", 0);
    run.engine
        .add_static_ntriples("<http://test/s1> <http://test/locatedIn> <http://test/room42> .");
    let moved = run
        .engine
        .parse_data("<http://test/s2> <http://test/locatedIn> <http://test/room43> .");
    run.engine.add_static_triples(&moved);

    for ts in 1..1_000 {
        run.push(
            &format!("<http://test/noise{ts}> a <http://test/Noise> ."),
            ts,
        );
    }
    run.push(
        "<http://test/s1> a <http://test/Sensor> .\n<http://test/s2> a <http://test/Sensor> .",
        1_000,
    );
    run.engine.advance_time(1_010);

    let mut rooms: Vec<String> = run
        .sorted_rows()
        .iter()
        .flat_map(|row| {
            row.iter()
                .filter(|(k, _)| k == "room")
                .map(|(_, v)| v.clone())
        })
        .collect();
    rooms.dedup();
    assert_eq!(rooms, ["http://test/room42", "http://test/room43"]);
}

#[test]
fn a_quoted_triple_on_the_stream_still_decodes_after_many_sweeps() {
    let query = r#"
        REGISTER RSTREAM <http://out/stream> AS
        SELECT ?claim ?certainty
        FROM NAMED WINDOW :w ON :stream1 [RANGE 4 STEP 2]
        WHERE { WINDOW :w { ?claim <http://test/certainty> ?certainty . } }
    "#;
    let claim = "<< <http://test/a> <http://test/knows> <http://test/b> >> \
                 <http://test/certainty> \"0.9\" .";
    let mut kept = run(
        query,
        "",
        OperationMode::SingleThread,
        false,
        Duration::ZERO,
    );
    let mut reclaimed = run(query, "", OperationMode::SingleThread, true, Duration::ZERO);
    for ts in 0..500 {
        let data = if ts % 100 == 0 {
            claim.to_string()
        } else {
            reading(ts)
        };
        kept.push(&data, ts);
        reclaimed.push(&data, ts);
    }
    assert!(!kept.rows.lock().unwrap().is_empty());
    assert_eq!(reclaimed.sorted_rows(), kept.sorted_rows());
}

#[test]
fn a_lagging_window_thread_still_decodes_every_term() {
    let mut kept = run(
        READINGS,
        "",
        OperationMode::MultiThread,
        false,
        Duration::ZERO,
    );
    let mut reclaimed = run(
        READINGS,
        "",
        OperationMode::MultiThread,
        true,
        Duration::from_micros(200),
    );
    for i in 0..4_000 {
        kept.push(&reading(i), i / 2);
        reclaimed.push(&reading(i), i / 2);
    }
    kept.engine.stop();
    reclaimed.engine.stop();
    let rows = reclaimed.sorted_rows();
    assert!(!rows.is_empty());
    assert_eq!(rows, kept.sorted_rows());
    assert!(reclaimed.term_count() < kept.term_count());
}

#[test]
fn reclaiming_terms_is_refused_with_cross_window_rules() {
    let query = r#"
        REGISTER RSTREAM <http://out/stream> AS
        SELECT ?s
        FROM NAMED WINDOW :w ON :stream1 [RANGE 4 STEP 2]
        WHERE { WINDOW :w { ?s a <http://test/Alert> . } }
    "#;
    let error = RSPBuilder::<Triple, Row>::new()
        .add_rsp_ql_query(query)
        .add_cross_window_rules(
            "{ { ?s <http://test/level> <http://test/High> } <urn:kolibrie:window> :w } \
             => { { ?s a <http://test/Alert> } <urn:kolibrie:window> :w }",
        )
        .add_r2r(Box::new(SimpleR2R::new()))
        .set_operation_mode(OperationMode::SingleThread)
        .reclaim_stream_terms()
        .build()
        .expect_err("refused");
    assert!(error.contains("reclaiming stream terms"), "{error}");
}

const TWO_STREAMS: &str = r#"
    REGISTER RSTREAM <http://out/stream> AS
    SELECT ?tick ?value
    FROM NAMED WINDOW :w1 ON :stream1 [RANGE 4 STEP 2]
    FROM NAMED WINDOW :w2 ON :stream2 [RANGE 4 STEP 2]
    WHERE {
        WINDOW :w1 { ?tick <http://test/tick> ?n . }
        WINDOW :w2 { ?sensor <http://test/value> ?value . }
    }
"#;

fn a_quiet_stream_keeps_its_window_terms(mode: OperationMode) {
    let feed = |run: &mut Run| {
        run.push_to(
            "stream2",
            "<http://test/s1> <http://test/value> \"while-quiet\" .",
            1,
        );
        for ts in 1..400 {
            run.push(
                &format!("<http://test/tick{ts}> <http://test/tick> \"{ts}\" ."),
                ts,
            );
        }
        run.push_to(
            "stream2",
            "<http://test/s2> <http://test/value> \"resumed\" .",
            400,
        );
        run.engine.advance_time(500);
        run.engine.stop();
    };
    let mut kept = run(TWO_STREAMS, "", mode, false, Duration::ZERO);
    let mut reclaimed = run(TWO_STREAMS, "", mode, true, Duration::ZERO);
    feed(&mut kept);
    feed(&mut reclaimed);
    assert_eq!(kept.values_of("value"), ["resumed", "while-quiet"]);
    assert_eq!(reclaimed.values_of("value"), kept.values_of("value"));
}

#[test]
fn a_quiet_stream_keeps_its_window_terms_single_thread() {
    a_quiet_stream_keeps_its_window_terms(OperationMode::SingleThread);
}

#[test]
fn a_quiet_stream_keeps_its_window_terms_multi_thread() {
    a_quiet_stream_keeps_its_window_terms(OperationMode::MultiThread);
}

#[test]
fn a_batch_parsed_before_a_time_jump_keeps_its_terms() {
    let feed = |run: &mut Run| {
        run.push("<http://test/early> <http://test/value> \"early\" .", 0);
        let batch = run.engine.parse_data(
            "<http://test/x> <http://test/value> \"x\" .\n<http://test/y> <http://test/value> \"y\" .",
        );
        for triple in batch {
            run.engine.add_to_stream("stream1", triple, 1_000);
        }
        run.engine.advance_time(1_100);
    };
    let mut kept = run(
        READINGS,
        "",
        OperationMode::SingleThread,
        false,
        Duration::ZERO,
    );
    let mut reclaimed = run(
        READINGS,
        "",
        OperationMode::SingleThread,
        true,
        Duration::ZERO,
    );
    feed(&mut kept);
    feed(&mut reclaimed);
    assert_eq!(kept.values_of("value"), ["early", "x", "y"]);
    assert_eq!(reclaimed.values_of("value"), kept.values_of("value"));
}

fn refusal(builder: RSPBuilder<'_, Triple, Row>) -> String {
    builder
        .add_r2r(Box::new(SimpleR2R::new()))
        .set_operation_mode(OperationMode::SingleThread)
        .reclaim_stream_terms()
        .build()
        .expect_err("refused")
}

#[test]
fn reclaiming_terms_is_refused_with_incremental_window_reasoning() {
    let error = refusal(
        RSPBuilder::new()
            .add_rsp_ql_query(ALERTS)
            .add_rules(ALERT_RULE)
            .set_window_reasoning_mode(WindowReasoningMode::Dred),
    );
    assert!(error.contains("from scratch"), "{error}");
}

#[test]
fn reclaiming_terms_is_refused_with_hybrid_results() {
    let query = r#"
        REGISTER RSTREAM <http://out/stream> AS
        SELECT ?s
        FROM NAMED WINDOW :w ON :stream1 [RANGE 4 STEP 2]
        WHERE { WINDOW :w { ?s <http://test/result> <http://test/yes> . } }
    "#;
    let rule = "RULE :Hybrid PROB(provenance=hybrid, threshold=0.7) :- \
                CONSTRUCT { ?s <http://test/result> <http://test/yes> . } \
                WHERE { ?s <http://test/input> <http://test/yes> . } .";
    let error = refusal(
        RSPBuilder::new()
            .add_rsp_ql_query(query)
            .add_sparql_rules(vec![rule.to_string()]),
    );
    assert!(error.contains("hybrid"), "{error}");
}
