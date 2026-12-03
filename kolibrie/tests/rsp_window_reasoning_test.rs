/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Rules over each window's content, kept across firings by delete and rederive or by
//! expiration time, checked report by report against deriving from scratch

use kolibrie::rsp_engine::{
    OperationMode, QueryExecutionMode, RSPBuilder, RSPEngine, ResultConsumer, SimpleR2R,
    WindowReasoningMode,
};
use shared::triple::Triple;
use std::sync::{Arc, Mutex};

type Row = Vec<(String, String)>;

/// Two sliding windows over one stream, so a window's content overlaps its earlier firings
const QUERY: &str = r#"REGISTER RSTREAM <http://out/stream> AS
SELECT *
FROM NAMED WINDOW :short ON :stream [RANGE 20 STEP 10]
FROM NAMED WINDOW :long ON :stream [RANGE 40 STEP 10]
WHERE {
    WINDOW :short { ?x <http://test/ancestor> ?y . }
    WINDOW :long { ?y <http://test/linked> ?z . }
}"#;

const N3_RULES: &str = r#"{ ?x <http://test/parent> ?y } => { ?x <http://test/ancestor> ?y }
{ ?x <http://test/ancestor> ?y . ?y <http://test/ancestor> ?z } => { ?x <http://test/ancestor> ?z }
{ ?x <http://test/knows> ?y } => { ?x <http://test/linked> ?y }
{ ?x <http://test/linked> ?y } => { ?y <http://test/linked> ?x }"#;

/// Rules with negation and aggregation, which only delete and rederive can keep
const SRL_RULES: &str = r#"PREFIX t: <http://test/>
RULE { ?x t:ancestor ?y } WHERE { ?x t:parent ?y }
RULE { ?x t:ancestor ?z } WHERE { ?x t:ancestor ?y . ?y t:ancestor ?z }
RULE { ?x t:linked ?y } WHERE { ?x t:knows ?y NOT { ?y t:parent ?x } }
RULE { ?x t:linked ?n } WHERE { ?x t:parent ?c GROUP BY ?x { ?x t:parent ?k } [ ?n := COUNT(*) ] }"#;

/// A small xorshift generator, so a seed replays the same stream
struct Steps(u64);

impl Steps {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound as u64) as usize
    }
}

enum Rules {
    N3,
    Srl,
}

fn build(
    rules: &Rules,
    mode: WindowReasoningMode,
    operation_mode: OperationMode,
) -> Result<(RSPEngine<Triple, Row>, Arc<Mutex<Vec<Row>>>), String> {
    let results = Arc::new(Mutex::new(Vec::<Row>::new()));
    let sink = Arc::clone(&results);
    let mut builder = RSPBuilder::new()
        .add_rsp_ql_query(QUERY)
        .add_consumer(ResultConsumer {
            function: Arc::new(move |row: Row| sink.lock().unwrap().push(row)),
        })
        .add_r2r(Box::new(SimpleR2R::with_execution_mode(
            QueryExecutionMode::Volcano,
        )))
        .set_operation_mode(operation_mode)
        .set_window_reasoning_mode(mode);
    builder = match rules {
        Rules::N3 => builder.add_rules(N3_RULES),
        Rules::Srl => builder.add_srl_rules(SRL_RULES),
    };
    builder.build().map(|engine| (engine, results))
}

/// Every report of a random stream, its rows sorted
fn reports(rules: &Rules, mode: WindowReasoningMode, seed: u64) -> Vec<Vec<String>> {
    let (mut engine, results) = build(rules, mode, OperationMode::SingleThread).expect("builds");
    let mut steps = Steps(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut reports = Vec::new();
    for tick in 0..14usize {
        let start = tick * 10 + 1;
        for offset in 0..steps.below(5) {
            let predicate = ["parent", "knows"][steps.below(2)];
            let (a, b) = (steps.below(5), steps.below(5));
            let text = format!("<http://test/n{a}> <http://test/{predicate}> <http://test/n{b}> .");
            for triple in engine.parse_data(&text) {
                engine.add_to_stream("stream", triple, start + offset);
            }
        }
        engine.advance_time(start + 9);
        let mut rows: Vec<String> = results
            .lock()
            .unwrap()
            .drain(..)
            .map(|mut row| {
                row.sort();
                format!("{row:?}")
            })
            .collect();
        rows.sort();
        reports.push(rows);
    }
    engine.stop();
    reports
}

fn assert_matches_from_scratch(rules: Rules, mode: WindowReasoningMode) {
    let mut derived = 0;
    for seed in 1..=12 {
        let expected = reports(&rules, WindowReasoningMode::FromScratch, seed);
        let actual = reports(&rules, mode, seed);
        derived += expected.iter().filter(|rows| !rows.is_empty()).count();
        for (tick, (expected, actual)) in expected.iter().zip(&actual).enumerate() {
            assert_eq!(actual, expected, "{mode:?}, seed {seed}, report {tick}");
        }
    }
    assert!(derived > 20, "the reports derive rows: {derived}");
}

#[test]
fn delete_and_rederive_reports_what_deriving_from_scratch_does() {
    assert_matches_from_scratch(Rules::N3, WindowReasoningMode::Dred);
}

#[test]
fn expiration_time_reports_what_deriving_from_scratch_does() {
    assert_matches_from_scratch(Rules::N3, WindowReasoningMode::ExpirationTime);
}

#[test]
fn delete_and_rederive_keeps_negation_and_aggregation_like_deriving_from_scratch() {
    assert_matches_from_scratch(Rules::Srl, WindowReasoningMode::Dred);
}

#[test]
fn expiration_time_refuses_what_it_cannot_maintain() {
    let error = build(
        &Rules::Srl,
        WindowReasoningMode::ExpirationTime,
        OperationMode::SingleThread,
    )
    .expect_err("refused");
    assert!(error.contains("Dred"), "{error}");
}
