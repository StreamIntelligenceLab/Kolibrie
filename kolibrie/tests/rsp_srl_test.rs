/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL 1.2 RL rule sets in the RSP engine: across windows with `WINDOW` blocks, reasoned
//! incrementally when they are triple patterns only and from scratch otherwise, and over each
//! window's content without them

use kolibrie::rsp_engine::{
    CrossWindowReasoningMode, OperationMode, QueryExecutionMode, RSPBuilder, RSPEngine,
    ResultConsumer, SimpleR2R, WindowReasoningMode,
};
use n3::srl::Stratification;
use shared::triple::Triple;
use std::sync::{Arc, Mutex};

type Row = Vec<(String, String)>;
type Built = Result<(RSPEngine<Triple, Row>, Arc<Mutex<Vec<Row>>>), String>;

/// Trains used by a journey in `:used`, and readings of trains in the longer `:reads`
const STALE_QUERY: &str = r#"REGISTER RSTREAM <http://out/stream> AS
SELECT *
FROM NAMED WINDOW :used ON :stream1 [RANGE 10 STEP 10]
FROM NAMED WINDOW :reads ON :stream2 [RANGE 20 STEP 10]
WHERE {
    WINDOW :used { ?t <http://test/stale> ?flag . }
}"#;

/// A train in use with no reading in `:reads` is stale
const STALE: &str = r#"
RULE { WINDOW :used { ?t <http://test/stale> <http://test/yes> } } WHERE {
  WINDOW :used { ?t <http://test/used> ?j }
  NOT { WINDOW :reads { ?t <http://test/read> ?r } } }"#;

fn build_with(
    query: &str,
    srl: &str,
    configure: impl FnOnce(RSPBuilder<'_, Triple, Row>) -> RSPBuilder<'_, Triple, Row>,
) -> Built {
    let results = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&results);
    let builder = RSPBuilder::new()
        .add_rsp_ql_query(query)
        .add_srl_rules(srl)
        .add_consumer(ResultConsumer {
            function: Arc::new(move |row: Row| sink.lock().unwrap().push(row)),
        })
        .add_r2r(Box::new(SimpleR2R::with_execution_mode(
            QueryExecutionMode::Volcano,
        )))
        .set_operation_mode(OperationMode::SingleThread);
    Ok((configure(builder).build()?, results))
}

fn build(query: &str, srl: &str, mode: Option<CrossWindowReasoningMode>) -> Built {
    build_with(query, srl, |builder| match mode {
        Some(mode) => builder.set_cross_window_reasoning_mode(mode),
        None => builder,
    })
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

fn read(engine: &mut RSPEngine<Triple, Row>, stream: &str, train: &str, ts: usize) {
    let data = format!("<http://test/{train}> <http://test/read> <http://test/r> .");
    push(engine, stream, &data, ts);
}

/// The local names `variable` takes in the rows reported up to `close`, sorted and distinct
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
        .map(|(_, value)| {
            let value = value
                .split('"')
                .nth(1)
                .map_or(value.clone(), str::to_string);
            value.rsplit('/').next().unwrap_or_default().to_string()
        })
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
    read(&mut engine, "stream2", "t1", 2);
    let first = report(&mut engine, &results, "t", 10);
    for train in ["t1", "t2", "t3"] {
        used(&mut engine, train, 11);
    }
    read(&mut engine, "stream2", "t2", 12);
    let second = report(&mut engine, &results, "t", 20);
    used(&mut engine, "t1", 21);
    used(&mut engine, "t2", 21);
    let third = report(&mut engine, &results, "t", 30);
    vec![first, second, third]
}

fn names(names: &[&[&str]]) -> Vec<Vec<String>> {
    names
        .iter()
        .map(|report| report.iter().map(|name| name.to_string()).collect())
        .collect()
}

/// Negation across windows is derived from scratch on every report, as the N3 rule doing the
/// same is
#[test]
fn negation_over_another_window_is_derived_on_every_report() {
    let expected = names(&[&["t2"], &["t3"], &["t1"]]);
    assert_eq!(stale_reports(STALE, None), expected);
    assert_eq!(
        stale_reports(STALE, Some(CrossWindowReasoningMode::Naive)),
        expected
    );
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
RULE { WINDOW :used { <http://test/all> <http://test/totalDelay> ?total } } WHERE {
  WINDOW :used { ?t <http://test/used> ?j }
  GROUP { WINDOW :reads { ?x <http://test/delay> ?d } } [ ?total := SUM(?d) ] }"#;
    let (mut engine, results) = build(query, rules, None).expect("builds");
    let delay = |engine: &mut RSPEngine<Triple, Row>, train: &str, minutes: u32, ts: usize| {
        let data = format!(
            "<http://test/{train}> <http://test/delay> \"{minutes}\"^^<http://www.w3.org/2001/XMLSchema#integer> ."
        );
        push(engine, "stream2", &data, ts);
    };
    used(&mut engine, "t1", 1);
    delay(&mut engine, "t1", 5, 2);
    delay(&mut engine, "t2", 7, 3);
    assert_eq!(report(&mut engine, &results, "total", 10), ["12"]);
    used(&mut engine, "t1", 11);
    delay(&mut engine, "t3", 3, 12);
    assert_eq!(report(&mut engine, &results, "total", 20), ["15"]);
    used(&mut engine, "t1", 21);
    assert_eq!(report(&mut engine, &results, "total", 30), ["3"]);
}

/// Rule sets of triple patterns only take incremental, expiration-time reasoning
#[test]
fn triple_patterns_are_reasoned_incrementally() {
    let rules = r#"
RULE { WINDOW :used { ?t <http://test/stale> <http://test/yes> } } WHERE {
  WINDOW :used { ?t <http://test/used> ?j }
  WINDOW :reads { ?t <http://test/read> ?r } }"#;
    let (mut engine, results) = build(
        STALE_QUERY,
        rules,
        Some(CrossWindowReasoningMode::Incremental),
    )
    .expect("triple patterns are reasoned incrementally");
    used(&mut engine, "t1", 1);
    used(&mut engine, "t2", 1);
    read(&mut engine, "stream2", "t1", 2);
    assert_eq!(report(&mut engine, &results, "t", 10), ["t1"]);
    used(&mut engine, "t2", 11);
    assert_eq!(report(&mut engine, &results, "t", 20), Vec::<String>::new());
}

/// Each construct expiration-time reasoning cannot maintain is detected, so asking for
/// incremental reasoning is a build error naming it
#[test]
fn incremental_mode_refuses_what_it_cannot_maintain() {
    let window = "WINDOW :used { ?t <http://test/used> ?j }";
    let stale = "WINDOW :used { ?t <http://test/stale> <http://test/yes> }";
    let cases = [
        (
            format!("RULE {{ {stale} }} WHERE {{ {window} FILTER(?j != <http://test/x>) }}"),
            "FILTER",
        ),
        (
            format!(
                "RULE {{ {stale} }} WHERE {{ {window} NOT {{ WINDOW :reads {{ ?t <http://test/read> ?r }} }} }}"
            ),
            "negation, NOT",
        ),
        (
            format!(
                "RULE {{ WINDOW :used {{ ?t <http://test/count> ?n }} }} WHERE {{ {window} \
                 GROUP BY ?t {{ WINDOW :reads {{ ?t <http://test/read> ?r }} }} [ ?n := COUNT(*) ] }}"
            ),
            "aggregation, GROUP",
        ),
        (
            format!(
                "RULE {{ WINDOW :used {{ ?t <http://test/name> ?k }} }} WHERE {{ {window} SET(?k := STR(?t)) }}"
            ),
            "assignment, SET",
        ),
        (
            format!("RULE {{ WINDOW :used {{ ?t <http://test/note> [] }} }} WHERE {{ {window} }}"),
            "a blank node in a rule head",
        ),
        (
            format!("RULE {{ {stale} }} WHERE GROUND {{ {window} }}"),
            "WHERE GROUND",
        ),
        (
            format!("DATA {{ <http://test/a> <http://test/b> <http://test/c> }} RULE {{ {stale} }} WHERE {{ {window} }}"),
            "a DATA block",
        ),
    ];
    for (rules, reason) in cases {
        let error = build(
            STALE_QUERY,
            &rules,
            Some(CrossWindowReasoningMode::Incremental),
        )
        .expect_err(&rules);
        assert!(
            error.contains(reason) && error.contains("Naive"),
            "{rules}: {error}"
        );
        build(STALE_QUERY, &rules, None)
            .unwrap_or_else(|error| panic!("left to the engine, {rules} runs: {error}"));
    }
}

/// A rule set that does not stratify is refused when the engine is built, not on every report
#[test]
fn a_cross_window_rule_set_that_does_not_stratify_is_refused() {
    let rules = r#"
RULE { WINDOW :used { ?t <http://test/stale> <http://test/yes> } } WHERE {
  WINDOW :used { ?t <http://test/used> ?j NOT { ?t <http://test/stale> ?x } } }"#;
    let error = build(STALE_QUERY, rules, None).expect_err("the negation reads its own conclusion");
    assert!(error.contains("not stratifiable"), "{error}");
    // The same predicate in another window is another relation, so the rule set stratifies
    let other_window = rules.replace(
        "NOT { ?t <http://test/stale> ?x }",
        "NOT { WINDOW :reads { ?t <http://test/stale> ?x } }",
    );
    build(STALE_QUERY, &other_window, None).expect("the negation reads another window");
}

/// A window name the query does not have is an error, not a silent read of the static data
#[test]
fn a_window_the_query_lacks_is_an_error() {
    let error = build(
        STALE_QUERY,
        &STALE.replace("WINDOW :reads", "WINDOW :nowhere"),
        None,
    )
    .expect_err("the window names no window of the query");
    assert!(error.contains("names no window"), "{error}");
}

/// A rule set with constructs only reasoning from scratch handles cannot share the engine with
/// other cross-window rules, and cross-window rules cannot share it with rules over each window
#[test]
fn incompatible_rule_combinations_are_refused() {
    let n3 = "{ { ?t <http://test/used> ?j } <urn:kolibrie:window> :used } \
              => { { ?t <http://test/seen> <http://test/yes> } <urn:kolibrie:window> :used } .";
    let error = build_with(STALE_QUERY, STALE, |builder| builder.add_rules(n3))
        .expect_err("negation in SPARQL 1.2 RL rules next to N3 cross-window rules");
    assert!(error.contains("cannot be combined"), "{error}");
    let per_window =
        "{ ?t <http://test/used> ?j } => { ?t <http://test/seen> <http://test/yes> } .";
    let error = build_with(STALE_QUERY, STALE, |builder| builder.add_rules(per_window))
        .expect_err("cross-window rules next to rules over each window");
    assert!(error.contains("cannot be combined"), "{error}");
}

/// Triple-pattern SPARQL 1.2 RL rules join the N3 cross-window rules in incremental reasoning
#[test]
fn triple_patterns_join_n3_cross_window_rules() {
    let n3 = "{ { ?t <http://test/read> ?r } <urn:kolibrie:window> :reads } \
              => { ?t <http://test/checked> <http://test/yes> } .";
    let srl = r#"
RULE { WINDOW :used { ?t <http://test/stale> <http://test/yes> } } WHERE {
  WINDOW :used { ?t <http://test/used> ?j }
  ?t <http://test/checked> <http://test/yes> }"#;
    let (mut engine, results) = build_with(STALE_QUERY, srl, |builder| {
        builder
            .add_rules(n3)
            .set_cross_window_reasoning_mode(CrossWindowReasoningMode::Incremental)
    })
    .expect("both lower to Datalog");
    used(&mut engine, "t1", 1);
    used(&mut engine, "t2", 1);
    read(&mut engine, "stream2", "t2", 2);
    assert_eq!(report(&mut engine, &results, "t", 10), ["t2"]);
}

/// The query over one window, of trains in use and their readings
const ONE_WINDOW: &str = r#"REGISTER RSTREAM <http://out/stream> AS
SELECT *
FROM NAMED WINDOW :used ON :stream1 [RANGE 10 STEP 10]
WHERE {
    WINDOW :used { ?t <http://test/stale> ?flag . }
}"#;

/// A rule set without `WINDOW` blocks runs on each window's content
#[test]
fn rules_without_windows_run_on_each_window() {
    let rules = r#"
RULE { ?t <http://test/stale> <http://test/yes> } WHERE {
  ?t <http://test/used> ?j NOT { ?t <http://test/read> ?r } }"#;
    let (mut engine, results) = build(ONE_WINDOW, rules, None).expect("builds");
    used(&mut engine, "t1", 1);
    used(&mut engine, "t2", 1);
    read(&mut engine, "stream1", "t1", 2);
    assert_eq!(report(&mut engine, &results, "t", 10), ["t2"]);
    used(&mut engine, "t1", 11);
    assert_eq!(report(&mut engine, &results, "t", 20), ["t1"]);
}

/// Chain stratification, chosen on the builder, accepts a rule set over each window that the
/// specification's stratification rejects
#[test]
fn chain_stratification_is_chosen_on_the_builder() {
    let rules = r#"
RULE { ?t ?p ?o } WHERE { ?t <http://test/copyOf> ?u . ?u ?p ?o }
RULE { ?t <http://test/stale> <http://test/yes> } WHERE {
  ?t <http://test/used> ?j NOT { ?t <http://test/read> ?r } }"#;
    let error = build(ONE_WINDOW, rules, None).expect_err("the specification rejects it");
    assert!(error.contains("not stratifiable"), "{error}");
    let (mut engine, results) = build_with(ONE_WINDOW, rules, |builder| {
        builder.set_srl_stratification(Stratification::Chains)
    })
    .expect("chain stratification accepts it");
    used(&mut engine, "t1", 1);
    used(&mut engine, "t2", 1);
    used(&mut engine, "t3", 1);
    read(&mut engine, "stream1", "t1", 2);
    push(
        &mut engine,
        "stream1",
        "<http://test/t2> <http://test/copyOf> <http://test/t1> .",
        3,
    );
    // t2 copies t1's reading before the negation runs, so only t3, never read, is stale
    assert_eq!(report(&mut engine, &results, "t", 10), ["t3"]);
}

/// With proofs on, every window firing of a rule set over each window leaves a proof naming the
/// window and the report time, and resting on the window's content
#[test]
fn rules_over_each_window_leave_a_proof_per_firing() {
    let rules = r#"
RULE { ?t <http://test/stale> <http://test/yes> } WHERE {
  ?t <http://test/used> ?j NOT { ?t <http://test/read> ?r } }"#;
    let (mut engine, results) =
        build_with(ONE_WINDOW, rules, |b| b.enable_srl_proofs()).expect("builds");
    used(&mut engine, "t2", 1);
    assert_eq!(report(&mut engine, &results, "t", 10), ["t2"]);
    let proofs = engine.srl_proofs();
    let proof = proofs
        .iter()
        .find(|p| p.proof.contains("pe:rule 1"))
        .unwrap_or_else(|| panic!("a proof of the firing: {proofs:?}"));
    assert!(
        proof.window.as_deref().is_some_and(|w| w.ends_with("used")),
        "{proof:?}"
    );
    assert!(
        proof.proof.contains("pe:fact \"the window's content\""),
        "{}",
        proof.proof
    );
    assert!(proof.proof.contains("srlp:negation"), "{}", proof.proof);
    assert!(
        engine.srl_proofs().is_empty(),
        "taking proofs empties the log"
    );
}

/// Rules across windows leave one proof per report; asking for proofs keeps even triple
/// patterns with the SPARQL 1.2 RL engine, so incremental reasoning is refused
#[test]
fn rules_across_windows_leave_a_proof_per_report() {
    let rules = r#"
RULE { WINDOW :used { ?t <http://test/stale> <http://test/yes> } } WHERE {
  WINDOW :used { ?t <http://test/used> ?j }
  WINDOW :reads { ?t <http://test/read> ?r } }"#;
    let (mut engine, results) =
        build_with(STALE_QUERY, rules, |b| b.enable_srl_proofs()).expect("builds");
    used(&mut engine, "t1", 1);
    read(&mut engine, "stream2", "t1", 2);
    assert_eq!(report(&mut engine, &results, "t", 10), ["t1"]);
    let proofs = engine.srl_proofs();
    let proof = proofs
        .iter()
        .find(|p| p.proof.contains("pe:rule 1"))
        .unwrap_or_else(|| panic!("a proof of the report: {proofs:?}"));
    assert_eq!(proof.window, None);
    n3::parse_document(&proof.proof, None)
        .unwrap_or_else(|error| panic!("a proof is N3: {error}\n{}", proof.proof));
    assert!(
        proof.proof.contains(
            "{ <http://test/t1> <http://test/read> <http://test/r> } <urn:kolibrie:window> <"
        ),
        "each triple is written in its window: {}",
        proof.proof
    );
    assert!(
        proof
            .proof
            .contains("pe:fact \"the windows and static data\""),
        "{}",
        proof.proof
    );
    let refused = build_with(STALE_QUERY, rules, |b| {
        b.enable_srl_proofs()
            .set_cross_window_reasoning_mode(CrossWindowReasoningMode::Incremental)
    })
    .err()
    .expect("incremental reasoning writes no proofs");
    assert!(refused.contains("proofs"), "{refused}");
}

/// Proofs are written by deriving from scratch, so delete and rederive refuses them, across
/// windows and over each window alike
#[test]
fn delete_and_rederive_refuses_proofs() {
    let across = r#"
RULE { WINDOW :used { ?t <http://test/stale> <http://test/yes> } } WHERE {
  WINDOW :used { ?t <http://test/used> ?j }
  WINDOW :reads { ?t <http://test/read> ?r } }"#;
    let refused = build_with(STALE_QUERY, across, |b| {
        b.enable_srl_proofs()
            .set_cross_window_reasoning_mode(CrossWindowReasoningMode::Dred)
    })
    .err()
    .expect("delete and rederive writes no proofs across windows");
    assert!(refused.contains("proofs"), "{refused}");
    let over_each =
        "RULE { ?t <http://test/stale> <http://test/yes> } WHERE { ?t <http://test/used> ?j }";
    let refused = build_with(STALE_QUERY, over_each, |b| {
        b.enable_srl_proofs()
            .set_window_reasoning_mode(WindowReasoningMode::Dred)
    })
    .err()
    .expect("delete and rederive writes no proofs over each window");
    assert!(refused.contains("proofs"), "{refused}");
}

/// A window no item reached still reports when time passes, so a negation over it holds rather
/// than the report waiting for that window
#[test]
fn negation_over_a_silent_window_holds() {
    let (mut engine, results) = build(STALE_QUERY, STALE, None).expect("builds");
    used(&mut engine, "t1", 1);
    assert_eq!(report(&mut engine, &results, "t", 10), ["t1"]);
}
