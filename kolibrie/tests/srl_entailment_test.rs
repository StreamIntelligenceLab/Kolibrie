/*
 * Copyright © 2025 Volodymyr Kadzhaia
 * Copyright © 2025 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL under SPARQL 1.2 RL entailment: rule sets materialised into the store, then queried

use kolibrie::prelude::*;

const DATA: &str = "@prefix ex: <http://example.org/> .\n\
                    ex:alice a ex:Student ; ex:age 20 ; ex:supervisor ex:bob .\n\
                    ex:bob a ex:Professor ; ex:age 47 .\n\
                    ex:carol a ex:Student ; ex:age 31 .\n";

const PREFIX: &str = "PREFIX ex: <http://example.org/>\n\
                      PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>\n";

fn loaded() -> KolibrieDB {
    let mut database = KolibrieDB::new();
    database
        .try_parse_turtle(DATA)
        .expect("the data should parse");
    database
}

fn select(database: &mut KolibrieDB, query: &str) -> Vec<Vec<String>> {
    let mut rows = execute(
        &format!("PREFIX ex: <http://example.org/>\n{query}"),
        database,
    )
    .expect("the query should run")
    .into_rows();
    rows.sort();
    rows
}

#[test]
fn a_query_sees_what_rules_and_data_blocks_add() {
    let mut database = loaded();
    let added = database
        .materialize_srl(&format!(
            "{PREFIX}DATA {{ ex:Student rdfs:subClassOf ex:Person . \
             ex:Professor rdfs:subClassOf ex:Person }}\n\
             RULE {{ ?x a ?d }} WHERE {{ ?x a ?c . ?c rdfs:subClassOf ?d }}"
        ))
        .expect("the rule set should run");
    assert_eq!(added, 5, "two DATA triples and three derived types");
    assert_eq!(
        select(&mut database, "SELECT ?x WHERE { ?x a ex:Person }").len(),
        3
    );
}

#[test]
fn negation_and_aggregation_are_stratified() {
    let mut database = loaded();
    database
        .materialize_srl(&format!(
            "{PREFIX}RULE {{ ?x a ex:Unsupervised }} WHERE {{ ?x a ex:Student \
             NOT {{ ?x ex:supervisor ?s }} }}\n\
             RULE {{ ex:dept ex:unsupervised ?n }} WHERE {{ GROUP {{ ?x a ex:Unsupervised }} \
             [ ?n := COUNT(*) ] }}"
        ))
        .expect("the rule set should run");
    assert_eq!(
        select(&mut database, "SELECT ?x WHERE { ?x a ex:Unsupervised }"),
        vec![vec!["http://example.org/carol".to_string()]]
    );
    assert_eq!(
        select(
            &mut database,
            "SELECT ?n WHERE { ex:dept ex:unsupervised ?n }"
        ),
        vec![vec![
            "\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>".to_string()
        ]]
    );
}

#[test]
fn a_rule_set_with_no_outcome_leaves_the_store_unchanged() {
    let mut database = loaded();
    let before = select(&mut database, "SELECT ?s ?p ?o WHERE { ?s ?p ?o }");
    let result = database.materialize_srl(&format!(
        "{PREFIX}RULE {{ ?s ex:p \"ABC\" }} WHERE {{ ?s ex:age ?a NOT {{ ?s ex:p \"ABC\" }} }}"
    ));
    assert!(
        matches!(result, Err(N3Error::Unstratifiable(_))),
        "{result:?}"
    );
    assert_eq!(
        select(&mut database, "SELECT ?s ?p ?o WHERE { ?s ?p ?o }"),
        before
    );
}

#[test]
fn inferred_triple_terms_are_stored_as_triple_terms() {
    let mut database = loaded();
    database
        .materialize_srl(&format!(
            "{PREFIX}RULE {{ ?x ex:claims <<( ?x ex:age ?a )>> }} WHERE {{ ?x ex:age ?a \
             FILTER(?a > 40) }}"
        ))
        .expect("the rule set should run");
    assert_eq!(
        select(&mut database, "SELECT ?x WHERE { ?x ex:claims ?t }"),
        vec![vec!["http://example.org/bob".to_string()]]
    );
}

#[test]
fn rules_match_stored_triple_terms() {
    let mut database = loaded();
    database
        .try_parse_turtle(
            "@prefix ex: <http://example.org/> .\n\
             ex:carol ex:claims <<( ex:carol ex:age 31 )>> .\n",
        )
        .expect("the data should parse");
    database
        .materialize_srl(&format!(
            "{PREFIX}RULE {{ ?x ex:claimedAge ?a }} WHERE {{ ?x ex:claims <<( ?x ex:age ?a )>> }}"
        ))
        .expect("the rule set should run");
    assert_eq!(
        select(&mut database, "SELECT ?x WHERE { ?x ex:claimedAge ?a }"),
        vec![vec!["http://example.org/carol".to_string()]]
    );
    assert_eq!(
        select(&mut database, "SELECT ?x WHERE { ?x ex:claims ?t }"),
        vec![vec!["http://example.org/carol".to_string()]],
        "the stored triple term is still there"
    );
}

/// The data of [`DATA`] in the named graph `ex:g1`, a different student in `ex:g2`, and one
/// default-graph triple
const TRIG: &str = "@prefix ex: <http://example.org/> .\n\
                    ex:dave a ex:Student .\n\
                    ex:g1 { ex:alice a ex:Student ; ex:age 20 ; ex:supervisor ex:bob .\n\
                            ex:bob a ex:Professor ; ex:age 47 .\n\
                            ex:carol a ex:Student ; ex:age 31 ;\n\
                                     ex:claims <<( ex:carol ex:age 31 )>> . }\n\
                    ex:g2 { ex:erin a ex:Student . }\n";

const SUBCLASS_RULES: &str = "DATA { ex:Student rdfs:subClassOf ex:Person . \
                              ex:Professor rdfs:subClassOf ex:Person }\n\
                              RULE { ?x a ?d } WHERE { ?x a ?c . ?c rdfs:subClassOf ?d }";

fn graphs() -> KolibrieDB {
    let mut database = KolibrieDB::new();
    database
        .try_parse_trig(TRIG)
        .expect("the data should parse");
    database
}

/// Runs `set` reading the graphs `read` and adding to `write`, `None` being the default graph
fn run_in(
    database: &mut KolibrieDB,
    set: &n3::srl::RuleSet,
    read: &[Option<&str>],
    write: Option<&str>,
) -> Result<usize, N3Error> {
    let scope = database.reasoning_scope(read, Some(write))?;
    database.materialize_srl_rules_in(set, n3::srl::Stratification::Spec, &scope)
}

fn rules(text: &str) -> n3::srl::RuleSet {
    n3::srl::parse_ruleset(&format!("{PREFIX}{text}"), None).expect("the rules should parse")
}

/// Every quad, its graph first, the default graph spelled `default`
fn quads(database: &mut KolibrieDB) -> Vec<Vec<String>> {
    let mut rows = select(
        database,
        "SELECT ?g ?s ?p ?o WHERE { GRAPH ?g { ?s ?p ?o } }",
    );
    for row in select(database, "SELECT ?s ?p ?o WHERE { ?s ?p ?o }") {
        rows.push([vec!["default".to_string()], row].concat());
    }
    rows.sort();
    rows
}

#[test]
fn rules_on_a_named_graph_read_and_extend_only_that_graph() {
    let mut database = graphs();
    let before = quads(&mut database);
    let added = run_in(
        &mut database,
        &rules(SUBCLASS_RULES),
        &[Some("http://example.org/g1")],
        Some("http://example.org/g1"),
    )
    .expect("the rule set should run");
    assert_eq!(added, 5, "two DATA triples and three derived types");

    assert_eq!(
        select(
            &mut database,
            "SELECT ?x WHERE { GRAPH ex:g1 { ?x a ex:Person } }"
        ),
        vec![
            vec!["http://example.org/alice".to_string()],
            vec!["http://example.org/bob".to_string()],
            vec!["http://example.org/carol".to_string()],
        ]
    );
    let after = quads(&mut database);
    let new: Vec<_> = after.iter().filter(|row| !before.contains(row)).collect();
    assert_eq!(new.len(), 5);
    assert!(
        new.iter().all(|row| row[0] == "http://example.org/g1"),
        "everything inferred is in ex:g1: {new:?}"
    );
    assert!(before.iter().all(|row| after.contains(row)));
}

#[test]
fn rules_on_a_named_graph_match_its_triple_terms() {
    let mut database = graphs();
    run_in(
        &mut database,
        &rules("RULE { ?x ex:claimedAge ?a } WHERE { ?x ex:claims <<( ?x ex:age ?a )>> }"),
        &[Some("<http://example.org/g1>")],
        Some("<http://example.org/g1>"),
    )
    .expect("the rule set should run");
    assert_eq!(
        select(
            &mut database,
            "SELECT ?x WHERE { GRAPH ex:g1 { ?x ex:claimedAge ?a } }"
        ),
        vec![vec!["http://example.org/carol".to_string()]]
    );
    assert_eq!(
        select(
            &mut database,
            "SELECT ?t WHERE { GRAPH ex:g1 { ex:carol ex:claims ?t } }"
        )
        .len(),
        1,
        "the stored triple term is put back as it was"
    );
}

#[test]
fn a_failing_rule_set_leaves_the_named_graph_unchanged() {
    let mut database = graphs();
    let before = quads(&mut database);
    let result = run_in(
        &mut database,
        &rules("RULE { ?s ex:p \"ABC\" } WHERE { ?s ex:age ?a NOT { ?s ex:p \"ABC\" } }"),
        &[Some("http://example.org/g1")],
        Some("http://example.org/g1"),
    );
    assert!(
        matches!(result, Err(N3Error::Unstratifiable(_))),
        "{result:?}"
    );
    assert_eq!(quads(&mut database), before);
}

#[test]
fn a_graph_the_store_does_not_have_reads_as_empty() {
    let mut database = graphs();
    let before = quads(&mut database);
    let added = run_in(
        &mut database,
        &rules(SUBCLASS_RULES),
        &[Some("http://example.org/nowhere")],
        Some("http://example.org/inferred"),
    )
    .expect("the rule set should run");
    assert_eq!(added, 2, "only the DATA triples");
    let after = quads(&mut database);
    assert!(before.iter().all(|row| after.contains(row)));
    assert!(after
        .iter()
        .filter(|row| !before.contains(row))
        .all(|row| row[0] == "http://example.org/inferred"));
}

#[test]
fn rules_read_several_graphs_into_another() {
    let mut database = graphs();
    let before = quads(&mut database);
    let added = run_in(
        &mut database,
        &rules(SUBCLASS_RULES),
        &[Some("http://example.org/g1"), Some("http://example.org/g2")],
        Some("http://example.org/inferred"),
    )
    .expect("the rule set should run");
    assert_eq!(
        added, 6,
        "two DATA triples and the types of alice, bob, carol and erin"
    );
    assert_eq!(
        select(
            &mut database,
            "SELECT ?x WHERE { GRAPH ex:inferred { ?x a ex:Person } }"
        ),
        ["alice", "bob", "carol", "erin"]
            .iter()
            .map(|name| vec![format!("http://example.org/{name}")])
            .collect::<Vec<_>>()
    );
    let after = quads(&mut database);
    assert!(
        before.iter().all(|row| after.contains(row)),
        "nothing read changes"
    );
    assert!(after
        .iter()
        .filter(|row| !before.contains(row))
        .all(|row| row[0] == "http://example.org/inferred"));
}

#[test]
fn rules_reading_their_output_graph_see_the_other_graphs_too() {
    let mut database = graphs();
    let added = run_in(
        &mut database,
        &rules("RULE { ?x a ex:Person } WHERE { ?x a ex:Student }"),
        &[Some("http://example.org/g2"), None],
        Some("http://example.org/g2"),
    )
    .expect("the rule set should run");
    assert_eq!(added, 2, "erin from g2 and dave from the default graph");
    assert_eq!(
        select(
            &mut database,
            "SELECT ?x WHERE { GRAPH ex:g2 { ?x a ex:Person } }"
        ),
        vec![
            vec!["http://example.org/dave".to_string()],
            vec!["http://example.org/erin".to_string()],
        ]
    );
    assert_eq!(
        select(&mut database, "SELECT ?x WHERE { ?x a ex:Student }"),
        vec![vec!["http://example.org/dave".to_string()]],
        "the default graph's triples are read, not moved"
    );
}

#[test]
fn an_inference_another_read_graph_holds_is_not_added() {
    let mut database = graphs();
    let added = run_in(
        &mut database,
        &rules("RULE { ?x a ex:Student } WHERE { ?x ex:age 31 }"),
        &[Some("http://example.org/g1")],
        Some("http://example.org/inferred"),
    )
    .expect("the rule set should run");
    assert_eq!(added, 0, "carol is a student in g1 already");
}
