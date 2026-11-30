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
