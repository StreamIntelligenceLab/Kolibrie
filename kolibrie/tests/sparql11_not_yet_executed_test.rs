/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL 1.1 forms the parser accepts but the engine does not run yet must be refused as
//! unsupported, never answered with wrong rows or reported as a parse error

mod common;

use common::{database_with, query};
use kolibrie::execute_query::{execute, execute_sparql_update, QueryError};

fn people() -> kolibrie::database::KolibrieDB {
    database_with(
        r#"<urn:ann> <urn:name> "Ann" .
<urn:ann> <urn:knows> <urn:bea> .
<urn:bea> <urn:name> "Bea" ."#,
    )
}

fn unsupported_message(sparql: &str) -> String {
    let mut database = people();
    match execute(sparql, &mut database) {
        Err(QueryError::Unsupported(message)) => message,
        Err(other) => panic!("expected QUERY_UNSUPPORTED for {sparql}, got {other}"),
        Ok(solutions) => panic!(
            "expected QUERY_UNSUPPORTED for {sparql}, got rows {:?}",
            solutions.into_rows()
        ),
    }
}

#[test]
fn each_new_form_is_refused_by_name() {
    let cases = [
        (
            "SELECT * WHERE { ?s <urn:name> ?n OPTIONAL { ?s <urn:knows> ?k } }",
            "OPTIONAL",
        ),
        (
            "SELECT * WHERE { ?s <urn:name> ?n MINUS { ?s <urn:knows> ?k } }",
            "MINUS",
        ),
        (
            "SELECT * WHERE { ?s <urn:knows>/<urn:name> ?n }",
            "property path",
        ),
        (
            "SELECT * WHERE { SERVICE <http://example.org/sparql> { ?s ?p ?o } }",
            "SERVICE",
        ),
        (
            "SELECT * WHERE { ?s <urn:name> ?n FILTER(regex(?n, \"^A\")) }",
            "REGEX",
        ),
        (
            "SELECT * WHERE { ?s <urn:name> ?n FILTER NOT EXISTS { ?s <urn:knows> ?k } }",
            "NOT EXISTS",
        ),
        (
            "SELECT * WHERE { ?s <urn:name> ?n FILTER(?n IN (\"Ann\")) }",
            "IN",
        ),
        (
            "SELECT * WHERE { ?s <urn:name> ?n FILTER(STRLEN(?n) > 2) }",
            "STRLEN",
        ),
        (
            "SELECT * WHERE { ?s <urn:name> ?n BIND(UCASE(?n) AS ?u) }",
            "UCASE",
        ),
        (
            "SELECT * WHERE { ?s <urn:name> ?n BIND(?n AS ?copy) }",
            "BIND",
        ),
        (
            "SELECT (STR(?n) AS ?text) WHERE { ?s <urn:name> ?n }",
            "SELECT expression",
        ),
        (
            "SELECT ?s WHERE { ?s <urn:name> ?n } GROUP BY ?s HAVING (COUNT(?n) > 1)",
            "HAVING",
        ),
        ("SELECT ?s WHERE { ?s <urn:name> ?n } OFFSET 1", "OFFSET"),
        (
            "SELECT ?s WHERE { ?s <urn:name> ?n } ORDER BY STR(?n)",
            "ORDER BY expression",
        ),
        (
            "SELECT ?s WHERE { ?s <urn:name> ?n } VALUES ?s { <urn:ann> }",
            "VALUES clause after",
        ),
        ("SELECT * WHERE { [] <urn:name> ?n }", "[ ]"),
        ("ASK { ?s <urn:name> \"Ann\" }", "ASK"),
        (
            "CONSTRUCT { ?s <urn:label> ?n } WHERE { ?s <urn:name> ?n }",
            "CONSTRUCT",
        ),
        ("DESCRIBE <urn:ann>", "DESCRIBE"),
        ("CLEAR DEFAULT", "CLEAR"),
        ("LOAD <http://example.org/data.ttl>", "LOAD"),
        (
            "WITH <urn:g> DELETE { ?s ?p ?o } WHERE { ?s ?p ?o }",
            "WITH or USING",
        ),
    ];
    for (sparql, feature) in cases {
        let message = unsupported_message(sparql);
        assert!(
            message.contains(feature) && message.contains("not yet executed"),
            "{sparql}: message {message:?} should name {feature}"
        );
    }
}

#[test]
fn a_refused_update_changes_nothing() {
    let mut database = people();
    let error = execute_sparql_update(
        "INSERT DATA { <urn:cy> <urn:name> \"Cy\" } ; CLEAR DEFAULT",
        &mut database,
    )
    .expect_err("CLEAR is not executed yet");
    assert!(error.contains("CLEAR"), "{error}");
    assert_eq!(
        query(&mut database, "SELECT ?n WHERE { ?s <urn:name> ?n }").len(),
        2,
        "the INSERT DATA before CLEAR must not have run"
    );
}

#[test]
fn an_update_sequence_runs_each_operation_in_order() {
    let mut database = people();
    let summary = execute_sparql_update(
        "PREFIX ex: <urn:>
         INSERT DATA { ex:cy ex:name \"Cy\" } ;
         DELETE DATA { ex:bea ex:name \"Bea\" } ;
         INSERT { ?s ex:greeted true } WHERE { ?s ex:name ?n }",
        &mut database,
    )
    .expect("every operation is supported");
    assert_eq!(summary.inserted_quads, 3);
    assert_eq!(summary.deleted_quads, 1);
    assert_eq!(
        query(&mut database, "SELECT ?n WHERE { ?s <urn:name> ?n }"),
        vec![vec!["Ann".to_string()], vec!["Cy".to_string()]]
    );
}

#[test]
fn queries_the_engine_already_ran_still_run() {
    let mut database = people();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n FILTER(?n != \"Bea\") }"
        ),
        vec![vec!["Ann".to_string()]]
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT DISTINCT ?n WHERE { { ?s <urn:name> ?n } UNION { ?s <urn:name> ?n } } ORDER BY ?n LIMIT 1"
        ),
        vec![vec!["Ann".to_string()]]
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT (COUNT(*) AS ?people) WHERE { ?s <urn:name> ?n }"
        ),
        vec![vec!["2".to_string()]]
    );
}
