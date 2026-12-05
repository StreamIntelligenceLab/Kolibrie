/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! FILTER and BIND evaluate SPARQL 1.1 expressions with SPARQL's semantics: typed comparison and
//! arithmetic, the §17.4 built-ins, and errors that reject a row or leave a variable unbound

mod common;

use common::{database_with, query, rows1, rows2};
use kolibrie::database::KolibrieDB;

const INTEGER: &str = "http://www.w3.org/2001/XMLSchema#integer";

fn people() -> KolibrieDB {
    database_with(&format!(
        r#"<urn:ann> <urn:name> "Ann" .
<urn:ann> <urn:age> "34"^^<{INTEGER}> .
<urn:ann> <urn:label> "Ann"@en .
<urn:bea> <urn:name> "Bea" .
<urn:bea> <urn:age> "7"^^<{INTEGER}> .
<urn:cy> <urn:name> "Cyrus" ."#
    ))
}

#[test]
fn filters_call_string_functions_and_regex() {
    let mut database = people();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n FILTER(regex(?n, \"^a\", \"i\")) }"
        ),
        rows1(&["Ann"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n FILTER(STRLEN(?n) > 3) }"
        ),
        rows1(&["Cyrus"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n FILTER(?n IN (\"Bea\", \"Cyrus\")) }"
        ),
        rows1(&["Bea", "Cyrus"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n FILTER(?n NOT IN (\"Bea\", \"Cyrus\")) }"
        ),
        rows1(&["Ann"])
    );
}

#[test]
fn comparisons_are_by_value_not_by_spelling() {
    let mut database = people();
    // 7 < 34 as numbers, though "7" > "34" as text
    assert_eq!(
        query(
            &mut database,
            "SELECT ?s WHERE { ?s <urn:age> ?a FILTER(?a < 10) }"
        ),
        rows1(&["urn:bea"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?s WHERE { ?s <urn:age> ?a FILTER(?a = 34.0) }"
        ),
        rows1(&["urn:ann"])
    );
    // A plain literal and a language-tagged one are different terms
    assert_eq!(
        query(
            &mut database,
            "SELECT ?s WHERE { ?s <urn:label> ?l FILTER(?l = \"Ann\") }"
        ),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?s WHERE { ?s <urn:label> ?l FILTER(LANG(?l) = \"en\" && STR(?l) = \"Ann\") }"
        ),
        rows1(&["urn:ann"])
    );
}

#[test]
fn an_error_rejects_the_row_unless_or_absorbs_it() {
    let mut database = people();
    // Cyrus has no age: ?a + 0 is an error, which rejects the row on its own...
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n BIND(?s AS ?a) FILTER(?a + 0 > 1) }"
        ),
        Vec::<Vec<String>>::new()
    );
    // ...but `true || error` is true
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n BIND(?s AS ?a) FILTER(true || ?a + 0 > 1) }"
        ),
        rows1(&["Ann", "Bea", "Cyrus"])
    );
}

#[test]
fn bind_computes_values_and_leaves_errors_unbound() {
    let mut database = people();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?u WHERE { ?s <urn:name> ?n BIND(UCASE(?n) AS ?u) }"
        ),
        rows1(&["ANN", "BEA", "CYRUS"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?s ?copy WHERE { ?s <urn:name> ?n BIND(?n AS ?copy) FILTER(?s = <urn:ann>) }"
        ),
        rows2(&[("urn:ann", "Ann")])
    );
    // Adding to a string is an error: the variable stays unbound, the solution stays
    let rows = query(
        &mut database,
        "SELECT ?s ?x WHERE { ?s <urn:name> ?n BIND(?n + 1 AS ?x) }",
    );
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|row| row[1].is_empty()), "{rows:?}");
}

#[test]
fn bind_arithmetic_keeps_the_numeric_type() {
    let mut database = people();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?s ?next WHERE { ?s <urn:age> ?a BIND(?a + 1 AS ?next) FILTER(?next > 30) }"
        ),
        rows2(&[("urn:ann", &format!("\"35\"^^<{INTEGER}>"))])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?label WHERE { ?s <urn:age> ?a BIND(IF(?a >= 18, \"adult\", \"minor\") AS ?label) }"
        ),
        rows1(&["adult", "minor"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?v WHERE { <urn:cy> <urn:name> ?n BIND(COALESCE(?missing, CONCAT(?n, \"!\")) AS ?v) }"
        ),
        rows1(&["Cyrus!"])
    );
}

#[test]
fn registered_functions_are_callable_from_filter_and_bind() {
    let mut database = people();
    database.register_udf("shout", |arguments: Vec<&str>| {
        format!("{}!", arguments.first().copied().unwrap_or(""))
    });
    assert_eq!(
        query(
            &mut database,
            "SELECT ?v WHERE { <urn:bea> <urn:name> ?n BIND(shout(?n) AS ?v) }"
        ),
        rows1(&["Bea!"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n FILTER(shout(?n) = \"Ann!\") }"
        ),
        rows1(&["Ann"])
    );
}
