/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Graph patterns as SPARQL's algebra reads them: blank nodes are variables no solution shows,
//! collections are the cells of a list, and relative IRIs resolve against `BASE`

mod common;

use common::{database_with, query, rows1, rows2};
use kolibrie::database::KolibrieDB;

const RDF: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";

fn library() -> KolibrieDB {
    database_with(&format!(
        r#"<urn:ann> <urn:wrote> _:b1 .
_:b1 <urn:title> "Dune" .
_:b1 <urn:year> <urn:y1965> .
<urn:bea> <urn:wrote> _:b2 .
_:b2 <urn:title> "Emma" .
<urn:ann> <urn:likes> _:l1 .
_:l1 <{RDF}first> <urn:red> .
_:l1 <{RDF}rest> _:l2 .
_:l2 <{RDF}first> <urn:blue> .
_:l2 <{RDF}rest> <{RDF}nil> .
<urn:bea> <urn:likes> <{RDF}nil> .
<http://example.org/dir/a> <http://example.org/dir/p> "relative" ."#
    ))
}

#[test]
fn a_blank_node_in_a_pattern_matches_like_a_hidden_variable() {
    let mut database = library();
    assert_eq!(
        query(
            &mut database,
            "SELECT * WHERE { ?who <urn:wrote> _:book . _:book <urn:title> ?t }"
        ),
        rows2(&[("urn:ann", "Dune"), ("urn:bea", "Emma")])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?who WHERE { ?who <urn:wrote> [ <urn:year> <urn:y1965> ] }"
        ),
        rows1(&["urn:ann"])
    );
    assert_eq!(
        query(&mut database, "SELECT ?t WHERE { [] <urn:title> ?t }"),
        rows1(&["Dune", "Emma"])
    );
}

#[test]
fn two_property_lists_alike_in_text_are_two_blank_nodes() {
    let mut database = library();
    // Each [ ] may match a different book
    assert_eq!(
        query(
            &mut database,
            "SELECT ?a ?b WHERE { ?a <urn:wrote> [ <urn:title> ?x ] . \
             ?b <urn:wrote> [ <urn:title> ?y ] FILTER(?x != ?y) }"
        ),
        rows2(&[("urn:ann", "urn:bea"), ("urn:bea", "urn:ann")])
    );
}

#[test]
fn a_collection_matches_the_cells_of_a_list() {
    let mut database = library();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?who WHERE { ?who <urn:likes> ( <urn:red> <urn:blue> ) }"
        ),
        rows1(&["urn:ann"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?second WHERE { ?who <urn:likes> ( <urn:red> ?second ) }"
        ),
        rows1(&["urn:blue"])
    );
    assert_eq!(
        query(&mut database, "SELECT ?who WHERE { ?who <urn:likes> () }"),
        rows1(&["urn:bea"])
    );
}

#[test]
fn relative_iris_and_prefixes_resolve_against_base() {
    let mut database = library();
    assert_eq!(
        query(
            &mut database,
            "BASE <http://example.org/dir/> SELECT ?o WHERE { <a> <p> ?o }"
        ),
        rows1(&["relative"])
    );
    assert_eq!(
        query(
            &mut database,
            "BASE <http://example.org/> PREFIX d: <dir/> SELECT ?o WHERE { d:a d:p ?o }"
        ),
        rows1(&["relative"])
    );
}

fn people() -> KolibrieDB {
    database_with(
        r#"<urn:ann> <urn:name> "Ann" .
<urn:ann> <urn:mail> "ann@x" .
<urn:ann> <urn:age> 34 .
<urn:bea> <urn:name> "Bea" .
<urn:bea> <urn:age> 7 .
<urn:cy> <urn:name> "Cy" .
<urn:ann> <urn:knows> <urn:bea> ."#,
    )
}

#[test]
fn optional_keeps_every_solution_and_binds_what_it_finds() {
    let mut database = people();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n ?m WHERE { ?s <urn:name> ?n OPTIONAL { ?s <urn:mail> ?m } }"
        ),
        rows2(&[("Ann", "ann@x"), ("Bea", ""), ("Cy", "")])
    );
}

#[test]
fn a_filter_inside_optional_reads_the_outer_solution() {
    let mut database = people();
    // The filter decides the match, not whether the outer solution survives
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n ?a WHERE { ?s <urn:name> ?n \
             OPTIONAL { ?s <urn:age> ?a FILTER(?a > 18 && ?n != \"Bea\") } }"
        ),
        rows2(&[
            ("Ann", "\"34\"^^<http://www.w3.org/2001/XMLSchema#integer>"),
            ("Bea", ""),
            ("Cy", "")
        ])
    );
}

#[test]
fn optionals_nest_and_chain() {
    let mut database = people();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n ?f ?fn WHERE { ?s <urn:name> ?n \
             OPTIONAL { ?s <urn:knows> ?f OPTIONAL { ?f <urn:name> ?fn } } }"
        ),
        vec![
            vec!["Ann".to_string(), "urn:bea".to_string(), "Bea".to_string()],
            vec!["Bea".to_string(), String::new(), String::new()],
            vec!["Cy".to_string(), String::new(), String::new()],
        ]
    );
    // A second OPTIONAL joins on what the first bound, or matches freely where it bound nothing
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n ?m ?a WHERE { ?s <urn:name> ?n \
             OPTIONAL { ?s <urn:mail> ?m } OPTIONAL { ?s <urn:age> ?a } } ORDER BY ?n"
        )
        .len(),
        3
    );
}

#[test]
fn minus_removes_solutions_compatible_on_a_shared_variable() {
    let mut database = people();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n MINUS { ?s <urn:mail> ?m } }"
        ),
        rows1(&["Bea", "Cy"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n MINUS { ?s <urn:age> ?a FILTER(?a < 18) } }"
        ),
        rows1(&["Ann", "Cy"])
    );
}

#[test]
fn minus_with_no_shared_variable_removes_nothing() {
    let mut database = people();
    // Unlike NOT EXISTS, MINUS never removes a solution it shares no variable with
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n MINUS { ?x <urn:mail> ?m } }"
        ),
        rows1(&["Ann", "Bea", "Cy"])
    );
    // Sharing only a variable the left leaves unbound is sharing none
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n OPTIONAL { ?s <urn:mail> ?m } \
             MINUS { ?x <urn:mail> ?m } }"
        ),
        rows1(&["Bea", "Cy"])
    );
}

#[test]
fn exists_and_not_exists_test_each_solution() {
    let mut database = people();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n FILTER EXISTS { ?s <urn:mail> ?m } }"
        ),
        rows1(&["Ann"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n FILTER NOT EXISTS { ?s <urn:age> ?a } }"
        ),
        rows1(&["Cy"])
    );
}

#[test]
fn exists_substitutes_the_outer_solution_into_its_filter() {
    let mut database = people();
    // ?n is bound outside and read inside: EXISTS substitutes it, which a join would not
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n \
             FILTER EXISTS { ?s <urn:age> ?a FILTER(?a > 18 || ?n = \"Bea\") } }"
        ),
        rows1(&["Ann", "Bea"])
    );
}

#[test]
fn exists_is_a_value_inside_any_expression() {
    let mut database = people();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n ?has WHERE { ?s <urn:name> ?n \
             BIND(EXISTS { ?s <urn:knows> ?f } AS ?has) FILTER(?s = <urn:ann> || ?s = <urn:cy>) }"
        ),
        rows2(&[
            (
                "Ann",
                "\"true\"^^<http://www.w3.org/2001/XMLSchema#boolean>"
            ),
            (
                "Cy",
                "\"false\"^^<http://www.w3.org/2001/XMLSchema#boolean>"
            ),
        ])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n FILTER(?n = \"Cy\" || EXISTS { ?s <urn:mail> ?m }) }"
        ),
        rows1(&["Ann", "Cy"])
    );
}

#[test]
fn not_exists_and_minus_differ_without_a_shared_variable() {
    let mut database = people();
    // NOT EXISTS sees a match for every solution; MINUS shares no variable, so removes nothing
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n FILTER NOT EXISTS { ?x <urn:mail> ?m } }"
        ),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { ?s <urn:name> ?n MINUS { ?x <urn:mail> ?m } }"
        )
        .len(),
        3
    );
}
