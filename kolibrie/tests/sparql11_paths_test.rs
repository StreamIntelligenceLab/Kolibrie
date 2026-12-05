/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Property paths (SPARQL 1.1 §9, §18.4): sequences, alternatives and inverses join like the
//! triples they stand for, keeping duplicates; `*`, `+`, `?` and negated sets give each pair of
//! ends once

mod common;

use common::{database_with, load, query, rows1, rows2};
use kolibrie::database::KolibrieDB;

/// a → b → c → d, with a second route a → c, and a cycle e → f → e
fn chain() -> KolibrieDB {
    database_with(
        r#"<urn:a> <urn:next> <urn:b> .
<urn:b> <urn:next> <urn:c> .
<urn:c> <urn:next> <urn:d> .
<urn:a> <urn:next> <urn:c> .
<urn:e> <urn:next> <urn:f> .
<urn:f> <urn:next> <urn:e> .
<urn:a> <urn:name> "A" .
<urn:d> <urn:name> "D" .
<urn:a> <urn:type> <urn:Start> .
<urn:a> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:Node> ."#,
    )
}

#[test]
fn a_sequence_joins_its_steps_and_keeps_each_route() {
    let mut database = chain();
    // a reaches c both directly and through b, and d two ways
    assert_eq!(
        query(
            &mut database,
            "SELECT ?y { <urn:a> <urn:next>/<urn:next> ?y }"
        ),
        rows1(&["urn:c", "urn:d"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?y { <urn:a> <urn:next>/<urn:next>/<urn:name> ?y }"
        ),
        rows1(&["D"])
    );
}

#[test]
fn an_alternative_is_a_union_and_an_inverse_swaps_the_ends() {
    let mut database = chain();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?v { <urn:a> <urn:name>|<urn:type> ?v }"
        ),
        rows1(&["A", "urn:Start"])
    );
    assert_eq!(
        query(&mut database, "SELECT ?x { <urn:c> ^<urn:next> ?x }"),
        rows1(&["urn:a", "urn:b"])
    );
    assert_eq!(
        query(&mut database, "SELECT ?x { ?x a <urn:Node> }"),
        rows1(&["urn:a"])
    );
}

#[test]
fn one_or_more_gives_each_reachable_node_once() {
    let mut database = chain();
    assert_eq!(
        query(&mut database, "SELECT ?y { <urn:a> <urn:next>+ ?y }"),
        rows1(&["urn:b", "urn:c", "urn:d"])
    );
    assert_eq!(
        query(&mut database, "SELECT ?x { ?x <urn:next>+ <urn:d> }"),
        rows1(&["urn:a", "urn:b", "urn:c"])
    );
    assert_eq!(
        query(&mut database, "SELECT * { <urn:a> <urn:next>+ <urn:d> }"),
        vec![Vec::<String>::new()],
        "both ends bound: one empty solution"
    );
    assert!(query(&mut database, "SELECT * { <urn:d> <urn:next>+ <urn:a> }").is_empty());
}

#[test]
fn one_or_more_with_both_ends_free_gives_each_pair_once() {
    let mut database = chain();
    assert_eq!(
        query(&mut database, "SELECT ?x ?y { ?x <urn:next>+ ?y }"),
        rows2(&[
            ("urn:a", "urn:b"),
            ("urn:a", "urn:c"),
            ("urn:a", "urn:d"),
            ("urn:b", "urn:c"),
            ("urn:b", "urn:d"),
            ("urn:c", "urn:d"),
            ("urn:e", "urn:e"),
            ("urn:e", "urn:f"),
            ("urn:f", "urn:e"),
            ("urn:f", "urn:f"),
        ])
    );
    // The same variable at both ends: the nodes on a cycle
    assert_eq!(
        query(&mut database, "SELECT ?x { ?x <urn:next>+ ?x }"),
        rows1(&["urn:e", "urn:f"])
    );
}

#[test]
fn zero_or_more_includes_the_start_even_outside_the_graph() {
    let mut database = chain();
    assert_eq!(
        query(&mut database, "SELECT ?y { <urn:c> <urn:next>* ?y }"),
        rows1(&["urn:c", "urn:d"])
    );
    assert_eq!(
        query(&mut database, "SELECT ?y { <urn:nowhere> <urn:next>* ?y }"),
        rows1(&["urn:nowhere"])
    );
    // Every node of the graph reaches itself
    let reflexive = query(&mut database, "SELECT ?x { ?x <urn:next>* ?x }");
    assert_eq!(reflexive.len(), 10, "{reflexive:?}");
}

#[test]
fn zero_or_one_gives_each_end_once() {
    let mut database = chain();
    assert_eq!(
        query(&mut database, "SELECT ?y { <urn:a> <urn:next>? ?y }"),
        rows1(&["urn:a", "urn:b", "urn:c"])
    );
    // a reaches c by two routes of two steps, but `?` keeps each end once
    assert_eq!(
        query(
            &mut database,
            "SELECT ?y { <urn:a> (<urn:next>/<urn:next>)? ?y }"
        ),
        rows1(&["urn:a", "urn:c", "urn:d"])
    );
}

#[test]
fn a_closure_repeats_a_whole_sequence() {
    let mut database = chain();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?y { <urn:b> (<urn:next>/<urn:next>)+ ?y }"
        ),
        rows1(&["urn:d"])
    );
    assert_eq!(
        query(&mut database, "SELECT ?x { ?x (^<urn:next>)+ <urn:a> }"),
        rows1(&["urn:b", "urn:c", "urn:d"])
    );
}

#[test]
fn a_negated_set_matches_any_other_predicate_either_way() {
    let mut database = chain();
    assert_eq!(
        query(&mut database, "SELECT ?v { <urn:a> !<urn:next> ?v }"),
        rows1(&["A", "urn:Node", "urn:Start"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?v { <urn:a> !(<urn:next>|a|<urn:type>) ?v }"
        ),
        rows1(&["A"])
    );
    // `^` entries walk triples backward: what points at c, other than by a name
    assert_eq!(
        query(&mut database, "SELECT ?x { <urn:c> !(^<urn:name>) ?x }"),
        rows1(&["urn:a", "urn:b"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?x { <urn:c> !(<urn:next>|^<urn:name>) ?x }"
        ),
        rows1(&["urn:a", "urn:b"])
    );
}

#[test]
fn a_path_joins_with_the_rest_of_its_group() {
    let mut database = chain();
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n { ?s <urn:name> \"A\" . ?s <urn:next>+ ?o . ?o <urn:name> ?n }"
        ),
        rows1(&["D"])
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?s ?o { ?s <urn:next>* ?o . ?o <urn:name> \"A\" }"
        ),
        rows2(&[("urn:a", "urn:a")])
    );
}

#[test]
fn a_path_is_walked_in_the_active_graph() {
    let mut database = chain();
    load(
        &mut database,
        "GRAPH <urn:g> { <urn:x> <urn:next> <urn:y> . <urn:y> <urn:next> <urn:z> }",
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?g ?y { GRAPH ?g { <urn:x> <urn:next>+ ?y } }"
        ),
        rows2(&[("urn:g", "urn:y"), ("urn:g", "urn:z")])
    );
    assert!(
        query(&mut database, "SELECT ?y { <urn:x> <urn:next>+ ?y }").is_empty(),
        "the default graph has no such path"
    );
}
