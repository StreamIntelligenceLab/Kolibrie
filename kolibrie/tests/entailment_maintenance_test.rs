/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Entailment a store keeps up to date, checked after every change against a fresh store

use kolibrie::database::{Entailment, EntailmentError};
use kolibrie::execute_query::{execute_sparql_query, execute_sparql_update};
use kolibrie::prelude::*;
use n3::srl::Stratification;
use shared::rule::Rule;
use shared::terms::Term;
use std::collections::BTreeSet;

const EX: &str = "http://example/";

/// A small xorshift generator, so each seed replays the same steps
struct Steps(u64);

impl Steps {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound.max(1) as u64) as usize
    }
}

/// Every default-graph triple as a query sees it, blank node labels erased
fn contents(database: &mut KolibrieDB) -> Vec<Vec<String>> {
    let mut rows: Vec<Vec<String>> =
        execute_sparql_query("SELECT ?s ?p ?o WHERE { ?s ?p ?o }", database)
            .expect("the query runs")
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .map(|v| if v.starts_with("_:") { "_:".into() } else { v })
                    .collect()
            })
            .collect();
    rows.sort();
    rows
}

fn triple(s: usize, p: &str, o: usize) -> String {
    format!("<{EX}n{s}> <{EX}{p}> <{EX}n{o}> .")
}

fn universe(predicates: &[&str], nodes: usize) -> Vec<String> {
    let mut out = Vec::new();
    for p in predicates {
        for s in 0..nodes {
            for o in 0..nodes {
                out.push(triple(s, p, o));
            }
        }
    }
    out
}

/// A store with `base` inserted
fn stored(base: &BTreeSet<String>) -> KolibrieDB {
    let mut database = KolibrieDB::new();
    if !base.is_empty() {
        let data: Vec<&str> = base.iter().map(String::as_str).collect();
        execute_sparql_update(
            &format!("INSERT DATA {{ {} }}", data.join(" ")),
            &mut database,
        )
        .expect("inserts");
    }
    database
}

/// Applies random insertions and deletions through SPARQL Update, and after every step compares
/// the store with a fresh one holding the same base triples and what `fresh` entails over them
fn check_each_step(
    entailment: impl Fn(&KolibrieDB) -> Entailment,
    fresh: impl Fn(&mut KolibrieDB),
    universe: &[String],
    seeds: u64,
) {
    for seed in 1..=seeds {
        let mut steps = Steps(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let mut base: BTreeSet<String> = universe
            .iter()
            .filter(|_| steps.below(3) == 0)
            .cloned()
            .collect();
        let mut database = stored(&base);
        let spec = entailment(&database);
        database.set_entailment(spec).expect("entails");
        for step in 0..40 {
            let insert: Vec<String> = (0..steps.below(3))
                .map(|_| universe[steps.below(universe.len())].clone())
                .collect();
            let delete: Vec<String> = (0..steps.below(3))
                .map(|_| universe[steps.below(universe.len())].clone())
                .collect();
            if !delete.is_empty() {
                execute_sparql_update(
                    &format!("DELETE DATA {{ {} }}", delete.join(" ")),
                    &mut database,
                )
                .expect("deletes");
                for t in &delete {
                    base.remove(t);
                }
            }
            if !insert.is_empty() {
                execute_sparql_update(
                    &format!("INSERT DATA {{ {} }}", insert.join(" ")),
                    &mut database,
                )
                .expect("inserts");
                base.extend(insert.iter().cloned());
            }
            let mut expected = stored(&base);
            fresh(&mut expected);
            assert_eq!(
                contents(&mut database),
                contents(&mut expected),
                "seed {seed} step {step}: +{insert:?} -{delete:?}"
            );
        }
    }
}

const SRL: &str = "PREFIX : <http://example/>
RULE { ?x :ancestor ?y } WHERE { ?x :parent ?y }
RULE { ?x :ancestor ?z } WHERE { ?x :ancestor ?y . ?y :ancestor ?z }
RULE { ?x :orphan ?x } WHERE { ?x :node ?x NOT { ?y :parent ?x } }
RULE { ?x :kids ?n } WHERE { ?x :node ?x GROUP BY ?x { ?x :parent ?c } [ ?n := COUNT(*) ] }";

#[test]
fn sparql_rl_entailment_follows_every_update() {
    let set = n3::srl::parse_ruleset(SRL, None).expect("parses");
    check_each_step(
        |_| Entailment::SparqlRl(set.clone(), Stratification::Spec),
        |database| {
            database.materialize_srl(SRL).expect("materialises");
        },
        &universe(&["parent", "node"], 4),
        6,
    );
}

const N3_RULES: &str = "@prefix : <http://example/> .
{ ?x :parent ?y } => { ?x :ancestor ?y } .
{ ?x :ancestor ?y . ?y :ancestor ?z } => { ?x :ancestor ?z } .
{ ?x :knows ?y } => { ?y :knows ?x } .";

#[test]
fn n3_entailment_follows_every_update() {
    let document = n3::parse_document(N3_RULES, None).expect("parses");
    check_each_step(
        |_| Entailment::N3(document.clone()),
        |database| {
            database.materialize_n3(N3_RULES).expect("materialises");
        },
        &universe(&["parent", "knows"], 4),
        6,
    );
}

const N3_LISTS: &str = "@prefix : <http://example/> .
{ ?x :parent ?y } => { ?x :pair (?x ?y) } .
{ ?x :parent ?y . ?y :parent ?z } => { ?x :line (?x (?y ?z)) } .";

#[test]
fn n3_entailment_with_lists_follows_every_update() {
    let document = n3::parse_document(N3_LISTS, None).expect("parses");
    check_each_step(
        |_| Entailment::N3(document.clone()),
        |database| {
            database.materialize_n3(N3_LISTS).expect("materialises");
        },
        &universe(&["parent"], 4),
        6,
    );
}

fn datalog_rules(database: &KolibrieDB) -> Vec<Rule> {
    let terms = database.terms();
    let c = |name: &str| Term::Constant(terms.encode(&format!("{EX}{name}")));
    let v = |name: &str| Term::Variable(name.to_string());
    vec![
        Rule {
            premise: vec![(v("x"), c("parent"), v("y"))],
            negative_premise: vec![],
            conclusion: vec![(v("x"), c("ancestor"), v("y"))],
            filters: vec![],
        },
        Rule {
            premise: vec![
                (v("x"), c("ancestor"), v("y")),
                (v("y"), c("ancestor"), v("z")),
            ],
            negative_premise: vec![],
            conclusion: vec![(v("x"), c("ancestor"), v("z"))],
            filters: vec![],
        },
        Rule {
            premise: vec![(v("x"), c("node"), v("x"))],
            negative_premise: vec![(v("x"), c("ancestor"), v("x"))],
            conclusion: vec![(v("x"), c("acyclic"), v("x"))],
            filters: vec![],
        },
    ]
}

#[test]
fn datalog_entailment_follows_every_update() {
    check_each_step(
        |database| Entailment::Datalog(datalog_rules(database)),
        |database| {
            let rules = datalog_rules(database);
            database
                .set_entailment(Entailment::Datalog(rules))
                .expect("entails");
        },
        &universe(&["parent", "node"], 4),
        6,
    );
}

#[test]
fn deleting_an_entailed_triple_leaves_it_in_place() {
    let base: BTreeSet<String> = [triple(0, "parent", 1)].into_iter().collect();
    let mut database = stored(&base);
    let set = n3::srl::parse_ruleset(SRL, None).expect("parses");
    database
        .set_entailment(Entailment::SparqlRl(set, Stratification::Spec))
        .expect("entails");
    let before = contents(&mut database);
    execute_sparql_update(
        &format!("DELETE DATA {{ {} }}", triple(0, "ancestor", 1)),
        &mut database,
    )
    .expect("deletes");
    assert_eq!(contents(&mut database), before);
}

#[test]
fn clearing_the_store_and_reloading_entails_again() {
    let base: BTreeSet<String> = [triple(0, "parent", 1), triple(1, "parent", 2)]
        .into_iter()
        .collect();
    let mut database = stored(&base);
    let set = n3::srl::parse_ruleset(SRL, None).expect("parses");
    database
        .set_entailment(Entailment::SparqlRl(set, Stratification::Spec))
        .expect("entails");
    database.clear_dataset();
    execute_sparql_update(
        &format!("INSERT DATA {{ {} }}", triple(2, "parent", 3)),
        &mut database,
    )
    .expect("inserts");
    let mut expected = stored(&[triple(2, "parent", 3)].into_iter().collect());
    expected.materialize_srl(SRL).expect("materialises");
    assert_eq!(contents(&mut database), contents(&mut expected));
}

#[test]
fn a_copy_of_the_store_keeps_its_own_entailment() {
    let base: BTreeSet<String> = [triple(0, "parent", 1)].into_iter().collect();
    let mut database = stored(&base);
    let set = n3::srl::parse_ruleset(SRL, None).expect("parses");
    database
        .set_entailment(Entailment::SparqlRl(set, Stratification::Spec))
        .expect("entails");
    let mut copy = database.clone();
    execute_sparql_update(
        &format!("DELETE DATA {{ {} }}", triple(0, "parent", 1)),
        &mut copy,
    )
    .expect("deletes");
    let mut empty = stored(&BTreeSet::new());
    empty.materialize_srl(SRL).expect("materialises");
    assert_eq!(contents(&mut copy), contents(&mut empty));
    let mut original = stored(&base);
    original.materialize_srl(SRL).expect("materialises");
    assert_eq!(contents(&mut database), contents(&mut original));
}

#[test]
fn clearing_the_entailment_removes_what_it_added() {
    let base: BTreeSet<String> = [triple(0, "parent", 1)].into_iter().collect();
    let mut database = stored(&base);
    let set = n3::srl::parse_ruleset(SRL, None).expect("parses");
    database
        .set_entailment(Entailment::SparqlRl(set, Stratification::Spec))
        .expect("entails");
    database.clear_entailment();
    assert_eq!(contents(&mut database), contents(&mut stored(&base)));
}

#[test]
fn unstratifiable_datalog_rules_are_refused() {
    let mut database = KolibrieDB::new();
    let terms = database.terms();
    let p = Term::Constant(terms.encode(&format!("{EX}p")));
    let v = |name: &str| Term::Variable(name.to_string());
    let rule = Rule {
        premise: vec![(v("x"), p.clone(), v("y"))],
        negative_premise: vec![(v("y"), p.clone(), v("x"))],
        conclusion: vec![(v("y"), p, v("x"))],
        filters: vec![],
    };
    let error = database
        .set_entailment(Entailment::Datalog(vec![rule]))
        .expect_err("refused");
    assert!(matches!(error, EntailmentError::Rules(_)), "{error}");
    assert!(!database.has_entailment());
}

/// The graphs a scoped test writes to: three named graphs and the default graph
const GRAPHS: [Option<&str>; 4] = [
    Some("http://example/g1"),
    Some("http://example/g2"),
    Some("http://example/out"),
    None,
];

/// The scopes checked, as indexes into [`GRAPHS`]: rules reading two named graphs into a third,
/// reading their own output graph and another, and reading a named graph into the default one
const SCOPES: [(&[usize], usize); 3] = [(&[0, 1], 2), (&[0, 2], 2), (&[3, 0], 3)];

/// Every triple of every graph, its graph first, the default graph spelled `default`, blank
/// node labels erased
fn dataset(database: &mut KolibrieDB) -> Vec<Vec<String>> {
    let named = execute_sparql_query(
        "SELECT ?g ?s ?p ?o WHERE { GRAPH ?g { ?s ?p ?o } }",
        database,
    )
    .expect("the query runs");
    let mut rows: Vec<Vec<String>> = named
        .into_iter()
        .chain(contents(database).into_iter().map(|row| {
            let mut row = row;
            row.insert(0, "default".to_string());
            row
        }))
        .map(|row| {
            row.into_iter()
                .map(|v| if v.starts_with("_:") { "_:".into() } else { v })
                .collect()
        })
        .collect();
    rows.sort();
    rows
}

/// A store holding `quads`, each a triple in N-Triples with the index of its graph
fn stored_in_graphs(quads: &BTreeSet<(usize, String)>) -> KolibrieDB {
    let mut database = KolibrieDB::new();
    update_graphs(&mut database, "INSERT", quads.iter());
    database
}

fn update_graphs<'a>(
    database: &mut KolibrieDB,
    verb: &str,
    quads: impl Iterator<Item = &'a (usize, String)>,
) {
    let mut blocks = String::new();
    for (graph, triple) in quads {
        match GRAPHS[*graph] {
            Some(iri) => blocks.push_str(&format!("GRAPH <{iri}> {{ {triple} }} ")),
            None => blocks.push_str(&format!("{triple} ")),
        }
    }
    if !blocks.is_empty() {
        execute_sparql_update(&format!("{verb} DATA {{ {blocks} }}"), database)
            .expect("the update runs");
    }
}

fn scope_of(database: &KolibrieDB, (read, write): (&[usize], usize)) -> ReasoningScope {
    let read: Vec<Option<&str>> = read.iter().map(|&graph| GRAPHS[graph]).collect();
    database
        .reasoning_scope(&read, Some(GRAPHS[write]))
        .expect("the scope's graphs exist")
}

/// [`check_each_step`] over named graphs: random insertions and deletions in every graph of
/// [`GRAPHS`], including those outside the scope, and after every step a comparison of the whole
/// store with a fresh one holding the same triples and what `fresh` entails over them
fn check_each_step_in_scopes(
    entailment: impl Fn(&KolibrieDB) -> Entailment,
    fresh: impl Fn(&mut KolibrieDB, &ReasoningScope),
    universe: &[String],
    seeds: u64,
) {
    for scope in SCOPES {
        for seed in 1..=seeds {
            let mut steps = Steps(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
            let mut quads: BTreeSet<(usize, String)> = BTreeSet::new();
            for triple in universe {
                if steps.below(4) == 0 {
                    quads.insert((steps.below(GRAPHS.len()), triple.clone()));
                }
            }
            let mut database = stored_in_graphs(&quads);
            for graph in GRAPHS.iter().flatten() {
                database.terms().encode(graph);
            }
            let spec = entailment(&database);
            let in_scope = scope_of(&database, scope);
            database.set_entailment_in(spec, in_scope).expect("entails");
            for step in 0..40 {
                let pick = |steps: &mut Steps| {
                    (
                        steps.below(GRAPHS.len()),
                        universe[steps.below(universe.len())].clone(),
                    )
                };
                let insert: Vec<(usize, String)> =
                    (0..steps.below(3)).map(|_| pick(&mut steps)).collect();
                let delete: Vec<(usize, String)> =
                    (0..steps.below(3)).map(|_| pick(&mut steps)).collect();
                update_graphs(&mut database, "DELETE", delete.iter());
                for quad in &delete {
                    quads.remove(quad);
                }
                update_graphs(&mut database, "INSERT", insert.iter());
                quads.extend(insert.iter().cloned());

                let mut expected = stored_in_graphs(&quads);
                let expected_scope = scope_of(&expected, scope);
                fresh(&mut expected, &expected_scope);
                assert_eq!(
                    dataset(&mut database),
                    dataset(&mut expected),
                    "scope {scope:?} seed {seed} step {step}: +{insert:?} -{delete:?}"
                );
            }
        }
    }
}

#[test]
fn sparql_rl_entailment_in_a_scope_follows_every_update() {
    let set = n3::srl::parse_ruleset(SRL, None).expect("parses");
    check_each_step_in_scopes(
        |_| Entailment::SparqlRl(set.clone(), Stratification::Spec),
        |database, scope| {
            database
                .materialize_srl_rules_in(&set, Stratification::Spec, scope)
                .expect("materialises");
        },
        &universe(&["parent", "node"], 3),
        6,
    );
}

#[test]
fn n3_entailment_in_a_scope_follows_every_update() {
    for rules in [N3_RULES, N3_LISTS] {
        let document = n3::parse_document(rules, None).expect("parses");
        check_each_step_in_scopes(
            |_| Entailment::N3(document.clone()),
            |database, scope| {
                database
                    .materialize_n3_in(&document, scope)
                    .expect("materialises");
            },
            &universe(&["parent", "knows"], 3),
            6,
        );
    }
}

#[test]
fn datalog_entailment_in_a_scope_follows_every_update() {
    check_each_step_in_scopes(
        |database| Entailment::Datalog(datalog_rules(database)),
        |database, scope| {
            let rules = datalog_rules(database);
            database
                .set_entailment_in(Entailment::Datalog(rules), scope.clone())
                .expect("entails");
        },
        &universe(&["parent", "node"], 3),
        6,
    );
}

#[test]
fn a_triple_read_from_two_graphs_stays_while_one_holds_it() {
    let quads: BTreeSet<(usize, String)> =
        [(0, triple(0, "parent", 1)), (1, triple(0, "parent", 1))]
            .into_iter()
            .collect();
    let mut database = stored_in_graphs(&quads);
    let set = n3::srl::parse_ruleset(SRL, None).expect("parses");
    let scope = scope_of(&database, SCOPES[0]);
    database
        .set_entailment_in(Entailment::SparqlRl(set, Stratification::Spec), scope)
        .expect("entails");
    update_graphs(
        &mut database,
        "DELETE",
        [(0, triple(0, "parent", 1))].iter(),
    );
    let ancestor = format!("ASK {{ GRAPH <{EX}out> {{ <{EX}n0> <{EX}ancestor> <{EX}n1> }} }}");
    let rows = execute_sparql_query(
        &format!("SELECT ?x WHERE {{ GRAPH <{EX}out> {{ ?x <{EX}ancestor> <{EX}n1> }} }}"),
        &mut database,
    )
    .expect("the query runs");
    assert_eq!(
        rows.len(),
        1,
        "{ancestor}: g2 still holds the parent triple"
    );
}

#[test]
fn a_written_triple_in_the_output_graph_outlives_its_entailment() {
    let quads: BTreeSet<(usize, String)> =
        [(0, triple(0, "parent", 1)), (2, triple(0, "ancestor", 1))]
            .into_iter()
            .collect();
    let mut database = stored_in_graphs(&quads);
    let set = n3::srl::parse_ruleset(SRL, None).expect("parses");
    let scope = scope_of(&database, SCOPES[0]);
    database
        .set_entailment_in(Entailment::SparqlRl(set, Stratification::Spec), scope)
        .expect("entails");
    update_graphs(
        &mut database,
        "DELETE",
        [(0, triple(0, "parent", 1))].iter(),
    );
    let mut expected = stored_in_graphs(&[(2, triple(0, "ancestor", 1))].into_iter().collect());
    assert_eq!(dataset(&mut database), dataset(&mut expected));
}

#[test]
fn clearing_a_scoped_entailment_leaves_every_graph_as_written() {
    let quads: BTreeSet<(usize, String)> = [
        (0, triple(0, "parent", 1)),
        (1, triple(1, "parent", 2)),
        (2, triple(5, "parent", 5)),
    ]
    .into_iter()
    .collect();
    let mut database = stored_in_graphs(&quads);
    let set = n3::srl::parse_ruleset(SRL, None).expect("parses");
    let scope = scope_of(&database, SCOPES[0]);
    database
        .set_entailment_in(Entailment::SparqlRl(set, Stratification::Spec), scope)
        .expect("entails");
    database.clear_entailment();
    let mut expected = stored_in_graphs(&quads);
    assert_eq!(dataset(&mut database), dataset(&mut expected));
}

#[test]
fn an_inference_that_becomes_input_leaves_the_output_graph() {
    let quads: BTreeSet<(usize, String)> = [(0, triple(0, "parent", 1))].into_iter().collect();
    let mut database = stored_in_graphs(&quads);
    let set = n3::srl::parse_ruleset(SRL, None).expect("parses");
    let scope = scope_of(&database, SCOPES[0]);
    database
        .set_entailment_in(
            Entailment::SparqlRl(set.clone(), Stratification::Spec),
            scope,
        )
        .expect("entails");
    update_graphs(
        &mut database,
        "INSERT",
        [(1, triple(0, "ancestor", 1))].iter(),
    );

    let mut expected = stored_in_graphs(
        &[(0, triple(0, "parent", 1)), (1, triple(0, "ancestor", 1))]
            .into_iter()
            .collect(),
    );
    let expected_scope = scope_of(&expected, SCOPES[0]);
    expected
        .materialize_srl_rules_in(&set, Stratification::Spec, &expected_scope)
        .expect("materialises");
    assert_eq!(dataset(&mut database), dataset(&mut expected));
}
