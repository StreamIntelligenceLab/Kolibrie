/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! N3 delete-and-rederive maintenance, checked after every change against a fresh run

use n3::syntax::Document;
use n3::terms::TermStore;
use n3::{parse_document, N3DredReasoner, N3Reasoner};
use shared::dataset_index::GraphId;
use shared::reasoning::dred::{Mismatch, TripleSet};
use shared::triple::Triple;

const PREFIXES: &str = "@prefix : <http://example/> .\n";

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

fn document(text: &str) -> Document {
    parse_document(&format!("{PREFIXES}{text}"), None).expect("parses")
}

/// Every fact a fresh N3 run derives from `base`
fn fresh(store: &TermStore, rules: &Document, base: &TripleSet) -> TripleSet {
    let mut reasoner = N3Reasoner::with_store(store.clone());
    reasoner.load(rules).expect("rules load");
    let base: Vec<Triple> = base.iter().cloned().collect();
    reasoner.load_triples(&base).expect("facts load");
    reasoner.run().expect("runs");
    let mut facts = TripleSet::default();
    reasoner
        .take_facts()
        .for_each_quad_in_graph(GraphId::Default, |subject, predicate, object| {
            facts.insert(Triple {
                subject,
                predicate,
                object,
            });
        });
    facts
}

/// Facts `:pa … :pb` for every pair of people and each predicate
fn universe(predicates: &[&str], people: usize) -> String {
    let mut text = String::new();
    for predicate in predicates {
        for a in 0..people {
            for b in 0..people {
                text.push_str(&format!(":p{a} :{predicate} :p{b} .\n"));
            }
        }
    }
    text
}

/// Applies random changes drawn from `facts`, comparing with a fresh run after every step;
/// returns whether the program was maintained incrementally
fn check_each_step(rules: &str, facts: &str, seeds: u64) -> bool {
    let rules = document(rules);
    let mut incremental = true;
    for seed in 1..=seeds {
        let mut store = TermStore::default();
        let universe: Vec<Triple> = document(facts)
            .statements
            .iter()
            .map(|statement| store.encode_statement(statement))
            .collect();
        let mut steps = Steps(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let initial: Vec<Triple> = universe
            .iter()
            .filter(|_| steps.below(3) == 0)
            .cloned()
            .collect();
        let mut maintained = N3DredReasoner::new(store, &rules, initial).expect("materialises");
        for step in 0..80 {
            let mut pick = |count: usize| -> Vec<Triple> {
                (0..steps.below(count))
                    .map(|_| universe[steps.below(universe.len())].clone())
                    .collect()
            };
            let insertions = pick(4);
            let deletions = pick(4);
            let before = maintained.facts();
            let change = maintained
                .maintain(&insertions, &deletions)
                .expect("maintains");
            let after = maintained.facts();
            let expected = fresh(maintained.store(), &rules, maintained.base());
            if let Some(mismatch) = Mismatch::between(&after, &expected) {
                panic!("seed {seed} step {step}: {mismatch}");
            }
            let added: TripleSet = after.difference(&before).cloned().collect();
            let removed: TripleSet = before.difference(&after).cloned().collect();
            assert_eq!(change.added.iter().cloned().collect::<TripleSet>(), added);
            assert_eq!(
                change.removed.iter().cloned().collect::<TripleSet>(),
                removed
            );
        }
        incremental &= maintained.is_incremental();
    }
    incremental
}

#[test]
fn plain_datalog_rules_are_maintained_incrementally() {
    let rules = "
        { ?x :parent ?y } => { ?x :ancestor ?y } .
        { ?x :ancestor ?y . ?y :ancestor ?z } => { ?x :ancestor ?z } .
        { ?x :knows ?y } => { ?y :knows ?x } .
        { ?x :ancestor ?y . ?y :knows ?z } => { ?x :related ?z } .
    ";
    let facts = universe(&["parent", "knows", "ancestor"], 5);
    assert!(check_each_step(rules, &facts, 8));
}

#[test]
fn variable_predicates_are_maintained_incrementally() {
    let rules = "
        { ?s ?p ?o . ?p :sub ?q } => { ?s ?q ?o } .
        { ?p :sub ?q . ?q :sub ?r } => { ?p :sub ?r } .
    ";
    let mut facts = universe(&["parent", "knows", "ancestor"], 3);
    for p in ["parent", "knows", "ancestor"] {
        for q in ["parent", "knows", "ancestor"] {
            facts.push_str(&format!(":{p} :sub :{q} .\n"));
        }
    }
    assert!(check_each_step(rules, &facts, 8));
}

#[test]
fn a_whole_graph_test_is_rederived_from_scratch() {
    let rules = "
        { ?x :edge ?y } => { ?x :path ?y } .
        { ?x :path ?y . ?y :edge ?z } => { ?x :path ?z } .
        { ?x :node ?x . ?SCOPE log:notIncludes { ?x :path ?x } } => { ?x :acyclic ?x } .
    ";
    let rules = format!("@prefix log: <http://www.w3.org/2000/10/swap/log#> .\n{rules}");
    let facts = universe(&["edge", "node"], 4);
    assert!(!check_each_step(&rules, &facts, 4));
}

#[test]
fn deriving_a_rule_switches_to_rederiving_from_scratch() {
    let rules = "{ ?s ?p ?o . ?p :alias ?q } => { ?s ?q ?o } .";
    let rules = document(rules);
    let mut store = TermStore::default();
    let facts = document(
        "{ :a :b :c } :says { :d :e :f } . :says :alias <http://www.w3.org/2000/10/swap/log#implies> .
         :a :b :c .",
    );
    let facts: Vec<Triple> = facts
        .statements
        .iter()
        .map(|statement| store.encode_statement(statement))
        .collect();
    let (alias, plain) = (facts[1].clone(), facts[2].clone());
    let mut maintained =
        N3DredReasoner::new(store, &rules, [facts[0].clone()]).expect("materialises");
    assert!(maintained.is_incremental());
    maintained.maintain(&[plain], &[]).expect("maintains");
    assert!(maintained.is_incremental());

    maintained.maintain(&[alias], &[]).expect("maintains");
    assert!(!maintained.is_incremental());
    let expected = fresh(maintained.store(), &rules, maintained.base());
    assert_eq!(maintained.facts(), expected);
    let derived = document(":d :e :f .");
    let derived = maintained
        .store_mut()
        .encode_statement(&derived.statements[0]);
    assert!(
        maintained.facts().contains(&derived),
        "the derived rule fired"
    );
}

#[test]
fn a_rule_added_as_a_fact_switches_to_rederiving_from_scratch() {
    let rules = document("{ ?x :parent ?y } => { ?x :ancestor ?y } .");
    let mut store = TermStore::default();
    let parent = store.encode_statement(&document(":a :parent :b .").statements[0]);
    let mut maintained = N3DredReasoner::new(store, &rules, [parent]).expect("materialises");
    assert!(maintained.is_incremental());

    let rule = document("{ ?x :ancestor ?y } => { ?y :descendant ?x } .");
    let rule = maintained.store_mut().encode_statement(&rule.statements[0]);
    maintained.maintain(&[rule], &[]).expect("maintains");
    assert!(!maintained.is_incremental());
    let expected = fresh(maintained.store(), &rules, maintained.base());
    assert_eq!(maintained.facts(), expected);
    let descendant = document(":b :descendant :a .");
    let descendant = maintained
        .store_mut()
        .encode_statement(&descendant.statements[0]);
    assert!(maintained.facts().contains(&descendant));
}
