/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Delete-and-rederive maintenance, checked against a from-scratch run after every step

use datalog::reasoning::materialisation::dred::DredReasoner;
use datalog::reasoning::Reasoner;
use shared::reasoning::dred::{Mismatch, TripleSet};
use shared::rule::Rule;
use shared::term_encoder::SharedTerms;
use shared::terms::{Term, TriplePattern};
use shared::triple::Triple;

fn var(name: &str) -> Term {
    Term::Variable(name.to_string())
}

fn constant(terms: &SharedTerms, name: &str) -> Term {
    Term::Constant(terms.encode(name))
}

fn atom(terms: &SharedTerms, s: &str, p: &str, o: &str) -> TriplePattern {
    let term = |name: &str| match name.strip_prefix('?') {
        Some(variable) => var(variable),
        None => constant(terms, name),
    };
    (term(s), term(p), term(o))
}

fn rule(positive: Vec<TriplePattern>, negative: Vec<TriplePattern>, head: TriplePattern) -> Rule {
    Rule {
        premise: positive,
        negative_premise: negative,
        conclusion: vec![head],
        filters: vec![],
        builtins: vec![],
    }
}

fn fact(terms: &SharedTerms, s: &str, p: &str, o: &str) -> Triple {
    let (subject, predicate, object) = terms.encode_triple(s, p, o);
    Triple {
        subject,
        predicate,
        object,
    }
}

/// The plain semi-naive reasoner's materialisation, for rules without negation
fn semi_naive(rules: &[Rule], terms: &SharedTerms, base: &TripleSet) -> TripleSet {
    let mut reasoner = Reasoner::new();
    reasoner.adopt_terms(terms.clone());
    for rule in rules {
        reasoner.add_rule(rule.clone());
    }
    for triple in base {
        reasoner.dataset_index.insert(triple);
    }
    reasoner.infer_new_facts_semi_naive();
    reasoner
        .dataset_index
        .query(None, None, None)
        .into_iter()
        .collect()
}

/// A small xorshift generator, so each seed replays the same steps
struct Steps(u64);

impl Steps {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound as u64) as usize
    }
}

/// Applies random insertions and deletions drawn from `universe`, and after every step checks
/// the maintained facts and the reported change against a fresh materialisation
fn check_each_step(rules: &[Rule], terms: &SharedTerms, universe: &[Triple], seeds: u64) {
    for counting in [false, true] {
        check_each_step_counting(rules, terms, universe, seeds, counting);
    }
}

/// As [`check_each_step`], with strata without recursion counted or not
fn check_each_step_counting(
    rules: &[Rule],
    terms: &SharedTerms,
    universe: &[Triple],
    seeds: u64,
    counting: bool,
) {
    let positive = rules.iter().all(|r| r.negative_premise.is_empty());
    for seed in 1..=seeds {
        let mut steps = Steps(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let initial: Vec<Triple> = universe
            .iter()
            .filter(|_| steps.below(3) == 0)
            .cloned()
            .collect();
        let mut maintained =
            DredReasoner::with_counting(rules.to_vec(), terms.clone(), initial, counting)
                .expect("the rules are stratifiable");
        for step in 0..120 {
            let mut pick = |count: usize| -> Vec<Triple> {
                (0..steps.below(count))
                    .map(|_| universe[steps.below(universe.len())].clone())
                    .collect()
            };
            let insertions = pick(4);
            let deletions = pick(4);
            let before = maintained.facts();
            let change = maintained.maintain(&insertions, &deletions);
            let after = maintained.facts();

            let fresh = DredReasoner::new(rules.to_vec(), terms.clone(), maintained.base().clone())
                .expect("the rules are stratifiable")
                .facts();
            if let Some(mismatch) = Mismatch::between(&after, &fresh) {
                panic!(
                    "counting {counting} seed {seed} step {step} (+{insertions:?} \
                     -{deletions:?}): {mismatch}"
                );
            }
            if positive {
                let oracle = semi_naive(rules, terms, maintained.base());
                if let Some(mismatch) = Mismatch::between(&after, &oracle) {
                    panic!("seed {seed} step {step}: against semi-naive, {mismatch}");
                }
            }
            let stored: TripleSet = maintained
                .reasoner()
                .dataset_index
                .query(None, None, None)
                .into_iter()
                .collect();
            assert_eq!(stored, after, "seed {seed} step {step}: the store");
            let mut added: Vec<Triple> = after.difference(&before).cloned().collect();
            let mut removed: Vec<Triple> = before.difference(&after).cloned().collect();
            added.sort();
            removed.sort();
            assert_eq!(
                change.added, added,
                "seed {seed} step {step}: reported additions"
            );
            assert_eq!(
                change.removed, removed,
                "seed {seed} step {step}: reported removals"
            );
        }
    }
}

fn people(terms: &SharedTerms, predicates: &[&str], count: usize) -> Vec<Triple> {
    let mut universe = Vec::new();
    for predicate in predicates {
        for a in 0..count {
            for b in 0..count {
                universe.push(fact(terms, &format!("p{a}"), predicate, &format!("p{b}")));
            }
        }
    }
    universe
}

#[test]
fn transitive_and_symmetric_closure_follows_every_change() {
    let terms = SharedTerms::new();
    let a = |s, p, o| atom(&terms, s, p, o);
    let rules = vec![
        rule(
            vec![a("?x", "parent", "?y")],
            vec![],
            a("?x", "ancestor", "?y"),
        ),
        rule(
            vec![a("?x", "ancestor", "?y"), a("?y", "ancestor", "?z")],
            vec![],
            a("?x", "ancestor", "?z"),
        ),
        rule(vec![a("?x", "knows", "?y")], vec![], a("?y", "knows", "?x")),
        rule(
            vec![a("?x", "ancestor", "?y"), a("?y", "knows", "?z")],
            vec![],
            a("?x", "related", "?z"),
        ),
    ];
    let universe = people(&terms, &["parent", "knows", "ancestor"], 5);
    check_each_step(&rules, &terms, &universe, 12);
}

#[test]
fn variable_predicates_follow_every_change() {
    let terms = SharedTerms::new();
    let a = |s, p, o| atom(&terms, s, p, o);
    let rules = vec![
        rule(
            vec![a("?s", "?p", "?o"), a("?p", "subPropertyOf", "?q")],
            vec![],
            a("?s", "?q", "?o"),
        ),
        rule(
            vec![
                a("?p", "subPropertyOf", "?q"),
                a("?q", "subPropertyOf", "?r"),
            ],
            vec![],
            a("?p", "subPropertyOf", "?r"),
        ),
    ];
    let mut universe = people(&terms, &["parent", "ancestor", "knows"], 3);
    for p in ["parent", "ancestor", "knows"] {
        for q in ["parent", "ancestor", "knows"] {
            universe.push(fact(&terms, p, "subPropertyOf", q));
        }
    }
    check_each_step(&rules, &terms, &universe, 12);
}

#[test]
fn negation_over_a_recursive_relation_follows_every_change() {
    let terms = SharedTerms::new();
    let a = |s, p, o| atom(&terms, s, p, o);
    let rules = vec![
        rule(vec![a("?x", "edge", "?y")], vec![], a("?x", "path", "?y")),
        rule(
            vec![a("?x", "path", "?y"), a("?y", "edge", "?z")],
            vec![],
            a("?x", "path", "?z"),
        ),
        rule(
            vec![a("?x", "node", "?x")],
            vec![a("?x", "path", "?x")],
            a("?x", "acyclic", "?x"),
        ),
        rule(
            vec![a("?x", "path", "?y"), a("?y", "acyclic", "?y")],
            vec![a("?x", "blocked", "?y")],
            a("?x", "safe", "?y"),
        ),
        rule(
            vec![a("?x", "safe", "?y"), a("?y", "safe", "?z")],
            vec![],
            a("?x", "safe", "?z"),
        ),
    ];
    let universe = people(&terms, &["edge", "blocked", "node"], 4);
    check_each_step(&rules, &terms, &universe, 12);
}

#[test]
fn deleting_a_blocker_derives_what_it_blocked() {
    let terms = SharedTerms::new();
    let a = |s, p, o| atom(&terms, s, p, o);
    let rules = vec![rule(
        vec![a("?x", "active", "yes")],
        vec![a("?x", "blocked", "yes")],
        a("?x", "effective", "yes"),
    )];
    let active = fact(&terms, "P", "active", "yes");
    let blocked = fact(&terms, "P", "blocked", "yes");
    let effective = fact(&terms, "P", "effective", "yes");
    let mut maintained =
        DredReasoner::new(rules, terms.clone(), [active, blocked.clone()]).expect("stratifiable");
    assert!(!maintained.facts().contains(&effective));

    let change = maintained.maintain(&[], &[blocked.clone()]);
    assert_eq!(change.added, vec![effective.clone()]);
    let change = maintained.maintain(&[blocked.clone()], &[]);
    assert!(change.removed.contains(&effective));
}

#[test]
fn negation_through_recursion_is_refused() {
    let terms = SharedTerms::new();
    let a = |s, p, o| atom(&terms, s, p, o);
    let rules = vec![rule(
        vec![a("?x", "p", "?y")],
        vec![a("?x", "q", "?y")],
        a("?x", "q", "?y"),
    )];
    let error = DredReasoner::new(rules, terms, []).expect_err("unstratifiable");
    assert!(error.contains("not stratifiable"), "{error}");
}
