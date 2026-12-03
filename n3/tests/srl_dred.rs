/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL 1.2 RL delete-and-rederive maintenance, checked after every change against a fresh run,
//! starting from each W3C evaluation case

mod srl_cases;

use n3::srl::{parse_ruleset, SrlDredReasoner, SrlReasoner, Stratification};
use n3::syntax::{Document, Statement};
use n3::terms::TermStore;
use shared::triple::Triple;
use srl_cases::{cases, turtle, Case};

const CLOCK: i64 = 1_767_225_600_000;
const STEPS: usize = 40;
const SEEDS: u64 = 4;

/// A small xorshift generator, so each case replays the same steps
struct Steps(u64);

impl Steps {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound.max(1) as u64) as usize
    }
}

fn statements(store: &TermStore, facts: impl IntoIterator<Item = Triple>) -> Vec<Statement> {
    facts.into_iter().map(|t| store.statement(&t)).collect()
}

/// Every fact a from-scratch run derives from `base`, as statements
fn fresh(
    store: &TermStore,
    set: &n3::srl::RuleSet,
    stratification: Stratification,
    base: &[Triple],
) -> Result<Vec<Statement>, String> {
    let mut reasoner = SrlReasoner::with_store(store.clone());
    reasoner.pin_clock(CLOCK);
    reasoner.load_triples(base);
    reasoner
        .infer_with(set, stratification)
        .map_err(|e| e.to_string())?;
    let mut facts = Vec::new();
    reasoner.take_facts().for_each_quad_in_graph(
        shared::dataset_index::GraphId::Default,
        |subject, predicate, object| {
            facts.push(Triple {
                subject,
                predicate,
                object,
            })
        },
    );
    Ok(statements(&reasoner.store, facts))
}

/// Runs random base graph changes from one case's data, comparing with a fresh run every step;
/// returns whether the case was maintained incrementally, or `None` when it has no triples to
/// change
fn check_case(
    case: &Case,
    stratification: Stratification,
    seed: u64,
    counting: bool,
) -> Result<Option<bool>, String> {
    let text = std::fs::read_to_string(&case.action).map_err(|e| e.to_string())?;
    let base_iri = format!("file://{}", case.action.display());
    let set = parse_ruleset(&text, Some(&base_iri)).map_err(|e| e.to_string())?;

    let mut reasoner = SrlReasoner::new();
    reasoner.pin_clock(CLOCK);
    if let Some(data) = &case.data {
        let document = Document {
            statements: turtle(data)?,
            prefixes: Vec::new(),
        };
        reasoner.load(&document).map_err(|e| e.to_string())?;
    }
    let mut universe: Vec<Triple> = Vec::new();
    if let Some(data) = &case.data {
        universe.extend(
            turtle(data)?
                .iter()
                .map(|s| reasoner.store.encode_statement(s)),
        );
    }
    if let Some(result) = &case.result {
        for statement in turtle(result)? {
            if statement.is_ground() {
                universe.push(reasoner.store.encode_statement(&statement));
            }
        }
    }
    if universe.is_empty() {
        return Ok(None);
    }

    let mut maintained = SrlDredReasoner::with_counting(reasoner, &set, stratification, counting)
        .map_err(|e| e.to_string())?;
    let mut steps = Steps(0x9e37_79b9_7f4a_7c15 ^ (seed << 8) ^ case.name.len() as u64 | 1);
    for step in 0..STEPS {
        let base: Vec<Triple> = maintained.base().iter().cloned().collect();
        let deletions: Vec<Triple> = (0..steps.below(3))
            .filter(|_| !base.is_empty())
            .map(|_| base[steps.below(base.len())].clone())
            .collect();
        let insertions: Vec<Triple> = (0..steps.below(3))
            .map(|_| universe[steps.below(universe.len())].clone())
            .collect();
        maintained
            .maintain(&insertions, &deletions)
            .map_err(|e| format!("step {step}: {e}"))?;
        let base: Vec<Triple> = maintained.base().iter().cloned().collect();
        let expected = fresh(maintained.store(), &set, stratification, &base)?;
        let actual = statements(maintained.store(), maintained.facts());
        if !n3::srl::iso::isomorphic(&actual, &expected) {
            let show = |s: Vec<Statement>| {
                s.iter()
                    .map(|s| format!("    {s}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            let readable = |facts: &[Triple]| statements(maintained.store(), facts.to_vec());
            return Err(format!(
                "step {step} (+{:?} -{:?})\n  extra:\n{}\n  missing:\n{}",
                readable(&insertions),
                readable(&deletions),
                show(n3::srl::iso::difference(&actual, &expected)),
                show(n3::srl::iso::difference(&expected, &actual)),
            ));
        }
    }
    Ok(Some(maintained.is_incremental()))
}

/// Checks every evaluation case in `dirs`, returning how many were maintained incrementally and
/// how many from scratch
fn check(dirs: &[&str], stratification: Stratification) -> (usize, usize) {
    let mut failures = Vec::new();
    let (mut incremental, mut from_scratch) = (0, 0);
    for dir in dirs {
        for case in cases(dir) {
            if case.kind != "RulesEvalTest" {
                continue;
            }
            for seed in 0..SEEDS {
                for counting in [false, true] {
                    match check_case(&case, stratification, seed, counting) {
                        Ok(Some(true)) => incremental += 1,
                        Ok(Some(false)) => from_scratch += 1,
                        Ok(None) => {}
                        Err(reason) => failures.push(format!(
                            "{dir}/{} seed {seed} counting {counting}: {reason}",
                            case.name
                        )),
                    }
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} cases diverge from a fresh run:\n{}",
        failures.len(),
        failures.join("\n")
    );
    (incremental, from_scratch)
}

#[test]
fn every_evaluation_case_follows_random_base_changes() {
    let (incremental, from_scratch) = check(&["eval", "eval2", "examples"], Stratification::Spec);
    assert_eq!(from_scratch, 0, "spec stratification is always incremental");
    assert!(incremental > 0);
}

#[test]
fn chain_stratification_rederives_from_scratch_after_every_change() {
    let (incremental, from_scratch) = check(&["eval", "eval2", "examples"], Stratification::Chains);
    assert_eq!(incremental, 0, "chain stratification is never incremental");
    assert!(from_scratch > 0);
}

/// Claims about triples, read through triple terms, which rules without a row plan match
const CLAIMS: &str = "PREFIX : <http://example/>
RULE { ?s :said ?o } WHERE { ?x :claims <<( ?s :p ?o )>> }
RULE { ?s :said ?z } WHERE { ?s :said ?o . ?o :p ?z }
RULE { ?a :heard ?b } WHERE { ?a :said ?b . ?y :claims <<( ?b :p ?a )>> }";

/// Rules matching triple terms keep up with random changes, checked against a fresh run each step
#[test]
fn triple_term_patterns_follow_random_base_changes() {
    let mut lines = String::from("PREFIX : <http://example/>\n");
    for a in 0..4 {
        for b in 0..4 {
            lines.push_str(&format!(":n{a} :p :n{b} .\n"));
            for x in 0..2 {
                lines.push_str(&format!(":x{x} :claims <<( :n{a} :p :n{b} )>> .\n"));
            }
        }
    }
    follows_random_changes(CLAIMS, &lines, 8, 60);
}

const NEGATIONS: &str = "PREFIX : <http://example/>
RULE { ?a :reach ?b } WHERE { ?a :edge ?b }
RULE { ?a :reach ?c } WHERE { ?a :reach ?b . ?b :edge ?c }
RULE { ?s :sink ?s } WHERE { ?s :node ?s NOT { ?s :edge ?t } }
RULE { ?a :open ?b } WHERE { ?a :reach ?b NOT { ?a :blocked ?b } NOT { ?b :edge ?c FILTER(?c != ?a) } }
RULE { ?a :far ?b } WHERE { ?a :reach ?b . ?b :sink ?b NOT { ?a :edge ?b } }
RULE { ?a :far ?c } WHERE { ?a :far ?b . ?b :reach ?c }";

/// Negations over lower strata are maintained, not recomputed, including ones with variables of
/// their own and filters inside, checked against a fresh run each step
#[test]
fn negations_follow_random_base_changes() {
    let mut lines = String::from("PREFIX : <http://example/>\n");
    for a in 0..4 {
        lines.push_str(&format!(":n{a} :node :n{a} .\n"));
        for b in 0..4 {
            lines.push_str(&format!(":n{a} :edge :n{b} .\n:n{a} :blocked :n{b} .\n"));
        }
    }
    follows_random_changes(NEGATIONS, &lines, 12, 60);
}

const GROUPS: &str = "PREFIX : <http://example/>
RULE { ?a :reach ?b } WHERE { ?a :edge ?b }
RULE { ?a :reach ?c } WHERE { ?a :reach ?b . ?b :edge ?c }
RULE { ?a :out ?n } WHERE { GROUP BY ?a { ?a :reach ?b } [ ?n := COUNT(*) ] }
RULE { ?a :kinds ?n } WHERE { GROUP BY ?a { ?a :edge ?b . ?b :w ?x } [ ?n := COUNT(DISTINCT ?x) ] }
RULE { ?a :lo ?m ; :hi ?h ; :sum ?t } WHERE {
  GROUP BY ?a { ?a :edge ?b . ?b :w ?x FILTER(?x != 2) } [ ?m := MIN(?x) , ?h := MAX(?x) , ?t := SUM(?x) ]
}
RULE { ?a :free ?n } WHERE { GROUP BY ?a { ?a :edge ?b } [ ?n := COUNT(*) ] FILTER(?n < 4) }
RULE { ?d :busy true } WHERE { GROUP BY ?d { ?d :edge ?x } [ ?n := COUNT(*) ] FILTER(?n >= 2) }
RULE { ?d :busy true } WHERE { GROUP BY ?d { ?x :edge ?d } [ ?n := COUNT(*) ] FILTER(?n >= 2) }
RULE { :all :edges ?n } WHERE { GROUP { ?a :edge ?b } [ ?n := COUNT(*) ] }
RULE { ?a :hub true } WHERE { ?a :out ?n FILTER(?n >= 3) }";

/// Aggregates are maintained group by group: groups that empty out and come back, minimums and
/// maximums whose value is deleted, filters inside and after a group, two rules concluding the
/// same triple and a rule reading a group's result, checked against a fresh run each step
#[test]
fn groups_follow_random_base_changes() {
    let mut lines = String::from("PREFIX : <http://example/>\n");
    for a in 0..4 {
        lines.push_str(&format!(
            ":n{a} :w {} .\n:n{a} :w {} .\n",
            a + 1,
            (a * 2) % 3 + 1
        ));
        for b in 0..4 {
            lines.push_str(&format!(":n{a} :edge :n{b} .\n"));
        }
    }
    follows_random_changes(GROUPS, &lines, 12, 60);
}

const ASSIGNMENTS: &str = "PREFIX : <http://example/>
RULE { ?a :reach ?b } WHERE { ?a :edge ?b }
RULE { ?a :reach ?c } WHERE { ?a :reach ?b . ?b :edge ?c }
RULE { ?a :out ?n } WHERE { GROUP BY ?a { ?a :reach ?b } [ ?n := COUNT(*) ] }
RULE { ?a :in ?n } WHERE { GROUP BY ?a { ?b :edge ?a } [ ?n := COUNT(*) ] SET(?m := ?n * 2) FILTER(?m > 2) }
RULE { ?a :share ?r } WHERE { ?a :out ?n ; :in ?i SET(?r := ?i / ?n) }
RULE { ?a :heavy ?v } WHERE { ?a :edge ?b . ?b :w ?x SET(?v := ?x + 1) FILTER(?v > 2) NOT { ?a :blocked ?b } }
RULE { ?a :lone ?k } WHERE { ?a :w ?x NOT { ?a :edge ?b } SET(?k := ?x * 10) }
RULE { ?a :weighted ?t } WHERE { GROUP BY ?a { ?a :edge ?b . ?b :w ?x SET(?y := ?x * 2) } [ ?t := SUM(?y) ] }
RULE { ?a :level ?s } WHERE { ?a :heavy ?v SET(?s := IF(?v > 3, \"high\", \"low\")) }";

/// Assignments are maintained solution by solution, alone, after a group, inside one, beside a
/// negation and over another assignment's result, checked against a fresh run each step
#[test]
fn assignments_follow_random_base_changes() {
    let mut lines = String::from("PREFIX : <http://example/>\n");
    for a in 0..4 {
        lines.push_str(&format!(
            ":n{a} :w {} .\n:n{a} :w {} .\n",
            a + 1,
            (a * 2) % 3 + 1
        ));
        for b in 0..4 {
            lines.push_str(&format!(":n{a} :edge :n{b} .\n:n{a} :blocked :n{b} .\n"));
        }
    }
    follows_random_changes(ASSIGNMENTS, &lines, 12, 60);
}

const BESIDE_GROUPS: &str = "PREFIX : <http://example/>
RULE { ?a :reach ?b } WHERE { ?a :edge ?b }
RULE { ?a :reach ?c } WHERE { ?a :reach ?b . ?b :edge ?c }
RULE { ?a :out ?n } WHERE { ?a :tag :t GROUP BY ?a { ?a :edge ?b } [ ?n := COUNT(*) ] }
RULE { ?a :above ?n } WHERE {
  ?a :limit ?l GROUP BY ?a ?l { ?a :edge ?b . ?b :w ?x FILTER(?x > ?l) } [ ?n := COUNT(*) ]
}
RULE { ?a :via ?b ; :viaSum ?s } WHERE { ?a :tag :t GROUP BY ?a ?b { ?a :edge ?b . ?b :w ?x } [ ?s := SUM(?x) ] }
RULE { ?who :heaviest ?m } WHERE { GROUP { ?p :w ?x } [ ?m := MAX(?x) ] ?who :w ?m }
RULE { ?a :outDegree ?o ; :inDegree ?i } WHERE {
  ?a :tag :t GROUP BY ?a { ?a :edge ?b } [ ?o := COUNT(*) ] GROUP BY ?a { ?c :edge ?a } [ ?i := COUNT(*) ]
}
RULE { ?a :total ?n } WHERE { ?a :tag :t GROUP { ?x :edge ?y } [ ?n := COUNT(*) ] }
RULE { ?a :free ?n } WHERE { ?a :tag :t NOT { ?a :blocked ?a } GROUP BY ?a { ?a :reach ?b } [ ?n := COUNT(*) ] }
RULE { ?a :far ?n } WHERE { ?a :reach ?c . ?c :tag :t GROUP BY ?c { ?c :edge ?d } [ ?n := COUNT(*) ] }";

/// Groups beside patterns, negations and other groups are maintained solution by solution, with
/// keys bound inside the group, outside it or both, and aggregates a later pattern reads,
/// checked against a fresh run each step
#[test]
fn groups_beside_patterns_follow_random_base_changes() {
    let mut lines = String::from("PREFIX : <http://example/>\n");
    for a in 0..4 {
        lines.push_str(&format!(
            ":n{a} :w {} .\n:n{a} :w {} .\n:n{a} :tag :t .\n:n{a} :limit {} .\n:n{a} :blocked :n{a} .\n",
            a + 1,
            (a * 2) % 3 + 1,
            a % 3
        ));
        for b in 0..4 {
            lines.push_str(&format!(":n{a} :edge :n{b} .\n"));
        }
    }
    follows_random_changes(BESIDE_GROUPS, &lines, 12, 60);
}

/// Loads a random part of `data`, then applies random changes from it, comparing with a fresh
/// run after each one; the rule set must be maintained incrementally
fn follows_random_changes(rules: &str, data: &str, seeds: u64, steps_per_seed: usize) {
    let set = parse_ruleset(rules, None).expect("parses");
    let data = n3::srl::parse_turtle(data, None).expect("data").statements;
    for (seed, counting) in (1..=seeds).flat_map(|seed| [(seed, false), (seed, true)]) {
        let mut reasoner = SrlReasoner::new();
        reasoner.pin_clock(CLOCK);
        let universe: Vec<Triple> = data
            .iter()
            .map(|s| reasoner.store.encode_statement(s))
            .collect();
        let mut steps = Steps(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let initial: Vec<Triple> = universe
            .iter()
            .filter(|_| steps.below(2) == 0)
            .cloned()
            .collect();
        reasoner.load_triples(&initial);
        let mut maintained =
            SrlDredReasoner::with_counting(reasoner, &set, Stratification::Spec, counting)
                .expect("maintains");
        assert!(maintained.is_incremental());
        for step in 0..steps_per_seed {
            let mut pick = |count: usize| -> Vec<Triple> {
                (0..steps.below(count))
                    .map(|_| universe[steps.below(universe.len())].clone())
                    .collect()
            };
            let insertions = pick(4);
            let deletions = pick(4);
            maintained
                .maintain(&insertions, &deletions)
                .expect("maintains");
            let base: Vec<Triple> = maintained.base().iter().cloned().collect();
            let expected =
                fresh(maintained.store(), &set, Stratification::Spec, &base).expect("a fresh run");
            let actual = statements(maintained.store(), maintained.facts());
            assert!(
                n3::srl::iso::isomorphic(&actual, &expected),
                "seed {seed} counting {counting} step {step}: extra {:?} missing {:?}",
                n3::srl::iso::difference(&actual, &expected),
                n3::srl::iso::difference(&expected, &actual)
            );
        }
    }
}
