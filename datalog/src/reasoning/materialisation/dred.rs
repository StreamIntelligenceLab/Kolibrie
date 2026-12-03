/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! A Datalog materialisation kept up to date under base fact insertions and deletions

use crate::reasoning::materialisation::replace_variables_with_bound_values;
use crate::reasoning::rules::{evaluate_filters, join_order, matches_rule_pattern};
use crate::reasoning::Reasoner;
use shared::dataset_index::{DatasetIndex, GraphId};
use shared::dictionary::Dictionary;
use shared::reasoning::dred::{with_old_store, Change, Dred, DredEngine, Rules, TripleSet};
use shared::rule::{pattern_variables, Rule};
use shared::term_encoder::SharedTerms;
use shared::terms::{Term, TriplePattern};
use shared::triple::Triple;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

type Binding = HashMap<String, u32>;

/// A stratified Datalog materialisation maintained by delete and rederive
///
/// Negated premises are honoured: a rule set whose negation runs through its own recursion is
/// refused. Strata with a rule without a premise are recomputed when their input changes.
#[derive(Debug, Clone)]
pub struct DredReasoner {
    engine: Engine,
    dred: Dred,
}

impl DredReasoner {
    /// Stratifies `rules` and materialises `base` over them, encoding against `terms`
    pub fn new(
        rules: Vec<Rule>,
        terms: SharedTerms,
        base: impl IntoIterator<Item = Triple>,
    ) -> Result<Self, String> {
        DredReasoner::with_counting(rules, terms, base, false)
    }

    /// As [`DredReasoner::new`], and with `counting` set, maintains each stratum without recursion
    /// by counting how many rule instances derive each fact instead of searching for another
    /// derivation: bulk changes go faster, loading slower
    pub fn with_counting(
        rules: Vec<Rule>,
        terms: SharedTerms,
        base: impl IntoIterator<Item = Triple>,
        counting: bool,
    ) -> Result<Self, String> {
        let mut reasoner = Reasoner::new();
        reasoner.adopt_terms(terms);
        for rule in rules {
            reasoner.try_add_rule(rule)?;
        }
        let strata = stratify(&reasoner.rules)?;
        let mut engine = Engine { reasoner, strata };
        let dred = Dred::load_counting(&mut engine, base, counting);
        Ok(DredReasoner { engine, dred })
    }

    /// Removes `deletions` from and adds `insertions` to the base facts, and updates what follows
    pub fn maintain(&mut self, insertions: &[Triple], deletions: &[Triple]) -> Change {
        self.dred.maintain(&mut self.engine, insertions, deletions)
    }

    /// The reasoner holding the rules and every fact, base and derived
    pub fn reasoner(&self) -> &Reasoner {
        &self.engine.reasoner
    }

    /// Every fact: the base facts and those derived from them
    pub fn facts(&self) -> TripleSet {
        self.dred.facts()
    }

    /// The base facts
    pub fn base(&self) -> &TripleSet {
        self.dred.base()
    }

    /// The derived facts that are not also base facts
    pub fn derived(&self) -> TripleSet {
        self.dred.derived_only()
    }

    /// Number of strata the rules were split into
    pub fn strata(&self) -> usize {
        self.engine.strata.len()
    }
}

#[derive(Debug, Clone)]
struct Stratum {
    rules: Vec<usize>,
    monotone: bool,
    reads: Vec<TriplePattern>,
    /// Whether the rules read what they conclude: a component of several rules, or one rule
    /// feeding itself
    recursive: bool,
}

#[derive(Debug, Clone)]
struct Engine {
    reasoner: Reasoner,
    strata: Vec<Stratum>,
}

/// Whether some fact could match both patterns
fn can_unify(a: &TriplePattern, b: &TriplePattern) -> bool {
    let fits = |x: &Term, y: &Term| match (x, y) {
        (Term::Constant(x), Term::Constant(y)) => x == y,
        _ => true,
    };
    fits(&a.0, &b.0) && fits(&a.1, &b.1) && fits(&a.2, &b.2)
}

/// Whether `fact` could match `pattern`, looking at constants only
fn could_match(pattern: &TriplePattern, fact: &Triple) -> bool {
    let fits = |term: &Term, id: u32| match term {
        Term::Constant(c) => *c == id,
        _ => true,
    };
    fits(&pattern.0, fact.subject)
        && fits(&pattern.1, fact.predicate)
        && fits(&pattern.2, fact.object)
}

/// Splits `rules` into strata, one per recursive component, in dependency order
fn stratify(rules: &[Rule]) -> Result<Vec<Stratum>, String> {
    let feeds = |from: &Rule, patterns: &[TriplePattern]| {
        from.conclusion
            .iter()
            .any(|head| patterns.iter().any(|body| can_unify(head, body)))
    };
    let mut edges: Vec<Vec<(usize, bool)>> = vec![Vec::new(); rules.len()];
    for (from, rule) in rules.iter().enumerate() {
        for (to, other) in rules.iter().enumerate() {
            if feeds(rule, &other.negative_premise) {
                edges[from].push((to, true));
            } else if feeds(rule, &other.premise) {
                edges[from].push((to, false));
            }
        }
    }

    let components = strongly_connected(&edges);
    let mut component_of = vec![0; rules.len()];
    for (number, component) in components.iter().enumerate() {
        for &rule in component {
            component_of[rule] = number;
        }
    }
    for (from, targets) in edges.iter().enumerate() {
        for &(to, negated) in targets {
            if negated && component_of[from] == component_of[to] {
                return Err(format!(
                    "the rules are not stratifiable: rule {} negates what its own recursion \
                     derives",
                    to + 1
                ));
            }
        }
    }

    Ok(components
        .into_iter()
        .map(|mut component| {
            component.sort_unstable();
            // Negation reads only lower strata, as checked above, so it does not stop
            // maintenance
            let monotone = component.iter().all(|&r| !rules[r].premise.is_empty());
            let reads = component
                .iter()
                .flat_map(|&r| rules[r].premise.iter().chain(&rules[r].negative_premise))
                .cloned()
                .collect();
            let recursive = component.len() > 1
                || edges[component[0]]
                    .iter()
                    .any(|&(to, _)| to == component[0]);
            Stratum {
                rules: component,
                monotone,
                reads,
                recursive,
            }
        })
        .collect())
}

/// Strongly connected components, each before every component it has an edge to
fn strongly_connected(edges: &[Vec<(usize, bool)>]) -> Vec<Vec<usize>> {
    struct Tarjan<'e> {
        edges: &'e [Vec<(usize, bool)>],
        index: Vec<Option<usize>>,
        low: Vec<usize>,
        on_stack: Vec<bool>,
        stack: Vec<usize>,
        next: usize,
        components: Vec<Vec<usize>>,
    }
    impl Tarjan<'_> {
        fn visit(&mut self, node: usize) {
            self.index[node] = Some(self.next);
            self.low[node] = self.next;
            self.next += 1;
            self.stack.push(node);
            self.on_stack[node] = true;
            for &(to, _) in &self.edges[node] {
                match self.index[to] {
                    None => {
                        self.visit(to);
                        self.low[node] = self.low[node].min(self.low[to]);
                    }
                    Some(index) if self.on_stack[to] => {
                        self.low[node] = self.low[node].min(index);
                    }
                    Some(_) => {}
                }
            }
            if Some(self.low[node]) == self.index[node] {
                let mut component = Vec::new();
                while let Some(member) = self.stack.pop() {
                    self.on_stack[member] = false;
                    component.push(member);
                    if member == node {
                        break;
                    }
                }
                self.components.push(component);
            }
        }
    }
    let mut tarjan = Tarjan {
        edges,
        index: vec![None; edges.len()],
        low: vec![0; edges.len()],
        on_stack: vec![false; edges.len()],
        stack: Vec::new(),
        next: 0,
        components: Vec::new(),
    };
    for node in 0..edges.len() {
        if tarjan.index[node].is_none() {
            tarjan.visit(node);
        }
    }
    tarjan.components.reverse();
    tarjan.components
}

/// The id a pattern position is fixed to under `binding`, or `None` when it is open
fn resolve(term: &Term, binding: &Binding) -> Option<Option<u32>> {
    match term {
        Term::Constant(c) => Some(Some(*c)),
        Term::Variable(v) => Some(binding.get(v).copied()),
        Term::QuotedTriple(_) => None,
    }
}

/// Extends each binding with every stored fact matching `pattern`
fn join(facts: &DatasetIndex, pattern: &TriplePattern, bindings: Vec<Binding>) -> Vec<Binding> {
    let mut joined = Vec::new();
    for binding in bindings {
        let (Some(s), Some(p), Some(o)) = (
            resolve(&pattern.0, &binding),
            resolve(&pattern.1, &binding),
            resolve(&pattern.2, &binding),
        ) else {
            continue;
        };
        facts.for_each_match(GraphId::Default, s, p, o, |fact| {
            let mut extended = binding.clone();
            if matches_rule_pattern(pattern, &fact, &mut extended) {
                joined.push(extended);
            }
        });
    }
    joined
}

/// The fact `pattern` stands for under `binding`, when every position is fixed
fn instantiate(pattern: &TriplePattern, binding: &Binding) -> Option<Triple> {
    let (Some(Some(subject)), Some(Some(predicate)), Some(Some(object))) = (
        resolve(&pattern.0, binding),
        resolve(&pattern.1, binding),
        resolve(&pattern.2, binding),
    ) else {
        return None;
    };
    Some(Triple {
        subject,
        predicate,
        object,
    })
}

/// Whether some stored fact matches `pattern` under `binding`
fn holds(facts: &DatasetIndex, pattern: &TriplePattern, binding: &Binding) -> bool {
    !join(facts, pattern, vec![binding.clone()]).is_empty()
}

impl Engine {
    fn facts(&self) -> &DatasetIndex {
        &self.reasoner.dataset_index
    }

    /// Joins the premises other than `first` onto `bindings`, which already satisfy `first`
    fn join_rest(&self, rule: &Rule, first: usize, mut bindings: Vec<Binding>) -> Vec<Binding> {
        for next in join_order(&rule.premise, first).into_iter().skip(1) {
            bindings = join(self.facts(), &rule.premise[next], bindings);
            if bindings.is_empty() {
                break;
            }
        }
        bindings
    }

    /// Calls `visit` with each extension of `binding` that satisfies `premises` over the store,
    /// joining depth first so that a break stops the join at once
    fn each_solution(
        &self,
        premises: &[TriplePattern],
        binding: Binding,
        visit: &mut dyn FnMut(&Binding) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        let Some((first, rest)) = premises.split_first() else {
            return visit(&binding);
        };
        for binding in join(self.facts(), first, vec![binding]) {
            self.each_solution(rest, binding, visit)?;
        }
        ControlFlow::Continue(())
    }

    /// One conclusion for each distinct rule instance that fires over the store and has a
    /// premise in `positive` or a negated premise in `negated`
    fn touched(
        &self,
        stratum: usize,
        positive: &[Triple],
        negated: &[Triple],
    ) -> Option<Vec<Triple>> {
        let engine = self;
        let mut instances: Vec<(usize, Binding)> = Vec::new();
        let mut seen: HashSet<(usize, Vec<(String, u32)>)> = HashSet::new();
        let mut keep = |r: usize, binding: Binding| {
            let mut key: Vec<(String, u32)> =
                binding.iter().map(|(k, v)| (k.clone(), *v)).collect();
            key.sort();
            if seen.insert((r, key)) {
                instances.push((r, binding));
            }
        };
        for &r in &engine.strata[stratum].rules {
            let rule = &engine.reasoner.rules[r];
            for (i, premise) in rule.premise.iter().enumerate() {
                let seeds: Vec<Binding> = positive
                    .iter()
                    .filter_map(|fact| {
                        let mut binding = Binding::new();
                        matches_rule_pattern(premise, fact, &mut binding).then_some(binding)
                    })
                    .collect();
                if !seeds.is_empty() {
                    for binding in engine.join_rest(rule, i, seeds) {
                        keep(r, binding);
                    }
                }
            }
            for pattern in &rule.negative_premise {
                for fact in negated {
                    let mut seed = Binding::new();
                    if matches_rule_pattern(pattern, fact, &mut seed) {
                        let _ = engine.each_solution(&rule.premise, seed, &mut |binding| {
                            keep(r, binding.clone());
                            ControlFlow::Continue(())
                        });
                    }
                }
            }
        }
        engine.with_dictionary(|dictionary| {
            let mut out = Vec::new();
            for (r, binding) in instances.drain(..) {
                let rule = &engine.reasoner.rules[r];
                engine.conclude(rule, vec![binding], true, dictionary, &mut out);
            }
            out
        })
    }

    /// Every binding satisfying all of a rule's premises over the store
    fn solutions(&self, rule: &Rule) -> Vec<Binding> {
        match rule.premise.first() {
            None => vec![Binding::new()],
            Some(first) => {
                let bindings = join(self.facts(), first, vec![Binding::new()]);
                self.join_rest(rule, 0, bindings)
            }
        }
    }

    /// The conclusions of `rule` for the bindings that pass its filters and, when `negation` is
    /// set, its negations
    fn conclude(
        &self,
        rule: &Rule,
        bindings: Vec<Binding>,
        negation: bool,
        dictionary: &mut Dictionary,
        out: &mut Vec<Triple>,
    ) {
        for binding in bindings {
            let negated = negation
                && rule
                    .negative_premise
                    .iter()
                    .any(|pattern| holds(self.facts(), pattern, &binding));
            if negated || !evaluate_filters(&binding, &rule.filters, dictionary) {
                continue;
            }
            for head in &rule.conclusion {
                out.push(replace_variables_with_bound_values(
                    head, &binding, dictionary,
                ));
            }
        }
    }

    fn with_dictionary<R>(&self, mut run: impl FnMut(&mut Dictionary) -> R) -> Option<R> {
        let mut result = None;
        self.reasoner
            .with_terms(&mut |dictionary| result = Some(run(dictionary)));
        result
    }
}

impl DredEngine for Engine {
    fn strata(&self) -> usize {
        self.strata.len()
    }

    fn is_monotone(&self, stratum: usize) -> bool {
        self.strata[stratum].monotone
    }

    fn affected_by(&self, stratum: usize, fact: &Triple) -> bool {
        self.strata[stratum]
            .reads
            .iter()
            .any(|pattern| could_match(pattern, fact))
    }

    fn fire_seeded(&mut self, stratum: usize, delta: &[Triple]) -> Vec<Triple> {
        let mut seeded = Vec::new();
        for &r in &self.strata[stratum].rules {
            let rule = &self.reasoner.rules[r];
            for (i, premise) in rule.premise.iter().enumerate() {
                let bindings: Vec<Binding> = delta
                    .iter()
                    .filter_map(|fact| {
                        let mut binding = Binding::new();
                        matches_rule_pattern(premise, fact, &mut binding).then_some(binding)
                    })
                    .collect();
                if !bindings.is_empty() {
                    seeded.push((r, self.join_rest(rule, i, bindings)));
                }
            }
        }
        self.with_dictionary(|dictionary| {
            let mut out = Vec::new();
            for (r, bindings) in seeded.drain(..) {
                self.conclude(
                    &self.reasoner.rules[r],
                    bindings,
                    true,
                    dictionary,
                    &mut out,
                );
            }
            out
        })
        .unwrap_or_default()
    }

    fn is_recursive(&self, stratum: usize) -> bool {
        self.strata[stratum].recursive
    }

    fn count_changes(
        &mut self,
        stratum: usize,
        added: &[Triple],
        removed: &[Triple],
    ) -> Option<(Vec<Triple>, Vec<Triple>)> {
        // A negated premise binds nothing of its own, so matching a changed fact decides it
        let started = self.touched(stratum, added, removed)?;
        let stopped = with_old_store(self, added, removed, |engine| {
            engine.touched(stratum, removed, added)
        })?;
        Some((started, stopped))
    }

    fn instances(&mut self, stratum: usize) -> Option<Vec<Triple>> {
        let engine = &*self;
        engine.with_dictionary(|dictionary| {
            let mut out = Vec::new();
            for &r in &engine.strata[stratum].rules {
                let rule = &engine.reasoner.rules[r];
                engine.conclude(rule, engine.solutions(rule), true, dictionary, &mut out);
            }
            out
        })
    }

    fn fire_negated(&mut self, stratum: usize, delta: &[Triple], checked: bool) -> Vec<Triple> {
        let engine = &*self;
        engine
            .with_dictionary(|dictionary| {
                let mut out = Vec::new();
                for &r in &engine.strata[stratum].rules {
                    let rule = &engine.reasoner.rules[r];
                    for pattern in &rule.negative_premise {
                        for fact in delta {
                            let mut seed = Binding::new();
                            if !matches_rule_pattern(pattern, fact, &mut seed) {
                                continue;
                            }
                            // Negation is safe, so every variable it binds a positive premise
                            // binds too
                            let _ = engine.each_solution(&rule.premise, seed, &mut |binding| {
                                engine.conclude(
                                    rule,
                                    vec![binding.clone()],
                                    checked,
                                    dictionary,
                                    &mut out,
                                );
                                ControlFlow::Continue(())
                            });
                        }
                    }
                }
                out
            })
            .unwrap_or_default()
    }

    fn derivations(
        &mut self,
        stratum: usize,
        fact: &Triple,
        rules: Rules,
        visit: &mut dyn FnMut(&[Triple]) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        let recursive = self.strata[stratum].recursive;
        let wanted = match rules {
            Rules::All => true,
            Rules::Recursive => recursive,
            Rules::Nonrecursive => !recursive,
        };
        if !wanted {
            return ControlFlow::Continue(());
        }
        let engine = &*self;
        engine
            .with_dictionary(|dictionary| {
                for &r in &engine.strata[stratum].rules {
                    let rule = &engine.reasoner.rules[r];
                    let body: HashSet<&str> =
                        rule.premise.iter().flat_map(pattern_variables).collect();
                    for head in &rule.conclusion {
                        let mut binding = Binding::new();
                        if !matches_rule_pattern(head, fact, &mut binding) {
                            continue;
                        }
                        binding.retain(|variable, _| body.contains(variable.as_str()));
                        engine.each_solution(&rule.premise, binding, &mut |binding| {
                            let mut concluded = Vec::new();
                            engine.conclude(
                                rule,
                                vec![binding.clone()],
                                true,
                                dictionary,
                                &mut concluded,
                            );
                            let premises: Option<Vec<Triple>> = rule
                                .premise
                                .iter()
                                .map(|pattern| instantiate(pattern, binding))
                                .collect();
                            match premises {
                                Some(premises) if concluded.contains(fact) => visit(&premises),
                                _ => ControlFlow::Continue(()),
                            }
                        })?;
                    }
                }
                ControlFlow::Continue(())
            })
            .unwrap_or(ControlFlow::Continue(()))
    }

    fn recompute(&mut self, stratum: usize) -> Vec<Triple> {
        let rules = self.strata[stratum].rules.clone();
        let full: Vec<(usize, Vec<Binding>)> = rules
            .iter()
            .map(|&r| (r, self.solutions(&self.reasoner.rules[r])))
            .collect();
        let mut fired = self
            .with_dictionary(|dictionary| {
                let mut out = Vec::new();
                for (r, bindings) in full.iter().cloned() {
                    self.conclude(
                        &self.reasoner.rules[r],
                        bindings,
                        true,
                        dictionary,
                        &mut out,
                    );
                }
                out
            })
            .unwrap_or_default();
        let mut concluded = TripleSet::default();
        loop {
            let mut delta = Vec::new();
            for fact in fired {
                if concluded.insert(fact.clone()) && self.insert(&fact) {
                    delta.push(fact);
                }
            }
            if delta.is_empty() {
                return concluded.into_iter().collect();
            }
            fired = self.fire_seeded(stratum, &delta);
        }
    }

    fn contains(&self, fact: &Triple) -> bool {
        holds(self.facts(), &fact.to_pattern(), &Binding::new())
    }

    fn insert(&mut self, fact: &Triple) -> bool {
        self.reasoner.dataset_index.insert(fact)
    }

    fn remove(&mut self, fact: &Triple) -> bool {
        self.reasoner.dataset_index.delete(fact)
    }
}
