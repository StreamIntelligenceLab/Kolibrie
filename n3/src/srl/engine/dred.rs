/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! A SPARQL 1.2 RL materialisation kept up to date under base graph insertions and deletions

use super::{key, seeds_of, Collect, Compiled, Graph, RowSolution, Run, Seed, SrlReasoner, Step};
use crate::error::N3Error;
use crate::matcher::{atom_constants, Delta};
use crate::reasoner::instantiate;
use crate::rows::RowJoin;
use crate::rules::Atom;
use crate::srl::analyze::{dependencies, stratify, Dependency, Stratification};
use crate::srl::expr::ebv;
use crate::syntax::srl::{Expr, RuleSet};
use crate::terms::TermStore;
use shared::reasoning::dred::{with_old_store, Change, Dred, DredEngine, Rules, TripleSet};
use shared::terms::Binding;
use shared::triple::Triple;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;

/// A SPARQL 1.2 RL materialisation maintained by delete and rederive
///
/// Strata of rules whose bodies are triple patterns and filters are maintained by delete and
/// rederive; strata with negation, aggregation, assignment, `GROUND` or blank node heads are
/// recomputed when their input changes. With chain stratification every change re-derives the
/// whole rule set from scratch.
#[derive(Debug)]
pub struct SrlDredReasoner {
    mode: Mode,
}

#[derive(Debug)]
enum Mode {
    Dred { engine: Box<Engine>, dred: Dred },
    FromScratch(FromScratch),
}

impl SrlDredReasoner {
    /// Takes the facts loaded into `reasoner` as the base graph and materialises `set` over them
    ///
    /// # Errors
    /// As [`SrlReasoner::infer_with`]
    pub fn new(
        reasoner: SrlReasoner,
        set: &RuleSet,
        stratification: Stratification,
    ) -> Result<Self, N3Error> {
        SrlDredReasoner::with_counting(reasoner, set, stratification, false)
    }

    /// As [`SrlDredReasoner::new`], and with `counting` set, maintains each layer without
    /// recursion by counting how many rule instances derive each triple instead of searching for
    /// another derivation: bulk changes go faster, loading slower
    ///
    /// # Errors
    /// As [`SrlReasoner::infer_with`]
    pub fn with_counting(
        mut reasoner: SrlReasoner,
        set: &RuleSet,
        stratification: Stratification,
        counting: bool,
    ) -> Result<Self, N3Error> {
        let base: Vec<Triple> = reasoner.evaluation.order.clone();
        if stratification == Stratification::Chains || reasoner.proofs.is_some() {
            let mut scratch = FromScratch {
                set: set.clone(),
                stratification,
                limits: reasoner.limits.clone(),
                clock: reasoner.context.clock.get().copied(),
                store: std::mem::take(&mut reasoner.store),
                base: base.into_iter().collect(),
                facts: TripleSet::default(),
            };
            scratch.run()?;
            return Ok(SrlDredReasoner {
                mode: Mode::FromScratch(scratch),
            });
        }
        let strata = stratify(set)?;
        let (rules, run) = reasoner.prepare(set)?;
        let mut layers = vec![Layer {
            data: true,
            ..Layer::default()
        }];
        // Run-once rules read only lower strata and nothing in their stratum reads them, so a
        // stratum splits into its run-once rules and the recursive components of the rest,
        // which keeps one aggregate from making a whole stratum be recomputed
        let edges = dependencies(set);
        for stratum in strata {
            if !stratum.once.is_empty() {
                layers.push(Layer::new(&rules, stratum.once, Vec::new()));
            }
            for component in components(&stratum.general, &edges) {
                layers.push(Layer::new(&rules, Vec::new(), component));
            }
        }
        let data = set
            .data
            .iter()
            .map(|statement| reasoner.store.encode_statement(statement))
            .collect();
        let mut recursive = vec![false; rules.len()];
        for layer in &layers {
            let members: Vec<usize> = layer.once.iter().chain(&layer.general).copied().collect();
            for &rule in &members {
                let mut reads = Vec::new();
                reads_of(&rules[rule].steps, &mut reads);
                recursive[rule] = members.iter().any(|&other| {
                    rules[other].head.iter().any(|head| {
                        let head = atom_constants(head);
                        reads.iter().any(|body| {
                            head.iter()
                                .zip(body)
                                .all(|(a, b)| a.is_none() || b.is_none() || a == b)
                        })
                    })
                });
            }
        }
        let keyed = layers
            .iter()
            .map(|layer| {
                if layer.once.is_empty() || !layer.general.is_empty() {
                    return None;
                }
                let rules = layer
                    .once
                    .iter()
                    .map(|&index| Keyed::of(index, &rules[index]))
                    .collect::<Option<Vec<_>>>()?;
                Some(KeyedLayer {
                    rules,
                    support: HashMap::new(),
                })
            })
            .collect();
        let mut engine = Engine {
            reasoner,
            rules,
            recursive,
            run,
            data,
            layers,
            keyed,
            error: None,
        };
        let dred = Dred::load_counting(&mut engine, base, counting);
        engine.check()?;
        let engine = Box::new(engine);
        Ok(SrlDredReasoner {
            mode: Mode::Dred { engine, dred },
        })
    }

    /// Removes `deletions` from and adds `insertions` to the base graph, and updates what follows
    ///
    /// # Errors
    /// [`N3Error::Limit`] when evaluation outgrows the reasoner's limits; the materialisation is
    /// then incomplete
    pub fn maintain(
        &mut self,
        insertions: &[Triple],
        deletions: &[Triple],
    ) -> Result<Change, N3Error> {
        match &mut self.mode {
            Mode::Dred { engine, dred } => {
                engine.reasoner.evaluation.compact();
                if let Some(base) = engine.reasoner.base.as_mut() {
                    apply(base, insertions, deletions);
                }
                let change = dred.maintain(engine.as_mut(), insertions, deletions);
                engine.check()?;
                Ok(change)
            }
            Mode::FromScratch(scratch) => {
                let before = scratch.facts.clone();
                let inserted: HashSet<&Triple> = insertions.iter().collect();
                for fact in deletions {
                    if !inserted.contains(fact) {
                        scratch.base.remove(fact);
                    }
                }
                scratch.base.extend(insertions.iter().cloned());
                scratch.run()?;
                let mut added: Vec<Triple> = scratch.facts.difference(&before).cloned().collect();
                let mut removed: Vec<Triple> = before.difference(&scratch.facts).cloned().collect();
                added.sort();
                removed.sort();
                Ok(Change { added, removed })
            }
        }
    }

    /// Every fact: the base graph and what is inferred from it
    pub fn facts(&self) -> TripleSet {
        match &self.mode {
            Mode::Dred { dred, .. } => dred.facts(),
            Mode::FromScratch(scratch) => scratch.facts.clone(),
        }
    }

    /// The base graph
    pub fn base(&self) -> &TripleSet {
        match &self.mode {
            Mode::Dred { dred, .. } => dred.base(),
            Mode::FromScratch(scratch) => &scratch.base,
        }
    }

    /// The inferred triples that are not also in the base graph
    pub fn inferred(&self) -> TripleSet {
        match &self.mode {
            Mode::Dred { dred, .. } => dred.derived_only(),
            Mode::FromScratch(scratch) => {
                scratch.facts.difference(&scratch.base).cloned().collect()
            }
        }
    }

    /// Whether changes are maintained by delete and rederive rather than re-derived from scratch
    pub fn is_incremental(&self) -> bool {
        matches!(self.mode, Mode::Dred { .. })
    }

    /// The term store the facts are encoded against
    pub fn store(&self) -> &TermStore {
        match &self.mode {
            Mode::Dred { engine, .. } => &engine.reasoner.store,
            Mode::FromScratch(scratch) => &scratch.store,
        }
    }

    /// The term store, to encode the terms of new base triples
    pub fn store_mut(&mut self) -> &mut TermStore {
        match &mut self.mode {
            Mode::Dred { engine, .. } => &mut engine.reasoner.store,
            Mode::FromScratch(scratch) => &mut scratch.store,
        }
    }
}

/// Applies a base graph change to a graph, a triple in both lists staying in
fn apply(graph: &mut Graph, insertions: &[Triple], deletions: &[Triple]) {
    let inserted: HashSet<&Triple> = insertions.iter().collect();
    for fact in deletions {
        if !inserted.contains(fact) {
            graph.remove(fact);
        }
    }
    for fact in insertions {
        graph.insert(fact.clone());
    }
}

/// Whether a rule's conclusions only grow with what its own stratum derives and a new fact can
/// seed it; a `NOT` of triple patterns and filters reads lower strata only, so it qualifies
fn monotone(rule: &Compiled) -> bool {
    let plain = |step: &Step| matches!(step, Step::Match(_) | Step::Filter(_));
    !rule.ground
        && !rule.head.iter().any(|atom| atom.has_exists())
        && rule.steps.iter().all(|step| match step {
            Step::Not {
                ground: false,
                steps,
            } => steps.iter().all(plain) && !negated_atoms(steps).is_empty(),
            step => plain(step),
        })
        && rule
            .steps
            .iter()
            .any(|step| matches!(step, Step::Match(atoms) if !atoms.is_empty()))
}

/// The triple patterns a negation matches
fn negated_atoms(steps: &[Step]) -> Vec<&Atom> {
    steps
        .iter()
        .flat_map(|step| match step {
            Step::Match(atoms) => atoms.as_slice(),
            _ => &[],
        })
        .collect()
}

/// The constants of every pattern a body reads, inside negations and groups too
fn reads_of(steps: &[Step], out: &mut Vec<[Option<u32>; 3]>) {
    for step in steps {
        match step {
            Step::Match(atoms) => out.extend(atoms.iter().map(atom_constants)),
            Step::Not { steps, .. } | Step::Group { steps, .. } => reads_of(steps, out),
            Step::Filter(_) | Step::Assign(..) => {}
        }
    }
}

/// Whether a body has a `NOT GROUND` anywhere
fn ground_negation(steps: &[Step]) -> bool {
    steps.iter().any(|step| match step {
        Step::Not { ground, steps } => *ground || ground_negation(steps),
        Step::Group { steps, .. } => ground_negation(steps),
        Step::Match(_) | Step::Filter(_) | Step::Assign(..) => false,
    })
}

/// One stratum as delete and rederive sees it; the first holds the rule set's DATA triples
#[derive(Debug, Default)]
struct Layer {
    once: Vec<usize>,
    general: Vec<usize>,
    monotone: bool,
    reads: Vec<[Option<u32>; 3]>,
    reads_base: bool,
    data: bool,
}

impl Layer {
    fn new(rules: &[Compiled], once: Vec<usize>, general: Vec<usize>) -> Self {
        let monotone = once.is_empty() && general.iter().all(|&i| monotone(&rules[i]));
        let mut reads = Vec::new();
        let mut reads_base = false;
        for &i in once.iter().chain(&general) {
            reads_of(&rules[i].steps, &mut reads);
            reads_base |= rules[i].ground || ground_negation(&rules[i].steps);
        }
        Layer {
            once,
            general,
            monotone,
            reads,
            reads_base,
            data: false,
        }
    }
}

/// The recursive components of `rules` under their open dependencies on each other, each
/// after the components it reads
fn components(rules: &[usize], edges: &[Vec<Dependency>]) -> Vec<Vec<usize>> {
    // Which of `rules` each one reads, directly or through others
    let mut reach: Vec<HashSet<usize>> = rules
        .iter()
        .map(|&rule| {
            edges[rule]
                .iter()
                .filter(|edge| !edge.closed && rules.contains(&edge.on))
                .map(|edge| edge.on)
                .collect()
        })
        .collect();
    let position = |rule: usize| rules.iter().position(|&r| r == rule);
    let mut changed = true;
    while changed {
        changed = false;
        for i in 0..rules.len() {
            let through: Vec<usize> = reach[i]
                .iter()
                .filter_map(|&on| position(on))
                .flat_map(|j| reach[j].iter().copied())
                .collect();
            for on in through {
                changed |= reach[i].insert(on);
            }
        }
    }
    let mut components: Vec<Vec<usize>> = Vec::new();
    for (i, &rule) in rules.iter().enumerate() {
        let joined = components.iter_mut().find(|component| {
            reach[i].contains(&component[0])
                && position(component[0]).is_some_and(|j| reach[j].contains(&rule))
        });
        match joined {
            Some(component) => component.push(rule),
            None => components.push(vec![rule]),
        }
    }
    // Each component goes once every rule it reads outside itself is placed
    let mut ordered = Vec::with_capacity(components.len());
    let mut placed = HashSet::new();
    while !components.is_empty() {
        let ready = components
            .iter()
            .position(|component| {
                position(component[0]).is_some_and(|i| {
                    reach[i]
                        .iter()
                        .all(|on| placed.contains(on) || component.contains(on))
                })
            })
            .unwrap_or(0);
        let component = components.remove(ready);
        placed.extend(component.iter().copied());
        ordered.push(component);
    }
    ordered
}

#[derive(Debug)]
struct Engine {
    reasoner: SrlReasoner,
    rules: Vec<Compiled>,
    /// Whether each rule reads what a rule of its own stratum concludes
    recursive: Vec<bool>,
    run: Run,
    data: Vec<Triple>,
    layers: Vec<Layer>,
    /// For each layer of run-once rules all maintained group by group, what each group concludes
    keyed: Vec<Option<KeyedLayer>>,
    error: Option<N3Error>,
}

/// A layer whose rules are all maintained group by group
#[derive(Debug)]
struct KeyedLayer {
    rules: Vec<Keyed>,
    /// How many groups of the layer's rules conclude each fact
    support: HashMap<Triple, usize>,
}

/// A run-once rule maintained solution by solution, each keyed by every variable its patterns
/// outside groups bind and every group's keys
///
/// Evaluating the rule with a key bound evaluates just that solution: the patterns only check
/// it, each group aggregates only its own key's rows, and an aggregate a later pattern reads
/// must agree. The rule qualifies when its body is patterns, filters, assignments, negations of
/// patterns and filters, and groups of patterns, filters and assignments; when every group key
/// is bound by a pattern of its group or one before it; when no assignment gives a key or a
/// value new on every evaluation.
#[derive(Debug)]
struct Keyed {
    rule: usize,
    keys: Vec<String>,
    /// The triple patterns outside groups
    patterns: Vec<Atom>,
    groups: Vec<GroupShape>,
    /// The patterns whose facts change solutions, with the group each lies in, if any
    ///
    /// A match of a negated pattern binds nothing a later pattern reads, as a variable local to a
    /// `NOT` cannot be used again, so its bindings narrow the solutions it changes and never miss
    /// one.
    seeds: Vec<(Atom, Option<usize>)>,
    /// What each solution concludes, by its key values; a key concluding nothing is left out
    produced: HashMap<Vec<u32>, Vec<Triple>>,
}

/// A group's keys and the triple patterns its rows match
#[derive(Debug)]
struct GroupShape {
    keys: Vec<String>,
    patterns: Vec<Atom>,
}

impl Keyed {
    fn of(rule: usize, compiled: &Compiled) -> Option<Self> {
        if compiled.ground || compiled.head.iter().any(|atom| atom.has_exists()) {
            return None;
        }
        let plain = |step: &Step| matches!(step, Step::Match(_) | Step::Filter(_));
        let mut patterns = Vec::new();
        let mut groups: Vec<GroupShape> = Vec::new();
        let mut seeds = Vec::new();
        let mut bound = BTreeSet::new();
        for step in &compiled.steps {
            match step {
                Step::Match(atoms) => {
                    for atom in atoms {
                        atom.variables(&mut bound);
                        patterns.push(atom.clone());
                        seeds.push((atom.clone(), None));
                    }
                }
                Step::Filter(_) => {}
                Step::Not {
                    ground: false,
                    steps,
                } if steps.iter().all(plain) => {
                    for atom in negated_atoms(steps) {
                        seeds.push((atom.clone(), None));
                    }
                }
                Step::Group {
                    keys, steps: inner, ..
                } => {
                    // A group holds no negation
                    let mut rows = BTreeSet::new();
                    let mut group = Vec::new();
                    for step in inner {
                        match step {
                            Step::Match(atoms) => {
                                for atom in atoms {
                                    atom.variables(&mut rows);
                                    group.push(atom.clone());
                                    seeds.push((atom.clone(), Some(groups.len())));
                                }
                            }
                            Step::Filter(_) => {}
                            step if deterministic_assignment(step) => {}
                            _ => return None,
                        }
                    }
                    let keyed = |key: &String| rows.contains(key) || bound.contains(key);
                    if !keys.iter().all(keyed) || assigns_any(inner, &rows) {
                        return None;
                    }
                    groups.push(GroupShape {
                        keys: keys.clone(),
                        patterns: group,
                    });
                }
                step if deterministic_assignment(step) => {}
                _ => return None,
            }
        }
        let mut keys = bound.clone();
        keys.extend(groups.iter().flat_map(|group| group.keys.iter().cloned()));
        // A key bound before evaluation would meet its assignment, which nothing defines
        if assigns_any(&compiled.steps, &keys) {
            return None;
        }
        Some(Keyed {
            rule,
            keys: keys.into_iter().collect(),
            patterns,
            groups,
            seeds,
            produced: HashMap::new(),
        })
    }

    /// The key values of a solution, when it binds every key
    fn key_of(&self, binding: &Binding) -> Option<Vec<u32>> {
        self.keys
            .iter()
            .map(|key| binding.get(key).copied())
            .collect()
    }
}

/// Whether a step is an assignment that gives the same value every time it is evaluated
fn deterministic_assignment(step: &Step) -> bool {
    matches!(step, Step::Assign(_, expr) if !makes_fresh(expr))
}

/// Whether an expression calls a function whose value is new on every evaluation
fn makes_fresh(expr: &Expr) -> bool {
    match expr {
        Expr::Var(_) | Expr::Const(_) => false,
        Expr::Or(a, b) | Expr::And(a, b) | Expr::Binary(_, a, b) => {
            makes_fresh(a) || makes_fresh(b)
        }
        Expr::Not(a) | Expr::Negate(a) | Expr::Plus(a) => makes_fresh(a),
        Expr::In { value, list, .. } => makes_fresh(value) || list.iter().any(makes_fresh),
        Expr::Builtin(name, arguments) => {
            matches!(name.as_str(), "BNODE" | "UUID" | "STRUUID" | "RAND")
                || arguments.iter().any(makes_fresh)
        }
        Expr::Function(_, arguments) => arguments.iter().any(makes_fresh),
        Expr::Triple(s, p, o) => makes_fresh(s) || makes_fresh(p) || makes_fresh(o),
        Expr::Exists { .. } => false,
    }
}

/// Whether one of `steps` assigns a variable in `variables`
fn assigns_any(steps: &[Step], variables: &BTreeSet<String>) -> bool {
    steps
        .iter()
        .any(|step| matches!(step, Step::Assign(var, _) if variables.contains(var)))
}

impl Engine {
    /// The first error evaluation ran into since the last check
    fn check(&mut self) -> Result<(), N3Error> {
        match self.error.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Runs `evaluate` with `collect` in place and returns what it collected
    fn collecting(
        &mut self,
        collect: Collect,
        evaluate: impl FnOnce(&mut Engine) -> Result<(), N3Error>,
    ) -> HashSet<Triple> {
        self.reasoner.collect = collect;
        if let Err(error) = evaluate(self) {
            self.error.get_or_insert(error);
        }
        match std::mem::take(&mut self.reasoner.collect) {
            Collect::Record(seen) | Collect::Peek(seen) => seen,
            Collect::Tally(tally) => tally.into_iter().collect(),
            Collect::Off => HashSet::new(),
        }
    }

    /// The bindings a rule's negations see when one of their patterns matches a fact of `delta`:
    /// only what the steps before each `NOT` bind
    fn negated_seeds(&mut self, index: usize, delta: &[Triple]) -> Vec<Binding> {
        let rule = &self.rules[index];
        let reasoner = &mut self.reasoner;
        let mut seeds = Vec::new();
        let mut seen = HashSet::new();
        for (position, step) in rule.steps.iter().enumerate() {
            let Step::Not { steps: inner, .. } = step else {
                continue;
            };
            let mut outer = BTreeSet::new();
            for step in &rule.steps[..position] {
                if let Step::Match(atoms) = step {
                    atoms.iter().for_each(|atom| atom.variables(&mut outer));
                }
            }
            for atom in negated_atoms(inner) {
                let matched = reasoner
                    .context
                    .matcher(
                        &mut reasoner.store,
                        &reasoner.evaluation.index,
                        &reasoner.evaluation.sequence,
                    )
                    .solve(
                        std::slice::from_ref(atom),
                        Some((0, Delta::Facts(delta))),
                        Binding::new(),
                    );
                for mut binding in matched {
                    binding.retain(|variable, _| outer.contains(variable));
                    if seen.insert(key(&binding)) {
                        seeds.push(binding);
                    }
                }
            }
        }
        seeds
    }

    /// What each solution concludes, once for each solution, without storing any
    fn tallying(&mut self, instances: Vec<(usize, Binding, bool)>) -> Vec<Triple> {
        self.reasoner.collect = Collect::Tally(Vec::new());
        for (index, solution, _) in instances {
            let rule = &self.rules[index];
            if let Err(error) = self.reasoner.fire(index, rule, vec![solution], &self.run) {
                self.error.get_or_insert(error);
            }
        }
        match std::mem::take(&mut self.reasoner.collect) {
            Collect::Tally(tally) => tally,
            _ => Vec::new(),
        }
    }

    /// Each distinct solution of the layer's rules over the store with a body fact in `positive`
    /// or a negated pattern matching a fact in `negated`, and whether a body fact found it
    fn touched(
        &mut self,
        stratum: usize,
        positive: &[Triple],
        negated: &[Triple],
    ) -> Vec<(usize, Binding, bool)> {
        let general = self.layers[stratum].general.clone();
        let mut instances = Vec::new();
        for index in general {
            let mut seen = HashSet::new();
            for (step, atom, _) in seeds_of(&self.rules[index], index) {
                let seed = Seed {
                    step,
                    atom,
                    delta: Delta::Facts(positive),
                };
                let rule = &self.rules[index];
                for solution in self.reasoner.solutions(rule, Some(seed), &self.run) {
                    if seen.insert(key(&solution)) {
                        instances.push((index, solution, true));
                    }
                }
            }
            let seeds = self.negated_seeds(index, negated);
            if seeds.is_empty() {
                continue;
            }
            let rule = &self.rules[index];
            let solutions =
                self.reasoner
                    .run_steps(&rule.steps, rule.ground, seeds, None, &self.run);
            for solution in solutions {
                if seen.insert(key(&solution)) {
                    instances.push((index, solution, false));
                }
            }
        }
        instances
    }

    /// Whether a solution of rule `index` holds over the store
    fn fires(&mut self, index: usize, solution: &Binding) -> bool {
        let rule = &self.rules[index];
        !self
            .reasoner
            .run_steps(
                &rule.steps,
                rule.ground,
                vec![solution.clone()],
                None,
                &self.run,
            )
            .is_empty()
    }

    /// What each group of a rule concludes over the store, by its key values: the group with
    /// `key`, or every group
    fn produce(&mut self, keyed: &Keyed, key: Option<&[u32]>) -> HashMap<Vec<u32>, Vec<Triple>> {
        let start: Binding = key
            .map(|key| {
                keyed
                    .keys
                    .iter()
                    .cloned()
                    .zip(key.iter().copied())
                    .collect()
            })
            .unwrap_or_default();
        let rule = &self.rules[keyed.rule];
        let solutions =
            self.reasoner
                .run_steps(&rule.steps, rule.ground, vec![start], None, &self.run);
        let mut parts: HashMap<Vec<u32>, Vec<Binding>> = HashMap::new();
        for solution in solutions {
            if let Some(key) = keyed.key_of(&solution) {
                parts.entry(key).or_default().push(solution);
            }
        }
        let mut produced = HashMap::new();
        for (key, part) in parts {
            let facts = self.collecting(Collect::Peek(HashSet::new()), |engine| {
                let index = keyed.rule;
                engine
                    .reasoner
                    .fire(index, &engine.rules[index], part, &engine.run)
            });
            if !facts.is_empty() {
                produced.insert(key, facts.into_iter().collect());
            }
        }
        produced
    }

    /// The keys of the groups whose rows `delta` can change: every row matching a fact of it,
    /// over the store as it is, which must hold both the old rows and the new
    fn affected(&mut self, keyed: &Keyed, delta: &[Triple]) -> HashSet<Vec<u32>> {
        let reasoner = &mut self.reasoner;
        let mut matcher = reasoner.context.matcher(
            &mut reasoner.store,
            &reasoner.evaluation.index,
            &reasoner.evaluation.sequence,
        );
        let only = |binding: &Binding, names: &[String]| -> Binding {
            names
                .iter()
                .filter_map(|name| binding.get(name).map(|&id| (name.clone(), id)))
                .collect()
        };
        let mut keys = HashSet::new();
        for (atom, group) in &keyed.seeds {
            let seeds = matcher.solve(
                std::slice::from_ref(atom),
                Some((0, Delta::Facts(delta))),
                Binding::new(),
            );
            for seed in seeds {
                // A group's row changes the solutions with its keys, whatever else they bind
                let starts = match group {
                    None => vec![seed],
                    Some(j) => {
                        let shape = &keyed.groups[*j];
                        let mut starts: Vec<Binding> = matcher
                            .solve(&shape.patterns, None, seed)
                            .iter()
                            .map(|row| only(row, &shape.keys))
                            .collect();
                        starts.dedup();
                        starts
                    }
                };
                for start in starts {
                    let mut rows = matcher.solve(&keyed.patterns, None, start);
                    // A group key no pattern outside binds comes from the group's own rows
                    for shape in &keyed.groups {
                        rows = rows
                            .into_iter()
                            .flat_map(|row| {
                                if shape.keys.iter().all(|key| row.contains_key(key)) {
                                    return vec![row];
                                }
                                matcher
                                    .solve(&shape.patterns, None, only(&row, &shape.keys))
                                    .into_iter()
                                    .map(|inner| {
                                        let mut row = row.clone();
                                        row.extend(only(&inner, &shape.keys));
                                        row
                                    })
                                    .collect()
                            })
                            .collect();
                    }
                    keys.extend(rows.iter().filter_map(|row| keyed.key_of(row)));
                }
            }
        }
        keys
    }
}

impl DredEngine for Engine {
    fn strata(&self) -> usize {
        self.layers.len()
    }

    fn is_monotone(&self, stratum: usize) -> bool {
        self.layers[stratum].monotone
    }

    fn affected_by(&self, stratum: usize, fact: &Triple) -> bool {
        let fits = |constant: Option<u32>, id: u32| constant.is_none_or(|c| c == id);
        self.layers[stratum].reads.iter().any(|[s, p, o]| {
            fits(*s, fact.subject) && fits(*p, fact.predicate) && fits(*o, fact.object)
        })
    }

    fn reads_base(&self, stratum: usize) -> bool {
        self.layers[stratum].reads_base
    }

    fn fire_seeded(&mut self, stratum: usize, delta: &[Triple]) -> Vec<Triple> {
        let general = self.layers[stratum].general.clone();
        self.collecting(Collect::Peek(HashSet::new()), |engine| {
            engine
                .reasoner
                .fire_delta(&engine.rules, &general, delta, &engine.run)
        })
        .into_iter()
        .collect()
    }

    fn fire_negated(&mut self, stratum: usize, delta: &[Triple], checked: bool) -> Vec<Triple> {
        let general = self.layers[stratum].general.clone();
        self.collecting(Collect::Peek(HashSet::new()), |engine| {
            for index in general {
                let seeds = engine.negated_seeds(index, delta);
                if seeds.is_empty() {
                    continue;
                }
                let rule = &engine.rules[index];
                let steps: Vec<Step> = if checked {
                    rule.steps.clone()
                } else {
                    rule.steps
                        .iter()
                        .filter(|step| !matches!(step, Step::Not { .. }))
                        .cloned()
                        .collect()
                };
                let solutions =
                    engine
                        .reasoner
                        .run_steps(&steps, rule.ground, seeds, None, &engine.run);
                engine.reasoner.fire(index, rule, solutions, &engine.run)?;
            }
            Ok(())
        })
        .into_iter()
        .collect()
    }

    fn is_recursive(&self, stratum: usize) -> bool {
        self.layers[stratum]
            .general
            .iter()
            .any(|&index| self.recursive[index])
    }

    fn count_changes(
        &mut self,
        stratum: usize,
        added: &[Triple],
        removed: &[Triple],
    ) -> Option<(Vec<Triple>, Vec<Triple>)> {
        // A `NOT` holds patterns and filters, so a changed fact it matches may leave it as it was:
        // an instance found only through one is checked in the other state too
        let mut started = self.touched(stratum, added, removed);
        let stopped = with_old_store(self, added, removed, |engine| {
            started
                .retain(|(index, solution, positive)| *positive || !engine.fires(*index, solution));
            engine.touched(stratum, removed, added)
        });
        let stopped = stopped
            .into_iter()
            .filter(|(index, solution, positive)| *positive || !self.fires(*index, solution))
            .collect();
        let started = self.tallying(started);
        let stopped = self.tallying(stopped);
        Some((started, stopped))
    }

    fn instances(&mut self, stratum: usize) -> Option<Vec<Triple>> {
        let general = self.layers[stratum].general.clone();
        let mut instances = Vec::new();
        for index in general {
            let rule = &self.rules[index];
            for solution in self.reasoner.solutions(rule, None, &self.run) {
                instances.push((index, solution, true));
            }
        }
        Some(self.tallying(instances))
    }

    fn derivations(
        &mut self,
        stratum: usize,
        fact: &Triple,
        rules: Rules,
        visit: &mut dyn FnMut(&[Triple]) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        for &index in &self.layers[stratum].general {
            let wanted = match rules {
                Rules::All => true,
                Rules::Recursive => self.recursive[index],
                Rules::Nonrecursive => !self.recursive[index],
            };
            if !wanted {
                continue;
            }
            let rule = &self.rules[index];
            let reasoner = &mut self.reasoner;
            if let Some(rows) = &rule.rows {
                for start in rows.plan.rows_concluding(fact) {
                    let join = RowJoin {
                        facts: &reasoner.evaluation.index,
                        sequence: &reasoner.evaluation.sequence,
                        ordered: false,
                    };
                    let concludes = |row: &[u32]| rows.plan.conclusion(row).contains(fact);
                    if rows.filters.is_empty() {
                        join.each_extending(&rows.plan, start, &mut |row| {
                            if concludes(row) {
                                visit(&rows.plan.premises(row))
                            } else {
                                ControlFlow::Continue(())
                            }
                        })?;
                        continue;
                    }
                    // Filters need the reasoner while the join holds its index, so the rows
                    // are gathered first
                    let mut found = Vec::new();
                    let _ = join.each_extending(&rows.plan, start, &mut |row| {
                        if concludes(row) {
                            found.push(row.to_vec());
                        }
                        ControlFlow::Continue(())
                    });
                    for row in found {
                        let solution = RowSolution {
                            plan: &rows.plan,
                            row: &row,
                        };
                        let kept = rows.filters.iter().all(|filter| {
                            reasoner
                                .value(filter, &solution, &self.run)
                                .is_some_and(|v| ebv(&v) == Ok(true))
                        });
                        if kept {
                            visit(&rows.plan.premises(&row))?;
                        }
                    }
                }
                continue;
            }
            for atom in &rule.head {
                let bindings: Vec<Binding> = reasoner
                    .context
                    .matcher(
                        &mut reasoner.store,
                        &reasoner.evaluation.index,
                        &reasoner.evaluation.sequence,
                    )
                    .solve(
                        std::slice::from_ref(atom),
                        Some((0, Delta::Facts(std::slice::from_ref(fact)))),
                        Binding::new(),
                    );
                if bindings.is_empty() {
                    continue;
                }
                for solution in
                    reasoner.run_steps(&rule.steps, rule.ground, bindings, None, &self.run)
                {
                    let mut ground = |atom: &Atom| {
                        let mut at = |position| {
                            instantiate(
                                &mut reasoner.store,
                                &mut reasoner.fresh,
                                "_:kolibrie-srl-dred-",
                                position,
                                &solution,
                                &mut HashMap::new(),
                            )
                        };
                        Some(Triple {
                            subject: at(&atom.subject)?,
                            predicate: at(&atom.predicate)?,
                            object: at(&atom.object)?,
                        })
                    };
                    if !rule
                        .head
                        .iter()
                        .any(|atom| ground(atom).as_ref() == Some(fact))
                    {
                        continue;
                    }
                    let body: Option<Vec<Triple>> = rule
                        .steps
                        .iter()
                        .flat_map(|step| match step {
                            Step::Match(atoms) => atoms.as_slice(),
                            _ => &[],
                        })
                        .map(&mut ground)
                        .collect();
                    if let Some(body) = body {
                        visit(&body)?;
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn recompute(&mut self, stratum: usize) -> Vec<Triple> {
        if self.layers[stratum].data {
            for triple in self.data.clone() {
                self.reasoner.evaluation.insert(triple);
            }
            return self.data.clone();
        }
        if let Some(mut layer) = self.keyed[stratum].take() {
            layer.support.clear();
            let mut concluded = TripleSet::default();
            for keyed in &mut layer.rules {
                keyed.produced = self.produce(keyed, None);
                for fact in keyed.produced.values().flatten() {
                    *layer.support.entry(fact.clone()).or_insert(0) += 1;
                    concluded.insert(fact.clone());
                }
            }
            for fact in &concluded {
                self.reasoner.evaluation.insert(fact.clone());
            }
            self.keyed[stratum] = Some(layer);
            return concluded.into_iter().collect();
        }
        let once = self.layers[stratum].once.clone();
        let general = self.layers[stratum].general.clone();
        self.collecting(Collect::Record(HashSet::new()), |engine| {
            let reasoner = &mut engine.reasoner;
            for &index in &once {
                let rule = &engine.rules[index];
                let solutions = reasoner.solutions(rule, None, &engine.run);
                reasoner.fire(index, rule, solutions, &engine.run)?;
            }
            reasoner.saturate(&engine.rules, &general, &general, &engine.run)
        })
        .into_iter()
        .collect()
    }

    fn maintain_groups(
        &mut self,
        stratum: usize,
        added: &[Triple],
        removed: &[Triple],
    ) -> Option<Change> {
        let mut layer = self.keyed[stratum].take()?;
        // Rows that held before the change are found with what left the store put back
        let restored: Vec<Triple> = removed
            .iter()
            .filter(|fact| self.reasoner.evaluation.insert((*fact).clone()))
            .cloned()
            .collect();
        let delta: Vec<Triple> = added.iter().chain(removed).cloned().collect();
        let affected: Vec<HashSet<Vec<u32>>> = layer
            .rules
            .iter()
            .map(|keyed| self.affected(keyed, &delta))
            .collect();
        for fact in &restored {
            self.reasoner.evaluation.remove(fact);
        }

        // Whether each fact a regrouped group concludes, or concluded, had support before
        let mut held: HashMap<Triple, bool> = HashMap::new();
        let KeyedLayer { rules, support } = &mut layer;
        for (keyed, keys) in rules.iter_mut().zip(affected) {
            for key in keys {
                let now = self
                    .produce(keyed, Some(&key))
                    .remove(&key)
                    .unwrap_or_default();
                for fact in keyed.produced.remove(&key).unwrap_or_default() {
                    held.entry(fact.clone()).or_insert(true);
                    if let Some(count) = support.get_mut(&fact) {
                        *count -= 1;
                        if *count == 0 {
                            support.remove(&fact);
                        }
                    }
                }
                for fact in &now {
                    held.entry(fact.clone())
                        .or_insert_with(|| support.contains_key(fact));
                    *support.entry(fact.clone()).or_insert(0) += 1;
                }
                if !now.is_empty() {
                    keyed.produced.insert(key, now);
                }
            }
        }
        let mut change = Change::default();
        for (fact, before) in held {
            match (before, support.contains_key(&fact)) {
                (false, true) => change.added.push(fact),
                (true, false) => change.removed.push(fact),
                _ => {}
            }
        }
        change.added.sort();
        change.removed.sort();
        self.keyed[stratum] = Some(layer);
        Some(change)
    }

    fn contains(&self, fact: &Triple) -> bool {
        self.reasoner.evaluation.sequence.contains_key(fact)
    }

    fn insert(&mut self, fact: &Triple) -> bool {
        self.reasoner.evaluation.insert(fact.clone())
    }

    fn remove(&mut self, fact: &Triple) -> bool {
        self.reasoner.evaluation.remove(fact)
    }
}

/// A rule set re-derived from scratch on every change
#[derive(Debug)]
struct FromScratch {
    set: RuleSet,
    stratification: Stratification,
    limits: crate::reasoner::Limits,
    clock: Option<(i64, u32)>,
    store: TermStore,
    base: TripleSet,
    facts: TripleSet,
}

impl FromScratch {
    fn run(&mut self) -> Result<(), N3Error> {
        let mut reasoner = SrlReasoner::with_store(std::mem::take(&mut self.store));
        reasoner.limits = self.limits.clone();
        if let Some(clock) = self.clock {
            let _ = reasoner.context.clock.set(clock);
        }
        let base: Vec<Triple> = self.base.iter().cloned().collect();
        reasoner.load_triples(&base);
        let result = reasoner
            .infer_with(&self.set, self.stratification)
            .map(|_| ());
        let mut facts = TripleSet::default();
        reasoner.take_facts().for_each_quad_in_graph(
            shared::dataset_index::GraphId::Default,
            |s, p, o| {
                facts.insert(Triple {
                    subject: s,
                    predicate: p,
                    object: o,
                });
            },
        );
        self.store = std::mem::take(&mut reasoner.store);
        self.facts = facts;
        result
    }
}
