/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Evaluates a stratified SPARQL 1.2 RL rule set over Kolibrie's term store and dataset index

use super::analyze::{chain_strata, stratify, Stratification, Stratum};
use super::expr::{ebv, evaluate, sort_order, Context, Solution};
use super::value::{Arith, Num};
use super::vars::{expr_vars, statement_vars};
use super::wellformed;
use crate::error::N3Error;
use crate::matcher::{
    atom_constants, shape_of, Delta, DeltaGroups, MatchContext, Sequence, Vocabulary,
};
use crate::reasoner::{instantiate, Limits};
use crate::rows::{RowJoin, RowPlan};
use crate::rules::{compile_atoms, Atom, N3Rule};
use crate::syntax::srl::{Aggregate, AggregateFunction, Element, Expr, RuleSet};
use crate::syntax::{Document, Node, Statement};
use crate::terms::TermStore;
use shared::dataset_index::{DatasetIndex, GraphId};
use shared::terms::Binding;
use shared::triple::Triple;
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};

pub(super) mod dred;

/// Most new facts a round scans directly before it groups them by premise shape instead
const SCAN_LIMIT: usize = 64;

/// One step of a compiled rule body, evaluated in source order
#[derive(Debug, Clone)]
pub(crate) enum Step {
    Match(Vec<Atom>),
    Filter(Expr),
    Assign(String, Expr),
    Not {
        ground: bool,
        steps: Vec<Step>,
    },
    Group {
        keys: Vec<String>,
        steps: Vec<Step>,
        aggregates: Vec<Aggregate>,
    },
}

/// A rule compiled against the term store
#[derive(Debug)]
pub(crate) struct Compiled {
    pub(crate) ground: bool,
    pub(crate) steps: Vec<Step>,
    pub(crate) head: Vec<Atom>,
    /// The rule as a join over rows of ids, when its body is triple patterns and filters
    rows: Option<Rows>,
}

/// A rule of triple patterns and filters, compiled for joins over rows of ids
#[derive(Debug)]
struct Rows {
    plan: RowPlan,
    filters: Vec<Expr>,
}

/// One row of a row join, read as a solution
struct RowSolution<'a> {
    plan: &'a RowPlan,
    row: &'a [u32],
}

impl Solution for RowSolution<'_> {
    fn value(&self, name: &str) -> Option<u32> {
        self.plan.column(name).map(|i| self.row[i])
    }
}

/// Where a semi-naive round seeds a rule: one top-level atom, matched against the new facts
#[derive(Clone, Copy)]
pub(crate) struct Seed<'d> {
    step: usize,
    atom: usize,
    delta: Delta<'d>,
}

/// A fact base with the order its facts were added in
#[derive(Debug, Default)]
struct Graph {
    index: DatasetIndex,
    sequence: Sequence,
    order: Vec<Triple>,
}

impl Graph {
    fn insert(&mut self, triple: Triple) -> bool {
        if self.sequence.contains_key(&triple) {
            return false;
        }
        self.sequence.insert(triple.clone(), self.order.len());
        self.index.insert(&triple);
        self.order.push(triple);
        true
    }

    /// Takes a triple out; `order` keeps a stale entry until [`Graph::compact`]
    fn remove(&mut self, triple: &Triple) -> bool {
        if self.sequence.remove(triple).is_none() {
            return false;
        }
        self.index.delete(triple);
        true
    }

    /// Drops the stale entries removals left in `order` once they outnumber the live ones
    fn compact(&mut self) {
        if self.order.len() <= 2 * self.sequence.len() {
            return;
        }
        let mut live: Vec<(usize, Triple)> = self
            .sequence
            .iter()
            .map(|(t, &at)| (at, t.clone()))
            .collect();
        live.sort_unstable();
        self.order.clear();
        for (at, (_, triple)) in live.into_iter().enumerate() {
            self.sequence.insert(triple.clone(), at);
            self.order.push(triple);
        }
    }
}

/// What [`SrlReasoner::commit`] does with the triples it is handed besides adding them
#[derive(Debug, Default)]
enum Collect {
    /// Only adds them
    #[default]
    Off,
    /// Adds them and records every one, new or not
    Record(HashSet<Triple>),
    /// Records them without adding any
    Peek(HashSet<Triple>),
    /// Records every one without adding any, once for each solution concluding it
    Tally(Vec<Triple>),
}

/// The witnesses of head blank nodes, by rule index and solution
type Skolems = HashMap<(usize, Vec<(String, u32)>), HashMap<String, u32>>;

/// Evaluates SPARQL 1.2 RL rule sets over a base graph, keeping what they infer apart from it
#[derive(Debug, Default)]
pub struct SrlReasoner {
    /// The term dictionary and compound-term structure
    pub store: TermStore,
    /// The base graph, the DATA blocks' triples and every inferred triple
    evaluation: Graph,
    /// The base graph alone, built when a rule matches it with GROUND
    base: Option<Graph>,
    pub(crate) inferred: Vec<Triple>,
    context: MatchContext,
    fresh: usize,
    /// The witnesses each firing gave its head blank nodes, by rule and solution, when blank
    /// nodes are Skolem terms of their firing
    skolems: Option<Skolems>,
    /// Budgets for [`SrlReasoner::infer`]
    pub limits: Limits,
    pub(crate) proofs: Option<Proofs>,
    collect: Collect,
}

/// What a proof of a run needs: how each inferred triple was first derived, where input facts
/// came from, and the rules as compiled and stratified
#[derive(Debug, Default)]
pub(crate) struct Proofs {
    pub(crate) derivations: HashMap<Triple, (usize, Binding)>,
    pub(crate) labels: HashMap<Triple, String>,
    pub(crate) source_label: String,
    pub(crate) data: HashSet<Triple>,
    pub(crate) graphs: Vec<(String, Option<String>)>,
    pub(crate) graph_link: String,
    pub(crate) run: Option<ProvedRun>,
}

/// A rule set as it was evaluated, for writing a proof of its run
#[derive(Debug)]
pub(crate) struct ProvedRun {
    pub(crate) set: RuleSet,
    pub(crate) rules: Vec<Compiled>,
    pub(crate) run: Run,
    pub(crate) strata: Vec<usize>,
}

impl SrlReasoner {
    /// An empty reasoner with default limits
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty reasoner over an existing term store, so ids carry over in both directions
    pub fn with_store(store: TermStore) -> Self {
        Self {
            store,
            ..Self::default()
        }
    }

    /// Fixes the instant `NOW()` reports, in milliseconds since the Unix epoch
    pub fn pin_clock(&mut self, millis: i64) {
        let _ = self
            .context
            .clock
            .set((millis.div_euclid(1000), millis.rem_euclid(1000) as u32));
    }

    /// Keeps what a proof of the next run needs; call it before loading, so input facts keep their
    /// source labels
    pub fn enable_proofs(&mut self) {
        self.proofs.get_or_insert_with(|| Proofs {
            source_label: "the base graph".to_string(),
            ..Proofs::default()
        });
    }

    /// Names the source the facts loaded next come from, as a proof attributes them
    pub fn set_source_label(&mut self, label: impl Into<String>) {
        if let Some(proofs) = self.proofs.as_mut() {
            proofs.source_label = label.into();
        }
    }

    /// Adds a document's statements to the base graph
    ///
    /// # Errors
    /// Returns [`N3Error::Unsupported`] for a statement with a variable or a formula that is not
    /// one triple
    pub fn load(&mut self, document: &Document) -> Result<(), N3Error> {
        for statement in &document.statements {
            if !statement.is_ground() || has_formula_set(statement) {
                return Err(N3Error::unsupported(format!(
                    "a base graph statement that is not an RDF triple: {statement}"
                )));
            }
            let triple = self.store.encode_statement(statement);
            if let Some(proofs) = self.proofs.as_mut() {
                proofs
                    .labels
                    .entry(triple.clone())
                    .or_insert_with(|| proofs.source_label.clone());
            }
            self.evaluation.insert(triple);
        }
        Ok(())
    }

    /// Adds already-encoded triples to the base graph
    pub fn load_triples(&mut self, triples: &[Triple]) {
        for triple in triples {
            self.evaluation.insert(triple.clone());
        }
    }

    /// Takes the default graph of `index` as the base graph, after any facts loaded before
    pub fn adopt_facts(&mut self, mut index: DatasetIndex) {
        for triple in &self.evaluation.order {
            index.insert(triple);
        }
        let mut graph = Graph::default();
        index.for_each_quad_in_graph(GraphId::Default, |subject, predicate, object| {
            let triple = Triple {
                subject,
                predicate,
                object,
            };
            if !graph.sequence.contains_key(&triple) {
                graph.sequence.insert(triple.clone(), graph.order.len());
                graph.order.push(triple);
            }
        });
        graph.index = index;
        self.evaluation = graph;
    }

    /// Hands back the index holding the base graph and everything inferred, leaving none
    pub fn take_facts(&mut self) -> DatasetIndex {
        self.base = None;
        std::mem::take(&mut self.evaluation).index
    }

    /// The inferred triples: DATA triples not in the base graph and what the rules derived, in
    /// the order they were added
    pub fn inferred(&self) -> &[Triple] {
        &self.inferred
    }

    /// The inferred triples as statements
    pub fn inferred_statements(&self) -> Vec<Statement> {
        self.inferred
            .iter()
            .map(|t| self.store.statement(t))
            .collect()
    }

    /// Checks, stratifies and evaluates a rule set, returning the inferred triples
    ///
    /// # Errors
    /// Returns [`N3Error::NotWellFormed`] or [`N3Error::Unstratifiable`] for a rule set the
    /// specification gives no outcome, [`N3Error::Unsupported`] for `IMPORTS`, and
    /// [`N3Error::Limit`] when evaluation outgrows [`SrlReasoner::limits`]
    pub fn infer(&mut self, set: &RuleSet) -> Result<&[Triple], N3Error> {
        self.infer_with(set, Stratification::Spec)
    }

    /// Checks, stratifies with `stratification` and evaluates a rule set
    ///
    /// # Errors
    /// As [`SrlReasoner::infer`]
    pub fn infer_with(
        &mut self,
        set: &RuleSet,
        stratification: Stratification,
    ) -> Result<&[Triple], N3Error> {
        match stratification {
            Stratification::Spec => {
                let strata = stratify(set)?;
                self.infer_strata(set, &strata)
            }
            Stratification::Chains => {
                let ranks = chain_strata(set)?;
                let (rules, run) = self.prepare(set)?;
                self.skolems = Some(HashMap::new());
                let top = ranks.iter().copied().max().unwrap_or(0);
                let result = (0..=top).try_for_each(|rank| {
                    let starting: Vec<usize> =
                        (0..rules.len()).filter(|&i| ranks[i] == rank).collect();
                    let active: Vec<usize> =
                        (0..rules.len()).filter(|&i| ranks[i] <= rank).collect();
                    self.saturate(&rules, &starting, &active, &run)
                });
                self.skolems = None;
                self.keep_for_proof(set, rules, run, ranks);
                result.map(|()| self.inferred.as_slice())
            }
        }
    }

    /// Evaluates a rule set in the given strata, which must respect its dependencies
    ///
    /// # Errors
    /// As [`SrlReasoner::infer`]
    pub fn infer_strata(
        &mut self,
        set: &RuleSet,
        strata: &[Stratum],
    ) -> Result<&[Triple], N3Error> {
        let (rules, run) = self.prepare(set)?;
        let mut levels = vec![0; rules.len()];
        for (level, stratum) in strata.iter().enumerate() {
            for &index in stratum.once.iter().chain(&stratum.general) {
                levels[index] = level;
            }
        }
        let result = strata.iter().try_for_each(|stratum| {
            for &index in &stratum.once {
                let solutions = self.solutions(&rules[index], None, &run);
                self.fire(index, &rules[index], solutions, &run)?;
            }
            self.saturate(&rules, &stratum.general, &stratum.general, &run)
        });
        self.keep_for_proof(set, rules, run, levels);
        result.map(|()| self.inferred.as_slice())
    }

    /// Keeps a rule set as evaluated, when proofs are on
    fn keep_for_proof(
        &mut self,
        set: &RuleSet,
        rules: Vec<Compiled>,
        run: Run,
        strata: Vec<usize>,
    ) {
        if let Some(proofs) = self.proofs.as_mut() {
            proofs.run = Some(ProvedRun {
                set: set.clone(),
                rules,
                run,
                strata,
            });
        }
    }

    /// Checks and compiles a rule set and adds its DATA triples
    fn prepare(&mut self, set: &RuleSet) -> Result<(Vec<Compiled>, Run), N3Error> {
        if let Some(import) = set.imports.first() {
            return Err(N3Error::unsupported(format!("IMPORTS <{import}>")));
        }
        super::windows::refuse_windows(set)?;
        wellformed::check(set)?;
        let rules: Vec<Compiled> = set.rules.iter().map(|r| self.compile(r)).collect();
        let reads_base = set.rules.iter().any(reads_base_graph);
        self.base = reads_base.then(|| {
            let mut base = Graph::default();
            for triple in &self.evaluation.order {
                base.insert(triple.clone());
            }
            base
        });
        for statement in &set.data {
            let triple = self.store.encode_statement(statement);
            if let Some(proofs) = self.proofs.as_mut() {
                proofs.data.insert(triple.clone());
            }
            if self.evaluation.insert(triple.clone()) {
                self.inferred.push(triple);
            }
        }
        let (seconds, millis) = *self.context.clock.get_or_init(|| {
            let elapsed = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default();
            (elapsed.as_secs() as i64, elapsed.subsec_millis())
        });
        let run = Run {
            base: set.base.clone(),
            now: shared::expr::numeric::format_utc(seconds, millis),
            nonce: format!("{}", shared::rdf_term::next_document_scope()),
        };
        Ok((rules, run))
    }

    /// Evaluates the `starting` rules once in full, then the `general` rules on each round's
    /// new facts until a round derives nothing new
    fn saturate(
        &mut self,
        rules: &[Compiled],
        starting: &[usize],
        general: &[usize],
        run: &Run,
    ) -> Result<(), N3Error> {
        let mut since = self.evaluation.order.len();
        for &index in starting {
            if self.fire_rows(index, &rules[index], None, run)? {
                continue;
            }
            let solutions = self.solutions(&rules[index], None, run);
            self.fire(index, &rules[index], solutions, run)?;
        }
        let mut rounds = 0;
        while self.evaluation.order.len() > since {
            rounds += 1;
            if rounds > self.limits.max_rounds {
                return Err(N3Error::Limit(format!("{} rounds", self.limits.max_rounds)));
            }
            let delta: Vec<Triple> = self.evaluation.order[since..].to_vec();
            since = self.evaluation.order.len();
            self.fire_delta(rules, general, &delta, run)?;
        }
        Ok(())
    }

    /// Fires the `general` rules on every solution with a top-level atom matched in `delta`
    fn fire_delta(
        &mut self,
        rules: &[Compiled],
        general: &[usize],
        delta: &[Triple],
        run: &Run,
    ) -> Result<(), N3Error> {
        let shapes: BTreeSet<u8> = general
            .iter()
            .flat_map(|&i| seeds_of(&rules[i], i))
            .map(|(step, atom, rule)| {
                let Step::Match(atoms) = &rules[rule].steps[step] else {
                    unreachable!("seeds name match steps");
                };
                shape_of(atom_constants(&atoms[atom]))
            })
            .collect();
        let groups = (delta.len() > SCAN_LIMIT).then(|| DeltaGroups::new(delta, &shapes));
        let delta = match &groups {
            Some(groups) => Delta::Grouped(groups),
            None => Delta::Facts(delta),
        };
        for &index in general {
            let rule = &rules[index];
            if self.fire_rows(index, rule, Some(delta), run)? {
                continue;
            }
            // A solution found twice gives the same triples, unless its blank nodes are
            // Skolem terms minted per firing, so only then are solutions deduplicated
            let dedup = self.skolems.is_some();
            let mut seen: HashSet<Vec<(String, u32)>> = HashSet::new();
            let mut solutions = Vec::new();
            for (step, atom, _) in seeds_of(rule, index) {
                let seed = Seed { step, atom, delta };
                for binding in self.solutions(rule, Some(seed), run) {
                    if !dedup || seen.insert(key(&binding)) {
                        solutions.push(binding);
                    }
                }
            }
            self.fire(index, rule, solutions, run)?;
        }
        Ok(())
    }

    /// Evaluates a rule as a row join, on the new facts when `delta` is given; false when the
    /// rule has no row plan
    fn fire_rows(
        &mut self,
        index: usize,
        rule: &Compiled,
        delta: Option<Delta<'_>>,
        run: &Run,
    ) -> Result<bool, N3Error> {
        let Some(rows) = &rule.rows else {
            return Ok(false);
        };
        // A rule set's outcome is a set of triples, so the join order of facts does not matter
        let join = RowJoin {
            facts: &self.evaluation.index,
            sequence: &self.evaluation.sequence,
            ordered: false,
        };
        let solutions = match delta {
            Some(delta) => join.solutions(&rows.plan, delta, false),
            None => join.solutions(&rows.plan, Delta::Facts(&[]), true),
        };
        let mut out = Vec::new();
        let mut kept_rows = Vec::new();
        for row in solutions {
            let solution = RowSolution {
                plan: &rows.plan,
                row: &row,
            };
            let kept = rows.filters.iter().all(|filter| {
                self.value(filter, &solution, run)
                    .is_some_and(|v| ebv(&v) == Ok(true))
            });
            if kept {
                let origin = kept_rows.len();
                out.extend(rows.plan.conclusion(&row).into_iter().map(|t| (t, origin)));
                kept_rows.push(row);
            }
        }
        self.commit(index, out, |origin| rows.plan.binding(&kept_rows[origin]))?;
        Ok(true)
    }

    /// Adds new triples, each with the solution of rule `rule` it came from, to the evaluation
    /// graph and the inference graph, recording how each was derived when proofs are on
    fn commit(
        &mut self,
        rule: usize,
        triples: Vec<(Triple, usize)>,
        solution: impl Fn(usize) -> Binding,
    ) -> Result<(), N3Error> {
        match &mut self.collect {
            Collect::Off => {}
            Collect::Record(seen) => seen.extend(triples.iter().map(|(t, _)| t.clone())),
            Collect::Peek(seen) => {
                seen.extend(triples.into_iter().map(|(t, _)| t));
                return Ok(());
            }
            Collect::Tally(seen) => {
                seen.extend(triples.into_iter().map(|(t, _)| t));
                return Ok(());
            }
        }
        for (triple, origin) in triples {
            if self.evaluation.insert(triple.clone()) {
                if let Some(proofs) = self.proofs.as_mut() {
                    proofs
                        .derivations
                        .insert(triple.clone(), (rule, solution(origin)));
                }
                self.inferred.push(triple);
            }
        }
        if self.evaluation.sequence.len() > self.limits.max_facts {
            return Err(N3Error::Limit(format!("{} facts", self.limits.max_facts)));
        }
        Ok(())
    }

    /// Adds the head triples of every solution, each with fresh blank nodes, or with the same
    /// ones for the same solution when blank nodes are Skolem terms
    fn fire(
        &mut self,
        index: usize,
        rule: &Compiled,
        solutions: Vec<Binding>,
        run: &Run,
    ) -> Result<(), N3Error> {
        let prefix = format!("_:kolibrie-srl-{}-.e", run.nonce);
        let mut out = Vec::new();
        for (origin, binding) in solutions.iter().enumerate() {
            let firing = (index, key(binding));
            let mut witnesses = self
                .skolems
                .as_ref()
                .and_then(|memo| memo.get(&firing).cloned())
                .unwrap_or_default();
            for atom in &rule.head {
                let mut at = |p| {
                    instantiate(
                        &mut self.store,
                        &mut self.fresh,
                        &prefix,
                        p,
                        binding,
                        &mut witnesses,
                    )
                };
                let (Some(subject), Some(predicate), Some(object)) =
                    (at(&atom.subject), at(&atom.predicate), at(&atom.object))
                else {
                    continue;
                };
                out.push((
                    Triple {
                        subject,
                        predicate,
                        object,
                    },
                    origin,
                ));
            }
            if let Some(memo) = self.skolems.as_mut() {
                memo.insert(firing, witnesses);
            }
        }
        self.commit(index, out, |origin| solutions[origin].clone())
    }

    /// The solutions of a rule body, every one when `seed` is absent
    fn solutions(&mut self, rule: &Compiled, seed: Option<Seed<'_>>, run: &Run) -> Vec<Binding> {
        self.run_steps(&rule.steps, rule.ground, vec![Binding::new()], seed, run)
    }

    pub(crate) fn run_steps(
        &mut self,
        steps: &[Step],
        ground: bool,
        mut solutions: Vec<Binding>,
        seed: Option<Seed<'_>>,
        run: &Run,
    ) -> Vec<Binding> {
        for (index, step) in steps.iter().enumerate() {
            if solutions.is_empty() {
                break;
            }
            solutions = match step {
                Step::Match(atoms) => {
                    let here = seed.filter(|s| s.step == index).map(|s| (s.atom, s.delta));
                    let graph = match (&self.base, ground) {
                        (Some(base), true) => base,
                        _ => &self.evaluation,
                    };
                    let mut matcher =
                        self.context
                            .matcher(&mut self.store, &graph.index, &graph.sequence);
                    solutions
                        .into_iter()
                        .flat_map(|b| matcher.solve(atoms, here, b))
                        .collect()
                }
                Step::Filter(expr) => solutions
                    .into_iter()
                    .filter(|b| {
                        self.value(expr, b, run)
                            .is_some_and(|v| ebv(&v) == Ok(true))
                    })
                    .collect(),
                Step::Assign(var, expr) => {
                    let mut out = Vec::with_capacity(solutions.len());
                    for mut binding in solutions {
                        if let Some(value) = self.value(expr, &binding, run) {
                            let id = self.store.encode(&value);
                            binding.insert(var.clone(), id);
                            out.push(binding);
                        }
                    }
                    out
                }
                Step::Not {
                    ground: inner_ground,
                    steps: inner,
                } => solutions
                    .into_iter()
                    .filter(|b| {
                        self.run_steps(inner, ground || *inner_ground, vec![b.clone()], None, run)
                            .is_empty()
                    })
                    .collect(),
                Step::Group {
                    keys,
                    steps: inner,
                    aggregates,
                } => self.group(keys, inner, aggregates, ground, solutions, run),
            };
        }
        solutions
    }

    /// Evaluates an expression, `None` on an error
    fn value(&mut self, expr: &Expr, binding: &dyn Solution, run: &Run) -> Option<Node> {
        let mut context = Context {
            store: &self.store,
            base: run.base.as_deref(),
            now: &run.now,
            fresh: &mut self.fresh,
            nonce: &run.nonce,
            bnodes: HashMap::new(),
        };
        evaluate(expr, binding, &mut context).ok()
    }

    /// `GROUP`: the pattern per incoming solution's keys, partitioned by key, aggregated
    fn group(
        &mut self,
        keys: &[String],
        steps: &[Step],
        aggregates: &[Aggregate],
        ground: bool,
        solutions: Vec<Binding>,
        run: &Run,
    ) -> Vec<Binding> {
        let mut cache: HashMap<Vec<(String, u32)>, Vec<Binding>> = HashMap::new();
        let mut out = Vec::new();
        for binding in solutions {
            let restricted: Binding = keys
                .iter()
                .filter_map(|k| binding.get(k).map(|&v| (k.clone(), v)))
                .collect();
            let cache_key = key(&restricted);
            if !cache.contains_key(&cache_key) {
                let rows = self.run_steps(steps, ground, vec![restricted], None, run);
                let groups = self.aggregate(keys, aggregates, rows);
                cache.insert(cache_key.clone(), groups);
            }
            for group in &cache[&cache_key] {
                let mut merged = binding.clone();
                let compatible = group
                    .iter()
                    .all(|(name, id)| merged.get(name).is_none_or(|bound| bound == id));
                if compatible {
                    merged.extend(group.iter().map(|(k, v)| (k.clone(), *v)));
                    out.push(merged);
                }
            }
        }
        out
    }

    /// Each group's key values and aggregation results; a group whose aggregate errs is dropped
    fn aggregate(
        &mut self,
        keys: &[String],
        aggregates: &[Aggregate],
        rows: Vec<Binding>,
    ) -> Vec<Binding> {
        let mut partitions: Vec<(Vec<Option<u32>>, Vec<Binding>)> = Vec::new();
        if keys.is_empty() {
            partitions.push((Vec::new(), rows));
        } else {
            let mut position: HashMap<Vec<Option<u32>>, usize> = HashMap::new();
            for row in rows {
                let values: Vec<Option<u32>> = keys.iter().map(|k| row.get(k).copied()).collect();
                let at = *position.entry(values.clone()).or_insert_with(|| {
                    partitions.push((values, Vec::new()));
                    partitions.len() - 1
                });
                partitions[at].1.push(row);
            }
        }
        let mut out = Vec::new();
        'groups: for (values, rows) in partitions {
            let mut group: Binding = keys
                .iter()
                .zip(values)
                .filter_map(|(k, v)| v.map(|v| (k.clone(), v)))
                .collect();
            for aggregate in aggregates {
                let Some(result) = self.aggregate_one(aggregate, &rows) else {
                    continue 'groups;
                };
                let id = self.store.encode(&result);
                group.insert(aggregate.var.clone(), id);
            }
            out.push(group);
        }
        out
    }

    fn aggregate_one(&self, aggregate: &Aggregate, rows: &[Binding]) -> Option<Node> {
        let mut values: Vec<u32> = match &aggregate.argument {
            None => {
                let count = if aggregate.distinct {
                    rows.iter().map(key).collect::<HashSet<_>>().len()
                } else {
                    rows.len()
                };
                return Some(Num::Integer(count.into()).literal());
            }
            Some(var) => rows.iter().filter_map(|r| r.get(var).copied()).collect(),
        };
        if aggregate.distinct {
            let mut seen = HashSet::new();
            values.retain(|v| seen.insert(*v));
        }
        let nodes: Vec<Node> = values.iter().map(|&id| self.store.node(id)).collect();
        match aggregate.function {
            AggregateFunction::Count => Some(Num::Integer(nodes.len().into()).literal()),
            AggregateFunction::Sum => {
                let mut total = Num::Integer(0.into());
                for node in &nodes {
                    total = total.apply(Arith::Add, &Num::of(node)?)?;
                }
                Some(total.literal())
            }
            AggregateFunction::Min | AggregateFunction::Max => {
                let wanted = if aggregate.function == AggregateFunction::Min {
                    Ordering::Less
                } else {
                    Ordering::Greater
                };
                nodes.into_iter().reduce(|best, n| {
                    if sort_order(&n, &best) == wanted {
                        n
                    } else {
                        best
                    }
                })
            }
        }
    }

    fn compile(&mut self, rule: &crate::syntax::srl::Rule) -> Compiled {
        let steps = self.compile_steps(&rule.body);
        let mut bound = BTreeSet::new();
        body_vars(&rule.body, &mut bound);
        let head = compile_atoms(&mut self.store, &rule.head, true, Some(&bound));
        let rows = (!rule.ground).then(|| row_plan(&steps, &head)).flatten();
        Compiled {
            ground: rule.ground,
            steps,
            head,
            rows,
        }
    }

    fn compile_steps(&mut self, elements: &[Element]) -> Vec<Step> {
        elements
            .iter()
            .map(|element| match element {
                Element::Triples(block) => {
                    Step::Match(compile_atoms(&mut self.store, &block.triples, false, None))
                }
                Element::Filter(expr) => Step::Filter(expr.clone()),
                Element::Assign { var, expr } => Step::Assign(var.clone(), expr.clone()),
                Element::Negation(negation) => Step::Not {
                    ground: negation.ground,
                    steps: self.compile_steps(&negation.elements),
                },
                Element::Group(group) => Step::Group {
                    keys: group.keys.clone(),
                    steps: self.compile_steps(&group.pattern),
                    aggregates: group.aggregates.clone(),
                },
                Element::Window { .. } => {
                    unreachable!("prepare refuses rule sets with WINDOW blocks")
                }
            })
            .collect()
    }
}

/// The row plan of a body of triple patterns and filters, which pure filters let join as one
fn row_plan(steps: &[Step], head: &[Atom]) -> Option<Rows> {
    let mut body = Vec::new();
    let mut filters = Vec::new();
    for step in steps {
        match step {
            Step::Match(atoms) => body.extend(atoms.iter().cloned()),
            Step::Filter(expr) => filters.push(expr.clone()),
            _ => return None,
        }
    }
    let rule = N3Rule {
        body,
        head: head.to_vec(),
        has_existentials: head.iter().any(Atom::has_exists),
        deferred: false,
        fuse: false,
        unquote: None,
        universal: Vec::new(),
    };
    // SPARQL 1.2 RL lists are plain triples, so rdf:first and rdf:rest are not special here
    let plan = RowPlan::compile(&rule, &Vocabulary::default())?;
    Some(Rows { plan, filters })
}

/// What one evaluation run shares: the base IRI, its instant and its blank node scope
#[derive(Debug)]
pub(crate) struct Run {
    base: Option<String>,
    now: String,
    nonce: String,
}

fn key(binding: &Binding) -> Vec<(String, u32)> {
    let mut key: Vec<(String, u32)> = binding.iter().map(|(k, v)| (k.clone(), *v)).collect();
    key.sort();
    key
}

/// The top-level atoms a semi-naive round seeds rule `index` at, as `(step, atom, index)`
fn seeds_of(rule: &Compiled, index: usize) -> Vec<(usize, usize, usize)> {
    if rule.ground {
        return Vec::new();
    }
    rule.steps
        .iter()
        .enumerate()
        .filter_map(|(step, s)| match s {
            Step::Match(atoms) => Some((step, atoms.len())),
            _ => None,
        })
        .flat_map(|(step, count)| (0..count).map(move |atom| (step, atom, index)))
        .collect()
}

fn body_vars(elements: &[Element], out: &mut BTreeSet<String>) {
    for element in elements {
        match element {
            Element::Triples(block) => block.triples.iter().for_each(|s| statement_vars(s, out)),
            Element::Filter(expr) => expr_vars(expr, out),
            Element::Assign { var, expr } => {
                out.insert(var.clone());
                expr_vars(expr, out);
            }
            Element::Negation(negation) => body_vars(&negation.elements, out),
            Element::Group(group) => {
                out.extend(group.keys.iter().cloned());
                out.extend(group.aggregates.iter().map(|a| a.var.clone()));
                body_vars(&group.pattern, out);
            }
            Element::Window { elements, .. } => body_vars(elements, out),
        }
    }
}

/// Whether a rule matches the base graph alone anywhere
fn reads_base_graph(rule: &crate::syntax::srl::Rule) -> bool {
    fn any_ground(elements: &[Element]) -> bool {
        elements.iter().any(|e| match e {
            Element::Negation(n) => n.ground || any_ground(&n.elements),
            Element::Group(g) => any_ground(&g.pattern),
            _ => false,
        })
    }
    rule.ground || any_ground(&rule.body)
}

fn has_formula_set(statement: &Statement) -> bool {
    [&statement.subject, &statement.predicate, &statement.object]
        .iter()
        .any(|n| matches!(n, Node::Formula(s) if s.len() != 1))
}
