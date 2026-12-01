/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! An N3 materialisation kept up to date under fact insertions and deletions

use crate::error::N3Error;
use crate::matcher::{Delta, Sequence, Vocabulary};
use crate::reasoner::N3Reasoner;
use crate::rows::{RowJoin, RowPlan};
use crate::rules::PTerm;
use crate::syntax::{Document, Node, Statement, LOG_IMPLIED_BY, LOG_IMPLIES, LOG_QUERY};
use crate::terms::TermStore;
use shared::dataset_index::{DatasetIndex, GraphId};
use shared::reasoning::dred::{Change, Dred, DredEngine, Rules, TripleSet};
use shared::triple::Triple;
use std::collections::HashSet;
use std::ops::ControlFlow;

/// An N3 materialisation maintained by delete and rederive when its rules are plain Datalog
///
/// Rules of plain triple patterns, without built-ins, lists, formulas, blank node conclusions,
/// or whole-graph tests, are maintained by delete and rederive. Any other program, or one that is
/// given or derives a rule as a fact, is re-derived from scratch on every change from then on.
#[derive(Debug)]
pub struct N3DredReasoner {
    rules: Document,
    mode: Mode,
}

#[derive(Debug)]
enum Mode {
    Dred {
        engine: Box<Engine>,
        dred: Dred,
        store: TermStore,
    },
    FromScratch(FromScratch),
}

impl N3DredReasoner {
    /// Materialises the rules of `document` over its facts and `extra`, encoding against `store`
    ///
    /// # Errors
    /// As [`N3Reasoner::load`] and [`N3Reasoner::run`]
    pub fn new(
        store: TermStore,
        document: &Document,
        extra: impl IntoIterator<Item = Triple>,
    ) -> Result<Self, N3Error> {
        let (rules, facts): (Vec<Statement>, Vec<Statement>) = document
            .statements
            .iter()
            .cloned()
            .partition(|statement| is_rule(statement) || !statement.is_ground());
        let rules = Document {
            statements: rules,
            prefixes: document.prefixes.clone(),
        };
        let mut probe = N3Reasoner::with_store(store);
        probe.load(&rules)?;
        let mut base: Vec<Triple> = facts
            .iter()
            .map(|statement| probe.store.encode_statement(statement))
            .collect();
        base.extend(extra);
        let plans = plans_of(&probe);
        let mut store = std::mem::take(&mut probe.store);
        let rule_fact = base.iter().any(|triple| rule_triple(&store, triple));
        let mode = match plans {
            Some(plans) if !rule_fact => {
                let recursive = plans
                    .iter()
                    .map(|plan| plans.iter().any(|other| other.feeds(plan)))
                    .collect();
                let mut engine = Engine {
                    plans,
                    recursive,
                    facts: DatasetIndex::new(),
                    sequence: Sequence::default(),
                };
                let dred = Dred::load(&mut engine, base);
                if dred.facts().iter().any(|t| rule_triple(&store, t)) {
                    let mut scratch = FromScratch {
                        store,
                        base: dred.base().clone(),
                        facts: TripleSet::default(),
                    };
                    scratch.run(&rules)?;
                    Mode::FromScratch(scratch)
                } else {
                    Mode::Dred {
                        engine: Box::new(engine),
                        dred,
                        store,
                    }
                }
            }
            _ => {
                let mut scratch = FromScratch {
                    store: std::mem::take(&mut store),
                    base: base.into_iter().collect(),
                    facts: TripleSet::default(),
                };
                scratch.run(&rules)?;
                Mode::FromScratch(scratch)
            }
        };
        Ok(N3DredReasoner { rules, mode })
    }

    /// Removes `deletions` from and adds `insertions` to the base facts, and updates what follows
    ///
    /// # Errors
    /// As [`N3Reasoner::run`], when the program is re-derived from scratch
    pub fn maintain(
        &mut self,
        insertions: &[Triple],
        deletions: &[Triple],
    ) -> Result<Change, N3Error> {
        if let Mode::Dred { store, dred, .. } = &mut self.mode {
            if insertions.iter().any(|triple| rule_triple(store, triple)) {
                let scratch = FromScratch {
                    store: std::mem::take(store),
                    base: dred.base().clone(),
                    facts: dred.facts(),
                };
                self.mode = Mode::FromScratch(scratch);
            }
        }
        match &mut self.mode {
            Mode::Dred {
                engine,
                dred,
                store,
            } => {
                let change = dred.maintain(engine.as_mut(), insertions, deletions);
                if !change.added.iter().any(|t| rule_triple(store, t)) {
                    return Ok(change);
                }
                let mut before = dred.facts();
                for fact in &change.added {
                    before.remove(fact);
                }
                before.extend(change.removed.iter().cloned());
                let mut scratch = FromScratch {
                    store: std::mem::take(store),
                    base: dred.base().clone(),
                    facts: TripleSet::default(),
                };
                let result = scratch.run(&self.rules);
                let change = difference(&before, &scratch.facts);
                self.mode = Mode::FromScratch(scratch);
                result.map(|()| change)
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
                scratch.run(&self.rules)?;
                Ok(difference(&before, &scratch.facts))
            }
        }
    }

    /// Every fact: the base facts and what is derived from them
    pub fn facts(&self) -> TripleSet {
        match &self.mode {
            Mode::Dred { dred, .. } => dred.facts(),
            Mode::FromScratch(scratch) => scratch.facts.clone(),
        }
    }

    /// The base facts
    pub fn base(&self) -> &TripleSet {
        match &self.mode {
            Mode::Dred { dred, .. } => dred.base(),
            Mode::FromScratch(scratch) => &scratch.base,
        }
    }

    /// The derived facts that are not also base facts
    pub fn derived(&self) -> TripleSet {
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
            Mode::Dred { store, .. } => store,
            Mode::FromScratch(scratch) => &scratch.store,
        }
    }

    /// The term store, to encode the terms of new base facts
    pub fn store_mut(&mut self) -> &mut TermStore {
        match &mut self.mode {
            Mode::Dred { store, .. } => store,
            Mode::FromScratch(scratch) => &mut scratch.store,
        }
    }
}

/// What changed from `before` to `after`
fn difference(before: &TripleSet, after: &TripleSet) -> Change {
    let mut added: Vec<Triple> = after.difference(before).cloned().collect();
    let mut removed: Vec<Triple> = before.difference(after).cloned().collect();
    added.sort();
    removed.sort();
    Change { added, removed }
}

/// Whether a statement is a rule or a query rather than a fact
fn is_rule(statement: &Statement) -> bool {
    matches!(&statement.predicate, Node::Iri(p)
        if p == LOG_IMPLIES || p == LOG_IMPLIED_BY || p == LOG_QUERY)
}

/// Whether loading `triple` as a fact would make it a rule or a query
fn rule_triple(store: &TermStore, triple: &Triple) -> bool {
    [LOG_IMPLIES, LOG_IMPLIED_BY, LOG_QUERY]
        .iter()
        .any(|iri| store.lookup(iri) == Some(triple.predicate))
}

/// Each rule's row plan, when every rule has one and the program needs nothing else
fn plans_of(reasoner: &N3Reasoner) -> Option<Vec<RowPlan>> {
    if reasoner.has_backward_rules()
        || reasoner.has_queries()
        || reasoner.proofs_on
        || reasoner.store.has_logic_vars()
    {
        return None;
    }
    let vocabulary = Vocabulary::of(&reasoner.store);
    let rule_predicates: Vec<u32> = [LOG_IMPLIES, LOG_IMPLIED_BY, LOG_QUERY]
        .iter()
        .filter_map(|iri| reasoner.store.lookup(iri))
        .collect();
    reasoner
        .rules
        .iter()
        .map(|rule| {
            let concludes_rules = rule.head.iter().any(
                |atom| matches!(&atom.predicate, PTerm::Const(id) if rule_predicates.contains(id)),
            );
            if concludes_rules {
                return None;
            }
            RowPlan::compile(rule, &vocabulary)
        })
        .collect()
}

#[derive(Debug)]
struct Engine {
    plans: Vec<RowPlan>,
    /// Whether each plan reads what some plan concludes
    recursive: Vec<bool>,
    facts: DatasetIndex,
    sequence: Sequence,
}

impl Engine {
    fn join(&self) -> RowJoin<'_> {
        RowJoin {
            facts: &self.facts,
            sequence: &self.sequence,
            ordered: false,
        }
    }
}

impl DredEngine for Engine {
    fn strata(&self) -> usize {
        1
    }

    fn is_monotone(&self, _stratum: usize) -> bool {
        true
    }

    fn affected_by(&self, _stratum: usize, _fact: &Triple) -> bool {
        true
    }

    fn fire_seeded(&mut self, _stratum: usize, delta: &[Triple]) -> Vec<Triple> {
        let join = self.join();
        self.plans
            .iter()
            .flat_map(|plan| {
                join.solutions(plan, Delta::Facts(delta), false)
                    .into_iter()
                    .flat_map(|row| plan.conclusion(&row))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn derivations(
        &mut self,
        _stratum: usize,
        fact: &Triple,
        rules: Rules,
        visit: &mut dyn FnMut(&[Triple]) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        let join = self.join();
        for (plan, &recursive) in self.plans.iter().zip(&self.recursive) {
            let wanted = match rules {
                Rules::All => true,
                Rules::Recursive => recursive,
                Rules::Nonrecursive => !recursive,
            };
            if !wanted {
                continue;
            }
            for row in plan.rows_concluding(fact) {
                join.each_extending(plan, row, &mut |row| {
                    if plan.conclusion(row).contains(fact) {
                        visit(&plan.premises(row))
                    } else {
                        ControlFlow::Continue(())
                    }
                })?;
            }
        }
        ControlFlow::Continue(())
    }

    fn recompute(&mut self, stratum: usize) -> Vec<Triple> {
        let join = self.join();
        let mut fired: Vec<Triple> = self
            .plans
            .iter()
            .flat_map(|plan| {
                join.solutions(plan, Delta::Facts(&[]), true)
                    .into_iter()
                    .flat_map(|row| plan.conclusion(&row))
                    .collect::<Vec<_>>()
            })
            .collect();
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
        let mut found = false;
        self.facts.for_each_match(
            GraphId::Default,
            Some(fact.subject),
            Some(fact.predicate),
            Some(fact.object),
            |_| found = true,
        );
        found
    }

    fn insert(&mut self, fact: &Triple) -> bool {
        self.facts.insert(fact)
    }

    fn remove(&mut self, fact: &Triple) -> bool {
        self.facts.delete(fact)
    }
}

/// An N3 program re-derived from scratch on every change
#[derive(Debug)]
struct FromScratch {
    store: TermStore,
    base: TripleSet,
    facts: TripleSet,
}

impl FromScratch {
    fn run(&mut self, rules: &Document) -> Result<(), N3Error> {
        let mut reasoner = N3Reasoner::with_store(std::mem::take(&mut self.store));
        let loaded = reasoner.load(rules).and_then(|()| {
            let base: Vec<Triple> = self.base.iter().cloned().collect();
            reasoner.load_triples(&base)
        });
        let result = loaded.and_then(|()| reasoner.run().map(|_| ()));
        let mut facts = TripleSet::default();
        reasoner.take_facts().for_each_quad_in_graph(
            GraphId::Default,
            |subject, predicate, object| {
                facts.insert(Triple {
                    subject,
                    predicate,
                    object,
                });
            },
        );
        self.store = std::mem::take(&mut reasoner.store);
        self.facts = facts;
        result
    }
}
