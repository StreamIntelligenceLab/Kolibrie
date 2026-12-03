/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Keeping what rules entail in the store up to date as its triples change

use super::entailment::{as_formulas, Rewrites, Storable};
use super::KolibrieDB;
use datalog::reasoning::materialisation::dred::DredReasoner;
use n3::srl::{RuleSet, SrlDredReasoner, SrlReasoner, Stratification};
use n3::terms::TermStore;
use n3::{N3DredReasoner, N3Error};
use shared::dataset_index::GraphId;
use shared::reasoning::dred::{Change, TripleSet};
use shared::rule::Rule;
use shared::triple::Triple;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Mutex;

/// Rules whose entailments the store keeps in its default graph as its triples change
#[derive(Debug, Clone)]
pub enum Entailment {
    /// Datalog rules, encoded against the store's dictionary
    Datalog(Vec<Rule>),
    /// A SPARQL 1.2 RL rule set, stratified as given
    SparqlRl(RuleSet, Stratification),
    /// The rules of an N3 document; its facts are entailed along with what the rules derive
    N3(n3::syntax::Document),
}

/// Why entailment could not be kept up to date
#[derive(Debug)]
pub enum EntailmentError {
    /// The Datalog rules were refused, as unsafe or not stratifiable
    Rules(String),
    /// The SPARQL 1.2 RL or N3 reasoner stopped
    Reasoning(N3Error),
}

impl fmt::Display for EntailmentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EntailmentError::Rules(reason) => write!(f, "{reason}"),
            EntailmentError::Reasoning(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for EntailmentError {}

impl From<N3Error> for EntailmentError {
    fn from(error: N3Error) -> Self {
        EntailmentError::Reasoning(error)
    }
}

#[derive(Debug)]
enum Engine {
    Datalog(DredReasoner),
    Srl(SrlDredReasoner),
    N3(N3DredReasoner),
}

impl Engine {
    fn store_mut(&mut self) -> Option<&mut TermStore> {
        match self {
            Engine::Datalog(_) => None,
            Engine::Srl(reasoner) => Some(reasoner.store_mut()),
            Engine::N3(reasoner) => Some(reasoner.store_mut()),
        }
    }

    fn facts(&self) -> TripleSet {
        match self {
            Engine::Datalog(reasoner) => reasoner.facts(),
            Engine::Srl(reasoner) => reasoner.facts(),
            Engine::N3(reasoner) => reasoner.facts(),
        }
    }

    fn maintain(
        &mut self,
        insertions: &[Triple],
        deletions: &[Triple],
    ) -> Result<Change, EntailmentError> {
        Ok(match self {
            Engine::Datalog(reasoner) => reasoner.maintain(insertions, deletions),
            Engine::Srl(reasoner) => reasoner.maintain(insertions, deletions)?,
            Engine::N3(reasoner) => reasoner.maintain(insertions, deletions)?,
        })
    }
}

/// An entailment the store keeps, with what each derived fact was stored as
#[derive(Debug)]
pub(crate) struct Maintained {
    spec: Entailment,
    /// The store's base triples: those not there only because they are entailed
    base: HashSet<Triple>,
    /// The base triples as the reasoner reads them
    read_base: HashSet<Triple>,
    /// How many derived facts each stored triple stands for
    refs: HashMap<Triple, usize>,
    /// The triples each derived fact was stored as
    stored_of: HashMap<Triple, Vec<Triple>>,
    rewrites: Rewrites,
    /// `None` until built, and in a copy of the store, which builds its own; behind a lock only
    /// so the store stays shareable between threads, as it is only reached through `&mut`
    engine: Option<Mutex<Engine>>,
}

impl Clone for Maintained {
    fn clone(&self) -> Self {
        Maintained {
            spec: self.spec.clone(),
            base: self.base.clone(),
            read_base: HashSet::new(),
            refs: self.refs.clone(),
            stored_of: HashMap::new(),
            rewrites: self.rewrites.clone(),
            engine: None,
        }
    }
}

impl KolibrieDB {
    /// Adds what `entailment` entails to the default graph and keeps it up to date from then on:
    /// after any change to the default graph it is maintained before the next query, or when
    /// [`Self::maintain_entailment`] is called; replaces any entailment set before
    ///
    /// Deleting a triple that is only entailed leaves it in place, as its support still holds.
    ///
    /// # Errors
    /// [`EntailmentError::Rules`] for Datalog rules that are unsafe or not stratifiable, and
    /// [`EntailmentError::Reasoning`] when the SPARQL 1.2 RL or N3 reasoner stops; the store is
    /// left without entailment then
    pub fn set_entailment(&mut self, entailment: Entailment) -> Result<(), EntailmentError> {
        self.clear_entailment();
        let prefixes = match &entailment {
            Entailment::SparqlRl(set, _) => set.prefixes.clone(),
            Entailment::N3(document) => document.prefixes.clone(),
            Entailment::Datalog(_) => Vec::new(),
        };
        self.entailment = Some(Box::new(Maintained {
            spec: entailment,
            base: HashSet::new(),
            read_base: HashSet::new(),
            refs: HashMap::new(),
            stored_of: HashMap::new(),
            rewrites: Rewrites::new(),
            engine: None,
        }));
        if let Err(error) = self.maintain_entailment() {
            self.clear_entailment();
            return Err(error);
        }
        for (prefix, iri) in prefixes {
            self.prefixes.insert(prefix, iri);
        }
        Ok(())
    }

    /// Removes the entailed triples that are not also base triples and stops maintaining them
    pub fn clear_entailment(&mut self) {
        let Some(maintained) = self.entailment.take() else {
            return;
        };
        self.dataset_index.stop_journal();
        for triple in maintained.refs.keys() {
            if !maintained.base.contains(triple) {
                self.dataset_index.delete_triple(triple);
            }
        }
    }

    /// Whether the store keeps an entailment up to date
    pub fn has_entailment(&self) -> bool {
        self.entailment.is_some()
    }

    /// Brings the entailed triples up to date with the changes to the default graph since the
    /// last call, returning the entailed triples that were added and removed
    ///
    /// # Errors
    /// As [`Self::set_entailment`]; the entailment is dropped then, and its triples with it
    pub fn maintain_entailment(&mut self) -> Result<Change, EntailmentError> {
        let Some(mut maintained) = self.entailment.take() else {
            return Ok(Change::default());
        };
        let journal = self.dataset_index.read_journal();
        let result = match journal {
            Some(journal) if !journal.reset && maintained.engine.is_some() => {
                self.apply_journal(&mut maintained, journal.changes)
            }
            _ => self.rebuild(&mut maintained),
        };
        self.dataset_index.start_journal();
        match result {
            Ok(change) => {
                self.entailment = Some(maintained);
                Ok(change)
            }
            Err(error) => {
                self.entailment = Some(maintained);
                self.clear_entailment();
                Err(error)
            }
        }
    }

    /// Builds the reasoner afresh over the default graph without the entailed-only triples
    fn rebuild(&mut self, maintained: &mut Maintained) -> Result<Change, EntailmentError> {
        self.dataset_index.stop_journal();
        let entailed_only: HashSet<Triple> = maintained
            .refs
            .keys()
            .filter(|t| !maintained.base.contains(*t))
            .cloned()
            .collect();
        let mut base = HashSet::new();
        self.dataset_index.for_each_quad_in_graph(
            GraphId::Default,
            |subject, predicate, object| {
                let triple = Triple {
                    subject,
                    predicate,
                    object,
                };
                if !entailed_only.contains(&triple) {
                    base.insert(triple);
                }
            },
        );
        maintained.base = base;
        maintained.refs.clear();
        maintained.stored_of.clear();
        maintained.engine = None;

        let base: Vec<Triple> = maintained.base.iter().cloned().collect();
        let (engine, read) = self.build_engine(&maintained.spec, base)?;
        maintained.read_base = read.into_iter().collect();
        let derived: Vec<Triple> = engine
            .facts()
            .into_iter()
            .filter(|f| !maintained.read_base.contains(f))
            .collect();
        maintained.engine = Some(Mutex::new(engine));

        let mut change = Change::default();
        for fact in derived {
            self.store_fact(maintained, fact, &mut change);
        }
        for triple in entailed_only {
            if !maintained.refs.contains_key(&triple) && self.dataset_index.delete_triple(&triple) {
                change.removed.push(triple);
            }
        }
        Ok(change)
    }

    /// Feeds the base changes a journal recorded to the reasoner and stores what changes
    fn apply_journal(
        &mut self,
        maintained: &mut Maintained,
        changes: Vec<(Triple, bool)>,
    ) -> Result<Change, EntailmentError> {
        if changes.is_empty() {
            return Ok(Change::default());
        }
        self.dataset_index.stop_journal();
        let mut last: HashMap<Triple, bool> = HashMap::new();
        for (triple, inserted) in changes {
            last.insert(triple, inserted);
        }
        let mut insertions = Vec::new();
        let mut deletions = Vec::new();
        for (triple, &inserted) in &last {
            if inserted && maintained.base.insert(triple.clone()) {
                insertions.push(triple.clone());
            } else if !inserted && maintained.base.remove(triple) {
                deletions.push(triple.clone());
            }
        }
        let read_insertions = self.read_triples(maintained, &insertions);
        let read_deletions = self.read_triples(maintained, &deletions);
        for fact in &read_deletions {
            maintained.read_base.remove(fact);
        }
        maintained.read_base.extend(read_insertions.iter().cloned());

        let engine_change = {
            let engine = maintained
                .engine
                .as_mut()
                .expect("applied only with an engine")
                .get_mut()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            // The Datalog reasoner shares the dictionary and locks it itself; the others take it in
            let mut terms = engine
                .store_mut()
                .is_some()
                .then(|| self.dictionary.write());
            if let (Some(store), Some(terms)) = (engine.store_mut(), terms.as_mut()) {
                std::mem::swap(&mut store.dictionary, &mut **terms);
            }
            let result = engine.maintain(&read_insertions, &read_deletions);
            if let (Some(store), Some(terms)) = (engine.store_mut(), terms.as_mut()) {
                std::mem::swap(&mut store.dictionary, &mut **terms);
            }
            result?
        };

        let mut change = Change::default();
        for fact in &engine_change.removed {
            self.unstore_fact(maintained, fact, &mut change);
        }
        for fact in engine_change.added {
            if !maintained.read_base.contains(&fact) {
                self.store_fact(maintained, fact, &mut change);
            }
        }
        let removed: HashSet<&Triple> = engine_change.removed.iter().collect();
        for fact in read_deletions {
            if !removed.contains(&fact) && !maintained.stored_of.contains_key(&fact) {
                self.store_fact(maintained, fact, &mut change);
            }
        }
        for triple in last.keys() {
            let kept = maintained.base.contains(triple) || maintained.refs.contains_key(triple);
            if kept {
                self.dataset_index.insert_triple(triple);
            } else {
                self.dataset_index.delete_triple(triple);
            }
        }
        Ok(change)
    }

    /// The reasoner over `base`, and the base as it reads it
    ///
    /// The reasoner works on a copy of the dictionary, which replaces the store's only once it
    /// is built, so a reasoner that fails leaves the dictionary as it was.
    fn build_engine(
        &mut self,
        spec: &Entailment,
        base: Vec<Triple>,
    ) -> Result<(Engine, Vec<Triple>), EntailmentError> {
        if let Entailment::Datalog(rules) = spec {
            return DredReasoner::new(rules.clone(), self.dictionary.clone(), base.clone())
                .map(|reasoner| (Engine::Datalog(reasoner), base))
                .map_err(EntailmentError::Rules);
        }
        let mut terms = self.dictionary.write();
        let mut store = TermStore::new();
        store.dictionary = terms.clone();
        let (built, read) = match spec {
            Entailment::SparqlRl(set, stratification) => {
                let quoted = self
                    .quoted_triple_store
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let read: Vec<Triple> = base
                    .iter()
                    .map(|triple| as_formulas(triple, &mut store, &quoted))
                    .collect();
                let mut reasoner = SrlReasoner::with_store(store);
                reasoner.load_triples(&read);
                let built = SrlDredReasoner::new(reasoner, set, *stratification).map(Engine::Srl);
                (built, read)
            }
            Entailment::N3(document) => {
                let built = N3DredReasoner::new(store, document, base.clone()).map(Engine::N3);
                (built, base)
            }
            Entailment::Datalog(_) => unreachable!("handled above"),
        };
        let mut engine = built?;
        if let Some(store) = engine.store_mut() {
            *terms = std::mem::take(&mut store.dictionary);
        }
        Ok((engine, read))
    }

    /// Stored triples as the reasoner reads them: SPARQL 1.2 RL reads triple terms as formulas
    fn read_triples(&self, maintained: &mut Maintained, triples: &[Triple]) -> Vec<Triple> {
        let engine = maintained
            .engine
            .as_mut()
            .map(|engine| engine.get_mut().unwrap_or_else(|p| p.into_inner()));
        let Some(Engine::Srl(reasoner)) = engine else {
            return triples.to_vec();
        };
        let quoted = self
            .quoted_triple_store
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if quoted.is_empty() {
            return triples.to_vec();
        }
        let store = reasoner.store_mut();
        let mut terms = self.dictionary.write();
        std::mem::swap(&mut store.dictionary, &mut *terms);
        let read = triples
            .iter()
            .map(|triple| as_formulas(triple, store, &quoted))
            .collect();
        std::mem::swap(&mut store.dictionary, &mut *terms);
        read
    }

    /// Stores a derived fact as the triples the store can hold, counting each
    fn store_fact(&mut self, maintained: &mut Maintained, fact: Triple, change: &mut Change) {
        let store = maintained
            .engine
            .as_mut()
            .map(|engine| engine.get_mut().unwrap_or_else(|p| p.into_inner()))
            .and_then(Engine::store_mut);
        let triples = match store {
            None => vec![fact.clone()],
            Some(store) => {
                let mut terms = self.dictionary.write();
                std::mem::swap(&mut store.dictionary, &mut *terms);
                let mut quoted = self
                    .quoted_triple_store
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let storable = Storable::new(store, &mut maintained.rewrites);
                let triples = if matches!(maintained.spec, Entailment::SparqlRl(..)) {
                    storable
                        .with_triple_terms(&mut quoted)
                        .triples(&[fact.clone()])
                } else {
                    storable.triples(&[fact.clone()])
                };
                std::mem::swap(&mut store.dictionary, &mut *terms);
                triples
            }
        };
        for triple in &triples {
            let count = maintained.refs.entry(triple.clone()).or_insert(0);
            *count += 1;
            if *count == 1 && self.dataset_index.insert_triple(triple) {
                change.added.push(triple.clone());
            }
        }
        maintained.stored_of.insert(fact, triples);
    }

    /// Takes back the triples a derived fact was stored as, removing those nothing else holds
    fn unstore_fact(&mut self, maintained: &mut Maintained, fact: &Triple, change: &mut Change) {
        let Some(triples) = maintained.stored_of.remove(fact) else {
            return;
        };
        for triple in triples {
            let Some(count) = maintained.refs.get_mut(&triple) else {
                continue;
            };
            *count -= 1;
            if *count == 0 {
                maintained.refs.remove(&triple);
                if !maintained.base.contains(&triple) && self.dataset_index.delete_triple(&triple) {
                    change.removed.push(triple);
                }
            }
        }
    }
}
