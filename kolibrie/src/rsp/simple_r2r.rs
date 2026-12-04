/*
 * Copyright © 2025 Volodymyr Kadzhaia
 * Copyright © 2025 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! A straightforward [`R2ROperator`] backed by a [`KolibrieDB`]

use crate::database::{Entailment, KolibrieDB};
use crate::rsp::r2r::{AsAnyMut, R2ROperator};
use crate::streamertail_optimizer::{ExecutionEngine, PhysicalOperator};
use datalog::cross_window_sds::WindowData;
use datalog::parser_n3_logic::parse_n3_rule;
use datalog::reasoning::materialisation::cross_window_incremental::IncrementalSdsPlus;
use datalog::reasoning::Reasoner;
use n3::srl::{RuleSet, Stratification};
use shared::hybrid::{
    encode_hybrid_results_as_rdf_star, HybridConfig, HybridError, HybridProbabilityResult,
    SeedSnapshot,
};
use shared::rule::Rule;
use shared::triple::Triple;
use std::collections::{HashMap, HashSet};

#[cfg(not(test))]
use log::{debug, error};
#[cfg(test)]
use std::{println as debug, println as error};

/// A proof of what a SPARQL 1.2 RL rule set inferred for one report
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SrlProof {
    /// The time of the report, in the stream's time units
    pub time: u64,
    /// The window whose content the rules ran over, or `None` for rules across windows, whose
    /// proof names each triple's window in its predicate
    pub window: Option<String>,
    /// The proof, in the `pe:` proof vocabulary
    pub proof: String,
}

/// Where the engine keeps proofs until [`crate::rsp_engine::RSPEngine::srl_proofs`] takes them
pub(crate) type SrlProofLog = std::sync::Arc<std::sync::Mutex<Vec<SrlProof>>>;

/// How the rules over each window's content are evaluated as the window slides
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WindowReasoningMode {
    /// Derive everything again from each firing's content
    #[default]
    FromScratch,
    /// Keep each window's derivation and maintain it by delete and rederive as its content
    /// changes
    Dred,
    /// Keep each window's derivation and drop what expires as the window slides past the items
    /// it rests on; for Datalog rules without negation only
    ExpirationTime,
}

/// The window being fired: its name, its items with their times, and the instant it describes
#[derive(Debug)]
struct Firing {
    window: String,
    items: Vec<(Triple, u64)>,
    valid_at: u64,
}

/// What one window keeps between its firings
#[derive(Debug)]
enum WindowDerivation {
    /// Stores keeping what the Datalog rules, then the SPARQL 1.2 RL rule set, entail, each
    /// with the triples it was last given
    Dred(Vec<(KolibrieDB, HashSet<Triple>)>),
    /// Facts with the time they expire
    Expiration(Box<IncrementalSdsPlus>),
}

/// Which evaluation path a window's query takes
#[derive(Clone, Copy, Debug)]
pub enum QueryExecutionMode {
    /// Direct evaluation, without cost-based planning
    Standard,
    /// Through the [`streamertail_optimizer`](crate::streamertail_optimizer), which costs
    /// alternative plans first
    Volcano,
}
/// An [`R2ROperator`] that loads each window's content into a store and queries it
pub struct SimpleR2R {
    /// The store holding the current window's content plus any background data
    pub item: KolibrieDB,
    /// Whether queries run through the standard path or the Volcano optimizer
    pub execution_mode: QueryExecutionMode,
    /// Reasoning rules applied to each window's content
    pub rules: Vec<Rule>,
    /// A SPARQL 1.2 RL rule set evaluated over each window's content after [`Self::rules`]
    srl: Option<(RuleSet, Stratification)>,
    srl_proofs: Option<SrlProofLog>,
    last_srl_proof: Option<String>,
    derived_triples: Vec<Triple>,
    holders: HashMap<Triple, usize>,
    document: u64,
    hybrid_config: Option<HybridConfig>,
    live_seed_snapshot: SeedSnapshot,
    last_hybrid_results: HashMap<Triple, HybridProbabilityResult>,
    last_hybrid_error: Option<String>,
    window_mode: WindowReasoningMode,
    /// Each window's width and slide, by window IRI
    window_sizes: HashMap<String, (u64, u64)>,
    firing: Option<Firing>,
    derivations: HashMap<String, WindowDerivation>,
    stream_terms: bool,
}

impl std::fmt::Debug for SimpleR2R {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimpleR2R")
            .field("quads", &self.item.quad_count())
            .field("execution_mode", &self.execution_mode)
            .field("rules", &self.rules.len())
            .field(
                "srl_rules",
                &self.srl.as_ref().map_or(0, |(set, _)| set.rules.len()),
            )
            .field("derived_triples", &self.derived_triples.len())
            .field("hybrid", &self.hybrid_config.is_some())
            .field("last_hybrid_error", &self.last_hybrid_error)
            .finish_non_exhaustive()
    }
}

impl SimpleR2R {
    /// Evaluates the SPARQL 1.2 RL rule set over the store, keeping what it adds as derived; a
    /// run that stops, at a limit, derives nothing
    fn materialize_srl(&mut self) -> Vec<Triple> {
        let Some((rules, stratification)) = &self.srl else {
            return Vec::new();
        };
        let ran = if self.srl_proofs.is_some() {
            self.item
                .materialize_srl_proved(rules, *stratification, "the window's content", Vec::new())
                .map(|(derived, proof)| {
                    self.last_srl_proof = Some(proof);
                    derived
                })
        } else {
            self.item.materialize_srl_triples(rules, *stratification)
        };
        match ran {
            Ok(derived) => {
                self.derived_triples.extend(derived.iter().cloned());
                derived
            }
            Err(stopped) => {
                error!("SPARQL 1.2 RL rules derived nothing for this window: {stopped}");
                Vec::new()
            }
        }
    }

    /// An operator with an empty store and no rules
    pub fn new() -> Self {
        SimpleR2R {
            item: KolibrieDB::new(),
            execution_mode: QueryExecutionMode::Standard,
            rules: Vec::new(),
            srl: None,
            srl_proofs: None,
            last_srl_proof: None,
            derived_triples: Vec::new(),
            holders: HashMap::new(),
            document: shared::rdf_term::next_document_scope(),
            hybrid_config: None,
            live_seed_snapshot: SeedSnapshot::default(),
            last_hybrid_results: HashMap::new(),
            last_hybrid_error: None,
            window_mode: WindowReasoningMode::FromScratch,
            window_sizes: HashMap::new(),
            firing: None,
            derivations: HashMap::new(),
            stream_terms: false,
        }
    }

    /// Encodes parsed stream data as terms the dictionary may reclaim once no window holds them
    pub(crate) fn reclaim_stream_terms(&mut self) {
        self.stream_terms = true;
    }

    /// Whether any triple in the store mentions `id`
    pub(crate) fn holds_term(&self, id: u32) -> bool {
        self.item.mentions_term(id)
    }

    /// As [`Self::new`], choosing how queries are executed
    pub fn with_execution_mode(execution_mode: QueryExecutionMode) -> Self {
        SimpleR2R {
            item: KolibrieDB::new(),
            execution_mode,
            rules: Vec::new(),
            srl: None,
            srl_proofs: None,
            last_srl_proof: None,
            derived_triples: Vec::new(),
            holders: HashMap::new(),
            document: shared::rdf_term::next_document_scope(),
            hybrid_config: None,
            live_seed_snapshot: SeedSnapshot::default(),
            last_hybrid_results: HashMap::new(),
            last_hybrid_error: None,
            window_mode: WindowReasoningMode::FromScratch,
            window_sizes: HashMap::new(),
            firing: None,
            derivations: HashMap::new(),
            stream_terms: false,
        }
    }

    /// Replaces the rules applied to each window's content
    pub fn add_reasoning_rules(&mut self, rules: Vec<Rule>) {
        self.rules.extend(rules);
    }

    /// Sets a SPARQL 1.2 RL rule set evaluated over each window's content, after the other rules
    pub fn set_srl_rules(&mut self, rules: RuleSet, stratification: Stratification) {
        self.srl = Some((rules, stratification));
    }

    /// Keeps a proof of every run of the SPARQL 1.2 RL rule set in `log`
    pub(crate) fn keep_srl_proofs(&mut self, log: SrlProofLog) {
        self.srl_proofs = Some(log);
    }

    /// Files the proof of the last run, as made over `window`'s content at `time`
    pub(crate) fn file_srl_proof(&mut self, window: &str, time: u64) {
        if let (Some(log), Some(proof)) = (&self.srl_proofs, self.last_srl_proof.take()) {
            log.lock().unwrap().push(SrlProof {
                time,
                window: Some(window.to_string()),
                proof,
            });
        }
    }

    /// Enables probabilistic evaluation with this configuration
    pub fn set_hybrid_config(&mut self, config: HybridConfig) -> Result<(), HybridError> {
        config.validate()?;
        if self
            .hybrid_config
            .as_ref()
            .is_some_and(|existing| existing != &config)
        {
            return Err(HybridError::InvalidConfig(
                "conflicting hybrid configurations in one materialisation group".into(),
            ));
        }
        self.hybrid_config = Some(config);
        Ok(())
    }

    /// Supplies the seeds the current window's uncertain items were registered under, which
    /// probabilistic evaluation needs to resolve its literals
    pub fn set_live_seed_snapshot(&mut self, snapshot: SeedSnapshot) {
        self.live_seed_snapshot = snapshot;
    }

    /// Probabilities from the most recent evaluation, by fact
    pub fn last_hybrid_results(&self) -> &HashMap<Triple, HybridProbabilityResult> {
        &self.last_hybrid_results
    }

    /// Why the most recent probabilistic evaluation failed, if it did
    pub fn last_hybrid_error(&self) -> Option<&str> {
        self.last_hybrid_error.as_deref()
    }

    /// Whether probabilistic evaluation is configured
    pub fn hybrid_enabled(&self) -> bool {
        self.hybrid_config.is_some()
    }

    /// Chooses how the rules over each window are evaluated, given each window's width and
    /// slide by window IRI; refuses a mode the rules or the configuration cannot use
    pub(crate) fn set_window_reasoning(
        &mut self,
        mode: WindowReasoningMode,
        sizes: HashMap<String, (u64, u64)>,
    ) -> Result<(), String> {
        if mode != WindowReasoningMode::FromScratch {
            if self.hybrid_config.is_some() {
                return Err(format!(
                    "{mode:?} window reasoning cannot carry probabilistic evaluation; leave the \
                     window reasoning mode unset"
                ));
            }
            if self.srl_proofs.is_some() {
                return Err(format!(
                    "proofs of SPARQL 1.2 RL reasoning over each window are written by deriving \
                     from scratch on every firing, which {mode:?} window reasoning does not do"
                ));
            }
        }
        if mode == WindowReasoningMode::ExpirationTime {
            if self.srl.is_some() {
                return Err(
                    "expiration-time window reasoning cannot maintain SPARQL 1.2 RL \
                            rules; use WindowReasoningMode::Dred"
                        .to_string(),
                );
            }
            if self
                .rules
                .iter()
                .any(|rule| !rule.negative_premise.is_empty())
            {
                return Err(
                    "expiration-time window reasoning cannot maintain negation; use \
                            WindowReasoningMode::Dred"
                        .to_string(),
                );
            }
        }
        self.window_mode = mode;
        self.window_sizes = sizes;
        self.derivations.clear();
        Ok(())
    }

    /// How the rules over each window are evaluated
    pub(crate) fn window_reasoning(&self) -> WindowReasoningMode {
        self.window_mode
    }

    /// Names the window the next [`R2ROperator::materialize`] runs for, with its items and their
    /// times, which window reasoning other than from scratch needs
    pub(crate) fn enter_window(&mut self, window: &str, items: Vec<(Triple, u64)>, valid_at: u64) {
        self.firing = Some(Firing {
            window: window.to_string(),
            items,
            valid_at,
        });
    }

    /// What the window being fired derives, kept from its earlier firings; `None` when there is
    /// no such window, so the rules run from scratch
    fn materialize_kept(&mut self) -> Option<Vec<Triple>> {
        let firing = self.firing.take()?;
        if self.window_mode == WindowReasoningMode::FromScratch
            || (self.rules.is_empty() && self.srl.is_none())
        {
            return None;
        }
        let base: HashSet<Triple> = self
            .item
            .query_default_triples(None, None, None)
            .into_iter()
            .collect();
        let facts = match self.window_mode {
            WindowReasoningMode::Dred => self.maintain_window(&firing.window, &base),
            WindowReasoningMode::ExpirationTime => self.expire_window(&firing),
            WindowReasoningMode::FromScratch => return None,
        };
        let derived: Vec<Triple> = facts.difference(&base).cloned().collect();
        for triple in &derived {
            self.item.add_triple(triple.clone());
            self.derived_triples.push(triple.clone());
        }
        Some(derived)
    }

    /// Brings a window's stores up to date with `base`, its content now, and returns what the
    /// last one holds; a store that stops derives nothing and starts afresh next firing
    fn maintain_window(&mut self, window: &str, base: &HashSet<Triple>) -> HashSet<Triple> {
        if !self.derivations.contains_key(window) {
            let mut entailments = Vec::new();
            if !self.rules.is_empty() {
                entailments.push(Entailment::Datalog(self.rules.clone()));
            }
            if let Some((set, stratification)) = &self.srl {
                entailments.push(Entailment::SparqlRl(set.clone(), *stratification));
            }
            let mut stages = Vec::new();
            for entailment in entailments {
                let mut db = KolibrieDB::new();
                db.adopt_terms(self.item.terms());
                db.quoted_triple_store = self.item.quoted_triple_store.clone();
                if let Err(stopped) = db.set_entailment(entailment) {
                    error!("Window rules derived nothing for {window}: {stopped}");
                    return base.clone();
                }
                stages.push((db, HashSet::new()));
            }
            self.derivations
                .insert(window.to_string(), WindowDerivation::Dred(stages));
        }
        let Some(WindowDerivation::Dred(stages)) = self.derivations.get_mut(window) else {
            return base.clone();
        };
        let mut facts = base.clone();
        for (db, given) in stages.iter_mut() {
            for triple in given.difference(&facts) {
                db.delete_triple(triple);
            }
            for triple in facts.difference(given) {
                db.add_triple(triple.clone());
            }
            *given = facts;
            if let Err(stopped) = db.maintain_entailment() {
                error!("Window rules derived nothing for {window}: {stopped}");
                self.derivations.remove(window);
                return base.clone();
            }
            facts = db
                .query_default_triples(None, None, None)
                .into_iter()
                .collect();
        }
        facts
    }

    /// Adds a window's items until they leave it, drops what expired, and returns what is left
    fn expire_window(&mut self, firing: &Firing) -> HashSet<Triple> {
        let (width, slide) = self
            .window_sizes
            .get(&firing.window)
            .copied()
            .unwrap_or((0, 0));
        let spec = WindowData {
            alpha: width,
            slide,
            triples: Vec::new(),
        };
        let terms = self.item.terms();
        let rules = &self.rules;
        let derivation = self
            .derivations
            .entry(firing.window.clone())
            .or_insert_with(|| {
                WindowDerivation::Expiration(Box::new(IncrementalSdsPlus::plain(rules, &terms)))
            });
        let WindowDerivation::Expiration(sds_plus) = derivation else {
            return HashSet::new();
        };
        for (triple, time) in &firing.items {
            let expiry = spec.expiry(*time);
            if expiry > firing.valid_at {
                sds_plus.insert(0, triple, expiry);
            }
        }
        sds_plus.advance(firing.valid_at);
        sds_plus
            .component_facts()
            .remove(&0)
            .unwrap_or_default()
            .into_iter()
            .collect()
    }
}

/// Allow downcasting from trait objects by exposing Any for mutable references
impl AsAnyMut for SimpleR2R {
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

/// Implement the R2R operator trait for SimpleR2R
impl R2ROperator<Triple, Vec<PhysicalOperator>, Vec<(String, String)>> for SimpleR2R {
    fn load_triples(&mut self, _data: &str, _syntax: String) -> Result<(), String> {
        error!("Unsupported operation");
        Err("something went wrong".to_string())
    }

    fn load_rules(&mut self, data: &str) -> Result<(), &'static str> {
        if data.trim().is_empty() {
            return Ok(());
        }
        let mut temp_reasoner = Reasoner::new();
        temp_reasoner.adopt_terms(self.item.terms());
        let mut remaining = data;
        loop {
            match parse_n3_rule(remaining, &mut temp_reasoner) {
                Ok((rest, (_, rule))) => {
                    self.rules.push(rule);
                    remaining = rest;
                    if remaining.trim().is_empty() {
                        break;
                    }
                }
                Err(_) => return Err("Failed to parse N3 rules"),
            }
        }
        Ok(())
    }

    fn add(&mut self, data: Triple) {
        let holders = self.holders.entry(data.clone()).or_insert(0);
        *holders += 1;
        if *holders == 1 {
            self.item.add_triple(data);
        }
    }

    fn remove(&mut self, data: &Triple) {
        match self.holders.get_mut(data) {
            Some(holders) if *holders > 1 => *holders -= 1,
            Some(_) => {
                self.holders.remove(data);
                self.item.delete_triple(data);
            }
            None => {}
        }
    }

    fn materialize(&mut self) -> Vec<Triple> {
        for t in &self.derived_triples {
            if !self.holders.contains_key(t) {
                self.item.delete_triple(t);
            }
        }
        self.derived_triples.clear();

        if let Some(derived) = self.materialize_kept() {
            return derived;
        }

        if self.rules.is_empty() {
            return self.materialize_srl();
        }

        let mut reasoner = Reasoner::new();
        reasoner.adopt_terms(self.item.terms());
        reasoner.rules = self.rules.clone();
        self.last_hybrid_results.clear();
        self.last_hybrid_error = None;

        let derived = if let Some(config) = &self.hybrid_config {
            match reasoner.infer_new_facts_with_hybrid_over(
                Some(&self.item),
                self.live_seed_snapshot.clone(),
                config,
            ) {
                Ok((derived, results, _lineage)) => {
                    self.last_hybrid_results = results;
                    derived
                }
                Err(error) => {
                    self.last_hybrid_error = Some(error.to_string());
                    error!("hybrid materialisation failed: {}", error);
                    return Vec::new();
                }
            }
        } else {
            reasoner.infer_new_facts_semi_naive_over(&self.item)
        };
        debug!("materialize: {} facts derived by reasoning", derived.len());
        for t in &derived {
            self.item.add_triple(t.clone());
            self.derived_triples.push(t.clone());
        }
        if !self.last_hybrid_results.is_empty() {
            let annotations = {
                let mut dict = self.item.dictionary.write();
                let mut quoted = self.item.quoted_triple_store.write().unwrap();
                encode_hybrid_results_as_rdf_star(&self.last_hybrid_results, &mut dict, &mut quoted)
            };
            for annotation in annotations {
                self.item.add_triple(annotation.clone());
                self.derived_triples.push(annotation);
            }
        }
        let mut derived = derived;
        derived.extend(self.materialize_srl());
        derived
    }

    fn execute_query(&mut self, op: &PhysicalOperator) -> Vec<Vec<(String, String)>> {
        debug!("SimpleR2R executing query with PhysicalOperator");

        ExecutionEngine::execute(op, &mut self.item)
            .into_iter()
            .map(|hashmap| {
                let mut v: Vec<(String, String)> = hashmap.into_iter().collect();
                v.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                v
            })
            .collect()
    }

    fn parse_data(&mut self, data: &str) -> Vec<Triple> {
        if self.stream_terms {
            return self
                .item
                .parse_and_encode_stream_ntriples(data, self.document);
        }
        self.item
            .parse_and_encode_ntriples_in_scope(data, self.document)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_triple_held_by_two_windows_survives_one_removing_it() {
        let mut r2r = SimpleR2R::new();
        let triple =
            r2r.parse_data("<http://ex.org/s> <http://ex.org/p> <http://ex.org/o> .")[0].clone();
        r2r.add(triple.clone()); // window A
        r2r.add(triple.clone()); // window B
        r2r.remove(&triple); // window A moves on
        assert_eq!(r2r.item.quad_count(), 1, "window B still holds the triple");
        r2r.remove(&triple); // window B moves on
        assert_eq!(r2r.item.quad_count(), 0);
    }

    #[test]
    fn a_window_triple_survives_clearing_an_earlier_derivation_of_it() {
        let mut r2r = SimpleR2R::new();
        r2r.load_rules("{ ?s <http://ex.org/p> ?o } => { ?s <http://ex.org/q> ?o }")
            .unwrap();
        let premise =
            r2r.parse_data("<http://ex.org/s> <http://ex.org/p> <http://ex.org/o> .")[0].clone();
        let derived =
            r2r.parse_data("<http://ex.org/s> <http://ex.org/q> <http://ex.org/o> .")[0].clone();
        r2r.add(premise.clone()); // window A derives `derived`
        r2r.materialize();
        r2r.remove(&premise);
        r2r.add(derived.clone()); // window B holds `derived` as content
        r2r.materialize();
        assert_eq!(r2r.item.quad_count(), 1, "window B's triple is still there");
    }
}
