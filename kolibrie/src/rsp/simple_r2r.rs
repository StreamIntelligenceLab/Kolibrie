/*
 * Copyright © 2025 Volodymyr Kadzhaia
 * Copyright © 2025 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! A straightforward [`R2ROperator`] backed by a [`KolibrieDB`]

use crate::database::KolibrieDB;
use crate::rsp::r2r::{AsAnyMut, R2ROperator};
use crate::streamertail_optimizer::{ExecutionEngine, PhysicalOperator};
use datalog::parser_n3_logic::parse_n3_rule;
use datalog::reasoning::Reasoner;
use n3::srl::{RuleSet, Stratification};
use shared::hybrid::{
    encode_hybrid_results_as_rdf_star, HybridConfig, HybridError, HybridProbabilityResult,
    SeedSnapshot,
};
use shared::rule::Rule;
use shared::triple::Triple;
use std::collections::HashMap;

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
    /// Where proofs of the SPARQL 1.2 RL rule set's runs go, when they are kept
    srl_proofs: Option<SrlProofLog>,
    /// The proof of the last run, until the engine stamps it with its window and time
    last_srl_proof: Option<String>,
    derived_triples: Vec<Triple>,
    holders: HashMap<Triple, usize>,
    document: u64,
    hybrid_config: Option<HybridConfig>,
    live_seed_snapshot: SeedSnapshot,
    last_hybrid_results: HashMap<Triple, HybridProbabilityResult>,
    last_hybrid_error: Option<String>,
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
                .materialize_srl_proved(rules, *stratification, "the window's content")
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
        }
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
