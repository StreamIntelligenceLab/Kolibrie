/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Maintaining a materialised streaming dataset across ticks instead of rebuilding it

use crate::cross_window_sds::{
    all_component_iris, annotate_predicate, strip_window_prefix, translate_sds_to_datalog, Sds,
};
use crate::reasoning::materialisation::provenance_semi_naive::semi_naive_with_initial_tags_and_delta;
use crate::reasoning::Reasoner;
use shared::provenance::ExpirationProvenance;
use shared::rule::Rule;
use shared::tag_store::TagStore;
use shared::term_encoder::SharedTerms;
use shared::triple::Triple;
use std::collections::HashMap;

/// Internal incremental state: maps component IRI → (annotated-triple → expiry)
pub type SdsWithExpiry = HashMap<String, HashMap<Triple, u64>>;

/// Incrementally compute the SDS+ at `current_time`
pub fn incremental_sds_plus(
    rules: &[Rule],
    sds_current: &Sds,
    sds_plus_old: &SdsWithExpiry,
    dict: &SharedTerms,
    current_time: u64,
) -> SdsWithExpiry {
    let d_base = translate_sds_to_datalog(sds_current, dict, current_time);

    let d_old: Vec<(Triple, u64)> = sds_plus_old
        .values()
        .flat_map(|m| m.iter())
        .filter(|(_, &expiry)| expiry > current_time)
        .map(|(t, &e)| (t.clone(), e))
        .collect();

    let mut d_old_map: HashMap<Triple, u64> = HashMap::new();
    for (t, e) in &d_old {
        d_old_map
            .entry(t.clone())
            .and_modify(|old| *old = (*old).max(*e))
            .or_insert(*e);
    }

    let d_new: Vec<(Triple, u64)> = d_base
        .into_iter()
        .filter(|(t, expiry_new)| {
            d_old_map
                .get(t)
                .map_or(true, |&expiry_old| expiry_old < *expiry_new)
        })
        .collect();

    let mut reasoner = Reasoner::new();
    reasoner.adopt_terms(dict.clone());

    for (t, _) in &d_old {
        reasoner.dataset_index.insert(t);
    }
    for (t, _) in &d_new {
        reasoner.dataset_index.insert(t);
    }

    let mut initial_tags = TagStore::new(ExpirationProvenance);
    for (t, e) in d_old.iter().chain(d_new.iter()) {
        if *e < u64::MAX {
            initial_tags.set_tag(t, *e);
        }
    }

    for rule in rules {
        reasoner.add_rule(rule.clone());
    }

    let initial_delta: Vec<Triple> = d_new.iter().map(|(t, _)| t.clone()).collect();
    let (_new_triples, tag_store) = semi_naive_with_initial_tags_and_delta(
        &mut reasoner,
        None,
        ExpirationProvenance,
        initial_tags,
        initial_delta,
    );

    let component_iris = all_component_iris(sds_current);
    let all_facts = reasoner.dataset_index.query(None, None, None);
    let mut result: SdsWithExpiry = HashMap::new();

    for triple in all_facts {
        let pred_str = match dict.decode(triple.predicate).as_deref() {
            Some(s) => s.to_string(),
            None => continue,
        };

        if let Some((comp_iri, _local)) = strip_window_prefix(&pred_str, &component_iris) {
            let expiry = tag_store.get_tag(&triple);
            result
                .entry(comp_iri.to_string())
                .or_default()
                .insert(triple, expiry);
        }
    }

    result
}

/// The SDS+ kept as encoded facts in one reasoner across ticks, so each tick only adds the facts
/// that are new or live longer and drops those that expired
///
/// Components are named by their index in the IRIs given to [`Self::new`]; a fact's predicate is
/// the component's IRI followed by its local predicate, as [`annotate_predicate`] writes it
pub struct IncrementalSdsPlus {
    reasoner: Reasoner,
    tags: TagStore<ExpirationProvenance>,
    components: Vec<String>,
    by_length: Vec<String>,
    annotated: HashMap<(usize, u32), u32>,
    local: HashMap<u32, Option<(usize, u32)>>,
    delta: Vec<Triple>,
    /// Whether facts keep their own predicates, in a single component, instead of ones naming it
    plain: bool,
}

impl std::fmt::Debug for IncrementalSdsPlus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IncrementalSdsPlus")
            .field("components", &self.components)
            .field("facts", &self.reasoner.dataset_index.len_default())
            .field("expiring", &self.tags.len())
            .finish_non_exhaustive()
    }
}

impl IncrementalSdsPlus {
    /// An empty SDS+ over these component IRIs, deriving with `rules`
    pub fn new(rules: &[Rule], dict: &SharedTerms, components: Vec<String>) -> Self {
        let mut reasoner = Reasoner::new();
        reasoner.adopt_terms(dict.clone());
        for rule in rules {
            reasoner.add_rule(rule.clone());
        }
        let mut by_length = components.clone();
        by_length.sort_by_key(|iri| std::cmp::Reverse(iri.len()));
        Self {
            reasoner,
            tags: TagStore::new(ExpirationProvenance),
            components,
            by_length,
            annotated: HashMap::new(),
            local: HashMap::new(),
            delta: Vec::new(),
            plain: false,
        }
    }

    /// An SDS+ of one component whose facts keep their own predicates, deriving with `rules`
    /// written over those predicates
    pub fn plain(rules: &[Rule], dict: &SharedTerms) -> Self {
        Self {
            plain: true,
            ..Self::new(rules, dict, vec![String::new()])
        }
    }

    fn annotate(&mut self, component: usize, triple: &Triple) -> Triple {
        if self.plain {
            return triple.clone();
        }
        let key = (component, triple.predicate);
        let predicate = match self.annotated.get(&key) {
            Some(&id) => id,
            None => {
                let dict = self.reasoner.terms();
                let local = dict.decode(triple.predicate).unwrap_or_default();
                let id = dict.encode(&annotate_predicate(&self.components[component], &local));
                self.annotated.insert(key, id);
                self.local.insert(id, Some(key));
                id
            }
        };
        Triple {
            subject: triple.subject,
            predicate,
            object: triple.object,
        }
    }

    /// Adds `triple` to `component` until `expiry`, unless it is already there as long
    pub fn insert(&mut self, component: usize, triple: &Triple, expiry: u64) {
        let fact = self.annotate(component, triple);
        if !self.reasoner.dataset_index.insert(&fact) && self.tags.get_tag(&fact) >= expiry {
            return;
        }
        self.tags.set_tag(&fact, expiry);
        self.delta.push(fact);
    }

    /// Drops the facts expired by `current_time`, then derives from the facts added since the
    /// last call
    pub fn advance(&mut self, current_time: u64) {
        let expired: Vec<Triple> = self
            .tags
            .iter()
            .filter(|(_, &expiry)| expiry <= current_time)
            .map(|(fact, _)| fact.clone())
            .collect();
        for fact in &expired {
            self.reasoner.dataset_index.delete(fact);
            self.tags.set_tag(fact, u64::MAX);
        }
        let delta = std::mem::take(&mut self.delta);
        if delta.is_empty() {
            return;
        }
        let tags = std::mem::replace(&mut self.tags, TagStore::new(ExpirationProvenance));
        let (_, tags) = semi_naive_with_initial_tags_and_delta(
            &mut self.reasoner,
            None,
            ExpirationProvenance,
            tags,
            delta,
        );
        self.tags = tags;
    }

    fn component_of(&mut self, predicate: u32) -> Option<(usize, u32)> {
        if let Some(&known) = self.local.get(&predicate) {
            return known;
        }
        let dict = self.reasoner.terms();
        let found = dict.decode(predicate).and_then(|text| {
            let (iri, local) = strip_window_prefix(&text, &self.by_length)?;
            let component = self.components.iter().position(|c| c == iri)?;
            Some((component, dict.encode(local)))
        });
        self.local.insert(predicate, found);
        found
    }

    /// The live facts of each component, by component index, with their local predicates
    pub fn component_facts(&mut self) -> HashMap<usize, Vec<Triple>> {
        let mut facts: HashMap<usize, Vec<Triple>> = HashMap::new();
        if self.plain {
            let all = self.reasoner.dataset_index.query(None, None, None);
            if !all.is_empty() {
                facts.insert(0, all);
            }
            return facts;
        }
        for fact in self.reasoner.dataset_index.query(None, None, None) {
            if let Some((component, predicate)) = self.component_of(fact.predicate) {
                facts.entry(component).or_default().push(Triple {
                    subject: fact.subject,
                    predicate,
                    object: fact.object,
                });
            }
        }
        facts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn triple(dict: &SharedTerms, s: &str, p: &str, o: &str) -> Triple {
        let (subject, predicate, object) = dict.encode_triple(s, p, o);
        Triple {
            subject,
            predicate,
            object,
        }
    }

    #[test]
    fn a_plain_sds_plus_derives_over_unannotated_predicates_until_expiry() {
        let dict = SharedTerms::new();
        let var = |name: &str| shared::terms::Term::Variable(name.to_string());
        let (_, reading, high) = dict.encode_triple("s", "reading", "high");
        let rule = Rule {
            premise: vec![(var("x"), shared::terms::Term::Constant(reading), var("y"))],
            negative_premise: vec![],
            conclusion: vec![(var("x"), shared::terms::Term::Constant(high), var("y"))],
            filters: vec![],
            builtins: vec![],
        };
        let mut sds_plus = IncrementalSdsPlus::plain(&[rule], &dict);
        let fact = triple(&dict, "s", "reading", "1");
        let derived = triple(&dict, "s", "high", "1");
        sds_plus.insert(0, &fact, 10);
        sds_plus.advance(5);
        let mut facts = sds_plus.component_facts().remove(&0).unwrap_or_default();
        facts.sort();
        let mut expected = vec![fact, derived];
        expected.sort();
        assert_eq!(facts, expected);
        sds_plus.advance(10);
        assert!(sds_plus.component_facts().is_empty());
    }

    #[test]
    fn a_fact_lives_until_its_latest_expiry_and_is_then_dropped() {
        let dict = SharedTerms::new();
        let mut sds_plus = IncrementalSdsPlus::new(&[], &dict, vec!["http://w/".to_string()]);
        let reading = triple(&dict, "s", "reading", "1");
        sds_plus.insert(0, &reading, 10);
        sds_plus.insert(0, &reading, 20);
        sds_plus.insert(0, &reading, 15);
        sds_plus.advance(12);
        assert_eq!(sds_plus.component_facts()[&0], vec![reading]);
        sds_plus.advance(20);
        assert!(sds_plus.component_facts().is_empty());
    }
}
