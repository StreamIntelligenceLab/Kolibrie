/*
 * Copyright © 2025 Volodymyr Kadzhaia
 * Copyright © 2025 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Materialising what N3 or SPARQL 1.2 RL rules entail, so that queries over the store see it

use super::scope::ReasoningScope;
use super::KolibrieDB;
use n3::srl::{RuleSet, SrlReasoner, Stratification};
use n3::terms::{Compound, TermStore};
use n3::{N3Error, N3Reasoner};
use shared::dataset_index::{DatasetIndex, GraphId, Quad};
use shared::quoted_triple_store::{is_quoted_triple_id, QuotedTripleStore};
use shared::rdf_term;
use shared::triple::Triple;
use std::collections::HashMap;

const RDF_FIRST: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#first";
const RDF_REST: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#rest";
const RDF_NIL: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#nil";

/// How the N3 reasoner spells the blank nodes a rule's conclusion introduces
const WITNESS: &str = "_:kolibrie-n3-";

impl KolibrieDB {
    /// Adds to the default graph the facts of an N3 document and every triple its forward rules
    /// entail from them and the stored default graph, returning how many triples were new
    ///
    /// # Errors
    /// Returns the parse error for malformed N3, [`N3Error::Unsupported`] for backward rules
    /// `<=` and `log:query`, whose conclusions a store cannot hold, and [`N3Error::Fuse`] or
    /// [`N3Error::Limit`] when reasoning stops; the store is unchanged then
    pub fn materialize_n3(&mut self, n3_document: &str) -> Result<usize, N3Error> {
        self.materialize_n3_document(&n3::parse_document(n3_document, None)?)
    }

    /// [`Self::materialize_n3`] for a document already parsed
    ///
    /// # Errors
    /// As [`Self::materialize_n3`], apart from parse errors
    pub fn materialize_n3_document(
        &mut self,
        document: &n3::syntax::Document,
    ) -> Result<usize, N3Error> {
        self.materialize_n3_in(document, &ReasoningScope::default_graph())
    }

    /// [`Self::materialize_n3_document`] over the graphs `scope` reads, adding what the
    /// document entails to the graph it writes; see [`ReasoningScope`]
    ///
    /// # Errors
    /// As [`Self::materialize_n3_document`]; the store is unchanged then
    pub fn materialize_n3_in(
        &mut self,
        document: &n3::syntax::Document,
        scope: &ReasoningScope,
    ) -> Result<usize, N3Error> {
        let mut working = self.take_scope(scope);
        // Held throughout, so no other user of the dictionary sees it taken out
        let mut terms = self.dictionary.write();
        let mut store = TermStore::new();
        store.dictionary = std::mem::take(&mut *terms);
        let mut reasoner = N3Reasoner::with_store(store);
        // The reasoner works in the scope's own index, so the output graph is not copied
        let adopted = reasoner.adopt_facts(std::mem::take(&mut working.index));
        let stored = reasoner.fact_count();
        let entailed = adopted.and_then(|()| entail(&mut reasoner, document));
        let new = reasoner.facts_since(stored);
        let triples = entailed
            .map(|()| Storable::new(&mut reasoner.store, &mut Rewrites::new()).triples(&new));
        working.index = reasoner.take_facts();
        *terms = std::mem::take(&mut reasoner.store.dictionary);
        drop(terms);
        // Every new fact goes back in below only if the run succeeded, as a storable triple
        for triple in &new {
            working.index.delete_triple(triple);
        }
        self.return_scope(scope, working);
        let triples = triples?;
        for (prefix, iri) in &document.prefixes {
            self.prefixes.insert(prefix.clone(), iri.clone());
        }
        Ok(self.add_to_graph(scope.write(), triples).len())
    }

    /// Adds to the default graph what a SPARQL 1.2 RL rule set infers from the stored default
    /// graph, its DATA blocks included, returning how many triples were new
    ///
    /// # Errors
    /// Returns the parse error for a malformed rule set, [`N3Error::NotWellFormed`] or
    /// [`N3Error::Unstratifiable`] for one the specification gives no outcome, and
    /// [`N3Error::Unsupported`] or [`N3Error::Limit`] when evaluation stops; the store is
    /// unchanged then
    pub fn materialize_srl(&mut self, rule_set: &str) -> Result<usize, N3Error> {
        let set = n3::srl::parse_ruleset(rule_set, None)?;
        self.materialize_srl_rules(&set, Stratification::Spec)
    }

    /// [`Self::materialize_srl`] for a rule set already parsed, stratified as `stratification`
    /// says
    ///
    /// # Errors
    /// As [`Self::materialize_srl`], apart from parse errors
    pub fn materialize_srl_rules(
        &mut self,
        set: &RuleSet,
        stratification: Stratification,
    ) -> Result<usize, N3Error> {
        self.materialize_srl_triples(set, stratification)
            .map(|triples| triples.len())
    }

    /// [`Self::materialize_srl_rules`], returning the triples it added
    ///
    /// # Errors
    /// As [`Self::materialize_srl_rules`]
    pub fn materialize_srl_triples(
        &mut self,
        set: &RuleSet,
        stratification: Stratification,
    ) -> Result<Vec<Triple>, N3Error> {
        self.run_srl(set, stratification, None, &ReasoningScope::default_graph())
            .map(|(triples, _)| triples)
    }

    /// [`Self::materialize_srl_triples`], with a `pe:` proof of what the rule set inferred that
    /// attributes the store's triples to `source`
    ///
    /// # Errors
    /// As [`Self::materialize_srl_rules`]
    /// `graphs` names the graph of each predicate prefix, as
    /// [`SrlReasoner::set_predicate_graphs`] takes them, linked with `urn:kolibrie:window`
    pub fn materialize_srl_proved(
        &mut self,
        set: &RuleSet,
        stratification: Stratification,
        source: &str,
        graphs: Vec<(String, Option<String>)>,
    ) -> Result<(Vec<Triple>, String), N3Error> {
        self.run_srl(
            set,
            stratification,
            Some((source, graphs)),
            &ReasoningScope::default_graph(),
        )
        .map(|(triples, proof)| (triples, proof.unwrap_or_default()))
    }

    /// [`Self::materialize_srl_rules`] over the graphs `scope` reads, adding what the rule set
    /// infers, DATA blocks included, to the graph it writes; see [`ReasoningScope`]
    ///
    /// # Errors
    /// As [`Self::materialize_srl_rules`]; the store is unchanged then
    pub fn materialize_srl_rules_in(
        &mut self,
        set: &RuleSet,
        stratification: Stratification,
        scope: &ReasoningScope,
    ) -> Result<usize, N3Error> {
        self.run_srl(set, stratification, None, scope)
            .map(|(triples, _)| triples.len())
    }

    /// Runs a rule set over the graphs `scope` reads and adds what it infers to the graph it
    /// writes, with a proof when `proof` names the source to attribute the store's triples to
    fn run_srl(
        &mut self,
        set: &RuleSet,
        stratification: Stratification,
        proof: Option<(&str, Vec<(String, Option<String>)>)>,
        scope: &ReasoningScope,
    ) -> Result<(Vec<Triple>, Option<String>), N3Error> {
        let mut working = self.take_scope(scope);
        let mut terms = self.dictionary.write();
        let mut store = TermStore::new();
        store.dictionary = std::mem::take(&mut *terms);
        let mut quoted = self
            .quoted_triple_store
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // The reasoner reads triple terms as its own formulas, put back as stored afterwards
        let restored = triple_terms_as_formulas(&mut working.index, &mut store, &quoted);
        let mut reasoner = SrlReasoner::with_store(store);
        let proved = proof.is_some();
        if let Some((source, graphs)) = proof {
            reasoner.enable_proofs();
            reasoner.set_source_label(source);
            reasoner.set_predicate_graphs("urn:kolibrie:window", graphs);
        }
        reasoner.adopt_facts(std::mem::take(&mut working.index));
        let ran = reasoner.infer_with(set, stratification).map(|_| ());
        let new = reasoner.inferred().to_vec();
        let written = proved.then(|| reasoner.proof());
        let triples = ran.map(|()| {
            Storable::new(&mut reasoner.store, &mut Rewrites::new())
                .with_triple_terms(&mut quoted)
                .triples(&new)
        });
        working.index = reasoner.take_facts();
        *terms = std::mem::take(&mut reasoner.store.dictionary);
        drop(terms);
        drop(quoted);
        for triple in &new {
            working.index.delete_triple(triple);
        }
        for (stored, read) in restored {
            working.index.delete_triple(&read);
            working.index.insert_triple(&stored);
        }
        self.return_scope(scope, working);
        let triples = triples?;
        for (prefix, iri) in &set.prefixes {
            self.prefixes.insert(prefix.clone(), iri.clone());
        }
        let added = self.add_to_graph(scope.write(), triples);
        Ok((added, written))
    }

    /// Adds `triples` to `graph`, returning those that were new to it
    fn add_to_graph(&mut self, graph: GraphId, triples: Vec<Triple>) -> Vec<Triple> {
        triples
            .into_iter()
            .filter(|triple| {
                self.dataset_index.insert_quad(&Quad {
                    subject: triple.subject,
                    predicate: triple.predicate,
                    object: triple.object,
                    graph,
                })
            })
            .collect()
    }
}

/// Rewrites every default-graph triple holding a stored triple term to hold the reasoner's
/// formula for it, returning each stored triple with its rewrite
pub(super) fn triple_terms_as_formulas(
    index: &mut DatasetIndex,
    store: &mut TermStore,
    quoted: &QuotedTripleStore,
) -> Vec<(Triple, Triple)> {
    if quoted.is_empty() {
        return Vec::new();
    }
    let holding: Vec<Triple> = index
        .query(None, None, None)
        .into_iter()
        .filter(|t| {
            [t.subject, t.predicate, t.object]
                .into_iter()
                .any(is_quoted_triple_id)
        })
        .collect();
    holding
        .into_iter()
        .map(|stored| {
            let read = as_formulas(&stored, store, quoted);
            index.delete_triple(&stored);
            index.insert_triple(&read);
            (stored, read)
        })
        .collect()
}

/// A stored triple with each triple term in it read as the reasoner's formula for it
pub(super) fn as_formulas(
    stored: &Triple,
    store: &mut TermStore,
    quoted: &QuotedTripleStore,
) -> Triple {
    fn formula(id: u32, store: &mut TermStore, quoted: &QuotedTripleStore) -> u32 {
        match quoted.decode(id) {
            Some((s, p, o)) if is_quoted_triple_id(id) => {
                let triple = Triple {
                    subject: formula(s, store, quoted),
                    predicate: formula(p, store, quoted),
                    object: formula(o, store, quoted),
                };
                store.formula(vec![triple])
            }
            _ => id,
        }
    }
    Triple {
        subject: formula(stored.subject, store, quoted),
        predicate: formula(stored.predicate, store, quoted),
        object: formula(stored.object, store, quoted),
    }
}

/// Loads the document and saturates, refusing rules a store cannot honour
fn entail(reasoner: &mut N3Reasoner, document: &n3::syntax::Document) -> Result<(), N3Error> {
    reasoner.load(document)?;
    refuse_unstorable(reasoner)?;
    reasoner.run()?;
    // A forward rule can conclude a backward rule
    refuse_unstorable(reasoner)
}

fn refuse_unstorable(reasoner: &N3Reasoner) -> Result<(), N3Error> {
    if reasoner.has_backward_rules() {
        Err(N3Error::Unsupported(
            "backward rules '<=' when materializing: what they conclude is proved on demand, \
             never stored, so a query would miss it"
                .to_string(),
        ))
    } else if reasoner.has_queries() {
        Err(N3Error::Unsupported(
            "'log:query' when materializing: query the store with SPARQL instead".to_string(),
        ))
    } else {
        Ok(())
    }
}

/// How reasoner terms were rewritten for the store, kept so later rewrites agree with earlier ones
#[derive(Debug, Clone)]
pub(super) struct Rewrites {
    scope: u64,
    rewritten: HashMap<u32, u32>,
    /// The chain triples each list term was stored as, its items' chains included
    chains: HashMap<u32, Vec<Triple>>,
    lists: usize,
}

impl Rewrites {
    pub(super) fn new() -> Self {
        Rewrites {
            scope: rdf_term::next_document_scope(),
            rewritten: HashMap::new(),
            chains: HashMap::new(),
            lists: 0,
        }
    }
}

/// Rewrites reasoner facts into triples the store can hold
pub(super) struct Storable<'a> {
    store: &'a mut TermStore,
    /// Where a one-triple formula is stored as a triple term; without it such a fact is left out
    triple_terms: Option<&'a mut QuotedTripleStore>,
    rewrites: &'a mut Rewrites,
    out: Vec<Triple>,
}

impl<'a> Storable<'a> {
    pub(super) fn new(store: &'a mut TermStore, rewrites: &'a mut Rewrites) -> Self {
        Storable {
            store,
            triple_terms: None,
            rewrites,
            out: Vec::new(),
        }
    }

    /// Stores one-triple formulas as triple terms in `quoted`, as SPARQL 1.2 RL means them
    pub(super) fn with_triple_terms(mut self, quoted: &'a mut QuotedTripleStore) -> Self {
        self.triple_terms = Some(quoted);
        self
    }

    /// `facts` with lists as `rdf:first`/`rdf:rest` chains, each chain before its first use,
    /// leaving out every fact with a formula or a variable in it
    pub(super) fn triples(mut self, facts: &[Triple]) -> Vec<Triple> {
        for fact in facts {
            let terms = [fact.subject, fact.predicate, fact.object].map(|id| self.term(id));
            if let [Some(subject), Some(predicate), Some(object)] = terms {
                self.out.push(Triple {
                    subject,
                    predicate,
                    object,
                });
            }
        }
        self.out
    }

    /// The id `id` is stored as, or `None` for a term no RDF triple can hold
    fn term(&mut self, id: u32) -> Option<u32> {
        if let Some(&done) = self.rewrites.rewritten.get(&id) {
            if let Some(chain) = self.rewrites.chains.get(&id) {
                self.out.extend(chain.iter().cloned());
            }
            return Some(done);
        }
        let stored = match self.store.compound(id) {
            None => match self.store.dictionary.decode(id) {
                Some(spelling) if spelling.starts_with(WITNESS) => {
                    let label = rdf_term::spell_blank_node(&spelling[2..], self.rewrites.scope);
                    self.store.dictionary.encode(&label)
                }
                _ => id,
            },
            Some(Compound::List(items)) => {
                let items = items.clone();
                let start = self.out.len();
                let head = self.list(&items)?;
                self.rewrites.chains.insert(id, self.out[start..].to_vec());
                head
            }
            Some(Compound::Formula(triples))
                if triples.len() == 1 && self.triple_terms.is_some() =>
            {
                let triple = triples[0].clone();
                let [subject, predicate, object] =
                    [triple.subject, triple.predicate, triple.object].map(|id| self.term(id));
                let quoted = self.triple_terms.as_deref_mut()?;
                quoted.encode(subject?, predicate?, object?)
            }
            Some(Compound::Formula(_) | Compound::Var(_) | Compound::Logic(_)) => return None,
        };
        self.rewrites.rewritten.insert(id, stored);
        Some(stored)
    }

    /// The head of a chain holding `items`, the chain's triples queued
    fn list(&mut self, items: &[u32]) -> Option<u32> {
        let values = items
            .iter()
            .map(|&item| self.term(item))
            .collect::<Option<Vec<u32>>>()?;
        let first = self.store.dictionary.encode(RDF_FIRST);
        let rest = self.store.dictionary.encode(RDF_REST);
        let mut tail = self.store.dictionary.encode(RDF_NIL);
        let mut chain = Vec::with_capacity(values.len() * 2);
        for value in values.into_iter().rev() {
            self.rewrites.lists += 1;
            let label = rdf_term::spell_blank_node(
                &format!(".list{}", self.rewrites.lists),
                self.rewrites.scope,
            );
            let cell = self.store.dictionary.encode(&label);
            chain.push(Triple {
                subject: cell,
                predicate: rest,
                object: tail,
            });
            chain.push(Triple {
                subject: cell,
                predicate: first,
                object: value,
            });
            tail = cell;
        }
        chain.reverse();
        self.out.extend(chain);
        Some(tail)
    }
}
