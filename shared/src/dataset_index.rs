/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};

use crate::id_hash::{TermBuildHasher, TermMap, TermSet};
use crate::terms::{Term, TriplePattern};
use crate::triple::Triple;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
/// Which graph a quad belongs to
pub enum GraphId {
    /// The unnamed default graph
    Default,
    /// A named graph, identified by its encoded IRI
    Named(u32),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
/// An encoded triple together with the graph it belongs to
pub struct Quad {
    /// Encoded subject
    pub subject: u32,
    /// Encoded predicate
    pub predicate: u32,
    /// Encoded object
    pub object: u32,
    /// The graph this quad is in
    pub graph: GraphId,
}

impl Quad {
    /// The quad's triple, discarding the graph
    pub fn triple(&self) -> Triple {
        Triple {
            subject: self.subject,
            predicate: self.predicate,
            object: self.object,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
/// The graph position of a pattern: fixed, or left open to bind
pub enum GraphTerm {
    /// Match only the default graph
    Default,
    /// Match one named graph
    Named(u32),
    /// Match any graph, binding its name to this variable
    Variable(String),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
/// A triple pattern extended with a graph position
pub struct QuadPattern {
    /// Subject position
    pub subject: Term,
    /// Predicate position
    pub predicate: Term,
    /// Object position
    pub object: Term,
    /// Graph position
    pub graph: GraphTerm,
}

type NestedIndex = TermMap<TermMap<TermSet>>;
type GraphNestedIndex = HashMap<GraphId, NestedIndex, TermBuildHasher>;
type SpoGraphIndex = TermMap<TermMap<TermMap<HashSet<GraphId, TermBuildHasher>>>>;

/// Quad storage with enough index orderings to answer any binding pattern without a full scan
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DatasetIndex {
    gspo: GraphNestedIndex,
    gpos: GraphNestedIndex,
    gosp: GraphNestedIndex,
    spog: SpoGraphIndex,
    #[serde(default)]
    named_graphs: HashSet<u32>,
    #[serde(skip)]
    generation: u64,
    #[serde(skip)]
    resets: u64,
    #[serde(skip)]
    journal: Option<Journal>,
    /// The graphs whose changes the journal records
    #[serde(skip)]
    journaled: HashSet<GraphId, TermBuildHasher>,
}

/// The insertions and deletions asked of an index's journaled graphs since its journal was read
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Journal {
    /// Each quad asked to be inserted (`true`) or deleted (`false`), in order, whether or not
    /// the request changed the index
    pub changes: Vec<(Quad, bool)>,
    /// Set when the index was cleared, which the changes do not list
    pub reset: bool,
}

impl DatasetIndex {
    /// An empty index with no graphs
    pub fn new() -> Self {
        Self::default()
    }

    /// Mutation counter; compare readings with `wrapping_sub`, not `<`
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Number of non-empty `clear()` calls
    pub fn resets(&self) -> u64 {
        self.resets
    }

    fn record_change(&mut self) {
        self.generation = self.generation.wrapping_add(1);
    }

    /// Starts recording default-graph insertions and deletions, dropping any recorded before
    pub fn start_journal(&mut self, graphs: impl IntoIterator<Item = GraphId>) {
        self.journal = Some(Journal::default());
        self.journaled = graphs.into_iter().collect();
    }

    /// Stops recording, returning what was recorded since it was last read
    pub fn stop_journal(&mut self) -> Option<Journal> {
        self.journal.take()
    }

    /// What was recorded since the journal was started or last read, leaving it recording;
    /// `None` when no journal is kept
    pub fn read_journal(&mut self) -> Option<Journal> {
        self.journal.as_mut().map(std::mem::take)
    }

    fn journal(&mut self, quad: &Quad, inserted: bool) {
        if let Some(journal) = self.journal.as_mut() {
            if self.journaled.contains(&quad.graph) {
                journal.changes.push((quad.clone(), inserted));
            }
        }
    }

    /// Inserts into the default graph
    pub fn insert_triple(&mut self, triple: &Triple) -> bool {
        self.insert_quad(&Quad {
            subject: triple.subject,
            predicate: triple.predicate,
            object: triple.object,
            graph: GraphId::Default,
        })
    }

    /// Removes from the default graph
    pub fn delete_triple(&mut self, triple: &Triple) -> bool {
        self.delete_quad(&Quad {
            subject: triple.subject,
            predicate: triple.predicate,
            object: triple.object,
            graph: GraphId::Default,
        })
    }

    /// Alias for [`Self::insert_triple`]
    pub fn insert(&mut self, triple: &Triple) -> bool {
        self.insert_triple(triple)
    }

    /// Alias for [`Self::delete_triple`]
    pub fn delete(&mut self, triple: &Triple) -> bool {
        self.delete_triple(triple)
    }

    /// Alias for [`Self::query_default`]
    pub fn query(&self, s: Option<u32>, p: Option<u32>, o: Option<u32>) -> Vec<Triple> {
        self.query_default(s, p, o)
    }

    /// Inserts `quad`, creating its graph if needed
    pub fn insert_quad(&mut self, quad: &Quad) -> bool {
        self.journal(quad, true);
        let named_a_graph = match quad.graph {
            GraphId::Named(graph) => self.named_graphs.insert(graph),
            GraphId::Default => false,
        };

        if self.contains_quad(quad) {
            if named_a_graph {
                self.record_change();
            }
            return false;
        }

        let Quad {
            subject: s,
            predicate: p,
            object: o,
            graph: g,
        } = *quad;

        self.gspo
            .entry(g)
            .or_default()
            .entry(s)
            .or_default()
            .entry(p)
            .or_default()
            .insert(o);
        self.gpos
            .entry(g)
            .or_default()
            .entry(p)
            .or_default()
            .entry(o)
            .or_default()
            .insert(s);
        self.gosp
            .entry(g)
            .or_default()
            .entry(o)
            .or_default()
            .entry(s)
            .or_default()
            .insert(p);
        add_to_spog(&mut self.spog, s, p, o, g);
        self.record_change();
        true
    }

    /// Removes `quad`
    pub fn delete_quad(&mut self, quad: &Quad) -> bool {
        self.journal(quad, false);
        if !self.contains_quad(quad) {
            return false;
        }

        if let GraphId::Named(graph) = quad.graph {
            self.named_graphs.insert(graph);
        }

        let Quad {
            subject: s,
            predicate: p,
            object: o,
            graph: g,
        } = *quad;

        remove_from_graph_index(&mut self.gspo, g, s, p, o);
        remove_from_graph_index(&mut self.gpos, g, p, o, s);
        remove_from_graph_index(&mut self.gosp, g, o, s, p);
        remove_from_spog(&mut self.spog, s, p, o, g);
        self.record_change();
        true
    }

    /// Whether `quad` is present
    pub fn contains_quad(&self, quad: &Quad) -> bool {
        self.spog
            .get(&quad.subject)
            .and_then(|pred_map| pred_map.get(&quad.predicate))
            .and_then(|obj_map| obj_map.get(&quad.object))
            .is_some_and(|graphs| graphs.contains(&quad.graph))
    }

    /// Triples in the default graph matching the bound positions; `None` is a wildcard
    pub fn query_default(&self, s: Option<u32>, p: Option<u32>, o: Option<u32>) -> Vec<Triple> {
        self.query_graph(GraphId::Default, s, p, o)
            .into_iter()
            .map(|quad| quad.triple())
            .collect()
    }

    /// Queries a logical default graph formed by merging the supplied source graphs
    pub fn query_merged_graphs(
        &self,
        source_graphs: &[GraphId],
        s: Option<u32>,
        p: Option<u32>,
        o: Option<u32>,
    ) -> Vec<Triple> {
        source_graphs
            .iter()
            .flat_map(|graph| self.query_graph(*graph, s, p, o))
            .map(|quad| quad.triple())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// Quads in one graph matching the bound positions; `None` is a wildcard
    pub fn query_graph(
        &self,
        graph: GraphId,
        s: Option<u32>,
        p: Option<u32>,
        o: Option<u32>,
    ) -> Vec<Quad> {
        let mut results = Vec::new();
        self.for_each_match(graph, s, p, o, |triple| {
            results.push(Quad {
                subject: triple.subject,
                predicate: triple.predicate,
                object: triple.object,
                graph,
            });
        });
        results
    }

    /// Visits each triple of one graph matching the bound positions, without collecting them;
    /// `None` is a wildcard
    pub fn for_each_match(
        &self,
        graph: GraphId,
        s: Option<u32>,
        p: Option<u32>,
        o: Option<u32>,
        mut visit: impl FnMut(Triple),
    ) {
        let triple = |subject, predicate, object| Triple {
            subject,
            predicate,
            object,
        };
        match (s, p, o) {
            (Some(ss), Some(pp), Some(oo)) => {
                let quad = Quad {
                    subject: ss,
                    predicate: pp,
                    object: oo,
                    graph,
                };
                if self.contains_quad(&quad) {
                    visit(triple(ss, pp, oo));
                }
            }
            (Some(ss), Some(pp), None) => {
                if let Some(objects) = self
                    .gspo
                    .get(&graph)
                    .and_then(|subj_map| subj_map.get(&ss))
                    .and_then(|pred_map| pred_map.get(&pp))
                {
                    objects.iter().for_each(|&oo| visit(triple(ss, pp, oo)));
                }
            }
            (Some(ss), None, Some(oo)) => {
                if let Some(predicates) = self
                    .gosp
                    .get(&graph)
                    .and_then(|obj_map| obj_map.get(&oo))
                    .and_then(|subj_map| subj_map.get(&ss))
                {
                    predicates.iter().for_each(|&pp| visit(triple(ss, pp, oo)));
                }
            }
            (None, Some(pp), Some(oo)) => {
                if let Some(subjects) = self
                    .gpos
                    .get(&graph)
                    .and_then(|pred_map| pred_map.get(&pp))
                    .and_then(|obj_map| obj_map.get(&oo))
                {
                    subjects.iter().for_each(|&ss| visit(triple(ss, pp, oo)));
                }
            }
            (Some(ss), None, None) => {
                if let Some(pred_map) = self.gspo.get(&graph).and_then(|subj_map| subj_map.get(&ss))
                {
                    for (&pp, objects) in pred_map {
                        objects.iter().for_each(|&oo| visit(triple(ss, pp, oo)));
                    }
                }
            }
            (None, Some(pp), None) => {
                if let Some(obj_map) = self.gpos.get(&graph).and_then(|pred_map| pred_map.get(&pp))
                {
                    for (&oo, subjects) in obj_map {
                        subjects.iter().for_each(|&ss| visit(triple(ss, pp, oo)));
                    }
                }
            }
            (None, None, Some(oo)) => {
                if let Some(subj_map) = self.gosp.get(&graph).and_then(|obj_map| obj_map.get(&oo)) {
                    for (&ss, predicates) in subj_map {
                        predicates.iter().for_each(|&pp| visit(triple(ss, pp, oo)));
                    }
                }
            }
            (None, None, None) => {
                if let Some(subj_map) = self.gspo.get(&graph) {
                    for (&ss, pred_map) in subj_map {
                        for (&pp, objects) in pred_map {
                            objects.iter().for_each(|&oo| visit(triple(ss, pp, oo)));
                        }
                    }
                }
            }
        }
    }

    /// Quads across every named graph, excluding the default graph
    pub fn query_named_graphs(
        &self,
        s: Option<u32>,
        p: Option<u32>,
        o: Option<u32>,
        visible_graphs: Option<&HashSet<GraphId>>,
    ) -> Vec<Quad> {
        let mut results = Vec::new();

        if let (Some(ss), Some(pp), Some(oo)) = (s, p, o) {
            if let Some(graphs) = self
                .spog
                .get(&ss)
                .and_then(|pred_map| pred_map.get(&pp))
                .and_then(|obj_map| obj_map.get(&oo))
            {
                results.extend(
                    graphs
                        .iter()
                        .copied()
                        .filter(|g| *g != GraphId::Default)
                        .filter(|g| visible_graphs.map_or(true, |visible| visible.contains(g)))
                        .map(|graph| Quad {
                            subject: ss,
                            predicate: pp,
                            object: oo,
                            graph,
                        }),
                );
                return results;
            }
        }

        for graph in self.named_graphs() {
            if visible_graphs.map_or(false, |visible| !visible.contains(&graph)) {
                continue;
            }
            results.extend(self.query_graph(graph, s, p, o));
        }

        results
    }

    /// Quads matching a [`QuadPattern`], including its graph position
    pub fn query_quads(
        &self,
        s: Option<u32>,
        p: Option<u32>,
        o: Option<u32>,
        graph: Option<GraphId>,
    ) -> Vec<Quad> {
        match graph {
            Some(g) => self.query_graph(g, s, p, o),
            None => {
                let mut results = self.query_graph(GraphId::Default, s, p, o);
                results.extend(self.query_named_graphs(s, p, o, None));
                results
            }
        }
    }

    /// Default-graph triples matching `pattern`, treating variables as wildcards
    pub fn get_matching_triples(&self, pattern: &TriplePattern) -> Vec<Triple> {
        let (s, p, o) = pattern;
        let sub = constant_id(s);
        let pre = constant_id(p);
        let obj = constant_id(o);
        self.query_default(sub, pre, obj)
    }

    /// Whether `graph` exists, including when it is empty
    pub fn graph_exists(&self, graph: GraphId) -> bool {
        match graph {
            GraphId::Default => true,
            GraphId::Named(graph) => {
                self.named_graphs.contains(&graph) || self.gspo.contains_key(&GraphId::Named(graph))
            }
        }
    }

    /// Every named graph, excluding the default graph
    pub fn named_graphs(&self) -> Vec<GraphId> {
        let mut graphs: HashSet<u32> = self.named_graphs.clone();
        graphs.extend(self.gspo.keys().filter_map(|graph| match graph {
            GraphId::Default => None,
            GraphId::Named(graph) => Some(*graph),
        }));

        let mut graphs: Vec<_> = graphs.into_iter().map(GraphId::Named).collect();
        graphs.sort_unstable();
        graphs
    }

    /// Returns every graph identity, including the always-present default graph and named graphs
    /// without any quads
    pub fn graphs(&self) -> Vec<GraphId> {
        let mut graphs = vec![GraphId::Default];
        graphs.extend(self.named_graphs());
        graphs
    }

    /// Creates a graph identity without requiring a quad to be inserted
    pub fn create_graph(&mut self, graph: GraphId) -> bool {
        match graph {
            GraphId::Default => false,
            GraphId::Named(graph) => {
                let existed = self.graph_exists(GraphId::Named(graph));
                self.named_graphs.insert(graph);
                if !existed {
                    self.record_change();
                }
                !existed
            }
        }
    }

    /// Moves `graph` out into a new index that holds its quads as its default graph, leaving
    /// `graph` here empty, a named graph still existing; [`Self::put_graph`] moves them back.
    /// One pass over the graph's quads and none over any other graph's, and no journal entry,
    /// as a graph taken out is put back with its content only added to
    pub fn take_graph(&mut self, graph: GraphId) -> DatasetIndex {
        if let GraphId::Named(id) = graph {
            self.named_graphs.insert(id);
        }
        let mut taken = DatasetIndex::new();
        let Some(gspo) = self.gspo.remove(&graph) else {
            return taken;
        };
        for_each_nested(&gspo, |s, p, o| {
            remove_from_spog(&mut self.spog, s, p, o, graph);
            add_to_spog(&mut taken.spog, s, p, o, GraphId::Default);
        });
        taken.gspo.insert(GraphId::Default, gspo);
        for (from, to) in [
            (&mut self.gpos, &mut taken.gpos),
            (&mut self.gosp, &mut taken.gosp),
        ] {
            if let Some(nested) = from.remove(&graph) {
                to.insert(GraphId::Default, nested);
            }
        }
        self.record_change();
        taken
    }

    /// Moves the default graph of `from` into `graph`, creating a named graph if needed: the
    /// inverse of [`Self::take_graph`]. Quads `graph` already holds are kept; any other graph
    /// of `from` is dropped
    pub fn put_graph(&mut self, graph: GraphId, mut from: DatasetIndex) {
        if let GraphId::Named(id) = graph {
            self.named_graphs.insert(id);
        }
        let Some(gspo) = from.gspo.remove(&GraphId::Default) else {
            self.record_change();
            return;
        };
        if self.gspo.contains_key(&graph) {
            for_each_nested(&gspo, |subject, predicate, object| {
                self.insert_quad(&Quad {
                    subject,
                    predicate,
                    object,
                    graph,
                });
            });
            return;
        }
        for_each_nested(&gspo, |s, p, o| add_to_spog(&mut self.spog, s, p, o, graph));
        self.gspo.insert(graph, gspo);
        for (source, target) in [
            (&mut from.gpos, &mut self.gpos),
            (&mut from.gosp, &mut self.gosp),
        ] {
            if let Some(nested) = source.remove(&GraphId::Default) {
                target.insert(graph, nested);
            }
        }
        self.record_change();
    }

    /// Drops a graph identity and all of its quads
    pub fn drop_graph(&mut self, graph: GraphId) -> bool {
        match graph {
            GraphId::Default => {
                self.clear_graph(GraphId::Default);
                true
            }
            GraphId::Named(graph_id) => {
                let graph = GraphId::Named(graph_id);
                if !self.graph_exists(graph) {
                    return false;
                }
                self.clear_graph(graph);
                self.named_graphs.remove(&graph_id);
                self.record_change();
                true
            }
        }
    }

    /// Returns a complete, deterministic quad snapshot suitable for rebuilding all indexes without
    /// collapsing named graphs into the default graph
    pub fn all_quads(&self) -> Vec<Quad> {
        let mut quads = Vec::new();
        for graph in self.graphs() {
            quads.extend(self.query_graph(graph, None, None, None));
        }
        quads.sort_unstable();
        quads
    }

    /// Which graphs contain `triple`
    pub fn graphs_for_triple(&self, triple: &Triple) -> Vec<GraphId> {
        self.spog
            .get(&triple.subject)
            .and_then(|pred_map| pred_map.get(&triple.predicate))
            .and_then(|obj_map| obj_map.get(&triple.object))
            .map(|graphs| graphs.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Empties one graph, leaving the graph itself in existence
    pub fn clear_graph(&mut self, graph: GraphId) {
        if let GraphId::Named(graph_id) = graph {
            if self.graph_exists(graph) && self.named_graphs.insert(graph_id) {
                self.record_change();
            }
        }

        let quads = self.query_graph(graph, None, None, None);
        for quad in quads {
            self.delete_quad(&quad);
        }
    }

    /// Removes every quad and graph, and bumps [`Self::resets`] if anything was present
    pub fn clear(&mut self) {
        if self.gspo.is_empty() && self.named_graphs.is_empty() {
            return;
        }
        self.gspo.clear();
        self.gpos.clear();
        self.gosp.clear();
        self.spog.clear();
        self.named_graphs.clear();
        if let Some(journal) = self.journal.as_mut() {
            journal.reset = true;
        }
        self.resets = self.resets.wrapping_add(1);
        self.record_change();
    }

    /// Visits every quad without allocating; order is unspecified
    pub fn for_each_quad(&self, mut visit: impl FnMut(GraphId, u32, u32, u32)) {
        for (&graph, subjects) in &self.gspo {
            for (&subject, predicates) in subjects {
                for (&predicate, objects) in predicates {
                    for &object in objects {
                        visit(graph, subject, predicate, object);
                    }
                }
            }
        }
    }

    /// Visits every quad of one graph in place
    pub fn for_each_quad_in_graph(&self, graph: GraphId, visit: impl FnMut(u32, u32, u32)) {
        if let Some(subjects) = self.gspo.get(&graph) {
            for_each_nested(subjects, visit);
        }
    }

    /// Counts one graph's quads without materializing them
    pub fn count_graph(&self, graph: GraphId) -> usize {
        self.gspo.get(&graph).map_or(0, |subjects| {
            subjects
                .values()
                .map(|predicates| predicates.values().map(HashSet::len).sum::<usize>())
                .sum()
        })
    }

    /// Counts every quad without materializing them
    pub fn count_quads(&self) -> usize {
        self.gspo.keys().map(|&graph| self.count_graph(graph)).sum()
    }

    /// Number of quads in one graph
    pub fn len_graph(&self, graph: GraphId) -> usize {
        self.count_graph(graph)
    }

    /// Number of triples in the default graph
    pub fn len_default(&self) -> usize {
        self.len_graph(GraphId::Default)
    }
}

fn constant_id(term: &Term) -> Option<u32> {
    match term {
        Term::Constant(id) => Some(*id),
        Term::Variable(_) | Term::QuotedTriple(_) => None,
    }
}

fn remove_from_graph_index(
    index: &mut GraphNestedIndex,
    graph: GraphId,
    key1: u32,
    key2: u32,
    value: u32,
) {
    let remove_graph = if let Some(nested) = index.get_mut(&graph) {
        remove_from_nested_index(nested, key1, key2, value);
        nested.is_empty()
    } else {
        false
    };
    if remove_graph {
        index.remove(&graph);
    }
}

fn remove_from_nested_index(index: &mut NestedIndex, key1: u32, key2: u32, value: u32) {
    if let Some(inner_map) = index.get_mut(&key1) {
        if let Some(set) = inner_map.get_mut(&key2) {
            set.remove(&value);
            if set.is_empty() {
                inner_map.remove(&key2);
            }
        }
        if inner_map.is_empty() {
            index.remove(&key1);
        }
    }
}

/// Visits every `(key1, key2, value)` of one graph's nested index
fn for_each_nested(index: &NestedIndex, mut visit: impl FnMut(u32, u32, u32)) {
    for (&key1, inner) in index {
        for (&key2, values) in inner {
            for &value in values {
                visit(key1, key2, value);
            }
        }
    }
}

fn add_to_spog(index: &mut SpoGraphIndex, s: u32, p: u32, o: u32, graph: GraphId) {
    index
        .entry(s)
        .or_default()
        .entry(p)
        .or_default()
        .entry(o)
        .or_default()
        .insert(graph);
}

fn remove_from_spog(index: &mut SpoGraphIndex, s: u32, p: u32, o: u32, graph: GraphId) {
    if let Some(pred_map) = index.get_mut(&s) {
        if let Some(obj_map) = pred_map.get_mut(&p) {
            if let Some(graphs) = obj_map.get_mut(&o) {
                graphs.remove(&graph);
                if graphs.is_empty() {
                    obj_map.remove(&o);
                }
            }
            if obj_map.is_empty() {
                pred_map.remove(&p);
            }
        }
        if pred_map.is_empty() {
            index.remove(&s);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn triple(s: u32, p: u32, o: u32) -> Triple {
        Triple {
            subject: s,
            predicate: p,
            object: o,
        }
    }

    #[test]
    fn default_triples_are_stored_in_default_graph() {
        let mut index = DatasetIndex::new();
        let t = triple(1, 2, 3);
        assert!(index.insert_triple(&t));
        assert_eq!(index.query_default(Some(1), Some(2), Some(3)), vec![t]);
        assert_eq!(
            index.query_named_graphs(Some(1), Some(2), Some(3), None),
            Vec::<Quad>::new()
        );
    }

    #[test]
    fn same_triple_can_exist_in_multiple_named_graphs() {
        let mut index = DatasetIndex::new();
        let q1 = Quad {
            subject: 1,
            predicate: 2,
            object: 3,
            graph: GraphId::Named(10),
        };
        let q2 = Quad {
            subject: 1,
            predicate: 2,
            object: 3,
            graph: GraphId::Named(11),
        };
        assert!(index.insert_quad(&q1));
        assert!(index.insert_quad(&q2));

        let mut graphs = index.graphs_for_triple(&q1.triple());
        graphs.sort();
        assert_eq!(graphs, vec![GraphId::Named(10), GraphId::Named(11)]);
    }

    #[test]
    fn delete_is_graph_scoped() {
        let mut index = DatasetIndex::new();
        let q1 = Quad {
            subject: 1,
            predicate: 2,
            object: 3,
            graph: GraphId::Named(10),
        };
        let q2 = Quad {
            subject: 1,
            predicate: 2,
            object: 3,
            graph: GraphId::Named(11),
        };
        index.insert_quad(&q1);
        index.insert_quad(&q2);

        assert!(index.delete_quad(&q1));
        assert!(!index.contains_quad(&q1));
        assert!(index.contains_quad(&q2));
    }

    #[test]
    fn default_graph_always_exists() {
        let mut index = DatasetIndex::new();
        assert!(index.graph_exists(GraphId::Default));
        assert_eq!(index.graphs(), vec![GraphId::Default]);
        assert!(!index.create_graph(GraphId::Default));

        index.insert_triple(&triple(1, 2, 3));
        assert!(index.drop_graph(GraphId::Default));
        assert!(index.graph_exists(GraphId::Default));
        assert!(index.query_default(None, None, None).is_empty());
    }

    #[test]
    fn empty_named_graph_has_an_identity() {
        let mut index = DatasetIndex::new();
        let graph = GraphId::Named(42);

        assert!(index.create_graph(graph));
        assert!(!index.create_graph(graph));
        assert!(index.graph_exists(graph));
        assert_eq!(index.named_graphs(), vec![graph]);
        assert_eq!(index.graphs(), vec![GraphId::Default, graph]);
        assert!(index.query_graph(graph, None, None, None).is_empty());
    }

    #[test]
    fn insert_and_delete_preserve_named_graph_identity() {
        let mut index = DatasetIndex::new();
        let quad = Quad {
            subject: 1,
            predicate: 2,
            object: 3,
            graph: GraphId::Named(10),
        };

        assert!(index.insert_quad(&quad));
        assert!(index.graph_exists(quad.graph));
        assert!(index.delete_quad(&quad));
        assert!(index.graph_exists(quad.graph));
        assert_eq!(index.named_graphs(), vec![quad.graph]);
    }

    #[test]
    fn deleting_from_legacy_index_materializes_graph_identity() {
        let mut index = DatasetIndex::new();
        let quad = Quad {
            subject: 1,
            predicate: 2,
            object: 3,
            graph: GraphId::Named(10),
        };
        index.insert_quad(&quad);
        index.named_graphs.clear();

        assert!(index.delete_quad(&quad));
        assert!(index.graph_exists(quad.graph));
        assert_eq!(index.named_graphs(), vec![quad.graph]);
    }

    #[test]
    fn clear_graph_retains_identity_and_drop_removes_it() {
        let mut index = DatasetIndex::new();
        let graph = GraphId::Named(10);
        index.insert_quad(&Quad {
            subject: 1,
            predicate: 2,
            object: 3,
            graph,
        });

        index.clear_graph(graph);
        assert!(index.graph_exists(graph));
        assert!(index.query_graph(graph, None, None, None).is_empty());

        assert!(index.drop_graph(graph));
        assert!(!index.graph_exists(graph));
        assert!(!index.drop_graph(graph));
    }

    #[test]
    fn clear_resets_named_graph_catalog() {
        let mut index = DatasetIndex::new();
        let graph = GraphId::Named(10);
        index.insert_quad(&Quad {
            subject: 1,
            predicate: 2,
            object: 3,
            graph,
        });

        index.clear();
        assert!(!index.graph_exists(graph));
        assert_eq!(index.graphs(), vec![GraphId::Default]);
        assert!(index.all_quads().is_empty());
    }

    #[test]
    fn all_quads_keeps_default_and_named_graph_scope() {
        let mut index = DatasetIndex::new();
        let default_quad = Quad {
            subject: 1,
            predicate: 2,
            object: 3,
            graph: GraphId::Default,
        };
        let named_quad = Quad {
            subject: 1,
            predicate: 2,
            object: 3,
            graph: GraphId::Named(10),
        };
        index.insert_quad(&default_quad);
        index.insert_quad(&named_quad);
        index.create_graph(GraphId::Named(11));

        assert_eq!(index.all_quads(), vec![default_quad, named_quad]);
        assert_eq!(
            index.graphs(),
            vec![GraphId::Default, GraphId::Named(10), GraphId::Named(11)]
        );
    }

    #[test]
    fn merged_graph_query_deduplicates_triples_across_sources() {
        let mut index = DatasetIndex::new();
        let shared = triple(1, 2, 3);
        let unique = triple(4, 2, 5);
        let first = GraphId::Named(10);
        let second = GraphId::Named(11);

        index.insert_quad(&Quad {
            subject: shared.subject,
            predicate: shared.predicate,
            object: shared.object,
            graph: first,
        });
        index.insert_quad(&Quad {
            subject: shared.subject,
            predicate: shared.predicate,
            object: shared.object,
            graph: second,
        });
        index.insert_quad(&Quad {
            subject: unique.subject,
            predicate: unique.predicate,
            object: unique.object,
            graph: second,
        });

        assert_eq!(
            index.query_merged_graphs(&[first, second, first], None, None, None),
            vec![shared.clone(), unique]
        );
        assert_eq!(
            index.query_merged_graphs(&[first, second], Some(1), Some(2), Some(3)),
            vec![shared]
        );
        assert!(index.query_merged_graphs(&[], None, None, None).is_empty());
    }

    fn named(id: u32) -> GraphId {
        GraphId::Named(id)
    }

    fn quad(s: u32, p: u32, o: u32, graph: GraphId) -> Quad {
        Quad {
            subject: s,
            predicate: p,
            object: o,
            graph,
        }
    }

    /// Returns the generation delta caused by `change`
    fn advance(index: &mut DatasetIndex, change: impl FnOnce(&mut DatasetIndex)) -> u64 {
        let before = index.generation();
        change(index);
        index.generation().wrapping_sub(before)
    }

    #[test]
    fn a_successful_quad_mutation_advances_the_generation_once() {
        let mut index = DatasetIndex::new();
        assert_eq!(
            advance(&mut index, |i| assert!(i.insert_triple(&triple(1, 2, 3)))),
            1
        );
        assert_eq!(
            advance(&mut index, |i| assert!(i.delete_triple(&triple(1, 2, 3)))),
            1
        );
        assert_eq!(
            advance(&mut index, |i| assert!(i.insert_quad(&quad(
                1,
                2,
                3,
                named(9)
            )))),
            1
        );
        assert_eq!(
            advance(&mut index, |i| assert!(i.delete_quad(&quad(
                1,
                2,
                3,
                named(9)
            )))),
            1
        );
    }

    #[test]
    fn a_graph_mutation_advances_the_generation_once() {
        let mut index = DatasetIndex::new();
        assert_eq!(
            advance(&mut index, |i| assert!(i.create_graph(named(5)))),
            1
        );
        assert_eq!(advance(&mut index, |i| assert!(i.drop_graph(named(5)))), 1);
    }

    #[test]
    fn a_mutation_that_changes_nothing_leaves_the_generation_alone() {
        let mut index = DatasetIndex::new();
        index.insert_triple(&triple(1, 2, 3));
        index.create_graph(named(5));

        assert_eq!(
            advance(&mut index, |i| assert!(!i.insert_triple(&triple(1, 2, 3)))),
            0
        );
        assert_eq!(
            advance(&mut index, |i| assert!(!i.delete_triple(&triple(9, 9, 9)))),
            0
        );
        assert_eq!(
            advance(&mut index, |i| assert!(!i.create_graph(named(5)))),
            0
        );
        assert_eq!(
            advance(&mut index, |i| assert!(!i.drop_graph(named(404)))),
            0
        );
        assert_eq!(
            advance(&mut index, |i| assert!(!i.create_graph(GraphId::Default))),
            0
        );
    }

    #[test]
    fn clearing_an_empty_dataset_changes_nothing() {
        let mut index = DatasetIndex::new();
        assert_eq!(advance(&mut index, |i| i.clear()), 0);

        index.insert_triple(&triple(1, 2, 3));
        assert!(advance(&mut index, |i| i.clear()) >= 1);
        assert_eq!(advance(&mut index, |i| i.clear()), 0);
    }

    #[test]
    fn only_a_real_full_clear_counts_as_a_reset() {
        let mut index = DatasetIndex::new();
        index.clear();
        assert_eq!(index.resets(), 0);

        index.insert_quad(&quad(1, 2, 3, named(7)));
        index.clear_graph(named(7));
        assert_eq!(index.resets(), 0, "clearing one graph is ordinary deletion");

        index.insert_triple(&triple(1, 2, 3));
        index.clear();
        assert_eq!(index.resets(), 1);
    }

    #[test]
    fn clearing_a_graph_records_one_change_per_removed_quad() {
        let mut index = DatasetIndex::new();
        index.insert_quad(&quad(1, 2, 3, named(7)));
        index.insert_quad(&quad(4, 5, 6, named(7)));

        assert_eq!(advance(&mut index, |i| i.clear_graph(named(7))), 2);
        assert_eq!(advance(&mut index, |i| i.clear_graph(named(7))), 0);
    }

    /// Delete/insert pairs count as mutations even when the size is unchanged
    #[test]
    fn a_constant_size_replacement_still_advances_the_generation() {
        let mut index = DatasetIndex::new();
        for i in 0..10 {
            index.insert_triple(&triple(i, 1, i));
        }
        let before = index.generation();
        let size_before = index.count_quads();

        for i in 0..10 {
            assert!(index.delete_triple(&triple(i, 1, i)));
            assert!(index.insert_triple(&triple(i + 100, 1, i)));
        }

        assert_eq!(index.count_quads(), size_before);
        assert_eq!(index.generation().wrapping_sub(before), 20);
    }

    #[test]
    fn naming_a_graph_through_a_duplicate_quad_is_still_a_change() {
        let mut index = DatasetIndex::new();
        index.insert_quad(&quad(1, 2, 3, named(4)));
        assert_eq!(
            advance(&mut index, |i| assert!(!i.insert_quad(&quad(
                1,
                2,
                3,
                named(4)
            )))),
            0
        );
    }

    #[test]
    fn counting_agrees_with_materialising() {
        let mut index = DatasetIndex::new();
        assert_eq!(index.count_quads(), 0);
        index.insert_triple(&triple(1, 2, 3));
        index.insert_quad(&quad(4, 5, 6, named(7)));
        index.insert_quad(&quad(8, 9, 10, named(7)));
        index.create_graph(named(8));

        assert_eq!(index.count_quads(), index.all_quads().len());
        assert_eq!(index.count_graph(GraphId::Default), 1);
        assert_eq!(index.count_graph(named(7)), 2);
        assert_eq!(index.count_graph(named(8)), 0);
        assert_eq!(index.count_graph(named(404)), 0);
    }

    #[test]
    fn visiting_quads_yields_exactly_the_snapshot() {
        let mut index = DatasetIndex::new();
        index.insert_triple(&triple(1, 2, 3));
        index.insert_quad(&quad(4, 5, 6, named(7)));
        index.create_graph(named(8));

        let mut visited = Vec::new();
        index.for_each_quad(|graph, s, p, o| visited.push(quad(s, p, o, graph)));
        visited.sort_unstable();

        assert_eq!(visited, index.all_quads());
    }

    /// Whether two indexes answer alike through every ordering, not only the quad snapshot
    fn assert_same(left: &DatasetIndex, right: &DatasetIndex) {
        assert_eq!(left.all_quads(), right.all_quads());
        assert_eq!(left.named_graphs(), right.named_graphs());
        for quad in left.all_quads() {
            let (s, p, o, g) = (quad.subject, quad.predicate, quad.object, quad.graph);
            assert_eq!(
                left.graphs_for_triple(&quad.triple()),
                right.graphs_for_triple(&quad.triple())
            );
            for (s, p, o) in [
                (Some(s), None, None),
                (None, Some(p), None),
                (None, None, Some(o)),
            ] {
                assert_eq!(left.query_graph(g, s, p, o), right.query_graph(g, s, p, o));
            }
        }
    }

    fn sample() -> DatasetIndex {
        let mut index = DatasetIndex::new();
        index.insert_triple(&triple(1, 2, 3));
        index.insert_quad(&quad(1, 2, 3, named(7)));
        index.insert_quad(&quad(4, 5, 6, named(7)));
        index.insert_quad(&quad(4, 5, 6, named(8)));
        index.insert_quad(&quad(9, 5, 6, named(8)));
        index
    }

    #[test]
    fn a_taken_graph_is_the_default_graph_of_its_own_index() {
        let mut index = sample();
        let generation = index.generation();
        let taken = index.take_graph(named(7));

        let mut expected = DatasetIndex::new();
        expected.insert_triple(&triple(1, 2, 3));
        expected.insert_triple(&triple(4, 5, 6));
        assert_same(&taken, &expected);

        let mut rest = sample();
        rest.clear_graph(named(7));
        assert_same(&index, &rest);
        assert!(
            index.graph_exists(named(7)),
            "the emptied graph still exists"
        );
        assert_ne!(index.generation(), generation);
    }

    #[test]
    fn putting_a_taken_graph_back_restores_the_index() {
        let mut index = sample();
        let mut taken = index.take_graph(named(7));
        taken.insert_triple(&triple(10, 11, 12));
        index.put_graph(named(7), taken);

        let mut expected = sample();
        expected.insert_quad(&quad(10, 11, 12, named(7)));
        assert_same(&index, &expected);
    }

    #[test]
    fn putting_into_a_graph_that_holds_quads_keeps_them() {
        let mut index = sample();
        let mut other = DatasetIndex::new();
        other.insert_triple(&triple(9, 5, 6));
        other.insert_triple(&triple(20, 21, 22));
        index.put_graph(named(8), other);

        let mut expected = sample();
        expected.insert_quad(&quad(20, 21, 22, named(8)));
        assert_same(&index, &expected);
    }

    #[test]
    fn taking_an_empty_graph_creates_it_and_journals_nothing() {
        let mut index = sample();
        index.start_journal([GraphId::Default, named(7), named(42)]);
        let taken = index.take_graph(named(42));
        assert_eq!(taken.count_quads(), 0);
        assert!(index.graph_exists(named(42)));
        index.put_graph(named(42), taken);
        for graph in [named(7), GraphId::Default] {
            let taken = index.take_graph(graph);
            index.put_graph(graph, taken);
        }
        assert_eq!(index.read_journal(), Some(Journal::default()));
        let mut expected = sample();
        expected.create_graph(named(42));
        assert_same(&index, &expected);
    }

    #[test]
    fn the_default_graph_can_be_taken_out_and_put_back() {
        let mut index = sample();
        let mut taken = index.take_graph(GraphId::Default);
        let mut expected = DatasetIndex::new();
        expected.insert_triple(&triple(1, 2, 3));
        assert_same(&taken, &expected);
        assert_eq!(index.count_graph(GraphId::Default), 0);
        assert_eq!(index.count_graph(named(7)), 2, "named graphs stay");

        taken.insert_triple(&triple(10, 11, 12));
        index.put_graph(GraphId::Default, taken);
        let mut expected = sample();
        expected.insert_triple(&triple(10, 11, 12));
        assert_same(&index, &expected);
    }

    #[test]
    fn the_journal_records_only_the_graphs_it_watches() {
        let mut index = sample();
        index.start_journal([named(7), named(9)]);
        index.insert_triple(&triple(20, 21, 22));
        index.insert_quad(&quad(20, 21, 22, named(7)));
        index.delete_quad(&quad(4, 5, 6, named(8)));
        index.delete_quad(&quad(1, 2, 3, named(7)));
        index.insert_quad(&quad(30, 31, 32, named(9)));
        assert_eq!(
            index.read_journal().map(|journal| journal.changes),
            Some(vec![
                (quad(20, 21, 22, named(7)), true),
                (quad(1, 2, 3, named(7)), false),
                (quad(30, 31, 32, named(9)), true),
            ])
        );
        index.start_journal([GraphId::Default]);
        index.insert_quad(&quad(40, 41, 42, named(7)));
        index.insert_triple(&triple(40, 41, 42));
        assert_eq!(
            index.read_journal().map(|journal| journal.changes),
            Some(vec![(quad(40, 41, 42, GraphId::Default), true)])
        );
    }
}

impl crate::quad_source::QuadSource for DatasetIndex {
    fn query_default(&self, s: Option<u32>, p: Option<u32>, o: Option<u32>) -> Vec<Triple> {
        self.query_default(s, p, o)
    }

    fn for_each_quad(&self, visit: &mut dyn FnMut(GraphId, u32, u32, u32)) {
        self.for_each_quad(|g, s, p, o| visit(g, s, p, o));
    }

    fn named_graphs(&self) -> Vec<GraphId> {
        self.named_graphs()
    }

    fn count_graph(&self, graph: GraphId) -> usize {
        self.count_graph(graph)
    }
}
