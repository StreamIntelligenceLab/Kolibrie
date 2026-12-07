/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Which graphs rules read and which graph what they infer is written to

use super::KolibrieDB;
use n3::N3Error;
use shared::dataset_index::{DatasetIndex, GraphId};
use shared::triple::Triple;

/// The graphs rules read, together as one graph, and the graph what they infer is added to
///
/// The reasoner sees the union of the read graphs as its default graph. When the output graph
/// is one of them, what the rules infer is read too, as it is in the default graph; when it is
/// not, the output graph's own triples are left alone and never read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReasoningScope {
    read: Vec<GraphId>,
    write: GraphId,
}

impl Default for ReasoningScope {
    fn default() -> Self {
        Self::default_graph()
    }
}

impl ReasoningScope {
    /// Reading the default graph and adding to it, as rules do unless told otherwise
    pub fn default_graph() -> Self {
        ReasoningScope {
            read: vec![GraphId::Default],
            write: GraphId::Default,
        }
    }

    /// Reading `read`, each once in the order first given, and adding to `write`
    pub fn new(read: impl IntoIterator<Item = GraphId>, write: GraphId) -> Self {
        let mut graphs = Vec::new();
        for graph in read {
            if !graphs.contains(&graph) {
                graphs.push(graph);
            }
        }
        ReasoningScope {
            read: graphs,
            write,
        }
    }

    /// The graphs the rules read
    pub fn read(&self) -> &[GraphId] {
        &self.read
    }

    /// The graph what the rules infer is added to
    pub fn write(&self) -> GraphId {
        self.write
    }

    /// Whether the rules read the graph they add to
    pub fn reads_output(&self) -> bool {
        self.read.contains(&self.write)
    }

    /// The graphs the rules read other than the one they add to
    pub(crate) fn other_reads(&self) -> impl Iterator<Item = GraphId> + '_ {
        self.read
            .iter()
            .copied()
            .filter(move |&graph| graph != self.write)
    }

    /// Every graph a change to which matters: those read, and the one added to
    pub(crate) fn graphs(&self) -> Vec<GraphId> {
        let mut graphs = self.read.clone();
        if !self.reads_output() {
            graphs.push(self.write);
        }
        graphs
    }

    fn is_default_graph(&self) -> bool {
        *self == Self::default_graph()
    }
}

/// The index a reasoner runs on for one scope: the output graph, if read, and copies of the
/// other read graphs' triples it lacked, all as its default graph
pub(super) struct Working {
    pub(super) index: DatasetIndex,
    copied: Vec<Triple>,
}

impl KolibrieDB {
    /// The scope reading the graphs `read` and adding to `write`, each named by its IRI, with
    /// or without angle brackets, or `None` for the default graph; `write` left out means the
    /// first graph read. As in SPARQL, a graph the store does not have reads as empty, so a
    /// scope may name graphs that are yet to be filled
    ///
    /// # Errors
    /// [`N3Error::Unsupported`] when `read` is empty
    pub fn reasoning_scope(
        &self,
        read: &[Option<&str>],
        write: Option<Option<&str>>,
    ) -> Result<ReasoningScope, N3Error> {
        let Some(&first) = read.first() else {
            return Err(N3Error::Unsupported(
                "a reasoning scope must read at least one graph".to_string(),
            ));
        };
        let graphs: Vec<GraphId> = read.iter().map(|&name| self.graph_named(name)).collect();
        Ok(ReasoningScope::new(
            graphs,
            self.graph_named(write.unwrap_or(first)),
        ))
    }

    /// [`Self::reasoning_scope`] with every graph named by text, as Python and HTTP give them:
    /// an IRI, or `DEFAULT`, in any case, for the default graph
    ///
    /// # Errors
    /// As [`Self::reasoning_scope`]
    pub fn reasoning_scope_named(
        &self,
        read: &[&str],
        write: Option<&str>,
    ) -> Result<ReasoningScope, N3Error> {
        let read: Vec<Option<&str>> = read.iter().map(|&name| default_or_named(name)).collect();
        self.reasoning_scope(&read, write.map(default_or_named))
    }

    /// The graph `name` names, `None` being the default graph
    fn graph_named(&self, name: Option<&str>) -> GraphId {
        match name {
            None => GraphId::Default,
            Some(name) => GraphId::Named(self.dictionary.write().encode(graph_iri(name))),
        }
    }

    /// Takes out the index a reasoner runs on for `scope`: the whole store when it is the
    /// default graph alone, else the output graph if read, moved without copying, with every
    /// triple of the other read graphs it lacks copied in. [`Self::return_scope`] puts it back
    pub(super) fn take_scope(&mut self, scope: &ReasoningScope) -> Working {
        if scope.is_default_graph() {
            return Working {
                index: std::mem::take(&mut self.dataset_index),
                copied: Vec::new(),
            };
        }
        let mut index = if scope.reads_output() {
            self.dataset_index.take_graph(scope.write)
        } else {
            DatasetIndex::new()
        };
        let mut copied = Vec::new();
        for graph in scope.other_reads() {
            self.dataset_index
                .for_each_quad_in_graph(graph, |subject, predicate, object| {
                    let triple = Triple {
                        subject,
                        predicate,
                        object,
                    };
                    if index.insert_triple(&triple) {
                        copied.push(triple);
                    }
                });
        }
        Working { index, copied }
    }

    /// Puts back what [`Self::take_scope`] took out, without the copies, once the triples the
    /// reasoner added are taken out of `working` again; creates the output graph if needed
    pub(super) fn return_scope(&mut self, scope: &ReasoningScope, working: Working) {
        if scope.is_default_graph() {
            self.dataset_index = working.index;
            return;
        }
        let Working { mut index, copied } = working;
        for triple in &copied {
            index.delete_triple(triple);
        }
        if scope.reads_output() {
            self.dataset_index.put_graph(scope.write, index);
        } else {
            self.dataset_index.create_graph(scope.write);
        }
    }
}

/// A graph's IRI without the angle brackets it may be written with
fn graph_iri(name: &str) -> &str {
    let name = name.trim();
    name.strip_prefix('<')
        .and_then(|iri| iri.strip_suffix('>'))
        .unwrap_or(name)
}

/// `None` for the default graph's keyword `DEFAULT`, else the graph name itself
fn default_or_named(name: &str) -> Option<&str> {
    (!name.trim().eq_ignore_ascii_case("DEFAULT")).then_some(name)
}
