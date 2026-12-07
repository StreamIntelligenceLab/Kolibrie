/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Triple and quad templates, compiled once per request and instantiated once per solution
//! (Query §16.2, Update §3.1.3)
//!
//! A template's constants are resolved to ids and its variables to columns before any row is
//! read. Each solution gets its own blank nodes. Instantiating adds nothing to the store: a
//! `CONSTRUCT` spells its new blank nodes and quoted triples when the graph is decoded, and an
//! Update encodes them only for the quads it writes.

use crate::database::KolibrieDB;
use crate::streamertail_optimizer::algebra::translate::{expand_blank_nodes, Translator};
use rayon::prelude::*;
use shared::dataset_index::{GraphId, Quad};
use shared::id_hash::TermMap;
use shared::query::{LexicalQuadPattern, LexicalTriplePattern};
use shared::quoted_triple_store::is_quoted_triple_id;
use shared::rdf_term::{kind_of, TermKind, TermTriple};
use shared::terms::{Bindings, Term, UNBOUND};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

const RDF_TYPE: &str = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>";

/// Rows instantiated per parallel task
const CHUNK: usize = 1024;

/// One position of a compiled template
#[derive(Debug, Clone)]
enum Slot {
    /// A variable, by its column in the solutions; `None` when the solutions never bind it
    Variable(Option<usize>),
    /// A constant term
    Constant(u32),
    /// The template's n-th blank node, new for each solution
    Blank(u32),
    /// A quoted triple built from three slots
    Quoted(Box<[Slot; 3]>),
}

impl Slot {
    fn has_blank_node(&self) -> bool {
        match self {
            Slot::Blank(_) => true,
            Slot::Quoted(parts) => parts.iter().any(Slot::has_blank_node),
            Slot::Variable(_) | Slot::Constant(_) => false,
        }
    }
}

/// A term of an instantiated triple, before it is spelled or encoded
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Node {
    /// A term of the store
    Id(u32),
    /// The template's blank node `.1` made for solution `.0`
    Fresh(u32, u32),
    /// A quoted triple the template built
    Quoted(Box<[Node; 3]>),
}

/// An instantiated quad: its graph (`None` for the template's default) and its triple
pub(crate) type Instance = (Option<Node>, [Node; 3]);

/// One compiled pattern: the graph it is written in, or `None`, and its triple
type Pattern = (Option<Slot>, [Slot; 3]);

/// A template compiled against the columns of the solutions it will be instantiated with
#[derive(Debug, Clone)]
pub(crate) struct Template {
    patterns: Vec<Pattern>,
    /// Each blank node's label as written, by index; `[ ]` and collection cells have none
    labels: Vec<String>,
}

impl Template {
    /// Compiles a triple template for solutions with columns `schema`; blank nodes and
    /// collections written with `[ ]` and `( )` become the triples they stand for
    pub(crate) fn compile(
        template: &[LexicalTriplePattern<'_>],
        translator: &mut Translator<'_, '_>,
        schema: &[String],
    ) -> Result<Self, String> {
        Self::compile_groups([(None, template.to_vec())], translator, schema)
    }

    /// Compiles a quad template, as [`Self::compile`]; a blank node label means the same node
    /// in every graph of the template
    pub(crate) fn compile_quads(
        template: &[LexicalQuadPattern<'_>],
        translator: &mut Translator<'_, '_>,
        schema: &[String],
    ) -> Result<Self, String> {
        let mut groups: Vec<(Option<&str>, Vec<LexicalTriplePattern<'_>>)> = Vec::new();
        for quad in template {
            match groups.last_mut() {
                Some((graph, triples)) if *graph == quad.graph => triples.push(quad.triple),
                _ => groups.push((quad.graph, vec![quad.triple])),
            }
        }
        Self::compile_groups(groups, translator, schema)
    }

    fn compile_groups<'t>(
        groups: impl IntoIterator<Item = (Option<&'t str>, Vec<LexicalTriplePattern<'t>>)>,
        translator: &mut Translator<'_, '_>,
        schema: &[String],
    ) -> Result<Self, String> {
        let mut blanks: HashMap<String, u32> = HashMap::new();
        let mut patterns = Vec::new();
        for (graph, triples) in groups {
            let graph = graph
                .map(|graph| slot(graph, translator, schema, &mut blanks))
                .transpose()?;
            for (subject, predicate, object) in expand_blank_nodes(&triples) {
                let predicate = if predicate.trim() == "a" {
                    RDF_TYPE.to_string()
                } else {
                    predicate
                };
                patterns.push((
                    graph.clone(),
                    [
                        slot(&subject, translator, schema, &mut blanks)?,
                        slot(&predicate, translator, schema, &mut blanks)?,
                        slot(&object, translator, schema, &mut blanks)?,
                    ],
                ));
            }
        }
        let mut labels = vec![String::new(); blanks.len()];
        for (label, index) in blanks {
            labels[index as usize] = label;
        }
        Ok(Self { patterns, labels })
    }

    /// The label a new blank node made from the template's blank node `index` carries: its
    /// label as written, or `b` and its index for a `[ ]` or a collection cell
    pub(crate) fn blank_label(&self, index: u32) -> String {
        let label = &self.labels[index as usize];
        if !label.is_empty()
            && label
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '.'))
        {
            label.clone()
        } else {
            format!("b{index}")
        }
    }

    /// Whether the template writes a blank node, which a `DELETE` template may not
    pub(crate) fn has_blank_nodes(&self) -> bool {
        self.patterns.iter().any(|(graph, triple)| {
            graph.as_ref().is_some_and(Slot::has_blank_node)
                || triple.iter().any(Slot::has_blank_node)
        })
    }

    /// The template's triples for each solution, in solution order, each once
    pub(crate) fn instantiate(&self, solutions: &Bindings) -> Vec<[Node; 3]> {
        self.instantiate_quads(solutions)
            .into_iter()
            .map(|(_, triple)| triple)
            .collect()
    }

    /// The template's quads for each solution, in solution order, each once; a quad with an
    /// unbound variable is left out
    pub(crate) fn instantiate_quads(&self, solutions: &Bindings) -> Vec<Instance> {
        let per_chunk: Vec<Vec<Instance>> = solutions
            .cells()
            .par_chunks(CHUNK)
            .enumerate()
            .map(|(chunk, rows)| {
                let mut out = Vec::with_capacity(rows.len() * self.patterns.len());
                for (offset, row) in rows.iter().enumerate() {
                    let solution = (chunk * CHUNK + offset) as u32;
                    for (graph, [subject, predicate, object]) in &self.patterns {
                        let graph = match graph {
                            Some(graph) => match node(graph, row, solution) {
                                Some(graph) => Some(graph),
                                None => continue,
                            },
                            None => None,
                        };
                        let (Some(subject), Some(predicate), Some(object)) = (
                            node(subject, row, solution),
                            node(predicate, row, solution),
                            node(object, row, solution),
                        ) else {
                            continue;
                        };
                        out.push((graph, [subject, predicate, object]));
                    }
                }
                out
            })
            .collect();
        let mut seen = HashSet::new();
        per_chunk
            .into_iter()
            .flatten()
            .filter(|instance| seen.insert(instance.clone()))
            .collect()
    }
}

fn slot(
    text: &str,
    translator: &mut Translator<'_, '_>,
    schema: &[String],
    blanks: &mut HashMap<String, u32>,
) -> Result<Slot, String> {
    let text = text.trim();
    if let Some(label) = text.strip_prefix("?_:") {
        let next = blanks.len() as u32;
        return Ok(Slot::Blank(*blanks.entry(label.to_string()).or_insert(next)));
    }
    if let Some(name) = text.strip_prefix(['?', '$']) {
        return Ok(Slot::Variable(schema.iter().position(|column| column == name)));
    }
    if let Some(inner) = text
        .strip_prefix("<<")
        .and_then(|rest| rest.strip_suffix(">>"))
    {
        let (subject, predicate, object) = KolibrieDB::split_quoted_triple_content(inner.trim());
        let predicate = if predicate.trim() == "a" {
            RDF_TYPE.to_string()
        } else {
            predicate
        };
        let quoted = |text: &str,
                      translator: &mut Translator<'_, '_>,
                      blanks: &mut HashMap<String, u32>| {
            let text = match text.trim().strip_prefix("_:") {
                Some(label) => format!("?_:{label}"),
                None => text.to_string(),
            };
            slot(&text, translator, schema, blanks)
        };
        return Ok(Slot::Quoted(Box::new([
            quoted(&subject, translator, blanks)?,
            quoted(&predicate, translator, blanks)?,
            quoted(&object, translator, blanks)?,
        ])));
    }
    match translator.term(text) {
        Term::Constant(id) => Ok(Slot::Constant(id)),
        _ => Err(format!("cannot read the template term {text}")),
    }
}

fn node(slot: &Slot, row: &[u32], solution: u32) -> Option<Node> {
    match slot {
        Slot::Variable(column) => {
            let id = row[(*column)?];
            (id != UNBOUND).then_some(Node::Id(id))
        }
        Slot::Constant(id) => Some(Node::Id(*id)),
        Slot::Blank(index) => Some(Node::Fresh(solution, *index)),
        Slot::Quoted(parts) => Some(Node::Quoted(Box::new([
            node(&parts[0], row, solution)?,
            node(&parts[1], row, solution)?,
            node(&parts[2], row, solution)?,
        ]))),
    }
}

/// Spells instantiated triples, leaving out those RDF does not allow: a literal subject, or a
/// predicate that is not an IRI (§16.2: such a triple is not part of the output graph)
pub(crate) fn spell_graph(triples: Vec<[Node; 3]>, database: &KolibrieDB) -> Vec<TermTriple> {
    let mut ids: Vec<u32> = Vec::new();
    let mut seen: HashSet<u32> = HashSet::new();
    for triple in &triples {
        for node in triple {
            collect_ids(node, &mut seen, &mut ids);
        }
    }
    let spellings: TermMap<String> = {
        let dictionary = database.dictionary.read();
        let quoted = database.quoted_triple_store.read().unwrap();
        ids.into_iter()
            .map(|id| (id, dictionary.decode_term(id, &quoted).unwrap_or_default()))
            .collect()
    };
    // New blank nodes take labels no blank node of the store's output starts with
    let mut scope = 0usize;
    let prefix = loop {
        let prefix = format!("_:c{scope}x");
        if !spellings.values().any(|value| value.starts_with(&prefix)) {
            break prefix;
        }
        scope += 1;
    };
    let spell = |node: &Node| spell(node, &spellings, &prefix);
    triples
        .iter()
        .filter_map(|[subject, predicate, object]| {
            let triple = TermTriple::new(spell(subject)?, spell(predicate)?, spell(object)?);
            (is_subject(&triple.subject) && is_predicate(&triple.predicate)).then_some(triple)
        })
        .collect()
}

fn collect_ids(node: &Node, seen: &mut HashSet<u32>, ids: &mut Vec<u32>) {
    match node {
        Node::Id(id) => {
            if seen.insert(*id) {
                ids.push(*id);
            }
        }
        Node::Fresh(..) => {}
        Node::Quoted(parts) => parts
            .iter()
            .for_each(|part| collect_ids(part, seen, ids)),
    }
}

/// A node's spelling; `None` for a quoted triple RDF does not allow
fn spell(node: &Node, spellings: &TermMap<String>, prefix: &str) -> Option<String> {
    match node {
        Node::Id(id) => spellings.get(id).cloned(),
        Node::Fresh(solution, index) => Some(format!("{prefix}{solution}_{index}")),
        Node::Quoted(parts) => {
            let subject = spell(&parts[0], spellings, prefix)?;
            let predicate = spell(&parts[1], spellings, prefix)?;
            let object = spell(&parts[2], spellings, prefix)?;
            (is_subject(&subject) && is_predicate(&predicate))
                .then(|| format!("<< {subject} {predicate} {object} >>"))
        }
    }
}

fn is_subject(spelling: &str) -> bool {
    spelling.starts_with("<<") || kind_of(spelling) != TermKind::Literal
}

fn is_predicate(spelling: &str) -> bool {
    !spelling.starts_with("<<") && kind_of(spelling) == TermKind::Iri
}

/// What a store id denotes, for checking where a term may stand
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Term(TermKind),
    Quoted,
}

/// Encodes the instantiated quads of `template` for writing, leaving out those RDF does not
/// allow: a literal subject, a predicate that is not an IRI, or a graph name that is not an IRI
/// (Update §3.1.3). A quad written in no graph goes to `default_graph`. Each new blank node
/// gets a label no term of the store has.
pub(crate) fn encode_quads(
    template: &Template,
    instances: Vec<Instance>,
    default_graph: GraphId,
    database: &KolibrieDB,
) -> Vec<Quad> {
    let mut encoder = Encoder {
        template,
        database,
        kinds: TermMap::default(),
        fresh: HashMap::new(),
    };
    instances
        .iter()
        .filter_map(|(graph, [subject, predicate, object])| {
            let graph = match graph {
                Some(graph) => {
                    let graph = encoder.encode(graph)?;
                    (encoder.kind(graph) == Kind::Term(TermKind::Iri))
                        .then_some(GraphId::Named(graph))?
                }
                None => default_graph,
            };
            let (subject, predicate, object) = (
                encoder.encode(subject)?,
                encoder.encode(predicate)?,
                encoder.encode(object)?,
            );
            (encoder.is_subject(subject) && encoder.is_predicate(predicate)).then_some(Quad {
                subject,
                predicate,
                object,
                graph,
            })
        })
        .collect()
}

struct Encoder<'d> {
    template: &'d Template,
    database: &'d KolibrieDB,
    kinds: TermMap<Kind>,
    fresh: HashMap<(u32, u32), u32>,
}

impl Encoder<'_> {
    /// A node's id; `None` for a quoted triple RDF does not allow
    fn encode(&mut self, node: &Node) -> Option<u32> {
        match node {
            Node::Id(id) => Some(*id),
            Node::Fresh(solution, index) => {
                if let Some(id) = self.fresh.get(&(*solution, *index)) {
                    return Some(*id);
                }
                let id = new_blank_node(self.database, &self.template.blank_label(*index));
                self.fresh.insert((*solution, *index), id);
                Some(id)
            }
            Node::Quoted(parts) => {
                let subject = self.encode(&parts[0])?;
                let predicate = self.encode(&parts[1])?;
                let object = self.encode(&parts[2])?;
                if !(self.is_subject(subject) && self.is_predicate(predicate)) {
                    return None;
                }
                Some(
                    self.database
                        .quoted_triple_store
                        .write()
                        .unwrap()
                        .encode(subject, predicate, object),
                )
            }
        }
    }

    fn kind(&mut self, id: u32) -> Kind {
        if is_quoted_triple_id(id) {
            return Kind::Quoted;
        }
        if let Some(kind) = self.kinds.get(&id) {
            return *kind;
        }
        let kind = Kind::Term(
            self.database
                .dictionary
                .read()
                .decode(id)
                .map_or(TermKind::Literal, kind_of),
        );
        self.kinds.insert(id, kind);
        kind
    }

    fn is_subject(&mut self, id: u32) -> bool {
        self.kind(id) != Kind::Term(TermKind::Literal)
    }

    fn is_predicate(&mut self, id: u32) -> bool {
        self.kind(id) == Kind::Term(TermKind::Iri)
    }
}

/// A blank node no term of the store is yet, `_:kolibrie-update-<n>-<label>`
fn new_blank_node(database: &KolibrieDB, label: &str) -> u32 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut dictionary = database.dictionary.write();
    loop {
        let label = format!(
            "_:kolibrie-update-{}-{label}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        if !dictionary.string_to_id.contains_key(&label) {
            return dictionary.encode(&label);
        }
    }
}
