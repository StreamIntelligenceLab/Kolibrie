/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL 1.1 Update: applies the operations of one request, all or none
//!
//! Every change goes through an undo log. When an operation fails, every change the request
//! made is undone, so a request is applied whole or not at all. A `SILENT` operation that fails
//! undoes only its own changes and the request goes on (Update §3).
//!
//! `LOAD` reads `file:` IRIs only, and only under a directory the application allowed with
//! [`KolibrieDB::allow_file_load`]: Kolibrie does not access the network, and a client of the
//! SPARQL protocol must not be able to read the server's files.

use crate::database::KolibrieDB;
use crate::streamertail_optimizer::algebra::translate::{collect_triple_patterns, Translator};
use crate::streamertail_optimizer::{plan_and_execute, DatasetView};
use crate::template::{encode_quads, Template};
use shared::dataset_index::{GraphId, GraphTerm, Quad};
use shared::query::{GraphTarget, GroupGraphPattern, LexicalQuadPattern, UpdateOperation};
use shared::terms::{Bindings, Term};
use std::collections::HashMap;
use std::path::PathBuf;

/// What an Update request changed, as the error-preserving update entry points return it
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UpdateSummary {
    /// Quads added
    pub inserted_quads: usize,
    /// Quads removed
    pub deleted_quads: usize,
}

/// The prologue the operations of one request are read with
#[derive(Clone, Copy)]
pub(crate) struct Prologue<'p> {
    pub(crate) prefixes: &'p HashMap<String, String>,
    pub(crate) base: Option<&'p str>,
}

/// Applies `operations` in order, undoing every change when one fails
pub(crate) fn execute(
    operations: &[UpdateOperation<'_>],
    prologue: Prologue<'_>,
    database: &mut KolibrieDB,
) -> Result<UpdateSummary, String> {
    let mut request = Request {
        prologue,
        database,
        undo: Vec::new(),
    };
    for operation in operations {
        let checkpoint = request.undo.len();
        if let Err(error) = request.apply(operation) {
            if silent(operation) {
                request.roll_back(checkpoint);
                continue;
            }
            request.roll_back(0);
            return Err(error);
        }
    }
    Ok(request.summary())
}

fn silent(operation: &UpdateOperation<'_>) -> bool {
    match operation {
        UpdateOperation::Load { silent, .. }
        | UpdateOperation::Clear { silent, .. }
        | UpdateOperation::Drop { silent, .. }
        | UpdateOperation::Create { silent, .. }
        | UpdateOperation::Add { silent, .. }
        | UpdateOperation::Move { silent, .. }
        | UpdateOperation::Copy { silent, .. } => *silent,
        _ => false,
    }
}

/// One change to the store, recorded so it can be undone
#[derive(Debug, Clone)]
enum Change {
    Inserted(Quad),
    Deleted(Quad),
    CreatedGraph(u32),
    DroppedGraph(u32),
}

/// What `ADD`, `MOVE` and `COPY` do with the destination and the source
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Transfer {
    Add,
    Move,
    Copy,
}

struct Request<'p, 'd> {
    prologue: Prologue<'p>,
    database: &'d mut KolibrieDB,
    undo: Vec<Change>,
}

impl Request<'_, '_> {
    fn apply(&mut self, operation: &UpdateOperation<'_>) -> Result<(), String> {
        match operation {
            UpdateOperation::InsertData(insert) => {
                let quads = self.instantiate(&insert.quads, &Bindings::unit(), None, true)?;
                quads.into_iter().for_each(|quad| self.insert(quad));
                Ok(())
            }
            UpdateOperation::DeleteData(delete) => {
                let quads = self.instantiate(&delete.quads, &Bindings::unit(), None, false)?;
                quads.into_iter().for_each(|quad| self.delete(quad));
                Ok(())
            }
            UpdateOperation::InsertWhere {
                insert,
                where_pattern,
            } => self.modify(None, &[], &[], None, Some(&insert.quads), where_pattern),
            UpdateOperation::DeleteWhere {
                delete,
                where_pattern,
            }
            | UpdateOperation::DeleteWhereShorthand {
                delete,
                where_pattern,
            } => self.modify(None, &[], &[], Some(&delete.quads), None, where_pattern),
            UpdateOperation::DeleteInsertWhere {
                delete,
                insert,
                where_pattern,
            } => self.modify(
                None,
                &[],
                &[],
                Some(&delete.quads),
                Some(&insert.quads),
                where_pattern,
            ),
            UpdateOperation::Modify {
                with,
                using,
                using_named,
                delete,
                insert,
                where_pattern,
            } => self.modify(
                *with,
                using,
                using_named,
                delete.as_ref().map(|delete| delete.quads.as_slice()),
                insert.as_ref().map(|insert| insert.quads.as_slice()),
                where_pattern,
            ),
            UpdateOperation::Load { source, into, .. } => self.load(source, *into),
            UpdateOperation::Clear { target, .. } => {
                for graph in self.targets(*target)? {
                    self.clear(graph);
                }
                Ok(())
            }
            UpdateOperation::Drop { target, .. } => {
                for graph in self.targets(*target)? {
                    self.drop_graph(graph);
                }
                Ok(())
            }
            UpdateOperation::Create { graph, .. } => {
                let id = self.graph(graph)?;
                if self.database.dataset_index.graph_exists(GraphId::Named(id)) {
                    return Err(format!("cannot CREATE GRAPH {graph}: it already exists"));
                }
                self.create(id);
                Ok(())
            }
            UpdateOperation::Add { from, to, .. } => self.transfer(Transfer::Add, *from, *to),
            UpdateOperation::Move { from, to, .. } => self.transfer(Transfer::Move, *from, *to),
            UpdateOperation::Copy { from, to, .. } => self.transfer(Transfer::Copy, *from, *to),
        }
    }

    /// `DELETE`/`INSERT` ... `WHERE`, with the dataset `WITH`, `USING` and `USING NAMED` give
    /// (Update §3.1.3): both templates are instantiated from the same solutions before either
    /// is applied, and deletions are applied first
    fn modify(
        &mut self,
        with: Option<&str>,
        using: &[&str],
        using_named: &[&str],
        delete: Option<&[LexicalQuadPattern<'_>]>,
        insert: Option<&[LexicalQuadPattern<'_>]>,
        where_pattern: &GroupGraphPattern<'_>,
    ) -> Result<(), String> {
        self.database
            .maintain_entailment()
            .map_err(|error| error.to_string())?;
        let with = with.map(|graph| self.graph(graph)).transpose()?;
        let dataset = if using.is_empty() && using_named.is_empty() {
            let mut dataset = DatasetView::from_database(self.database);
            if let Some(with) = with {
                dataset.default_graphs = vec![GraphId::Named(with)];
            }
            dataset
        } else {
            let default_graphs = using
                .iter()
                .map(|graph| self.graph(graph).map(GraphId::Named))
                .collect::<Result<Vec<_>, _>>()?;
            let named_graphs = using_named
                .iter()
                .map(|graph| self.graph(graph).map(GraphId::Named))
                .collect::<Result<Vec<_>, _>>()?;
            DatasetView::new(default_graphs, named_graphs)
        };

        let mut lexical_patterns = Vec::new();
        collect_triple_patterns(where_pattern, &mut lexical_patterns);
        crate::ml_runtime_for_build().materialize_for_patterns(
            self.database,
            &lexical_patterns,
            self.prologue.prefixes,
        )?;
        let plan = self
            .translator()
            .pattern(where_pattern, &GraphTerm::Default)?;
        let solutions = plan_and_execute(plan, &dataset, self.database);

        let deletions = match delete {
            Some(template) => self.instantiate(template, &solutions, with, false)?,
            None => Vec::new(),
        };
        let insertions = match insert {
            Some(template) => self.instantiate(template, &solutions, with, true)?,
            None => Vec::new(),
        };
        deletions.into_iter().for_each(|quad| self.delete(quad));
        insertions.into_iter().for_each(|quad| self.insert(quad));
        Ok(())
    }

    /// The quads of `template` for each solution; a quad written in no graph goes to `with`, or
    /// to the default graph
    fn instantiate(
        &mut self,
        template: &[LexicalQuadPattern<'_>],
        solutions: &Bindings,
        with: Option<u32>,
        insert: bool,
    ) -> Result<Vec<Quad>, String> {
        let prologue = self.prologue;
        let compiled = Template::compile_quads(
            template,
            &mut Translator::new(prologue.prefixes, prologue.base, self.database),
            solutions.schema(),
        )?;
        if !insert && compiled.has_blank_nodes() {
            return Err("blank nodes are not allowed in DELETE templates".to_string());
        }
        let default_graph = with.map_or(GraphId::Default, GraphId::Named);
        Ok(encode_quads(
            &compiled,
            compiled.instantiate_quads(solutions),
            default_graph,
            self.database,
        ))
    }

    /// `LOAD`: the triples of a `file:` document, into a graph or the default graph
    fn load(&mut self, source: &str, into: Option<&str>) -> Result<(), String> {
        let iri = self.iri(source)?;
        let path = file_path(&iri).ok_or_else(|| {
            format!("cannot LOAD <{iri}>: Kolibrie reads only file: IRIs and does not access the network")
        })?;
        let path = self.database.loadable_path(&path)?;
        let text = std::fs::read_to_string(&path)
            .map_err(|error| format!("cannot LOAD <{iri}>: {error}"))?;
        let triples = read_document(&text, &iri, &path, self.database)?;
        let graph = match into {
            Some(graph) => {
                let id = self.graph(graph)?;
                self.create(id);
                GraphId::Named(id)
            }
            None => GraphId::Default,
        };
        for triple in triples {
            self.insert(Quad {
                subject: triple.subject,
                predicate: triple.predicate,
                object: triple.object,
                graph,
            });
        }
        Ok(())
    }

    /// `ADD`, `MOVE` or `COPY` (Update §3.2.5–3.2.7): nothing when source and destination are
    /// the same graph, and an error when the source does not exist
    fn transfer(
        &mut self,
        transfer: Transfer,
        from: GraphTarget<'_>,
        to: GraphTarget<'_>,
    ) -> Result<(), String> {
        let source = self.target_graph(from)?;
        let destination = self.target_graph(to)?;
        if source == destination {
            return Ok(());
        }
        if !self.database.dataset_index.graph_exists(source) {
            return Err(format!("the source graph {} does not exist", name(from)));
        }
        let quads = self
            .database
            .dataset_index
            .query_graph(source, None, None, None);
        if transfer != Transfer::Add {
            self.drop_graph(destination);
        }
        if let GraphId::Named(destination) = destination {
            self.create(destination);
        }
        for quad in quads {
            self.insert(Quad {
                graph: destination,
                ..quad
            });
        }
        if transfer == Transfer::Move {
            self.drop_graph(source);
        }
        Ok(())
    }

    /// The graphs `CLEAR` or `DROP` act on; a graph named alone must exist
    fn targets(&mut self, target: GraphTarget<'_>) -> Result<Vec<GraphId>, String> {
        let index = &self.database.dataset_index;
        Ok(match target {
            GraphTarget::Default => vec![GraphId::Default],
            GraphTarget::Named => index.named_graphs(),
            GraphTarget::All => index.graphs(),
            GraphTarget::Graph(text) => {
                let graph = GraphId::Named(self.graph(text)?);
                if !self.database.dataset_index.graph_exists(graph) {
                    return Err(format!("the graph {text} does not exist"));
                }
                vec![graph]
            }
        })
    }

    /// `DEFAULT` or a graph by IRI, as `ADD`, `MOVE` and `COPY` name them
    fn target_graph(&mut self, target: GraphTarget<'_>) -> Result<GraphId, String> {
        match target {
            GraphTarget::Default => Ok(GraphId::Default),
            GraphTarget::Graph(text) => self.graph(text).map(GraphId::Named),
            GraphTarget::Named | GraphTarget::All => {
                Err("ADD, MOVE and COPY act on one graph".to_string())
            }
        }
    }

    fn translator(&mut self) -> Translator<'_, '_> {
        Translator::new(self.prologue.prefixes, self.prologue.base, self.database)
    }

    /// A graph's id, by IRI or prefixed name
    fn graph(&mut self, text: &str) -> Result<u32, String> {
        match self.translator().graph_term(text)? {
            GraphTerm::Named(id) => Ok(id),
            GraphTerm::Variable(_) | GraphTerm::Default => {
                Err(format!("a graph name must be an IRI, not {text}"))
            }
        }
    }

    /// An IRI written in the request, resolved against the prologue
    fn iri(&mut self, text: &str) -> Result<String, String> {
        match self.translator().term(text) {
            Term::Constant(id) => self
                .database
                .decode_any(id)
                .ok_or_else(|| format!("cannot read the IRI {text}")),
            _ => Err(format!("{text} is not an IRI")),
        }
    }

    fn insert(&mut self, quad: Quad) {
        let index = &mut self.database.dataset_index;
        if let GraphId::Named(graph) = quad.graph {
            if !index.graph_exists(quad.graph) {
                index.create_graph(quad.graph);
                self.undo.push(Change::CreatedGraph(graph));
            }
        }
        if index.insert_quad(&quad) {
            self.undo.push(Change::Inserted(quad));
        }
    }

    fn delete(&mut self, quad: Quad) {
        if self.database.dataset_index.delete_quad(&quad) {
            self.undo.push(Change::Deleted(quad));
        }
    }

    fn create(&mut self, graph: u32) {
        if self
            .database
            .dataset_index
            .create_graph(GraphId::Named(graph))
        {
            self.undo.push(Change::CreatedGraph(graph));
        }
    }

    /// Removes every quad of `graph`, which goes on existing
    fn clear(&mut self, graph: GraphId) {
        let quads = self
            .database
            .dataset_index
            .query_graph(graph, None, None, None);
        quads.into_iter().for_each(|quad| self.delete(quad));
    }

    /// Removes a named graph, or empties the default graph, which always exists
    fn drop_graph(&mut self, graph: GraphId) {
        self.clear(graph);
        if let GraphId::Named(id) = graph {
            if self.database.dataset_index.drop_graph(graph) {
                self.undo.push(Change::DroppedGraph(id));
            }
        }
    }

    /// Undoes the changes recorded after `checkpoint`, newest first
    fn roll_back(&mut self, checkpoint: usize) {
        let index = &mut self.database.dataset_index;
        for change in self.undo.drain(checkpoint..).rev() {
            match change {
                Change::Inserted(quad) => {
                    index.delete_quad(&quad);
                }
                Change::Deleted(quad) => {
                    index.insert_quad(&quad);
                }
                Change::CreatedGraph(graph) => {
                    index.drop_graph(GraphId::Named(graph));
                }
                Change::DroppedGraph(graph) => {
                    index.create_graph(GraphId::Named(graph));
                }
            }
        }
    }

    fn summary(&self) -> UpdateSummary {
        let mut summary = UpdateSummary::default();
        for change in &self.undo {
            match change {
                Change::Inserted(_) => summary.inserted_quads += 1,
                Change::Deleted(_) => summary.deleted_quads += 1,
                Change::CreatedGraph(_) | Change::DroppedGraph(_) => {}
            }
        }
        summary
    }
}

fn name(target: GraphTarget<'_>) -> &str {
    match target {
        GraphTarget::Default => "DEFAULT",
        GraphTarget::Named => "NAMED",
        GraphTarget::All => "ALL",
        GraphTarget::Graph(text) => text,
    }
}

/// The path a `file:` IRI names; `None` for any other scheme
fn file_path(iri: &str) -> Option<PathBuf> {
    let rest = iri.strip_prefix("file:")?;
    let rest = match rest.strip_prefix("//") {
        Some(authority) => {
            let slash = authority.find('/')?;
            match &authority[..slash] {
                "" | "localhost" => &authority[slash..],
                _ => return None,
            }
        }
        None => rest,
    };
    let decoded = percent_encoding::percent_decode_str(rest)
        .decode_utf8()
        .ok()?
        .into_owned();
    // `/C:/data.ttl` names a Windows drive
    let path = match decoded.as_bytes() {
        [b'/', drive, b':', ..] if drive.is_ascii_alphabetic() => decoded[1..].to_string(),
        _ => decoded,
    };
    Some(PathBuf::from(path))
}

/// The default-graph triples of a document, read by its extension: RDF/XML for `.rdf`, `.owl`
/// and `.xml`, Turtle (which N-Triples is part of) otherwise; relative IRIs resolve against the
/// document's own IRI
fn read_document(
    text: &str,
    iri: &str,
    path: &std::path::Path,
    database: &KolibrieDB,
) -> Result<Vec<shared::triple::Triple>, String> {
    // A store of its own that shares the term dictionary, so the triples it reads are already
    // encoded for this one
    let mut scratch = KolibrieDB::new();
    scratch.dictionary = database.dictionary.clone();
    scratch.quoted_triple_store = std::sync::Arc::clone(&database.quoted_triple_store);
    let extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase);
    match extension.as_deref() {
        Some("rdf" | "owl" | "xml") => scratch.parse_rdf(text),
        Some("nq" | "trig" | "jsonld") => {
            return Err(format!(
                "cannot LOAD <{iri}>: LOAD reads Turtle, N-Triples or RDF/XML"
            ))
        }
        _ => {
            scratch
                .try_parse_turtle_with_base(text, Some(iri))
                .map_err(|error| format!("cannot LOAD <{iri}>: {error}"))?;
        }
    }
    Ok(scratch.dataset_index.query_default(None, None, None))
}
