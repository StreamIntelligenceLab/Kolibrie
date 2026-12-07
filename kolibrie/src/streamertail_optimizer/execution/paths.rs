/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Property paths that are not plain joins: `*`, `+`, `?` and negated property sets (§18.4)
//!
//! A path pattern yields each distinct pair of ends the path links, once. The walk starts from
//! whichever end is bound: forward from the subject, backward from the object. Each distinct
//! start is walked once, in parallel, and the rows that share it reuse the result. With neither
//! end bound, the walk starts from every node that can begin the path, which for a path that
//! may be walked zero times is every subject and object of the graph.

use super::engine::ExecutionContext;
use super::parallel::MIN_ROWS_PER_TASK;
use crate::database::KolibrieDB;
use crate::streamertail_optimizer::types::{PathExpr, PathPattern};
use rayon::prelude::*;
use shared::dataset_index::{GraphId, GraphTerm};
use shared::id_hash::{TermMap, TermSet};
use shared::terms::{Bindings, Term, UNBOUND};
use std::collections::{HashMap, HashSet};

/// Where one end of the path reads and writes its value
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Constant(u32),
    Column(usize),
}

impl End {
    fn value(self, row: &[u32]) -> Option<u32> {
        match self {
            End::Constant(value) => Some(value),
            End::Column(column) => (row[column] != UNBOUND).then_some(row[column]),
        }
    }
}

/// The graphs one walk reads together: the active graph, or the merged default graphs
type Scope = Vec<GraphId>;

/// One walk: from a node, in a direction, within a scope
type Start = (usize, u32, bool);

/// Matches a path pattern, each incoming row extended by the pairs of ends it links
pub(super) fn path_scan(
    database: &KolibrieDB,
    pattern: &PathPattern,
    context: &ExecutionContext,
    incoming: Bindings,
) -> Bindings {
    fn column(name: &str, schema: &mut Vec<String>) -> usize {
        let name = name.trim_start_matches(['?', '$']);
        match schema.iter().position(|existing| existing == name) {
            Some(index) => index,
            None => {
                schema.push(name.to_string());
                schema.len() - 1
            }
        }
    }
    let mut schema = incoming.schema().to_vec();
    let end = |term: &Term, schema: &mut Vec<String>| match term {
        Term::Constant(value) => End::Constant(*value),
        Term::Variable(name) => End::Column(column(name, schema)),
        // The translator walks a quoted triple end only through plain scans
        Term::QuotedTriple(_) => End::Constant(UNBOUND),
    };
    let subject = end(&pattern.subject, &mut schema);
    let object = end(&pattern.object, &mut schema);
    let graph_column = match &pattern.graph {
        GraphTerm::Variable(name) => Some(column(name, &mut schema)),
        _ => None,
    };
    let width = schema.len();

    // The graphs walked: one scope, or one per named graph a graph variable may take
    let visible = |graph: GraphId| {
        context.dataset.is_named_visible(graph) && database.dataset_index.graph_exists(graph)
    };
    let mut scopes: Vec<Scope> = Vec::new();
    let mut scope_of_graph: TermMap<usize> = TermMap::default();
    match &pattern.graph {
        GraphTerm::Default => scopes.push(match context.active_graph {
            Some(graph) => vec![graph],
            None => context.dataset.default_graphs.clone(),
        }),
        GraphTerm::Named(id) => {
            if visible(GraphId::Named(*id)) {
                scopes.push(vec![GraphId::Named(*id)]);
            }
        }
        GraphTerm::Variable(_) => {
            let mut graphs: Vec<GraphId> = context.dataset.named_graphs.iter().copied().collect();
            graphs.sort_unstable();
            for graph in graphs {
                if let GraphId::Named(id) = graph {
                    if visible(graph) {
                        scope_of_graph.insert(id, scopes.len());
                        scopes.push(vec![graph]);
                    }
                }
            }
        }
    }
    if scopes.is_empty() {
        return Bindings::from_parts(schema, Vec::new());
    }

    // Each incoming row, widened, with the scopes it is walked in
    let rows: Vec<(Vec<u32>, Vec<usize>)> = incoming
        .cells()
        .iter()
        .map(|incoming_row| {
            let mut row = incoming_row.clone();
            row.resize(width, UNBOUND);
            let row_scopes = match graph_column {
                Some(column) if row[column] != UNBOUND => scope_of_graph
                    .get(&row[column])
                    .map_or_else(Vec::new, |&scope| vec![scope]),
                Some(_) => (0..scopes.len()).collect(),
                None => vec![0],
            };
            (row, row_scopes)
        })
        .collect();

    // The walks the rows need, each once
    let mut starts: Vec<Start> = Vec::new();
    let mut seen_starts: HashSet<Start> = HashSet::new();
    let mut every_start: Vec<usize> = Vec::new();
    for (row, row_scopes) in &rows {
        for &scope in row_scopes {
            let start = match (subject.value(row), object.value(row)) {
                (Some(node), _) => (scope, node, true),
                (None, Some(node)) => (scope, node, false),
                (None, None) => {
                    if !every_start.contains(&scope) {
                        every_start.push(scope);
                    }
                    continue;
                }
            };
            if seen_starts.insert(start) {
                starts.push(start);
            }
        }
    }

    let walks: HashMap<Start, Vec<u32>> = starts
        .into_par_iter()
        .map(|start @ (scope, node, forward)| {
            let walker = Walker {
                database,
                graphs: &scopes[scope],
            };
            (start, walker.reach(node, &pattern.path, forward))
        })
        .collect();
    let closures: HashMap<usize, Vec<(u32, Vec<u32>)>> = every_start
        .into_iter()
        .map(|scope| {
            let walker = Walker {
                database,
                graphs: &scopes[scope],
            };
            (scope, walker.every_walk(&pattern.path))
        })
        .collect();

    let cells: Vec<Vec<u32>> = rows
        .par_iter()
        .with_min_len(MIN_ROWS_PER_TASK)
        .flat_map_iter(|(row, row_scopes)| {
            let mut out = Vec::new();
            for &scope in row_scopes {
                let mut row = row.clone();
                if let Some(column) = graph_column {
                    let GraphId::Named(id) = scopes[scope][0] else {
                        continue;
                    };
                    row[column] = id;
                }
                emit(&row, scope, subject, object, &walks, &closures, &mut out);
            }
            out.into_iter()
        })
        .collect();
    Bindings::from_parts(schema, cells)
}

/// The rows one incoming row yields in one scope
fn emit(
    row: &[u32],
    scope: usize,
    subject: End,
    object: End,
    walks: &HashMap<Start, Vec<u32>>,
    closures: &HashMap<usize, Vec<(u32, Vec<u32>)>>,
    out: &mut Vec<Vec<u32>>,
) {
    let with = |end: End, value: u32, row: &mut Vec<u32>| {
        if let End::Column(column) = end {
            row[column] = value;
        }
    };
    match (subject.value(row), object.value(row)) {
        (Some(start), Some(end)) => {
            if walks[&(scope, start, true)].binary_search(&end).is_ok() {
                out.push(row.to_vec());
            }
        }
        (Some(start), None) => {
            for &end in &walks[&(scope, start, true)] {
                let mut row = row.to_vec();
                with(object, end, &mut row);
                out.push(row);
            }
        }
        (None, Some(end)) => {
            for &start in &walks[&(scope, end, false)] {
                let mut row = row.to_vec();
                with(subject, start, &mut row);
                out.push(row);
            }
        }
        (None, None) => {
            for (start, ends) in &closures[&scope] {
                if subject == object {
                    // `?x path ?x`: the nodes the path leads back to
                    if ends.binary_search(start).is_ok() {
                        let mut row = row.to_vec();
                        with(subject, *start, &mut row);
                        out.push(row);
                    }
                    continue;
                }
                for &end in ends {
                    let mut row = row.to_vec();
                    with(subject, *start, &mut row);
                    with(object, end, &mut row);
                    out.push(row);
                }
            }
        }
    }
}

/// Walks paths over the graphs of one scope
struct Walker<'a> {
    database: &'a KolibrieDB,
    graphs: &'a [GraphId],
}

impl Walker<'_> {
    /// The distinct nodes the path leads to from `node`, sorted; backward, the nodes it leads
    /// from to `node`
    fn reach(&self, node: u32, path: &PathExpr, forward: bool) -> Vec<u32> {
        let mut found = Vec::new();
        self.step(node, path, forward, &mut found);
        found.sort_unstable();
        found.dedup();
        found
    }

    /// Every walk from a node that can begin the path, in node order
    fn every_walk(&self, path: &PathExpr) -> Vec<(u32, Vec<u32>)> {
        let mut starts = TermSet::default();
        if path.matches_zero_length() || !self.first_nodes(path, true, &mut starts) {
            starts.clear();
            for &graph in self.graphs {
                self.database
                    .dataset_index
                    .for_each_match(graph, None, None, None, |triple| {
                        starts.insert(triple.subject);
                        starts.insert(triple.object);
                    });
            }
        }
        let mut starts: Vec<u32> = starts.into_iter().collect();
        starts.sort_unstable();
        starts
            .into_par_iter()
            .map(|start| (start, self.reach(start, path, true)))
            .filter(|(_, ends)| !ends.is_empty())
            .collect()
    }

    /// Adds to `starts` every node a walk of `path` can begin from, when that is cheaper to
    /// find than every node of the graph; `false` when it is not
    fn first_nodes(&self, path: &PathExpr, forward: bool, starts: &mut TermSet) -> bool {
        match path {
            PathExpr::Link(predicate) => {
                for &graph in self.graphs {
                    self.database.dataset_index.for_each_match(
                        graph,
                        None,
                        Some(*predicate),
                        None,
                        |triple| {
                            starts.insert(if forward {
                                triple.subject
                            } else {
                                triple.object
                            });
                        },
                    );
                }
                true
            }
            PathExpr::Inverse(inner) => self.first_nodes(inner, !forward, starts),
            PathExpr::OneOrMore(inner) => self.first_nodes(inner, forward, starts),
            PathExpr::Alternative(paths) => paths
                .iter()
                .all(|path| self.first_nodes(path, forward, starts)),
            PathExpr::Sequence(steps) => {
                let first = if forward { steps.first() } else { steps.last() };
                match first {
                    Some(first) if !first.matches_zero_length() => {
                        self.first_nodes(first, forward, starts)
                    }
                    _ => false,
                }
            }
            PathExpr::ZeroOrMore(_) | PathExpr::ZeroOrOne(_) | PathExpr::Negated(_) => false,
        }
    }

    /// Adds to `out` the nodes one walk of `path` leads to from `node`, possibly more than once
    fn step(&self, node: u32, path: &PathExpr, forward: bool, out: &mut Vec<u32>) {
        let index = &self.database.dataset_index;
        match path {
            PathExpr::Link(predicate) => {
                for &graph in self.graphs {
                    if forward {
                        index.for_each_match(graph, Some(node), Some(*predicate), None, |t| {
                            out.push(t.object)
                        });
                    } else {
                        index.for_each_match(graph, None, Some(*predicate), Some(node), |t| {
                            out.push(t.subject)
                        });
                    }
                }
            }
            PathExpr::Negated(excluded) => {
                for &graph in self.graphs {
                    if forward {
                        index.for_each_match(graph, Some(node), None, None, |t| {
                            if !excluded.contains(&t.predicate) {
                                out.push(t.object);
                            }
                        });
                    } else {
                        index.for_each_match(graph, None, None, Some(node), |t| {
                            if !excluded.contains(&t.predicate) {
                                out.push(t.subject);
                            }
                        });
                    }
                }
            }
            PathExpr::Inverse(inner) => self.step(node, inner, !forward, out),
            PathExpr::Alternative(paths) => {
                for path in paths {
                    self.step(node, path, forward, out);
                }
            }
            PathExpr::Sequence(steps) => {
                let mut frontier = vec![node];
                let mut next = Vec::new();
                let mut ordered: Vec<&PathExpr> = steps.iter().collect();
                if !forward {
                    ordered.reverse();
                }
                for step in ordered {
                    next.clear();
                    for &from in &frontier {
                        self.step(from, step, forward, &mut next);
                    }
                    next.sort_unstable();
                    next.dedup();
                    std::mem::swap(&mut frontier, &mut next);
                    if frontier.is_empty() {
                        return;
                    }
                }
                out.extend(frontier);
            }
            PathExpr::ZeroOrOne(inner) => {
                out.push(node);
                self.step(node, inner, forward, out);
            }
            PathExpr::ZeroOrMore(inner) => self.closure(node, inner, forward, true, out),
            PathExpr::OneOrMore(inner) => self.closure(node, inner, forward, false, out),
        }
    }

    /// The nodes reached by walking `path` repeatedly from `node`, each once; with `zero`, `node`
    /// itself too
    fn closure(&self, node: u32, path: &PathExpr, forward: bool, zero: bool, out: &mut Vec<u32>) {
        let mut seen = TermSet::default();
        let mut queue = Vec::new();
        let mut next = Vec::new();
        if zero {
            seen.insert(node);
            queue.push(node);
        } else {
            self.step(node, path, forward, &mut next);
            for reached in next.drain(..) {
                if seen.insert(reached) {
                    queue.push(reached);
                }
            }
        }
        while let Some(from) = queue.pop() {
            self.step(from, path, forward, &mut next);
            for reached in next.drain(..) {
                if seen.insert(reached) {
                    queue.push(reached);
                }
            }
        }
        out.extend(seen);
    }
}
