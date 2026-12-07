/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! [`CostEstimator`]: predicting cardinality and work for a candidate plan

use super::super::operators::PhysicalOperator;
use super::super::types::{Condition, ConditionExpression, PathExpr, PathPattern};
use super::super::DatasetView;
use crate::stats::DatabaseStats;
use shared::dataset_index::{GraphId, GraphTerm, QuadPattern};
use shared::terms::{Term, TriplePattern};
use std::collections::HashSet;

/// Strips the SPARQL sigil so planner and executor agree on variable identity
pub fn normalize_variable(variable: &str) -> &str {
    variable
        .strip_prefix('?')
        .or_else(|| variable.strip_prefix('$'))
        .unwrap_or(variable)
}

/// Adds every variable a pattern can bind, including inside quoted triples
pub fn collect_pattern_variables(pattern: &QuadPattern, out: &mut HashSet<String>) {
    for_each_pattern_variable(pattern, &mut |name| {
        out.insert(name.to_string());
    });
}

/// Calls `visit` with every variable a pattern can bind, including inside quoted triples, named
/// without its `?`; a variable written twice is visited twice
pub fn for_each_pattern_variable<'p>(pattern: &'p QuadPattern, visit: &mut impl FnMut(&'p str)) {
    fn visit_term<'p>(term: &'p Term, visit: &mut impl FnMut(&'p str)) {
        match term {
            Term::Variable(name) => visit(normalize_variable(name)),
            Term::QuotedTriple(inner) => {
                visit_term(&inner.0, visit);
                visit_term(&inner.1, visit);
                visit_term(&inner.2, visit);
            }
            Term::Constant(_) => {}
        }
    }

    visit_term(&pattern.subject, visit);
    visit_term(&pattern.predicate, visit);
    visit_term(&pattern.object, visit);
    if let GraphTerm::Variable(graph) = &pattern.graph {
        visit(normalize_variable(graph));
    }
}

/// What the cost model concludes about a subtree: what running it costs, the solutions it gives,
/// and what a join estimate above it reads of its scans. Each subtree's is computed once, from
/// its children's, so estimating a plan takes one pass over it
#[derive(Debug, Clone)]
pub struct Estimate<'p> {
    /// What running the subtree costs
    pub cost: u64,
    /// Solutions the subtree gives
    pub rows: u64,
    /// Each variable the subtree's scans read, with the fewest distinct values any of those
    /// scans gives it, when the statistics say
    domains: Vec<(&'p str, Option<u64>)>,
    /// The variables of the first scan the subtree runs, when it runs one
    leading: Option<Vec<&'p str>>,
    /// Index scans one pass through the subtree performs
    probe_width: u64,
}

impl<'p> Estimate<'p> {
    /// A subtree that reads no scan
    fn leaf(cost: u64, rows: u64) -> Self {
        Self {
            cost,
            rows,
            domains: Vec::new(),
            leading: None,
            probe_width: 0,
        }
    }

    /// The domain recorded for `variable`, if the subtree's scans read it
    fn domain(&self, variable: &str) -> Option<Option<u64>> {
        self.domains
            .iter()
            .find(|(name, _)| *name == variable)
            .map(|(_, domain)| *domain)
    }

    fn reads(&self, variable: &str) -> bool {
        self.domains.iter().any(|(name, _)| *name == variable)
    }

    /// Whether the two subtrees' scans read a variable in common, so joining them is more than a
    /// cross product
    fn shares_a_variable(&self, other: &Self) -> bool {
        self.domains.iter().any(|(name, _)| other.reads(name))
    }

    /// Whether the first scan `right` runs reads a variable this subtree binds, so this
    /// subtree's solutions fed into `right` turn that scan into lookups. A `right` without scans
    /// reads nothing whole
    fn feeds(&self, right: &Self) -> bool {
        right
            .leading
            .as_ref()
            .is_none_or(|variables| variables.iter().any(|variable| self.reads(variable)))
    }
}

/// Records `domain` for `variable`, keeping the smallest a variable is known to have
fn add_domain<'p>(
    domains: &mut Vec<(&'p str, Option<u64>)>,
    variable: &'p str,
    domain: Option<u64>,
) {
    match domains.iter_mut().find(|(name, _)| *name == variable) {
        Some((_, known)) => {
            *known = match (*known, domain) {
                (Some(known), Some(domain)) => Some(known.min(domain)),
                (known, domain) => known.or(domain),
            }
        }
        None => domains.push((variable, domain)),
    }
}

/// The variables a term reads, including inside a quoted triple, each once
fn term_variables<'p>(term: &'p Term, out: &mut Vec<&'p str>) {
    match term {
        Term::Variable(name) => push_unique(out, normalize_variable(name)),
        Term::QuotedTriple(inner) => {
            term_variables(&inner.0, out);
            term_variables(&inner.1, out);
            term_variables(&inner.2, out);
        }
        Term::Constant(_) => {}
    }
}

fn push_unique<'p>(out: &mut Vec<&'p str>, variable: &'p str) {
    if !out.contains(&variable) {
        out.push(variable);
    }
}

/// The id of a constant term
fn constant(term: &Term) -> Option<u32> {
    match term {
        Term::Constant(id) => Some(*id),
        _ => None,
    }
}

/// The default graph, for star join arms, which always read it
static DEFAULT_GRAPH: GraphTerm = GraphTerm::Default;

/// Cost estimation constants for different operators
/// Cost estimation constants for different operators
#[derive(Debug)]
pub struct CostConstants;

impl CostConstants {
    /// Retained for source compatibility
    pub const COST_PER_ROW_SCAN: u64 = 100;
    /// Per row returned by an index scan
    pub const COST_PER_ROW_INDEX_SCAN: u64 = 1;
    /// Fixed overhead of opening one index scan, so a ground pattern is never free
    pub const COST_PER_SCAN_PROBE: u64 = 1;
    /// Cardinality assumed for a graph absent from the statistics
    pub const UNMEASURED_GRAPH_CARDINALITY: u64 = 1;
    /// Per row a filter examines, whether or not it survives
    pub const COST_PER_FILTER: u64 = 1;
    /// Per row built, probed or emitted by a hash join
    pub const COST_PER_ROW_JOIN: u64 = 2;
    /// Per row pair a nested-loop join considers
    pub const COST_PER_ROW_NESTED_LOOP: u64 = 10;
    /// Per row projected
    pub const COST_PER_PROJECTION: u64 = 1;
    /// One index probe of a dependent plan's right side
    pub const COST_PER_PROBE: u64 = 2;
    /// Baseline cost of handling one tuple
    pub const TUPLE_COST: u64 = 1;
}

/// Cost estimator for query optimization
#[derive(Debug)]
pub struct CostEstimator<'a> {
    stats: &'a DatabaseStats,
    dataset: Option<&'a DatasetView>,
}

impl<'a> CostEstimator<'a> {
    /// Creates a new cost estimator with the given statistics
    pub fn new(stats: &'a DatabaseStats) -> Self {
        Self {
            stats,
            dataset: None,
        }
    }

    /// Creates an estimator for a replacement SPARQL dataset
    pub fn with_dataset(stats: &'a DatabaseStats, dataset: &'a DatasetView) -> Self {
        Self {
            stats,
            dataset: Some(dataset),
        }
    }

    /// Estimates the cost of executing a physical operator
    pub fn estimate_cost(&self, plan: &PhysicalOperator) -> u64 {
        self.estimate(plan).cost
    }

    /// What the cost model concludes about a plan, in one pass over it
    pub fn estimate<'p>(&self, plan: &'p PhysicalOperator) -> Estimate<'p> {
        self.estimate_in(plan, None)
    }

    /// [`Self::estimate`] with the scans' default graph replaced by `scope`, as inside a `GRAPH`
    fn estimate_in<'p>(&self, plan: &'p PhysicalOperator, scope: Option<GraphId>) -> Estimate<'p> {
        if let PhysicalOperator::Graph { input, graph } = plan {
            return self.graph_estimate(input, graph);
        }
        let children: Vec<Estimate<'p>> = plan
            .children()
            .into_iter()
            .map(|child| self.estimate_in(child, scope))
            .collect();
        self.estimate_over(plan, &children, scope)
    }

    /// A `GRAPH` over `input`. Its cost is its input's as written; its solutions are those its
    /// input gives inside each graph it ranges over
    fn graph_estimate<'p>(&self, input: &'p PhysicalOperator, graph: &GraphTerm) -> Estimate<'p> {
        let mut estimate = self.estimate_in(input, None);
        match graph {
            GraphTerm::Default => {}
            GraphTerm::Named(graph) if self.fixed_graph_is_visible(*graph) => {
                estimate.rows = self.estimate_in(input, Some(GraphId::Named(*graph))).rows;
            }
            GraphTerm::Named(_) => {
                estimate.cost = 0;
                estimate.rows = 0;
            }
            GraphTerm::Variable(_) => {
                let graphs = self.visible_named_graphs();
                estimate.cost = estimate.cost.saturating_mul(graphs.len() as u64);
                estimate.rows = graphs
                    .into_iter()
                    .map(|graph| self.estimate_in(input, Some(graph)).rows)
                    .fold(0u64, u64::saturating_add);
            }
        }
        estimate
    }

    /// The estimate of `plan` from its children's, `children` in the order
    /// [`PhysicalOperator::children`] gives them. Only `plan`'s own operator is read, not the
    /// subtrees below it, so the planner can price several operators over the same inputs
    /// without estimating those inputs again
    pub fn estimate_over<'p>(
        &self,
        plan: &'p PhysicalOperator,
        children: &[Estimate<'p>],
        scope: Option<GraphId>,
    ) -> Estimate<'p> {
        use CostConstants as C;
        let total = |field: fn(&Estimate<'p>) -> u64| {
            children.iter().map(field).fold(0u64, u64::saturating_add)
        };
        // What an operator that reads no scan of its own keeps of its input's: only the cost
        // and the solutions change
        let through = |cost: u64, rows: u64| Estimate {
            cost,
            rows,
            ..children[0].clone()
        };
        // What an operator that hides its input's scans from join estimates above it keeps
        let opaque = |cost: u64, rows: u64| Estimate {
            cost,
            rows,
            domains: Vec::new(),
            leading: None,
            probe_width: total(|child| child.probe_width),
        };
        match plan {
            PhysicalOperator::Unit => Estimate::leaf(0, 1),
            PhysicalOperator::TableScan { pattern } | PhysicalOperator::IndexScan { pattern } => {
                let rows = match scope {
                    Some(GraphId::Named(graph))
                        if matches!(pattern.graph, GraphTerm::Default | GraphTerm::Variable(_)) =>
                    {
                        let mut scoped = pattern.clone();
                        scoped.graph = GraphTerm::Named(graph);
                        self.estimate_quad_cardinality(&scoped)
                    }
                    _ => self.estimate_quad_cardinality(pattern),
                };
                let (domains, leading) = self.scan_domains(
                    &pattern.subject,
                    Some(&pattern.predicate),
                    constant(&pattern.predicate),
                    &pattern.object,
                    &pattern.graph,
                );
                Estimate {
                    cost: C::COST_PER_SCAN_PROBE
                        .saturating_add(rows.saturating_mul(C::COST_PER_ROW_INDEX_SCAN)),
                    rows,
                    domains,
                    leading: Some(leading),
                    probe_width: 1,
                }
            }
            PhysicalOperator::PathScan { pattern } => {
                // A walk visits each node it reaches and looks up its next steps
                let rows = self.estimate_path_cardinality(pattern, &HashSet::new());
                // A path that repeats no one predicate reads a predicate variable nothing shares
                let (domains, leading) = self.scan_domains(
                    &pattern.subject,
                    None,
                    Self::path_predicate(&pattern.path),
                    &pattern.object,
                    &pattern.graph,
                );
                Estimate {
                    cost: C::COST_PER_SCAN_PROBE
                        .saturating_add(rows.saturating_mul(2 * C::COST_PER_ROW_INDEX_SCAN)),
                    rows,
                    domains,
                    leading: Some(leading),
                    probe_width: 4,
                }
            }
            PhysicalOperator::Union { .. } => {
                opaque(total(|child| child.cost), total(|child| child.rows))
            }
            // Estimated by `graph_estimate`, which scopes its input; given its input's estimate
            // here, it passes it on
            PhysicalOperator::Graph { .. } => children[0].clone(),
            PhysicalOperator::Filter { condition, .. } => {
                let input = &children[0];
                let rows = if input.rows == 0 {
                    0
                } else {
                    ((input.rows as f64 * self.estimate_selectivity(condition)) as u64).max(1)
                };
                through(
                    input
                        .cost
                        .saturating_add(input.rows.saturating_mul(C::COST_PER_FILTER)),
                    rows,
                )
            }
            PhysicalOperator::HashMinus { .. } => {
                let (left, right) = (&children[0], &children[1]);
                // At most the input, and a MINUS rarely removes everything
                let rows = left.rows;
                let cost = left
                    .cost
                    .saturating_add(right.cost)
                    .saturating_add(
                        left.rows
                            .saturating_add(right.rows)
                            .saturating_mul(C::COST_PER_ROW_JOIN),
                    )
                    .saturating_add(rows.saturating_mul(C::COST_PER_ROW_JOIN));
                Estimate {
                    probe_width: total(|child| child.probe_width),
                    ..through(cost, rows)
                }
            }
            PhysicalOperator::ExistsMark { hashed, .. } => {
                let (input, pattern) = (&children[0], &children[1]);
                let marking = if *hashed {
                    // The pattern once on its own, then one hash probe per solution
                    pattern.cost.saturating_add(
                        input
                            .rows
                            .saturating_add(pattern.rows)
                            .saturating_mul(C::COST_PER_ROW_JOIN),
                    )
                } else {
                    // Every solution tagged, copied into the pattern's index probes and carried
                    // back out, which outweighs the probes themselves. The probes are lookups only
                    // when the pattern's first scan reads a variable the solutions bind; otherwise
                    // that scan is read whole once per solution
                    let per_solution = if input.feeds(pattern) {
                        C::COST_PER_PROBE.saturating_mul(pattern.probe_width.max(1))
                    } else {
                        pattern.cost.max(C::COST_PER_PROBE)
                    };
                    input
                        .rows
                        .saturating_mul(per_solution.saturating_add(2 * C::COST_PER_ROW_JOIN))
                };
                // A mark keeps every solution
                Estimate {
                    probe_width: total(|child| child.probe_width),
                    ..through(input.cost.saturating_add(marking), input.rows)
                }
            }
            PhysicalOperator::BindJoin { .. }
            | PhysicalOperator::BindLeftJoin { .. }
            | PhysicalOperator::HashJoin { .. }
            | PhysicalOperator::HashLeftJoin { .. }
            | PhysicalOperator::NestedLoopJoin { .. } => {
                let (left, right) = (&children[0], &children[1]);
                let optional = matches!(
                    plan,
                    PhysicalOperator::BindLeftJoin { .. } | PhysicalOperator::HashLeftJoin { .. }
                );
                let mut rows = Self::join_rows(left, right);
                if optional {
                    // Every left solution survives, matched or not
                    rows = rows.max(left.rows);
                }
                let cost = match plan {
                    PhysicalOperator::BindJoin { .. } | PhysicalOperator::BindLeftJoin { .. } => {
                        // An optional pattern's first scan reads whole, once per left solution,
                        // unless it reads a variable the left side binds; a join's operands are
                        // ordered so it does
                        let probes = if optional {
                            left.feeds(right)
                        } else {
                            left.shares_a_variable(right)
                        };
                        let mut per_left_row = if probes {
                            C::COST_PER_PROBE.saturating_mul(right.probe_width.max(1))
                        } else {
                            right.cost.max(C::COST_PER_PROBE)
                        };
                        if optional {
                            // Each left solution is tagged, and its matches gathered back by the tag
                            per_left_row = per_left_row.saturating_add(2 * C::COST_PER_ROW_JOIN);
                        }
                        left.cost
                            .saturating_add(left.rows.saturating_mul(per_left_row))
                            .saturating_add(rows.saturating_mul(C::COST_PER_ROW_JOIN))
                    }
                    PhysicalOperator::NestedLoopJoin { .. } => {
                        left.cost.saturating_add(right.cost).saturating_add(
                            left.rows
                                .saturating_mul(right.rows)
                                .saturating_mul(C::COST_PER_ROW_NESTED_LOOP),
                        )
                    }
                    _ => left
                        .cost
                        .saturating_add(right.cost)
                        .saturating_add(
                            left.rows
                                .saturating_add(right.rows)
                                .saturating_mul(C::COST_PER_ROW_JOIN),
                        )
                        .saturating_add(rows.saturating_mul(C::COST_PER_ROW_JOIN)),
                };
                let mut domains = left.domains.clone();
                for &(variable, domain) in &right.domains {
                    add_domain(&mut domains, variable, domain);
                }
                Estimate {
                    cost,
                    rows,
                    domains,
                    leading: left.leading.clone().or_else(|| right.leading.clone()),
                    probe_width: total(|child| child.probe_width),
                }
            }
            PhysicalOperator::Projection { .. } => {
                let input = &children[0];
                through(
                    input.cost.saturating_add(C::COST_PER_PROJECTION),
                    input.rows,
                )
            }
            PhysicalOperator::StarJoin { patterns, .. } => {
                let mut cardinalities: Vec<u64> = patterns
                    .iter()
                    .map(|pattern| self.estimate_star_pattern_cardinality(pattern))
                    .collect();
                cardinalities.sort();
                let (cost, rows) = match cardinalities.first() {
                    None => (0, 0),
                    Some(&smallest) => {
                        let base_cost = smallest * C::COST_PER_ROW_INDEX_SCAN;
                        let filter_cost = cardinalities.iter().skip(1).sum::<u64>()
                            * C::COST_PER_ROW_INDEX_SCAN
                            / 10;
                        let rows = patterns
                            .iter()
                            .map(|pattern| self.estimate_cardinality(pattern))
                            .min()
                            .unwrap_or(0);
                        let filter_factor = 0.5_f64.powi((patterns.len() - 1) as i32);
                        (
                            base_cost + filter_cost,
                            ((rows as f64 * filter_factor) as u64).max(1),
                        )
                    }
                };
                let mut domains = Vec::new();
                let mut leading = None;
                for (subject, predicate, object) in patterns {
                    let (scan, variables) = self.scan_domains(
                        subject,
                        Some(predicate),
                        constant(predicate),
                        object,
                        &DEFAULT_GRAPH,
                    );
                    for (variable, domain) in scan {
                        add_domain(&mut domains, variable, domain);
                    }
                    leading.get_or_insert(variables);
                }
                Estimate {
                    cost,
                    rows,
                    domains,
                    leading,
                    probe_width: patterns.len() as u64,
                }
            }
            PhysicalOperator::InMemoryBuffer { content, .. } => Estimate::leaf(
                (content.len() as u64).saturating_mul(C::TUPLE_COST),
                content.len() as u64,
            ),
            PhysicalOperator::HashGroup {
                keys, aggregates, ..
            } => {
                let input = &children[0];
                let per_row = C::COST_PER_ROW_JOIN
                    .saturating_add(aggregates.len() as u64 * C::COST_PER_FILTER);
                // Without key statistics, assume a group gathers ten solutions
                let rows = if keys.is_empty() {
                    1
                } else {
                    (input.rows / 10).max(1)
                };
                opaque(
                    input
                        .cost
                        .saturating_add(input.rows.saturating_mul(per_row)),
                    rows,
                )
            }
            PhysicalOperator::Sort { keys, .. } => {
                let input = &children[0];
                let n = input.rows.max(1);
                let comparisons = n.saturating_mul(u64::from(n.ilog2().max(1)));
                opaque(
                    input.cost.saturating_add(
                        comparisons.saturating_mul(keys.len() as u64 * C::COST_PER_FILTER),
                    ),
                    input.rows,
                )
            }
            PhysicalOperator::HashDistinct { .. } => {
                let input = &children[0];
                opaque(
                    input
                        .cost
                        .saturating_add(input.rows.saturating_mul(C::COST_PER_ROW_JOIN)),
                    input.rows,
                )
            }
            PhysicalOperator::Slice { offset, limit, .. } => {
                let input = &children[0];
                let remaining = input.rows.saturating_sub(*offset as u64);
                opaque(
                    input.cost,
                    limit.map_or(remaining, |limit| remaining.min(limit as u64)),
                )
            }
            PhysicalOperator::Bind {
                function_name,
                arguments,
                ..
            } => {
                let input = &children[0];
                let function_cost = match function_name.as_str() {
                    "CONCAT" => arguments.len() as u64 * C::COST_PER_PROJECTION,
                    _ => C::COST_PER_PROJECTION * 2,
                };
                opaque(
                    input
                        .cost
                        .saturating_add(input.rows.saturating_mul(function_cost)),
                    input.rows,
                )
            }
            PhysicalOperator::Extend { .. } => {
                let input = &children[0];
                opaque(
                    input
                        .cost
                        .saturating_add(input.rows.saturating_mul(C::COST_PER_PROJECTION * 2)),
                    input.rows,
                )
            }
            PhysicalOperator::Values { values, .. } => Estimate::leaf(
                (values.len() as u64).saturating_mul(C::TUPLE_COST),
                values.len() as u64,
            ),
            PhysicalOperator::MLPredict {
                input_variables, ..
            } => {
                let input = &children[0];
                let python_overhead = 1000;
                let per_row_cost = 100 * input_variables.len() as u64;
                opaque(
                    input
                        .cost
                        .saturating_add(python_overhead)
                        .saturating_add(input.rows.saturating_mul(per_row_cost)),
                    input.rows,
                )
            }
        }
    }

    /// Estimates surviving rows of a join as the cross product divided by the domain size of
    /// each shared variable, as [`Self::estimate_join_cardinality_from_patterns`] does
    fn join_rows(left: &Estimate<'_>, right: &Estimate<'_>) -> u64 {
        if left.rows == 0 || right.rows == 0 {
            return 0;
        }
        let cross = left.rows.saturating_mul(right.rows);
        // A variable's domain is capped by the row count of the side it is read on
        let capped = |domain: Option<u64>, rows: u64| domain.map(|d| d.clamp(1, rows.max(1)));
        let mut shared = false;
        let mut divisor: u64 = 1;
        for &(variable, left_domain) in &left.domains {
            let Some(right_domain) = right.domain(variable) else {
                continue;
            };
            shared = true;
            let domain = match (
                capped(left_domain, left.rows),
                capped(right_domain, right.rows),
            ) {
                (Some(left), Some(right)) => Some(left.max(right)),
                (Some(only), None) | (None, Some(only)) => Some(only),
                (None, None) => None,
            };
            if let Some(domain) = domain {
                divisor = divisor.saturating_mul(domain.max(1));
            }
        }
        if !shared {
            return cross.max(1);
        }
        if divisor <= 1 {
            return left.rows.max(right.rows);
        }
        (cross / divisor).max(1)
    }

    /// The variables a scan reads, each with the distinct values the statistics give it where
    /// the scan reads it, and the same variables in the order the scan names them.
    /// `predicate` is `None` for a path that repeats no one predicate, read through a variable
    /// nothing shares; `predicate_id` is the predicate when it is a constant
    fn scan_domains<'p>(
        &self,
        subject: &'p Term,
        predicate: Option<&'p Term>,
        predicate_id: Option<u32>,
        object: &'p Term,
        graph: &'p GraphTerm,
    ) -> (Vec<(&'p str, Option<u64>)>, Vec<&'p str>) {
        let mut variables = Vec::new();
        term_variables(subject, &mut variables);
        if let Some(predicate) = predicate {
            term_variables(predicate, &mut variables);
        }
        term_variables(object, &mut variables);
        if let GraphTerm::Variable(name) = graph {
            push_unique(&mut variables, normalize_variable(name));
        }
        let domains = variables
            .iter()
            .map(|&variable| {
                let domain =
                    self.position_domain(subject, predicate, predicate_id, object, graph, variable);
                (variable, domain)
            })
            .collect();
        (domains, variables)
    }

    /// Estimates the cardinality of a triple pattern
    pub fn estimate_cardinality(&self, (subject, predicate, object): &TriplePattern) -> u64 {
        self.estimate_terms_cardinality(subject, predicate, object)
    }

    /// [`Self::estimate_cardinality`] of the pattern with these terms, which it only reads
    fn estimate_terms_cardinality(&self, subject: &Term, predicate: &Term, object: &Term) -> u64 {
        match (subject, predicate, object) {
            (Term::Constant(_), Term::Constant(_), Term::Constant(_)) => 1,

            (Term::Constant(s), Term::Constant(p), Term::Variable(_)) => self
                .stats
                .get_subject_cardinality(*s)
                .min(self.stats.get_predicate_cardinality(*p))
                .max(1),

            (Term::Constant(s), Term::Variable(_), Term::Constant(o)) => self
                .stats
                .get_subject_cardinality(*s)
                .min(self.stats.get_object_cardinality(*o))
                .max(1),

            (Term::Variable(_), Term::Constant(p), Term::Constant(o)) => self
                .stats
                .get_predicate_cardinality(*p)
                .min(self.stats.get_object_cardinality(*o))
                .max(1),

            (Term::Constant(s), Term::Variable(_), Term::Variable(_)) => {
                self.stats.get_subject_cardinality(*s).max(1)
            }

            (Term::Variable(_), Term::Constant(p), Term::Variable(_)) => {
                self.stats.get_predicate_cardinality(*p).max(1)
            }

            (Term::Variable(_), Term::Variable(_), Term::Constant(o)) => {
                self.stats.get_object_cardinality(*o).max(1)
            }

            (Term::Variable(_), Term::Variable(_), Term::Variable(_)) => self.stats.total_triples,

            _ => {
                let bound = [subject, predicate, object]
                    .iter()
                    .filter(|t| matches!(t, Term::Constant(_)))
                    .count();
                let qt_count = self.stats.quoted_triple_count.max(1);
                match bound {
                    0 => qt_count.min(self.stats.total_triples),
                    1 => (qt_count / 5).max(1),
                    2 => (qt_count / 10).max(1),
                    _ => 1,
                }
            }
        }
    }

    /// Estimates a scan of `pattern` where every position `bound` pins down divides it by that
    /// position's domain size
    pub fn estimate_bound_scan_cardinality(
        &self,
        pattern: &QuadPattern,
        bound: &HashSet<String>,
    ) -> u64 {
        self.estimate_scan_given(pattern, |name| bound.contains(name))
    }

    /// [`Self::estimate_bound_scan_cardinality`], with `is_bound` saying whether a variable,
    /// named without its `?`, is bound
    pub fn estimate_scan_given(
        &self,
        pattern: &QuadPattern,
        is_bound: impl Fn(&str) -> bool,
    ) -> u64 {
        let base = self.estimate_quad_cardinality(pattern);
        if base == 0 {
            return 0;
        }

        let predicate = match &pattern.predicate {
            Term::Constant(predicate) => Some(*predicate),
            _ => None,
        };
        let is_bound = |term: &Term| matches!(term, Term::Variable(name) if is_bound(normalize_variable(name)));

        let mut divisor: u64 = 1;
        if is_bound(&pattern.subject) {
            divisor = divisor.saturating_mul(match predicate {
                Some(predicate) => self.stats.get_predicate_distinct_subjects(predicate).max(1),
                None => self.stats.distinct_subjects.max(1),
            });
        }
        if is_bound(&pattern.object) {
            divisor = divisor.saturating_mul(match predicate {
                Some(predicate) => self.stats.get_predicate_distinct_objects(predicate).max(1),
                None => self.stats.distinct_objects.max(1),
            });
        }
        if is_bound(&pattern.predicate) {
            divisor = divisor.saturating_mul(self.stats.distinct_predicates().max(1));
        }

        (base / divisor.max(1)).max(1)
    }

    /// Estimates a graph-scoped scan
    pub fn estimate_quad_cardinality(&self, pattern: &QuadPattern) -> u64 {
        let graph_cardinality = self.graph_term_cardinality(&pattern.graph);

        if graph_cardinality == 0 {
            return 0;
        }

        self.estimate_terms_cardinality(&pattern.subject, &pattern.predicate, &pattern.object)
            .min(graph_cardinality)
    }

    fn graph_term_cardinality(&self, graph: &GraphTerm) -> u64 {
        match graph {
            GraphTerm::Default => self
                .dataset
                .map(|dataset| {
                    dataset
                        .default_graphs
                        .iter()
                        .map(|graph| self.graph_cardinality(*graph))
                        .sum()
                })
                .unwrap_or_else(|| self.graph_cardinality(GraphId::Default)),
            GraphTerm::Named(graph) => {
                let graph = GraphId::Named(*graph);
                if self.graph_is_visible_and_exists(graph) {
                    self.graph_cardinality(graph)
                } else {
                    0
                }
            }
            GraphTerm::Variable(_) => self
                .visible_named_graphs()
                .into_iter()
                .map(|graph| self.graph_cardinality(graph))
                .sum(),
        }
    }

    /// Graph cardinality from statistics, or `UNMEASURED_GRAPH_CARDINALITY` if absent
    fn graph_cardinality(&self, graph: GraphId) -> u64 {
        self.stats
            .graph_cardinalities
            .get(&graph)
            .copied()
            .unwrap_or(CostConstants::UNMEASURED_GRAPH_CARDINALITY)
    }

    fn graph_is_visible_and_exists(&self, graph: GraphId) -> bool {
        match self.dataset {
            Some(dataset) => dataset.is_named_visible(graph),
            None => self.stats.graph_cardinalities.contains_key(&graph),
        }
    }

    pub(crate) fn visible_named_graphs(&self) -> Vec<GraphId> {
        match self.dataset {
            Some(dataset) => dataset.named_graphs.iter().copied().collect(),
            None => self
                .stats
                .graph_cardinalities
                .keys()
                .copied()
                .filter(|graph| matches!(graph, GraphId::Named(_)))
                .collect(),
        }
    }

    /// Returns the catalogued, visible named-graph count
    pub fn visible_named_graph_count(&self) -> u64 {
        self.visible_named_graphs().len() as u64
    }

    /// Whether a fixed named graph exists and is visible in this query dataset
    pub fn fixed_graph_is_visible(&self, graph: u32) -> bool {
        self.graph_is_visible_and_exists(GraphId::Named(graph))
    }

    /// Estimates the selectivity of a condition
    pub fn estimate_selectivity(&self, condition: &Condition) -> f64 {
        self.estimate_filter_selectivity(&condition.expression)
    }

    /// Recursively estimates the selectivity of a filter expression
    fn estimate_filter_selectivity(&self, expr: &ConditionExpression) -> f64 {
        match expr {
            ConditionExpression::Comparison(_, op, _) => match op.as_str() {
                "=" => 0.05,
                "!=" => 0.95,
                ">" | "<" => 0.25,
                ">=" | "<=" => 0.30,
                _ => 0.5,
            },
            ConditionExpression::ArithmeticComparison(_, op, _) => match op.as_str() {
                "=" => 0.05,
                "!=" => 0.95,
                ">" | "<" => 0.25,
                ">=" | "<=" => 0.30,
                _ => 0.5,
            },
            ConditionExpression::And(left, right) => {
                let left_sel = self.estimate_filter_selectivity(left);
                let right_sel = self.estimate_filter_selectivity(right);
                left_sel * right_sel
            }
            ConditionExpression::Or(left, right) => {
                let left_sel = self.estimate_filter_selectivity(left);
                let right_sel = self.estimate_filter_selectivity(right);
                left_sel + right_sel - (left_sel * right_sel)
            }
            ConditionExpression::Not(inner) => {
                let inner_sel = self.estimate_filter_selectivity(inner);
                1.0 - inner_sel
            }
            ConditionExpression::ArithmeticExpr(_) => 0.5,
            ConditionExpression::FunctionCall(func_name, _) => match func_name.as_str() {
                "isTRIPLE" => 0.1,
                _ => 0.5,
            },
            ConditionExpression::Sparql(_) => 0.5,
        }
    }

    /// Collects the scan patterns a subtree reads
    pub fn collect_scan_patterns(plan: &PhysicalOperator, out: &mut Vec<QuadPattern>) {
        match plan {
            PhysicalOperator::TableScan { pattern } | PhysicalOperator::IndexScan { pattern } => {
                out.push(pattern.clone())
            }
            PhysicalOperator::PathScan { pattern } => out.push(Self::path_as_scan(pattern)),
            PhysicalOperator::Filter { input, .. }
            | PhysicalOperator::Projection { input, .. }
            | PhysicalOperator::Graph { input, .. } => Self::collect_scan_patterns(input, out),
            PhysicalOperator::BindJoin { left, right }
            | PhysicalOperator::HashJoin { left, right }
            | PhysicalOperator::NestedLoopJoin { left, right }
            | PhysicalOperator::HashLeftJoin { left, right, .. }
            | PhysicalOperator::BindLeftJoin { left, right, .. } => {
                Self::collect_scan_patterns(left, out);
                Self::collect_scan_patterns(right, out);
            }
            // The subtracted side binds nothing the plan returns
            PhysicalOperator::HashMinus { left: input, .. }
            | PhysicalOperator::ExistsMark { input, .. } => {
                Self::collect_scan_patterns(input, out);
            }
            PhysicalOperator::StarJoin { patterns, .. } => {
                out.extend(patterns.iter().map(|p| QuadPattern {
                    subject: p.0.clone(),
                    predicate: p.1.clone(),
                    object: p.2.clone(),
                    graph: GraphTerm::Default,
                }))
            }
            _ => {}
        }
    }

    /// Estimates surviving rows as the cross product divided by the domain size of each shared
    /// variable
    pub fn estimate_join_cardinality_from_patterns(
        &self,
        left_cardinality: u64,
        right_cardinality: u64,
        left_patterns: &[QuadPattern],
        right_patterns: &[QuadPattern],
    ) -> u64 {
        if left_cardinality == 0 || right_cardinality == 0 {
            return 0;
        }

        let left_variables = Self::pattern_set_variables(left_patterns);
        let right_variables = Self::pattern_set_variables(right_patterns);
        let mut shared: Vec<&String> = left_variables.intersection(&right_variables).collect();
        shared.sort_unstable();

        let cross = left_cardinality.saturating_mul(right_cardinality);
        if shared.is_empty() {
            return cross.max(1);
        }

        let mut divisor: u64 = 1;
        for variable in shared {
            let left_domain = self.domain_size(left_patterns, variable, left_cardinality);
            let right_domain = self.domain_size(right_patterns, variable, right_cardinality);
            if let Some(domain) = match (left_domain, right_domain) {
                (Some(left), Some(right)) => Some(left.max(right)),
                (Some(only), None) | (None, Some(only)) => Some(only),
                (None, None) => None,
            } {
                divisor = divisor.saturating_mul(domain.max(1));
            }
        }

        if divisor <= 1 {
            return left_cardinality.max(right_cardinality);
        }

        (cross / divisor).max(1)
    }

    /// Distinct values a variable takes across patterns, capped by the side's row count
    fn domain_size(
        &self,
        patterns: &[QuadPattern],
        variable: &str,
        cardinality: u64,
    ) -> Option<u64> {
        patterns
            .iter()
            .filter_map(|pattern| self.distinct_estimate_for_var(pattern, variable))
            .min()
            .map(|domain| domain.clamp(1, cardinality.max(1)))
    }

    /// Distinct values a variable takes at its position in one pattern
    fn distinct_estimate_for_var(&self, pattern: &QuadPattern, variable: &str) -> Option<u64> {
        self.position_domain(
            &pattern.subject,
            Some(&pattern.predicate),
            constant(&pattern.predicate),
            &pattern.object,
            &pattern.graph,
            variable,
        )
    }

    /// Distinct values a variable takes where a scan reads it: as subject or object, those of
    /// the predicate when it is a constant; as predicate, the predicates; as graph, the named
    /// graphs. `None` when the scan reads it only inside a quoted triple
    fn position_domain(
        &self,
        subject: &Term,
        predicate: Option<&Term>,
        predicate_id: Option<u32>,
        object: &Term,
        graph: &GraphTerm,
        variable: &str,
    ) -> Option<u64> {
        if Self::term_is_variable(subject, variable) {
            return Some(match predicate_id {
                Some(predicate) => self.stats.get_predicate_distinct_subjects(predicate),
                None => self.stats.distinct_subjects,
            });
        }
        if Self::term_is_variable(object, variable) {
            return Some(match predicate_id {
                Some(predicate) => self.stats.get_predicate_distinct_objects(predicate),
                None => self.stats.distinct_objects,
            });
        }
        if predicate.is_some_and(|predicate| Self::term_is_variable(predicate, variable)) {
            return Some(self.stats.distinct_predicates());
        }
        if let GraphTerm::Variable(graph) = graph {
            if normalize_variable(graph) == variable {
                return Some(self.stats.named_graph_count);
            }
        }
        None
    }

    fn term_is_variable(term: &Term, variable: &str) -> bool {
        matches!(term, Term::Variable(name) if normalize_variable(name) == variable)
    }

    fn pattern_set_variables(patterns: &[QuadPattern]) -> HashSet<String> {
        let mut variables = HashSet::new();
        for pattern in patterns {
            collect_pattern_variables(pattern, &mut variables);
        }
        variables
    }

    /// Estimates the output cardinality of a physical operator
    pub fn estimate_output_cardinality(&self, plan: &PhysicalOperator) -> u64 {
        self.estimate(plan).rows
    }

    /// Cardinality of one arm of a star join
    fn estimate_star_pattern_cardinality(&self, pattern: &TriplePattern) -> u64 {
        self.estimate_quad_cardinality(&QuadPattern {
            subject: pattern.0.clone(),
            predicate: pattern.1.clone(),
            object: pattern.2.clone(),
            graph: GraphTerm::Default,
        })
    }

    /// The pairs a path pattern yields, given the variables already bound
    pub fn estimate_path_cardinality(&self, pattern: &PathPattern, bound: &HashSet<String>) -> u64 {
        let graph = self.graph_term_cardinality(&pattern.graph);
        if graph == 0 {
            return 0;
        }
        let pairs = self.path_pairs(&pattern.path).max(1);
        let is_bound = |term: &Term| match term {
            Term::Constant(_) => true,
            Term::Variable(name) => bound.contains(normalize_variable(name)),
            Term::QuotedTriple(_) => false,
        };
        let predicate = Self::path_predicate(&pattern.path);
        let mut divisor: u64 = 1;
        if is_bound(&pattern.subject) {
            divisor = divisor.saturating_mul(match predicate {
                Some(predicate) => self.stats.get_predicate_distinct_subjects(predicate).max(1),
                None => self.stats.distinct_subjects.max(1),
            });
        }
        if is_bound(&pattern.object) {
            divisor = divisor.saturating_mul(match predicate {
                Some(predicate) => self.stats.get_predicate_distinct_objects(predicate).max(1),
                None => self.stats.distinct_objects.max(1),
            });
        }
        (pairs / divisor).max(1)
    }

    /// The pairs a path links with neither end bound. A closure is taken to reach a few times
    /// what one step does, and a path that may be walked zero times links every node to itself
    fn path_pairs(&self, path: &PathExpr) -> u64 {
        let nodes = self
            .stats
            .distinct_subjects
            .saturating_add(self.stats.distinct_objects);
        match path {
            PathExpr::Link(predicate) => self.stats.get_predicate_cardinality(*predicate),
            PathExpr::Negated(_) => self.stats.total_triples,
            PathExpr::Inverse(inner) => self.path_pairs(inner),
            PathExpr::Sequence(steps) => steps
                .iter()
                .map(|step| self.path_pairs(step))
                .max()
                .unwrap_or(0),
            PathExpr::Alternative(paths) => paths
                .iter()
                .map(|path| self.path_pairs(path))
                .fold(0u64, u64::saturating_add),
            PathExpr::OneOrMore(inner) => self.path_pairs(inner).saturating_mul(4),
            PathExpr::ZeroOrMore(inner) => self
                .path_pairs(inner)
                .saturating_mul(4)
                .saturating_add(nodes),
            PathExpr::ZeroOrOne(inner) => self.path_pairs(inner).saturating_add(nodes),
        }
    }

    /// The one predicate a path repeats, such as `p` of `p+`
    fn path_predicate(path: &PathExpr) -> Option<u32> {
        match path {
            PathExpr::Link(predicate) => Some(*predicate),
            PathExpr::OneOrMore(inner)
            | PathExpr::ZeroOrMore(inner)
            | PathExpr::ZeroOrOne(inner) => Self::path_predicate(inner),
            _ => None,
        }
    }

    /// A path pattern as the scan pattern join estimates read: its ends, and its predicate when
    /// it repeats one, or a variable no other pattern shares
    pub fn path_as_scan(pattern: &PathPattern) -> QuadPattern {
        QuadPattern {
            subject: pattern.subject.clone(),
            predicate: match Self::path_predicate(&pattern.path) {
                Some(predicate) => Term::Constant(predicate),
                None => Term::Variable(format!(" path{:p}", pattern)),
            },
            object: pattern.object.clone(),
            graph: pattern.graph.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shared::terms::{Bindings, Term};
    use std::collections::HashMap;

    fn unbound_scan(graph: GraphTerm) -> PhysicalOperator {
        PhysicalOperator::quad_table_scan(QuadPattern {
            subject: Term::Variable("?s".to_string()),
            predicate: Term::Variable("?p".to_string()),
            object: Term::Variable("?o".to_string()),
            graph,
        })
    }

    const EDGE: u32 = 1;
    const TAG: u32 = 2;

    fn join_stats() -> DatabaseStats {
        let mut stats = DatabaseStats::new();
        stats.total_triples = 10_000;
        stats.distinct_subjects = 5_000;
        stats.distinct_objects = 5_000;
        stats.predicate_cardinalities.insert(EDGE, 8_000);
        stats.predicate_cardinalities.insert(TAG, 20);
        stats.predicate_distinct_subjects.insert(EDGE, 4_000);
        stats.predicate_distinct_objects.insert(EDGE, 4_000);
        stats.predicate_distinct_subjects.insert(TAG, 20);
        stats.predicate_distinct_objects.insert(TAG, 1);
        stats.graph_cardinalities.insert(GraphId::Default, 10_000);
        stats
    }

    fn pattern(subject: Term, predicate: Term, object: Term) -> QuadPattern {
        QuadPattern {
            subject,
            predicate,
            object,
            graph: GraphTerm::Default,
        }
    }

    fn variable(name: &str) -> Term {
        Term::Variable(name.to_string())
    }

    #[test]
    fn distinct_counts_are_gathered_per_predicate() {
        use crate::database::KolibrieDB;
        use shared::dataset_index::{GraphId, Quad};

        let mut database = KolibrieDB::new();
        let predicate = database.dictionary.write().encode("urn:p");
        for subject_name in ["urn:a", "urn:b", "urn:c"] {
            let subject = database.dictionary.write().encode(subject_name);
            let object = database.dictionary.write().encode("urn:shared");
            database.add_quad(Quad {
                subject,
                predicate,
                object,
                graph: GraphId::Default,
            });
        }

        let stats = database.gather_stats();

        assert_eq!(stats.get_predicate_distinct_subjects(predicate), 3);
        assert_eq!(stats.get_predicate_distinct_objects(predicate), 1);
        assert_eq!(stats.distinct_objects, 1);
    }

    #[test]
    fn join_cardinality_divides_by_the_shared_variable_domain() {
        let stats = join_stats();
        let estimator = CostEstimator::new(&stats);
        let left = [pattern(
            variable("?a"),
            Term::Constant(EDGE),
            variable("?b"),
        )];
        let right = [pattern(
            variable("?b"),
            Term::Constant(EDGE),
            variable("?c"),
        )];

        let estimate =
            estimator.estimate_join_cardinality_from_patterns(8_000, 8_000, &left, &right);

        assert_eq!(estimate, 8_000 * 8_000 / 4_000);
    }

    #[test]
    fn join_cardinality_without_a_shared_variable_is_the_cross_product() {
        let stats = join_stats();
        let estimator = CostEstimator::new(&stats);
        let left = [pattern(
            variable("?a"),
            Term::Constant(EDGE),
            variable("?b"),
        )];
        let right = [pattern(variable("?c"), Term::Constant(TAG), variable("?d"))];

        assert_eq!(
            estimator.estimate_join_cardinality_from_patterns(100, 20, &left, &right),
            2_000
        );
    }

    #[test]
    fn bound_positions_make_a_scan_cheaper_than_an_unbound_one() {
        let stats = join_stats();
        let estimator = CostEstimator::new(&stats);
        let step = pattern(variable("?a"), Term::Constant(EDGE), variable("?b"));

        let unbound = estimator.estimate_bound_scan_cardinality(&step, &HashSet::new());
        let bound =
            estimator.estimate_bound_scan_cardinality(&step, &HashSet::from(["a".to_string()]));

        assert_eq!(unbound, 8_000);
        assert_eq!(bound, 2);
    }

    #[test]
    fn cost_model_prefers_bind_join_for_a_selective_left_side() {
        let stats = join_stats();
        let estimator = CostEstimator::new(&stats);
        let selective = PhysicalOperator::quad_index_scan(pattern(
            variable("?x"),
            Term::Constant(TAG),
            Term::Constant(7),
        ));
        let wide = PhysicalOperator::quad_index_scan(pattern(
            variable("?x"),
            Term::Constant(EDGE),
            variable("?y"),
        ));

        let bind = estimator.estimate_cost(&PhysicalOperator::bind_join(
            selective.clone(),
            wide.clone(),
        ));
        let hash = estimator.estimate_cost(&PhysicalOperator::hash_join(
            selective.clone(),
            wide.clone(),
        ));
        let nested = estimator.estimate_cost(&PhysicalOperator::nested_loop_join(selective, wide));

        assert!(
            bind < hash && bind < nested,
            "probing a wide right side once per selective left row should win: bind={} hash={} nested={}",
            bind,
            hash,
            nested
        );
    }

    #[test]
    fn cost_model_prefers_hash_join_when_both_sides_are_wide() {
        let stats = join_stats();
        let estimator = CostEstimator::new(&stats);
        let wide_left = PhysicalOperator::quad_table_scan(pattern(
            variable("?x"),
            Term::Constant(EDGE),
            variable("?y"),
        ));
        let wide_right = PhysicalOperator::quad_table_scan(pattern(
            variable("?y"),
            Term::Constant(EDGE),
            variable("?z"),
        ));

        let bind = estimator.estimate_cost(&PhysicalOperator::bind_join(
            wide_left.clone(),
            wide_right.clone(),
        ));
        let hash = estimator.estimate_cost(&PhysicalOperator::hash_join(
            wide_left.clone(),
            wide_right.clone(),
        ));
        let nested =
            estimator.estimate_cost(&PhysicalOperator::nested_loop_join(wide_left, wide_right));

        assert!(
            hash < nested,
            "a build/probe pass should beat a pairwise scan of both sides: hash={} nested={}",
            hash,
            nested
        );
        assert!(
            bind < hash,
            "an indexed probe should beat a build/probe pass here: bind={} hash={}",
            bind,
            hash
        );
    }

    #[test]
    fn cost_model_prefers_hash_join_for_a_cross_product() {
        let stats = join_stats();
        let estimator = CostEstimator::new(&stats);
        let left = PhysicalOperator::quad_index_scan(pattern(
            variable("?a"),
            Term::Constant(EDGE),
            variable("?b"),
        ));
        let right = PhysicalOperator::quad_index_scan(pattern(
            variable("?c"),
            Term::Constant(EDGE),
            variable("?d"),
        ));

        let bind =
            estimator.estimate_cost(&PhysicalOperator::bind_join(left.clone(), right.clone()));
        let hash = estimator.estimate_cost(&PhysicalOperator::hash_join(left, right));

        assert!(
            hash < bind,
            "a cross product must not re-read the right side per row: hash={} bind={}",
            hash,
            bind
        );
    }

    #[test]
    fn scan_variants_that_execute_identically_cost_the_same() {
        let stats = join_stats();
        let estimator = CostEstimator::new(&stats);
        let scanned = pattern(variable("?x"), Term::Constant(EDGE), variable("?y"));

        assert_eq!(
            estimator.estimate_cost(&PhysicalOperator::quad_table_scan(scanned.clone())),
            estimator.estimate_cost(&PhysicalOperator::quad_index_scan(scanned)),
        );
    }

    #[test]
    fn a_fully_bound_scan_still_costs_something() {
        let stats = join_stats();
        let estimator = CostEstimator::new(&stats);
        let ground = pattern(Term::Constant(1), Term::Constant(EDGE), Term::Constant(2));

        assert!(
            estimator.estimate_cost(&PhysicalOperator::quad_index_scan(ground)) > 0,
            "a ground scan still has to probe the index"
        );
    }

    #[test]
    fn filtering_never_costs_less_than_producing_its_input() {
        let stats = join_stats();
        let estimator = CostEstimator::new(&stats);
        let input = PhysicalOperator::quad_index_scan(pattern(
            variable("?x"),
            Term::Constant(EDGE),
            variable("?y"),
        ));
        let condition = Condition {
            expression: ConditionExpression::Comparison(
                "?y".to_string(),
                "=".to_string(),
                "7".to_string(),
            ),
        };

        let input_cost = estimator.estimate_cost(&input);
        let filtered = estimator.estimate_cost(&PhysicalOperator::filter(input, condition));

        assert!(
            filtered >= input_cost,
            "filtering added work: input={} filtered={}",
            input_cost,
            filtered
        );
    }

    #[test]
    fn buffer_cardinality_reflects_its_content() {
        let stats = join_stats();
        let estimator = CostEstimator::new(&stats);
        let content: Bindings = vec![HashMap::new(), HashMap::new(), HashMap::new()].into();
        let buffer = PhysicalOperator::buffer(content, "test".to_string());

        assert_eq!(estimator.estimate_output_cardinality(&buffer), 3);
    }

    #[test]
    fn an_invisible_named_graph_costs_nothing_to_scan() {
        let mut stats = DatabaseStats::new();
        stats.total_triples = 100;
        stats.graph_cardinalities.insert(GraphId::Default, 100);
        let estimator = CostEstimator::new(&stats);

        let inner = unbound_scan(GraphTerm::Default);
        let scoped = PhysicalOperator::graph(inner, GraphTerm::Named(42));

        assert_eq!(estimator.estimate_output_cardinality(&scoped), 0);
        assert_eq!(estimator.estimate_cost(&scoped), 0);
    }

    #[test]
    fn replacement_dataset_drives_default_and_named_graph_estimates() {
        let mut stats = DatabaseStats::new();
        stats.total_triples = 12;
        stats.named_graph_count = 2;
        stats.graph_cardinalities.insert(GraphId::Default, 5);
        stats.graph_cardinalities.insert(GraphId::Named(10), 7);
        stats.graph_cardinalities.insert(GraphId::Named(20), 0);

        let dataset = DatasetView::new([GraphId::Named(10)], [GraphId::Named(20)]);
        let estimator = CostEstimator::with_dataset(&stats, &dataset);

        assert_eq!(
            estimator.estimate_output_cardinality(&unbound_scan(GraphTerm::Default)),
            7
        );
        assert_eq!(
            estimator.estimate_output_cardinality(&unbound_scan(GraphTerm::Named(10))),
            0,
            "FROM graphs are not implicitly visible as named graphs"
        );
        assert_eq!(
            estimator.estimate_output_cardinality(&PhysicalOperator::graph(
                PhysicalOperator::unit(),
                GraphTerm::Variable("?g".to_string()),
            )),
            1,
            "empty visible named graphs participate in GRAPH ?g {{}}"
        );
        assert_eq!(
            estimator.estimate_output_cardinality(&PhysicalOperator::graph(
                PhysicalOperator::unit(),
                GraphTerm::Named(20),
            )),
            1,
            "an existing empty fixed graph makes GRAPH <g> {{}} a unit solution"
        );
    }

    #[test]
    fn variable_graph_scan_estimate_sums_only_visible_graph_data() {
        let mut stats = DatabaseStats::new();
        stats.total_triples = 12;
        stats.named_graph_count = 2;
        stats.graph_cardinalities.insert(GraphId::Default, 5);
        stats.graph_cardinalities.insert(GraphId::Named(10), 7);
        stats.graph_cardinalities.insert(GraphId::Named(20), 0);

        let dataset = DatasetView::new(std::iter::empty(), [GraphId::Named(10)]);
        let estimator = CostEstimator::with_dataset(&stats, &dataset);
        let scan = unbound_scan(GraphTerm::Variable("?g".to_string()));
        let graph = PhysicalOperator::graph(scan, GraphTerm::Variable("?g".to_string()));

        assert_eq!(estimator.estimate_output_cardinality(&graph), 7);
    }
}
