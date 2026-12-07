/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Translating a parsed graph pattern into a logical plan (SPARQL 1.1 §18.2)
//!
//! - A group joins its parts in order. A `BIND` extends what precedes it in the group, ending the
//!   basic graph pattern before it, and the group's `FILTER`s apply to the whole group, wherever
//!   they are written (§18.2.2.5).
//! - A blank node in a pattern is a variable no solution shows (§18.2.1, §4.1.4): `_:b`, `[ ]`
//!   and a `[ … ]` property list each become one, and a collection `( … )` becomes the
//!   `rdf:first` and `rdf:rest` triples of its cells.
//! - Relative IRIs and prefix namespaces resolve against the query's `BASE`, and `NOW()` returns
//!   one instant throughout the query.

use super::expression::{aggregate_variable, compile, filter_tree, lexical_node, Prologue};
use crate::database::KolibrieDB;
use crate::streamertail_optimizer::operators::LogicalOperator;
use crate::streamertail_optimizer::types::{
    Condition, GroupAggregate, OrderKey, PathExpr, PathPattern,
};
use crate::streamertail_optimizer::utils::{
    append_join, compile_graph_term, compile_term, convert_filter_to_condition, query_instant,
};
use shared::condition::ConditionExpression;
use shared::dataset_index::{GraphTerm, QuadPattern};
use shared::expr::iri::resolve_iri;
use shared::expr::{Expr, Node, RowExpression};
use shared::query::{
    Aggregate, Expression, FilterExpression, GroupGraphPattern, LexicalTriplePattern, PropertyPath,
    SelectQuery, SortDirection, SubQuery, Value, ValuesClause,
};
use shared::terms::{Term, TriplePattern};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

const RDF_FIRST: &str = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#first>";
const RDF_REST: &str = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#rest>";
const RDF_NIL: &str = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#nil>";

/// A triple with its blank nodes made variables, borrowing the query's text where it can
type ExpandedTriple<'a> = (Cow<'a, str>, Cow<'a, str>, Cow<'a, str>);
const RDF_TYPE: &str = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>";

/// Why `SERVICE` without `SILENT` is refused
pub(crate) const SERVICE_REFUSED: &str =
    "SERVICE needs network access, which Kolibrie does not perform; SERVICE SILENT gives one empty solution";

/// Translates the graph patterns of one query, with its prologue and its instant
pub struct Translator<'q, 'd> {
    prefixes: Cow<'q, HashMap<String, String>>,
    base: Option<&'q str>,
    /// The query's instant, which `NOW()` gives; taken when an expression first needs it
    now: std::cell::OnceCell<String>,
    database: &'d mut KolibrieDB,
    /// `EXISTS` marks made so far, which name their columns
    marks: usize,
    /// Hidden variables made so far for the steps of path sequences
    steps: usize,
}

impl std::fmt::Debug for Translator<'_, '_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Translator")
            .field("prefixes", &self.prefixes)
            .field("base", &self.base)
            .field("now", &self.now)
            .finish_non_exhaustive()
    }
}

impl<'q, 'd> Translator<'q, 'd> {
    /// A translator for a query with these prefixes and base IRI; a prefix whose namespace is a
    /// relative IRI resolves against the base
    pub fn new(
        prefixes: &'q HashMap<String, String>,
        base: Option<&'q str>,
        database: &'d mut KolibrieDB,
    ) -> Self {
        let prefixes = match base {
            Some(base) => Cow::Owned(
                prefixes
                    .iter()
                    .map(|(prefix, namespace)| (prefix.clone(), resolve_iri(base, namespace)))
                    .collect(),
            ),
            None => Cow::Borrowed(prefixes),
        };
        Self {
            prefixes,
            base,
            now: std::cell::OnceCell::new(),
            database,
            marks: 0,
            steps: 0,
        }
    }

    /// The query's instant: the same for every expression of the query
    fn now(&self) -> String {
        self.now.get_or_init(query_instant).clone()
    }

    /// The prefixes, with relative namespaces resolved
    pub fn prefixes(&self) -> &HashMap<String, String> {
        &self.prefixes
    }

    /// The plan for `pattern`, its scans in the active graph `graph`
    pub fn pattern(
        &mut self,
        pattern: &GroupGraphPattern<'_>,
        graph: &GraphTerm,
    ) -> Result<LogicalOperator, String> {
        match pattern {
            GroupGraphPattern::Unit => Ok(LogicalOperator::unit()),
            GroupGraphPattern::Bgp(triples) => Ok(self.bgp(triples, graph)),
            GroupGraphPattern::Join(parts) => self.group(parts, graph),
            GroupGraphPattern::Union(branches) => {
                let branches = branches
                    .iter()
                    .map(|branch| self.pattern(branch, graph))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(LogicalOperator::union(branches))
            }
            GroupGraphPattern::Graph { name, pattern } => {
                // Scans carry the graph so the optimizer orders them by that graph's statistics
                let name = self.graph_term(name)?;
                let input = self.pattern(pattern, &name)?;
                Ok(LogicalOperator::graph(input, name))
            }
            GroupGraphPattern::Filter(filter) => {
                self.filter(LogicalOperator::unit(), filter, graph)
            }
            GroupGraphPattern::Bind(bind) => Ok(Self::bind(LogicalOperator::unit(), bind)),
            GroupGraphPattern::BindExpression {
                expression,
                variable,
            } => self.extend(LogicalOperator::unit(), expression, variable, graph),
            GroupGraphPattern::Values(values) => self.values(values),
            GroupGraphPattern::SubQuery(subquery) => self.select(&subquery.query, graph),
            GroupGraphPattern::Optional(optional) => {
                self.left_join(LogicalOperator::unit(), optional, graph)
            }
            GroupGraphPattern::Minus(subtracted) => {
                let right = self.subtracted(subtracted, graph)?;
                Ok(LogicalOperator::minus(LogicalOperator::unit(), right))
            }
            GroupGraphPattern::Path(triple) => self.path_triple(triple, graph),
            // Kolibrie does not access the network, so no endpoint can be reached; SILENT makes
            // that failure the one solution binding nothing (Federated Query §4)
            GroupGraphPattern::Service { silent: true, .. } => Ok(LogicalOperator::unit()),
            GroupGraphPattern::Service { .. } => Err(SERVICE_REFUSED.to_string()),
        }
    }

    /// A group: its parts joined in order, each `BIND` extending what precedes it, and its
    /// filters over the whole
    fn group(
        &mut self,
        parts: &[GroupGraphPattern<'_>],
        graph: &GraphTerm,
    ) -> Result<LogicalOperator, String> {
        let parts: Vec<&GroupGraphPattern<'_>> = parts.iter().collect();
        self.group_of(&parts, graph)
    }

    fn group_of(
        &mut self,
        parts: &[&GroupGraphPattern<'_>],
        graph: &GraphTerm,
    ) -> Result<LogicalOperator, String> {
        let mut plan = LogicalOperator::unit();
        let mut filters = Vec::new();
        for &part in parts {
            plan = match part {
                GroupGraphPattern::Filter(filter) => {
                    filters.push(filter);
                    plan
                }
                GroupGraphPattern::BindExpression {
                    expression,
                    variable,
                } => self.extend(plan, expression, variable, graph)?,
                GroupGraphPattern::Bind(bind) => Self::bind(plan, bind),
                GroupGraphPattern::Optional(optional) => self.left_join(plan, optional, graph)?,
                GroupGraphPattern::Minus(subtracted) => {
                    let right = self.subtracted(subtracted, graph)?;
                    LogicalOperator::minus(plan, right)
                }
                _ => {
                    let next = self.pattern(part, graph)?;
                    append_join(plan, next)
                }
            };
        }
        for filter in filters {
            plan = self.filter(plan, filter, graph)?;
        }
        Ok(plan)
    }

    /// `left OPTIONAL { optional }`: the optional group's own filters become the left join's
    /// condition, over each merged solution, so they may read the left side's variables
    /// (§18.2.2.4)
    fn left_join(
        &mut self,
        left: LogicalOperator,
        optional: &GroupGraphPattern<'_>,
        graph: &GraphTerm,
    ) -> Result<LogicalOperator, String> {
        let parts: Vec<&GroupGraphPattern<'_>> = match optional {
            GroupGraphPattern::Join(parts) => parts.iter().collect(),
            single => vec![single],
        };
        let (filters, rest): (Vec<_>, Vec<_>) = parts
            .into_iter()
            .partition(|part| matches!(part, GroupGraphPattern::Filter(_)));
        let right = self.group_of(&rest, graph)?;
        let mut condition: Option<Expression<'_>> = None;
        for filter in filters {
            let GroupGraphPattern::Filter(filter) = filter else {
                continue;
            };
            let tree = filter_tree(filter).map_err(|error| error.to_string())?;
            condition = Some(match condition {
                Some(previous) => Expression::And(Box::new(previous), Box::new(tree)),
                None => tree,
            });
        }
        let condition = condition
            .map(|tree| self.row_expression(&tree))
            .transpose()?;
        Ok(LogicalOperator::left_join(left, right, condition))
    }

    /// The right side of a `MINUS`. Inside `GRAPH ?g` its scans read the active graph without
    /// binding `?g`: the GRAPH operator binds that variable only after its pattern (§18.4), so
    /// it is not a variable the two sides of the MINUS share
    fn subtracted(
        &mut self,
        subtracted: &GroupGraphPattern<'_>,
        graph: &GraphTerm,
    ) -> Result<LogicalOperator, String> {
        let scope = match graph {
            GraphTerm::Variable(_) => &GraphTerm::Default,
            other => other,
        };
        self.pattern(subtracted, scope)
    }

    /// A basic graph pattern: its triples joined, with blank nodes as hidden variables
    fn bgp(&mut self, triples: &[LexicalTriplePattern<'_>], graph: &GraphTerm) -> LogicalOperator {
        let expanded = expand_blank_nodes(triples);
        self.scans(expanded, graph)
    }

    /// Triples whose blank nodes are already variables, joined
    fn scans(&mut self, triples: Vec<ExpandedTriple<'_>>, graph: &GraphTerm) -> LogicalOperator {
        let mut plan = LogicalOperator::unit();
        for (subject, predicate, object) in triples {
            let triple = self.triple((&subject, &predicate, &object));
            let scan = LogicalOperator::quad_scan(QuadPattern {
                subject: triple.0,
                predicate: triple.1,
                object: triple.2,
                graph: graph.clone(),
            });
            plan = append_join(plan, scan);
        }
        plan
    }

    /// A triple whose predicate is a property path (§18.2.2.4). Its ends may be blank nodes or
    /// collections, as in any triple
    fn path_triple(
        &mut self,
        &(subject, path, object): &LexicalTriplePattern<'_>,
        graph: &GraphTerm,
    ) -> Result<LogicalOperator, String> {
        let tree = crate::parser::parse_property_path(path)?;
        let mut cells = Vec::new();
        let mut collections_done = HashSet::new();
        let subject = node(subject, &mut cells, &mut collections_done);
        let object = node(object, &mut cells, &mut collections_done);
        let plan = self.scans(cells, graph);
        let (subject, object) = (self.term(&subject), self.term(&object));
        let walked = self.walk(subject, &tree, object, graph)?;
        Ok(append_join(plan, walked))
    }

    /// The plan for `subject path object`. A sequence joins its steps through hidden variables, an
    /// alternative is a union and an inverse swaps the ends; what remains (`*`, `+`, `?` and a
    /// negated set) is matched by a path operator
    fn walk(
        &mut self,
        subject: Term,
        path: &PropertyPath<'_>,
        object: Term,
        graph: &GraphTerm,
    ) -> Result<LogicalOperator, String> {
        let walked_by_operator = !matches!(
            path,
            PropertyPath::Predicate(_)
                | PropertyPath::Inverse(_)
                | PropertyPath::Sequence(_)
                | PropertyPath::Alternative(_)
        );
        if walked_by_operator
            && [&subject, &object]
                .iter()
                .any(|end| matches!(end, Term::QuotedTriple(_)))
        {
            return Err(
                "a quoted triple pattern at the end of a property path is not supported"
                    .to_string(),
            );
        }
        Ok(match path {
            PropertyPath::Predicate(predicate) => LogicalOperator::quad_scan(QuadPattern {
                subject,
                predicate: self.predicate(predicate),
                object,
                graph: graph.clone(),
            }),
            PropertyPath::Inverse(inner) => self.walk(object, inner, subject, graph)?,
            PropertyPath::Sequence(steps) => {
                let mut plan = LogicalOperator::unit();
                let mut from = subject;
                for (index, step) in steps.iter().enumerate() {
                    let to = if index + 1 == steps.len() {
                        object.clone()
                    } else {
                        self.steps += 1;
                        Term::Variable(format!("?_:/{}", self.steps))
                    };
                    let next = self.walk(from, step, to.clone(), graph)?;
                    plan = append_join(plan, next);
                    from = to;
                }
                plan
            }
            PropertyPath::Alternative(paths) => {
                let mut branches = Vec::with_capacity(paths.len());
                for path in paths {
                    branches.push(self.walk(subject.clone(), path, object.clone(), graph)?);
                }
                LogicalOperator::union(branches)
            }
            PropertyPath::Negated(set) => {
                let (forward, inverse) = self.negated_sets(set)?;
                let pattern = |subject: Term, path: PathExpr, object: Term| {
                    LogicalOperator::path(PathPattern {
                        subject,
                        path,
                        object,
                        graph: graph.clone(),
                    })
                };
                match (forward, inverse) {
                    (Some(forward), Some(inverse)) => LogicalOperator::union(vec![
                        pattern(subject.clone(), PathExpr::Negated(forward), object.clone()),
                        pattern(object, PathExpr::Negated(inverse), subject),
                    ]),
                    (Some(forward), None) => pattern(subject, PathExpr::Negated(forward), object),
                    (None, Some(inverse)) => pattern(object, PathExpr::Negated(inverse), subject),
                    (None, None) => unreachable!("a negated set has a forward or inverse part"),
                }
            }
            PropertyPath::ZeroOrMore(_)
            | PropertyPath::OneOrMore(_)
            | PropertyPath::ZeroOrOne(_) => LogicalOperator::path(PathPattern {
                subject,
                path: self.path_expr(path)?,
                object,
                graph: graph.clone(),
            }),
        })
    }

    /// A path as the path operator walks it
    fn path_expr(&mut self, path: &PropertyPath<'_>) -> Result<PathExpr, String> {
        let boxed = |this: &mut Self, inner: &PropertyPath<'_>| this.path_expr(inner).map(Box::new);
        Ok(match path {
            PropertyPath::Predicate(predicate) => match self.predicate(predicate) {
                Term::Constant(id) => PathExpr::Link(id),
                _ => return Err(format!("a path step must be an IRI, found {predicate}")),
            },
            PropertyPath::Inverse(inner) => PathExpr::Inverse(boxed(self, inner)?),
            PropertyPath::ZeroOrMore(inner) => PathExpr::ZeroOrMore(boxed(self, inner)?),
            PropertyPath::OneOrMore(inner) => PathExpr::OneOrMore(boxed(self, inner)?),
            PropertyPath::ZeroOrOne(inner) => PathExpr::ZeroOrOne(boxed(self, inner)?),
            PropertyPath::Sequence(steps) => PathExpr::Sequence(
                steps
                    .iter()
                    .map(|step| self.path_expr(step))
                    .collect::<Result<_, _>>()?,
            ),
            PropertyPath::Alternative(paths) => PathExpr::Alternative(
                paths
                    .iter()
                    .map(|path| self.path_expr(path))
                    .collect::<Result<_, _>>()?,
            ),
            PropertyPath::Negated(set) => match self.negated_sets(set)? {
                (Some(forward), Some(inverse)) => PathExpr::Alternative(vec![
                    PathExpr::Negated(forward),
                    PathExpr::Inverse(Box::new(PathExpr::Negated(inverse))),
                ]),
                (Some(forward), None) => PathExpr::Negated(forward),
                (None, Some(inverse)) => PathExpr::Inverse(Box::new(PathExpr::Negated(inverse))),
                (None, None) => unreachable!("a negated set has a forward or inverse part"),
            },
        })
    }

    /// The forward and inverse parts of a negated set, as predicate ids: `!(a|^b)` matches a
    /// triple whose predicate is not `a`, or a reversed one whose predicate is not `b`. `!()`
    /// excludes nothing, so it is all forward
    fn negated_sets(
        &mut self,
        set: &[(&str, bool)],
    ) -> Result<(Option<Vec<u32>>, Option<Vec<u32>>), String> {
        let mut forward = Vec::new();
        let mut inverse = Vec::new();
        for &(predicate, reversed) in set {
            let Term::Constant(id) = self.predicate(predicate) else {
                return Err(format!("a negated set holds IRIs, found {predicate}"));
            };
            if reversed {
                inverse.push(id);
            } else {
                forward.push(id);
            }
        }
        let has_forward = !forward.is_empty() || inverse.is_empty();
        Ok((
            has_forward.then_some(forward),
            (!inverse.is_empty()).then_some(inverse),
        ))
    }

    /// A predicate, reading `a` as `rdf:type`
    fn predicate(&mut self, predicate: &str) -> Term {
        if predicate.trim() == "a" {
            self.term(RDF_TYPE)
        } else {
            self.term(predicate)
        }
    }

    /// A sub-select, evaluated on its own and joined on what it projects
    pub fn subquery(
        &mut self,
        subquery: &SubQuery<'_>,
        graph: &GraphTerm,
    ) -> Result<LogicalOperator, String> {
        self.select(&subquery.query, graph)
    }

    /// A whole `SELECT`, its solution modifiers included, in the order of §18.2.4 and §18.2.5:
    /// grouping and aggregates, `HAVING`, a trailing `VALUES`, the `SELECT` expressions,
    /// `ORDER BY`, the projection, `DISTINCT`, then `OFFSET` and `LIMIT`
    pub fn select(
        &mut self,
        query: &SelectQuery<'_>,
        graph: &GraphTerm,
    ) -> Result<LogicalOperator, String> {
        let mut plan = self.pattern(&query.pattern, graph)?;

        // Every aggregate of the projection, HAVING and ORDER BY, numbered across all three
        // A projection's aggregate shorthand, such as `SUM_DISTINCT` over `?x`, as source text
        let shorthands: Vec<Option<String>> = query
            .variables
            .iter()
            .map(|&(kind, variable, _)| {
                (!matches!(kind, "*" | "VAR" | "EXPR")).then(|| aggregate_text(kind, variable))
            })
            .collect();
        let mut aggregates: Vec<Aggregate<'_>> = Vec::new();
        let mut star = false;
        let mut projected: Vec<(String, Option<Expr>)> = Vec::new();
        for (&(kind, variable, alias), shorthand) in query.variables.iter().zip(&shorthands) {
            match kind {
                "*" => star = true,
                "VAR" => projected.push((bare(variable).to_string(), None)),
                _ => {
                    let source = shorthand.as_deref().unwrap_or(variable);
                    let tree = crate::parser::parse_expression(source)?;
                    let expr = self.compile_grouped(&tree, &mut aggregates)?;
                    let name = bare(alias.unwrap_or(variable)).to_string();
                    projected.push((name, Some(expr)));
                }
            }
        }
        let mut having = Vec::with_capacity(query.having.len());
        for filter in &query.having {
            let tree = filter_tree(filter).map_err(|error| error.to_string())?;
            having.push(self.compile_grouped(&tree, &mut aggregates)?);
        }
        let mut order = Vec::with_capacity(query.order_conditions.len());
        for condition in &query.order_conditions {
            let tree = crate::parser::parse_expression(condition.variable)?;
            let expr = self.compile_grouped(&tree, &mut aggregates)?;
            order.push(OrderKey {
                expression: self.prepare(expr),
                descending: matches!(condition.direction, SortDirection::Desc),
            });
        }

        if !query.group_vars.is_empty() || !aggregates.is_empty() {
            plan = self.grouping(plan, query, &aggregates)?;
        }
        for expr in having {
            plan = LogicalOperator::selection(
                plan,
                Condition {
                    expression: ConditionExpression::Sparql(Box::new(self.prepare(expr))),
                },
            );
        }
        if let Some(values) = &query.values {
            let table = self.values(values)?;
            plan = append_join(plan, table);
        }
        for (name, expr) in &projected {
            if let Some(expr) = expr {
                plan = LogicalOperator::extend(plan, name.clone(), self.prepare(expr.clone()));
            }
        }
        if !order.is_empty() {
            plan = LogicalOperator::order_by(plan, order);
        }
        let columns = if star {
            projected_variables(query)
        } else {
            projected.into_iter().map(|(name, _)| name).collect()
        };
        plan = LogicalOperator::projection(plan, columns);
        // REDUCED permits removing duplicates without requiring it (§18.5); keeping them all is
        // the cheapest reading
        if query.distinct {
            plan = LogicalOperator::distinct(plan);
        }
        if query.offset.is_some() || query.limit.is_some() {
            plan = LogicalOperator::slice(plan, query.offset.unwrap_or(0), query.limit);
        }
        Ok(plan)
    }

    /// `GROUP BY` with the query's aggregates. A key expression, and an aggregate argument other
    /// than a variable, is computed into a column first, so the grouping reads only columns
    fn grouping(
        &mut self,
        mut plan: LogicalOperator,
        query: &SelectQuery<'_>,
        aggregates: &[Aggregate<'_>],
    ) -> Result<LogicalOperator, String> {
        let mut keys = Vec::with_capacity(query.group_vars.len());
        for (index, key) in query.group_vars.iter().enumerate() {
            let alias = query.group_aliases.get(index).copied().flatten();
            if crate::parser::sparql_is_variable(key) {
                keys.push(bare(key).to_string());
                continue;
            }
            let tree = crate::parser::parse_expression(group_key_expression(key, alias))?;
            let expression = self.row_expression(&tree)?;
            let name = alias.map_or_else(|| format!(" group{index}"), |a| bare(a).to_string());
            plan = LogicalOperator::extend(plan, name.clone(), expression);
            keys.push(name);
        }
        let mut specs = Vec::with_capacity(aggregates.len());
        for (index, aggregate) in aggregates.iter().enumerate() {
            let argument = match &aggregate.argument {
                None => None,
                Some(Expression::Var(variable)) => Some(bare(variable).to_string()),
                Some(tree) => {
                    let name = format!(" arg{index}");
                    let expression = self.row_expression(tree)?;
                    plan = LogicalOperator::extend(plan, name.clone(), expression);
                    Some(name)
                }
            };
            let separator = match aggregate.separator {
                Some(literal) => match lexical_node(literal, self.prologue()) {
                    Ok(Node::Literal { lexical, .. }) => Some(lexical),
                    _ => return Err(format!("SEPARATOR must be a string, found {literal}")),
                },
                None => None,
            };
            specs.push(GroupAggregate {
                function: aggregate.function,
                distinct: aggregate.distinct,
                argument,
                separator,
                output: aggregate_variable(index),
            });
        }
        Ok(LogicalOperator::group(plan, keys, specs))
    }

    /// An expression that may hold aggregates, which join `aggregates` and are replaced by the
    /// variables the grouping binds
    fn compile_grouped<'t>(
        &self,
        tree: &Expression<'t>,
        aggregates: &mut Vec<Aggregate<'t>>,
    ) -> Result<Expr, String> {
        let compiled =
            compile(tree, self.prologue(), aggregates.len()).map_err(|e| e.to_string())?;
        if !compiled.patterns.is_empty() {
            return Err("EXISTS is parsed but not yet executed".to_string());
        }
        aggregates.extend(compiled.aggregates);
        Ok(compiled.expr)
    }

    /// An evaluator expression ready for rows, with the query's base and instant
    fn prepare(&self, expr: Expr) -> RowExpression {
        RowExpression::new(expr, self.base.map(str::to_string), self.now())
    }

    fn prologue(&self) -> Prologue<'_> {
        Prologue {
            prefixes: &self.prefixes,
            base: self.base,
        }
    }

    /// A term, with relative IRIs resolved against the base
    pub fn term(&mut self, text: &str) -> Term {
        let text = text.trim();
        let resolved = match (self.base, text.strip_prefix('<')) {
            (Some(base), Some(inner)) if !text.starts_with("<<") && text.ends_with('>') => {
                Cow::Owned(format!(
                    "<{}>",
                    resolve_iri(base, &inner[..inner.len() - 1])
                ))
            }
            _ => Cow::Borrowed(text),
        };
        compile_term(&resolved, &self.prefixes, self.database)
    }

    /// A triple pattern, reading `a` as `rdf:type`
    pub fn triple(&mut self, (subject, predicate, object): (&str, &str, &str)) -> TriplePattern {
        let predicate = self.predicate(predicate);
        (self.term(subject), predicate, self.term(object))
    }

    /// A `GRAPH` name: an IRI or a variable
    pub fn graph_term(&mut self, text: &str) -> Result<GraphTerm, String> {
        match self.term(text) {
            Term::Variable(variable) => Ok(GraphTerm::Variable(variable)),
            Term::Constant(graph) => Ok(GraphTerm::Named(graph)),
            Term::QuotedTriple(_) => {
                // Fall back to the store's own reading, which reports the error
                compile_graph_term(text, &self.prefixes, self.database)
            }
        }
    }

    /// `input` filtered with SPARQL's semantics, each `EXISTS` in the filter marked first; the
    /// earlier textual reading where the expression does not compile
    fn filter(
        &mut self,
        input: LogicalOperator,
        filter: &FilterExpression<'_>,
        graph: &GraphTerm,
    ) -> Result<LogicalOperator, String> {
        let compiled = filter_tree(filter)
            .map_err(|error| error.to_string())
            .and_then(|tree| compile(&tree, self.prologue(), 0).map_err(|e| e.to_string()));
        let compiled = match compiled {
            Ok(compiled) if compiled.aggregates.is_empty() => compiled,
            Ok(_) => {
                return Err(
                    "an aggregate is allowed only in a projection, HAVING or ORDER BY".to_string(),
                )
            }
            Err(_) => {
                let condition = convert_filter_to_condition(filter, &self.prefixes, self.database);
                return Ok(LogicalOperator::selection(input, condition));
            }
        };
        let (plan, expr) = self.mark_exists(input, compiled.expr, &compiled.patterns, graph)?;
        Ok(LogicalOperator::selection(
            plan,
            Condition {
                expression: ConditionExpression::Sparql(Box::new(self.prepare(expr))),
            },
        ))
    }

    /// Marks `input` with each `EXISTS` pattern of `expr`, and reads the marks in its place:
    /// `EXISTS { … }` becomes the mark's column, and `NOT EXISTS { … }` its negation
    fn mark_exists(
        &mut self,
        mut input: LogicalOperator,
        expr: Expr,
        patterns: &[GroupGraphPattern<'_>],
        graph: &GraphTerm,
    ) -> Result<(LogicalOperator, Expr), String> {
        let mut columns = Vec::with_capacity(patterns.len());
        for pattern in patterns {
            let plan = self.pattern(pattern, graph)?;
            let column = format!(" exists{}", self.marks);
            self.marks += 1;
            input = LogicalOperator::exists_mark(input, plan, column.clone());
            columns.push(column);
        }
        let expr = expr.rewrite(&mut |expr| match expr {
            Expr::Exists { pattern, negated } => {
                let mark = Expr::Var(columns[pattern].clone());
                if negated {
                    Expr::Not(Box::new(mark))
                } else {
                    mark
                }
            }
            other => other,
        });
        Ok((input, expr))
    }

    /// An expression for row evaluation: no `EXISTS` and no aggregate, which the engine does not
    /// yet evaluate inside expressions
    fn row_expression(&self, tree: &Expression<'_>) -> Result<RowExpression, String> {
        let prologue = Prologue {
            prefixes: &self.prefixes,
            base: self.base,
        };
        let compiled = compile(tree, prologue, 0).map_err(|e| e.to_string())?;
        if !compiled.patterns.is_empty() {
            return Err("EXISTS is parsed but not yet executed".to_string());
        }
        if !compiled.aggregates.is_empty() {
            return Err(
                "an aggregate is allowed only in a projection, HAVING or ORDER BY".to_string(),
            );
        }
        Ok(RowExpression::new(
            compiled.expr,
            self.base.map(str::to_string),
            self.now(),
        ))
    }

    /// `BIND (expression AS ?variable)` over `input`, each `EXISTS` in it marked first
    fn extend(
        &mut self,
        input: LogicalOperator,
        expression: &str,
        variable: &str,
        graph: &GraphTerm,
    ) -> Result<LogicalOperator, String> {
        let tree = crate::parser::parse_expression(expression)?;
        let compiled = compile(&tree, self.prologue(), 0).map_err(|e| e.to_string())?;
        if !compiled.aggregates.is_empty() {
            return Err(
                "an aggregate is allowed only in a projection, HAVING or ORDER BY".to_string(),
            );
        }
        let (plan, expr) = self.mark_exists(input, compiled.expr, &compiled.patterns, graph)?;
        let name = variable.trim_start_matches(['?', '$']).to_string();
        Ok(LogicalOperator::extend(plan, name, self.prepare(expr)))
    }

    /// A `BIND` of a registered function or an RDF-star built-in
    fn bind(
        input: LogicalOperator,
        (function, arguments, output): &(&str, Vec<&str>, &str),
    ) -> LogicalOperator {
        LogicalOperator::bind(
            input,
            (*function).to_string(),
            arguments
                .iter()
                .map(|argument| (*argument).to_string())
                .collect(),
            (*output).to_string(),
        )
    }

    /// An inline `VALUES` table
    pub fn values(&mut self, values: &ValuesClause<'_>) -> Result<LogicalOperator, String> {
        let variables = values.variables.iter().map(|v| (*v).to_string()).collect();
        let mut rows = Vec::with_capacity(values.values.len());
        for row in &values.values {
            let mut compiled = Vec::with_capacity(row.len());
            for value in row {
                compiled.push(match value {
                    Value::Undef => None,
                    Value::Term(term) => match self.term(term) {
                        Term::Constant(id) => Some(id),
                        Term::Variable(_) | Term::QuotedTriple(_) => {
                            return Err(format!("VALUES term must be a constant RDF term: {term}"));
                        }
                    },
                });
            }
            rows.push(compiled);
        }
        Ok(LogicalOperator::values(variables, rows))
    }
}

fn bare(variable: &str) -> &str {
    variable.trim().trim_start_matches(['?', '$'])
}

/// The expression of a `GROUP BY` key written `(expression AS ?v)` or `(expression)`; a key
/// written bare, such as a function call, is its own expression
pub(crate) fn group_key_expression<'k>(key: &'k str, alias: Option<&str>) -> &'k str {
    let key = key.trim();
    let Some(inner) = key.strip_prefix('(').and_then(|k| k.strip_suffix(')')) else {
        return key;
    };
    let inner = inner.trim();
    if let Some(alias) = alias {
        if let Some(before_alias) = inner.strip_suffix(alias).map(str::trim_end) {
            let length = before_alias.len();
            if length >= 2 && before_alias[length - 2..].eq_ignore_ascii_case("AS") {
                return before_alias[..length - 2].trim_end();
            }
        }
    }
    inner
}

/// The source text of a projection's aggregate shorthand, such as `SUM_DISTINCT` over `?x`
fn aggregate_text(kind: &str, argument: &str) -> String {
    let (function, distinct) = match kind.strip_suffix("_DISTINCT") {
        Some(function) => (function, "DISTINCT "),
        None => (kind, ""),
    };
    format!("{function}({distinct}{argument})")
}

/// The variables a `SELECT` returns, in order and without `?`: those it names, or for
/// `SELECT *` every variable in scope in its pattern and trailing `VALUES` (§18.2.1)
pub(crate) fn projected_variables(query: &SelectQuery<'_>) -> Vec<String> {
    let mut columns = Vec::new();
    if query.variables.iter().any(|(kind, _, _)| *kind == "*") {
        in_scope(&query.pattern, &mut columns);
        if let Some(values) = &query.values {
            for variable in &values.variables {
                push_name(&mut columns, variable);
            }
        }
        return columns;
    }
    for &(kind, variable, alias) in &query.variables {
        push_name(
            &mut columns,
            if kind == "VAR" {
                variable
            } else {
                alias.unwrap_or(variable)
            },
        );
    }
    columns
}

fn push_name(columns: &mut Vec<String>, variable: &str) {
    let name = bare(variable);
    if !columns.iter().any(|existing| existing == name) {
        columns.push(name.to_string());
    }
}

/// The variables in scope in a pattern (§18.2.1), in the order they appear
fn in_scope(pattern: &GroupGraphPattern<'_>, columns: &mut Vec<String>) {
    let term = |text: &str, columns: &mut Vec<String>| term_variables(text, columns);
    match pattern {
        GroupGraphPattern::Unit | GroupGraphPattern::Filter(_) | GroupGraphPattern::Minus(_) => {}
        GroupGraphPattern::Bgp(triples) => {
            for (subject, predicate, object) in triples {
                term(subject, columns);
                term(predicate, columns);
                term(object, columns);
            }
        }
        GroupGraphPattern::Join(parts) | GroupGraphPattern::Union(parts) => {
            for part in parts {
                in_scope(part, columns);
            }
        }
        GroupGraphPattern::Graph { name, pattern }
        | GroupGraphPattern::Service { name, pattern, .. } => {
            term(name, columns);
            in_scope(pattern, columns);
        }
        GroupGraphPattern::Optional(pattern) => in_scope(pattern, columns),
        GroupGraphPattern::Path((subject, _, object)) => {
            term(subject, columns);
            term(object, columns);
        }
        GroupGraphPattern::BindExpression { variable, .. } => push_name(columns, variable),
        GroupGraphPattern::Bind((_, _, output)) => push_name(columns, output),
        GroupGraphPattern::Values(values) => {
            for variable in &values.variables {
                push_name(columns, variable);
            }
        }
        GroupGraphPattern::SubQuery(subquery) => {
            for name in projected_variables(&subquery.query) {
                push_name(columns, &name);
            }
        }
    }
}

/// The variables a term holds: itself, or those of a quoted triple
fn term_variables(text: &str, columns: &mut Vec<String>) {
    let text = text.trim();
    if text.starts_with(['?', '$']) {
        push_name(columns, text);
    } else if let Some(inner) = text.strip_prefix("<<").and_then(|t| t.strip_suffix(">>")) {
        let (subject, predicate, object) = KolibrieDB::split_quoted_triple_content(inner.trim());
        term_variables(&subject, columns);
        term_variables(&predicate, columns);
        term_variables(&object, columns);
    }
}

/// The variable a blank node of a pattern stands for: `_:b` keeps its label, and `[ … ]`, `[]`
/// and `( … )` are named by where they were written, so two alike in text stay two. No SPARQL
/// variable name holds `:`, so these never clash with the query's own, and `SELECT *` never
/// shows them.
fn blank_variable(node: &str) -> Option<String> {
    if let Some(label) = node.strip_prefix("_:") {
        return Some(format!("?_:{label}"));
    }
    if node.starts_with('[') {
        return Some(format!("?_:[{:x}]", node.as_ptr() as usize));
    }
    None
}

/// Whether a node is a collection with members; `()` is `rdf:nil`
fn is_collection(node: &str) -> bool {
    node.starts_with('(') && node[1..].trim_start() != ")"
}

/// The triple patterns written anywhere in `pattern`, sub-selects and `OPTIONAL`s included
pub(crate) fn collect_triple_patterns<'a>(
    pattern: &'a GroupGraphPattern<'a>,
    output: &mut Vec<(&'a str, &'a str, &'a str)>,
) {
    match pattern {
        GroupGraphPattern::Bgp(patterns) => output.extend(patterns.iter().copied()),
        GroupGraphPattern::Join(patterns) | GroupGraphPattern::Union(patterns) => {
            for pattern in patterns {
                collect_triple_patterns(pattern, output);
            }
        }
        GroupGraphPattern::Graph { pattern, .. }
        | GroupGraphPattern::Optional(pattern)
        | GroupGraphPattern::Minus(pattern)
        | GroupGraphPattern::Service { pattern, .. } => collect_triple_patterns(pattern, output),
        GroupGraphPattern::SubQuery(subquery) => {
            collect_triple_patterns(&subquery.query.pattern, output)
        }
        GroupGraphPattern::Unit
        | GroupGraphPattern::Filter(_)
        | GroupGraphPattern::Bind(_)
        | GroupGraphPattern::BindExpression { .. }
        | GroupGraphPattern::Path(_)
        | GroupGraphPattern::Values(_) => {}
    }
}

/// The triples of a basic graph pattern with each blank node a variable and each collection
/// its cells
pub(crate) fn expand_blank_nodes<'a>(
    triples: &[LexicalTriplePattern<'a>],
) -> Vec<ExpandedTriple<'a>> {
    let mut expanded = Vec::with_capacity(triples.len());
    let mut collections_done: HashSet<usize> = HashSet::new();
    for &(subject, predicate, object) in triples {
        let subject = node(subject, &mut expanded, &mut collections_done);
        let object = node(object, &mut expanded, &mut collections_done);
        expanded.push((subject, Cow::Borrowed(predicate), object));
    }
    expanded
}

/// The term a node stands for, adding the triples of a collection's cells the first time the
/// collection is met
fn node<'a>(
    text: &'a str,
    out: &mut Vec<ExpandedTriple<'a>>,
    collections_done: &mut HashSet<usize>,
) -> Cow<'a, str> {
    let text = text.trim();
    if let Some(variable) = blank_variable(text) {
        return Cow::Owned(variable);
    }
    if text.starts_with('(') {
        if !is_collection(text) {
            return Cow::Borrowed(RDF_NIL);
        }
        let key = text.as_ptr() as usize;
        let cell = |index: usize| Cow::Owned(format!("?_:({key:x}.{index})"));
        if collections_done.insert(key) {
            let members = crate::parser::collection_members(text);
            for (index, member) in members.iter().enumerate() {
                let first = node(member, out, collections_done);
                let rest = if index + 1 < members.len() {
                    cell(index + 1)
                } else {
                    Cow::Borrowed(RDF_NIL)
                };
                out.push((cell(index), Cow::Borrowed(RDF_FIRST), first));
                out.push((cell(index), Cow::Borrowed(RDF_REST), rest));
            }
        }
        return cell(0);
    }
    Cow::Borrowed(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blank_nodes_become_hidden_variables() {
        let text = "[ <urn:q> 1 ] [ <urn:q> 1 ]";
        let (first, second) = (&text[..13], &text[14..]);
        assert_eq!(first, second, "alike in text");
        let triples = vec![
            (first, "<urn:q>", "1"),
            (second, "<urn:q>", "1"),
            ("_:b", "<urn:p>", first),
        ];
        let expanded = expand_blank_nodes(&triples);
        assert_ne!(expanded[0].0, expanded[1].0, "two nodes written apart");
        assert_eq!(expanded[2].0, "?_:b");
        assert_eq!(expanded[2].2, expanded[0].0);
    }

    #[test]
    fn a_collection_is_its_cells() {
        let triples = vec![("?s", "<urn:p>", "( 1 ?x )"), ("?t", "<urn:p>", "()")];
        let expanded = expand_blank_nodes(&triples);
        let head = &expanded[4].2;
        assert_eq!(expanded.len(), 6, "{expanded:?}");
        assert_eq!(
            expanded[0],
            (head.clone(), Cow::Borrowed(RDF_FIRST), Cow::Borrowed("1"))
        );
        assert_eq!(expanded[2].2, "?x");
        assert_eq!(expanded[3].2, RDF_NIL);
        assert_eq!(
            expanded[1].2, expanded[2].0,
            "the first cell's rest is the second"
        );
        assert_eq!(expanded[5].2, RDF_NIL, "() is rdf:nil");
    }
}
