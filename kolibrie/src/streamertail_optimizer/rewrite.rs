/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Rewrites of a logical plan that never change its answers, run before cost-based planning
//!
//! - A filter `a && b` becomes a filter `a` then a filter `b`, so each part moves on its own
//!   and a simple comparison keeps its fast path.
//! - A filter moves below an operator that does not change what it reads: into every branch of a
//!   `UNION`, onto the left side of a `MINUS`, below `DISTINCT`, `ORDER BY`, an `EXISTS` mark or
//!   a `BIND` whose variable it does not read, and below a projection that keeps what it reads.
//!   It moves onto one side of a join, onto the left side of an `OPTIONAL`, or into a `GRAPH`
//!   only when every variable it reads is bound in every solution of that side, so it reads the
//!   same values there. Within a basic graph pattern, the physical planner places it once the
//!   join order is known.
//! - A `MINUS` whose sides can share no variable removes nothing, so it is its left side
//!   (§18.5).

use super::operators::LogicalOperator;
use super::types::Condition;
use shared::condition::ConditionExpression;
use shared::dataset_index::GraphTerm;
use shared::terms::Term;
use std::collections::HashSet;

/// The plan, rewritten
pub fn rewrite(plan: LogicalOperator) -> LogicalOperator {
    let plan = plan.map_children(rewrite);
    match plan {
        LogicalOperator::Selection {
            predicate,
            condition,
        } => conjuncts(condition)
            .into_iter()
            .fold(*predicate, |plan, part| push(plan, part)),
        LogicalOperator::Minus { left, right }
            if possible_variables(&left).is_disjoint(&possible_variables(&right)) =>
        {
            *left
        }
        other => other,
    }
}

/// The parts of a conjunction, each a condition of its own
fn conjuncts(condition: Condition) -> Vec<Condition> {
    match &condition.expression {
        ConditionExpression::Sparql(expression) => {
            let parts = expression.conjuncts();
            if parts.len() == 1 {
                return vec![condition];
            }
            parts
                .into_iter()
                .map(|part| Condition {
                    expression: ConditionExpression::Sparql(Box::new(part)),
                })
                .collect()
        }
        _ => vec![condition],
    }
}

/// `plan` filtered by `condition`, the filter placed as deep as it keeps its meaning
fn push(plan: LogicalOperator, condition: Condition) -> LogicalOperator {
    let reads: Vec<String> = condition.variables();
    let covered = |plan: &LogicalOperator| {
        let certain = certain_variables(plan);
        reads.iter().all(|name| certain.contains(name))
    };
    let reads_variable = |variable: &str| {
        let variable = bare(variable);
        reads.iter().any(|name| name == variable)
    };
    match plan {
        LogicalOperator::Union { branches } => LogicalOperator::union(
            branches
                .into_iter()
                .map(|branch| push(branch, condition.clone()))
                .collect(),
        ),
        LogicalOperator::Minus { left, right } => {
            LogicalOperator::minus(push(*left, condition), *right)
        }
        LogicalOperator::Distinct { input } => LogicalOperator::distinct(push(*input, condition)),
        LogicalOperator::OrderBy { input, keys } => {
            LogicalOperator::order_by(push(*input, condition), keys)
        }
        LogicalOperator::ExistsMark {
            input,
            pattern,
            variable,
        } if !reads_variable(&variable) => {
            LogicalOperator::exists_mark(push(*input, condition), *pattern, variable)
        }
        LogicalOperator::Extend {
            input,
            variable,
            expression,
        } if !reads_variable(&variable) => {
            LogicalOperator::extend(push(*input, condition), variable, expression)
        }
        LogicalOperator::Projection {
            predicate,
            variables,
        } if reads
            .iter()
            .all(|name| variables.iter().any(|kept| bare(kept) == name)) =>
        {
            LogicalOperator::projection(push(*predicate, condition), variables)
        }
        LogicalOperator::LeftJoin {
            left,
            right,
            condition: join_condition,
        } if covered(&left) => {
            LogicalOperator::left_join(push(*left, condition), *right, join_condition)
        }
        LogicalOperator::Graph { input, graph } if covered(&input) => {
            LogicalOperator::graph(push(*input, condition), graph)
        }
        plan @ LogicalOperator::Join { .. } if is_scan_group(&plan) => {
            LogicalOperator::selection(plan, condition)
        }
        LogicalOperator::Join { left, right } if covered(&left) => {
            LogicalOperator::join(push(*left, condition), *right)
        }
        LogicalOperator::Join { left, right } if covered(&right) => {
            LogicalOperator::join(*left, push(*right, condition))
        }
        other => LogicalOperator::selection(other, condition),
    }
}

/// Whether a plan is a join of scans only: a basic graph pattern, which the star-join and join
/// ordering plan as a whole
fn is_scan_group(plan: &LogicalOperator) -> bool {
    match plan {
        LogicalOperator::Scan { .. } => true,
        LogicalOperator::Join { left, right } => is_scan_group(left) && is_scan_group(right),
        _ => false,
    }
}

fn bare(variable: &str) -> &str {
    variable.trim_start_matches(['?', '$'])
}

fn term_variables(term: &Term, out: &mut HashSet<String>) {
    match term {
        Term::Variable(name) => {
            out.insert(bare(name).to_string());
        }
        Term::QuotedTriple(triple) => {
            term_variables(&triple.0, out);
            term_variables(&triple.1, out);
            term_variables(&triple.2, out);
        }
        Term::Constant(_) => {}
    }
}

fn graph_variable(graph: &GraphTerm, out: &mut HashSet<String>) {
    if let GraphTerm::Variable(name) = graph {
        out.insert(bare(name).to_string());
    }
}

/// The variables every solution of `plan` binds
pub fn certain_variables(plan: &LogicalOperator) -> HashSet<String> {
    let mut variables = HashSet::new();
    match plan {
        LogicalOperator::Scan { pattern } => {
            for term in [&pattern.subject, &pattern.predicate, &pattern.object] {
                term_variables(term, &mut variables);
            }
            graph_variable(&pattern.graph, &mut variables);
        }
        LogicalOperator::Path { pattern } => {
            term_variables(&pattern.subject, &mut variables);
            term_variables(&pattern.object, &mut variables);
            graph_variable(&pattern.graph, &mut variables);
        }
        LogicalOperator::Join { left, right } => {
            variables = certain_variables(left);
            variables.extend(certain_variables(right));
        }
        LogicalOperator::Union { branches } => {
            let mut branches = branches.iter().map(certain_variables);
            if let Some(first) = branches.next() {
                variables = branches.fold(first, |common, next| {
                    common.intersection(&next).cloned().collect()
                });
            }
        }
        LogicalOperator::Graph { input, graph } => {
            variables = certain_variables(input);
            graph_variable(graph, &mut variables);
        }
        LogicalOperator::Projection {
            predicate,
            variables: kept,
        } => {
            let inner = certain_variables(predicate);
            variables = kept
                .iter()
                .map(|name| bare(name).to_string())
                .filter(|name| inner.contains(name))
                .collect();
        }
        LogicalOperator::Values {
            variables: names,
            values,
        } => {
            for (column, name) in names.iter().enumerate() {
                if values.iter().all(|row| row[column].is_some()) {
                    variables.insert(bare(name).to_string());
                }
            }
        }
        LogicalOperator::Selection {
            predicate: input, ..
        }
        | LogicalOperator::LeftJoin { left: input, .. }
        | LogicalOperator::Minus { left: input, .. }
        | LogicalOperator::Distinct { input }
        | LogicalOperator::OrderBy { input, .. }
        | LogicalOperator::Slice { input, .. }
        // A computed value is unbound where its expression is an error
        | LogicalOperator::Extend { input, .. }
        | LogicalOperator::Bind { input, .. }
        | LogicalOperator::MLPredict { input, .. } => variables = certain_variables(input),
        LogicalOperator::ExistsMark {
            input, variable, ..
        } => {
            variables = certain_variables(input);
            variables.insert(bare(variable).to_string());
        }
        LogicalOperator::Unit
        | LogicalOperator::Group { .. }
        | LogicalOperator::Buffer { .. } => {}
    }
    variables
}

/// The variables some solution of `plan` may bind
pub fn possible_variables(plan: &LogicalOperator) -> HashSet<String> {
    let mut variables = HashSet::new();
    match plan {
        LogicalOperator::Scan { .. } | LogicalOperator::Path { .. } => {
            variables = certain_variables(plan);
        }
        LogicalOperator::Projection {
            variables: kept, ..
        } => {
            variables = kept.iter().map(|name| bare(name).to_string()).collect();
        }
        LogicalOperator::Values {
            variables: names, ..
        } => {
            variables = names.iter().map(|name| bare(name).to_string()).collect();
        }
        LogicalOperator::Group {
            keys, aggregates, ..
        } => {
            variables = keys.iter().map(|name| bare(name).to_string()).collect();
            variables.extend(aggregates.iter().map(|a| bare(&a.output).to_string()));
        }
        LogicalOperator::Buffer { content, .. } => {
            for row in content {
                variables.extend(row.keys().map(|name| bare(name).to_string()));
            }
        }
        LogicalOperator::Minus { left, .. } => variables = possible_variables(left),
        LogicalOperator::Graph { input, graph } => {
            variables = possible_variables(input);
            graph_variable(graph, &mut variables);
        }
        LogicalOperator::Extend {
            input, variable, ..
        }
        | LogicalOperator::ExistsMark {
            input, variable, ..
        }
        | LogicalOperator::Bind {
            input,
            output_variable: variable,
            ..
        }
        | LogicalOperator::MLPredict {
            input,
            output_variable: variable,
            ..
        } => {
            variables = possible_variables(input);
            variables.insert(bare(variable).to_string());
        }
        _ => {
            for child in plan.children() {
                variables.extend(possible_variables(child));
            }
        }
    }
    variables
}

#[cfg(test)]
mod tests {
    use super::*;
    use shared::dataset_index::QuadPattern;
    use shared::expr::{Expr, RowExpression};

    fn scan(subject: &str, object: &str) -> LogicalOperator {
        LogicalOperator::quad_scan(QuadPattern {
            subject: Term::Variable(subject.to_string()),
            predicate: Term::Constant(1),
            object: Term::Variable(object.to_string()),
            graph: GraphTerm::Default,
        })
    }

    fn bound(variable: &str) -> Expr {
        Expr::Builtin("BOUND".to_string(), vec![Expr::Var(variable.to_string())])
    }

    fn condition(expr: Expr) -> Condition {
        Condition {
            expression: ConditionExpression::Sparql(Box::new(RowExpression::new(
                expr,
                None,
                String::new(),
            ))),
        }
    }

    #[test]
    fn a_conjunction_splits_and_each_part_finds_its_side() {
        let optional = LogicalOperator::left_join(
            LogicalOperator::union(vec![scan("?a", "?b"), scan("?a", "?c")]),
            scan("?a", "?d"),
            None,
        );
        let plan = LogicalOperator::selection(
            optional,
            condition(Expr::And(Box::new(bound("a")), Box::new(bound("d")))),
        );
        let LogicalOperator::Selection {
            predicate,
            condition,
        } = rewrite(plan)
        else {
            panic!("the filter on the optional variable stays above the OPTIONAL");
        };
        assert_eq!(condition.variables(), vec!["d".to_string()]);
        let LogicalOperator::LeftJoin { left, .. } = *predicate else {
            panic!("an OPTIONAL");
        };
        let LogicalOperator::Union { branches } = *left else {
            panic!("a UNION");
        };
        assert!(
            branches
                .iter()
                .all(|branch| matches!(branch, LogicalOperator::Selection { .. })),
            "the filter on ?a reaches every branch"
        );
    }

    #[test]
    fn a_filter_on_a_maybe_bound_variable_stays_put() {
        let plan = LogicalOperator::selection(
            LogicalOperator::join(
                LogicalOperator::left_join(scan("?a", "?b"), scan("?a", "?c"), None),
                LogicalOperator::values(vec!["x".to_string()], vec![vec![Some(1)]]),
            ),
            condition(Expr::Not(Box::new(bound("c")))),
        );
        assert!(matches!(
            rewrite(plan),
            LogicalOperator::Selection { .. }
        ));
    }

    #[test]
    fn a_minus_sharing_no_variable_is_its_left_side() {
        let plan = LogicalOperator::minus(scan("?a", "?b"), scan("?c", "?d"));
        assert!(matches!(rewrite(plan), LogicalOperator::Scan { .. }));
        let plan = LogicalOperator::minus(scan("?a", "?b"), scan("?b", "?d"));
        assert!(matches!(rewrite(plan), LogicalOperator::Minus { .. }));
    }
}
