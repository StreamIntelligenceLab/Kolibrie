/*
 * Copyright Â© 2024 Volodymyr Kadzhaia
 * Copyright Â© 2024 Pieter Bonte
 * KU Leuven â€” Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Filter conditions, aggregates and sort keys, shared by both plan representations

use shared::dataset_index::GraphTerm;
use shared::expr::RowExpression;
use shared::query::{AggregateFunction, FilterExpression};
use shared::terms::Term;
use std::collections::HashMap;

pub use shared::condition::{Condition, ConditionArithmetic, ConditionExpression};

/// Converts a parsed filter into the owned execution form
pub fn condition_from_filter(filter: &FilterExpression<'_>) -> Condition {
    condition_from_filter_with_resolver(filter, |value| value.to_string())
}

/// As [`condition_from_filter`], expanding each constant through `resolve_constant` first
pub fn condition_from_filter_with_resolver<F>(
    filter: &FilterExpression<'_>,
    resolve_constant: F,
) -> Condition
where
    F: Fn(&str) -> String,
{
    Condition::from_filter_with(
        filter,
        &resolve_constant,
        &crate::parser::parse_arithmetic_operand,
    )
}

/// ID-based result type for performance optimization
#[derive(Debug, Clone)]
pub struct IdResult {
    /// Variable name to encoded term id
    pub bindings: HashMap<String, u32>,
}

/// One aggregate a grouping computes for each group
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupAggregate {
    /// The set function
    pub function: AggregateFunction,
    /// Whether duplicate values are removed first
    pub distinct: bool,
    /// The column holding the argument's value for each solution; `None` for `COUNT(*)`
    pub argument: Option<String>,
    /// `GROUP_CONCAT`'s separator; `None` for a single space
    pub separator: Option<String>,
    /// The column the aggregate's value binds
    pub output: String,
}

/// One `ORDER BY` key
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderKey {
    /// The expression solutions are ordered by
    pub expression: RowExpression,
    /// Whether the order is descending
    pub descending: bool,
}

/// A property path over store ids, as the path operator walks it
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PathExpr {
    /// One triple with this predicate
    Link(u32),
    /// The path walked from its end to its start
    Inverse(Box<PathExpr>),
    /// Each path walked from where the one before ended
    Sequence(Vec<PathExpr>),
    /// Any one of the paths
    Alternative(Vec<PathExpr>),
    /// The path walked zero or more times
    ZeroOrMore(Box<PathExpr>),
    /// The path walked one or more times
    OneOrMore(Box<PathExpr>),
    /// The path walked at most once
    ZeroOrOne(Box<PathExpr>),
    /// One triple whose predicate is none of these
    Negated(Vec<u32>),
}

impl PathExpr {
    /// Whether the path can be walked zero times, so it links every node to itself
    pub fn matches_zero_length(&self) -> bool {
        match self {
            Self::ZeroOrMore(_) | Self::ZeroOrOne(_) => true,
            Self::Link(_) | Self::Negated(_) => false,
            Self::OneOrMore(inner) | Self::Inverse(inner) => inner.matches_zero_length(),
            Self::Sequence(steps) => steps.iter().all(Self::matches_zero_length),
            Self::Alternative(paths) => paths.iter().any(Self::matches_zero_length),
        }
    }
}

/// A path pattern: two ends, the path between them, and the graph it is walked in. The ends are
/// constants or variables; each distinct pair of ends the path links is one solution
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathPattern {
    /// Where the path starts
    pub subject: Term,
    /// The path
    pub path: PathExpr,
    /// Where the path ends
    pub object: Term,
    /// The graph walked, as for a scan
    pub graph: GraphTerm,
}

impl IdResult {
    /// An empty binding set
    pub fn new() -> Self {
        Self {
            bindings: HashMap::new(),
        }
    }

    /// A binding set from an existing map
    pub fn with_bindings(bindings: HashMap<String, u32>) -> Self {
        Self { bindings }
    }

    /// Binds `variable` to `id`, replacing any existing binding
    pub fn insert(&mut self, variable: String, id: u32) {
        self.bindings.insert(variable, id);
    }

    /// The id bound to `variable`, if any
    pub fn get(&self, variable: &str) -> Option<&u32> {
        self.bindings.get(variable)
    }

    /// Whether `variable` is bound
    pub fn contains(&self, variable: &str) -> bool {
        self.bindings.contains_key(variable)
    }

    /// Number of bound variables
    pub fn len(&self) -> usize {
        self.bindings.len()
    }

    /// Whether nothing is bound
    pub fn is_empty(&self) -> bool {
        self.bindings.is_empty()
    }
}

impl Default for IdResult {
    fn default() -> Self {
        Self::new()
    }
}
