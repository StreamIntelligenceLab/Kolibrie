/*
 * Copyright Â© 2024 Volodymyr Kadzhaia
 * Copyright Â© 2024 Pieter Bonte
 * KU Leuven â€” Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Filter conditions and subquery descriptions, shared by both plan representations

use shared::query::{FilterExpression, SortDirection};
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

/// One owned projection item for a subquery
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubqueryProjection {
    /// `"VAR"` for an ordinary variable, or an aggregate's uppercase name
    pub kind: String,
    /// The variable projected
    pub variable: String,
    /// Name it is exposed under, if renamed
    pub alias: Option<String>,
}

/// SELECT modifiers applied inside a subquery before its rows join the outer query
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubquerySpec {
    /// `None` represents `SELECT *`; `Some` is an explicit projection list
    pub projection: Option<Vec<SubqueryProjection>>,
    /// Whether duplicates are removed before the rows join the outer query
    pub distinct: bool,
    /// `GROUP BY` keys
    pub group_vars: Vec<String>,
    /// `ORDER BY` keys, in precedence order
    pub order_conditions: Vec<(String, SortDirection)>,
    /// `LIMIT` applied inside the subquery, before the join — which is what makes it different from
    /// limiting the outer query
    pub limit: Option<usize>,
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
