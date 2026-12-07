/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! A `SELECT`'s solutions: each value interned once, rows of indices into those values

use crate::streamertail_optimizer::cost::normalize_variable;

/// The rows a request answered with, and the variables they are rows of
#[derive(Clone, Default)]
pub struct Solutions {
    pub(crate) variables: Vec<String>,
    pub(crate) terms: Vec<String>,
    pub(crate) rows: Vec<Vec<Option<u32>>>,
}

impl Solutions {
    /// The value an interned cell refers to
    fn term(&self, cell: Option<u32>) -> Option<&str> {
        self.terms.get(cell? as usize).map(String::as_str)
    }
}

/// Compared by what the solutions say, not by how they are interned
impl PartialEq for Solutions {
    fn eq(&self, other: &Self) -> bool {
        self.variables == other.variables
            && self.rows.len() == other.rows.len()
            && self
                .iter()
                .zip(other.iter())
                .all(|(left, right)| left.values().eq(right.values()))
    }
}

impl Eq for Solutions {}

/// Prints the values, not the indices behind them
impl std::fmt::Debug for Solutions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Solutions")
            .field("variables", &self.variables)
            .field(
                "rows",
                &self
                    .iter()
                    .map(|solution| solution.values().collect::<Vec<_>>())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl Solutions {
    /// The projected variables, in column order, without the leading `?` or `$`
    pub fn variables(&self) -> &[String] {
        &self.variables
    }

    /// Number of solutions
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether there are no solutions
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Whether `variable` is one of the projected variables, with or without its sigil
    pub fn has_variable(&self, variable: &str) -> bool {
        let name = normalize_variable(variable);
        self.variables.iter().any(|v| v == name)
    }

    /// The rows as plain strings, dropping the variable names and rendering an unbound value as
    /// `""`
    pub fn into_rows(self) -> Vec<Vec<String>> {
        self.into()
    }

    /// The solutions, in result order
    pub fn iter(&self) -> impl Iterator<Item = Solution<'_>> {
        self.rows.iter().map(|values| Solution {
            variables: &self.variables,
            terms: &self.terms,
            values,
        })
    }
}

impl<'a> IntoIterator for &'a Solutions {
    type Item = Solution<'a>;
    type IntoIter = Box<dyn Iterator<Item = Solution<'a>> + 'a>;

    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

impl From<Solutions> for Vec<Vec<String>> {
    /// The shape the older entry points return
    fn from(solutions: Solutions) -> Self {
        solutions
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|cell| solutions.term(*cell).unwrap_or_default().to_string())
                    .collect()
            })
            .collect()
    }
}

/// One solution: a value per projected variable
#[derive(Debug, Clone, Copy)]
pub struct Solution<'a> {
    variables: &'a [String],
    terms: &'a [String],
    values: &'a [Option<u32>],
}

impl<'a> Solution<'a> {
    /// The value bound to `variable`, with or without its leading `?` or `$`
    pub fn get(&self, variable: &str) -> Option<&'a str> {
        let name = normalize_variable(variable);
        let column = self.variables.iter().position(|v| v == name)?;
        self.term(*self.values.get(column)?)
    }

    /// The values in column order, matching [`Solutions::variables`]
    pub fn values(&self) -> impl Iterator<Item = Option<&'a str>> + 'a {
        let terms = self.terms;
        self.values
            .iter()
            .map(move |cell| cell.and_then(|cell| terms.get(cell as usize).map(String::as_str)))
    }

    /// The value an interned cell refers to
    fn term(&self, cell: Option<u32>) -> Option<&'a str> {
        self.terms.get(cell? as usize).map(String::as_str)
    }
}
