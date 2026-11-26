/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

use crate::terms::{Term, TriplePattern};

pub use crate::condition::Condition;
use std::collections::HashSet;

/// A Datalog rule: if every premise matches and the filters hold, derive the conclusion
#[derive(Debug, Clone)]
pub struct Rule {
    /// Body atoms that must all match
    pub premise: Vec<TriplePattern>,
    /// Negated body atoms (NOT X) for single-stratum negation-as-failure
    pub negative_premise: Vec<TriplePattern>,
    /// FILTERs that must hold for a binding produced by the premises, evaluated exactly as a
    /// SPARQL FILTER is: an unbound variable or a type error rejects the binding
    pub filters: Vec<Condition>,
    /// Atoms derived when the body matches
    pub conclusion: Vec<TriplePattern>,
}

/// Returns an iterator over the variable names bound by a triple pattern
pub fn pattern_variables(pat: &TriplePattern) -> impl Iterator<Item = &str> {
    let (s, p, o) = pat;
    [s, p, o].into_iter().filter_map(|t| {
        if let Term::Variable(v) = t {
            Some(v.as_str())
        } else {
            None
        }
    })
}

/// Check that every variable in `negative_premise` or in a FILTER is bound by at least one
/// positive premise
pub fn check_rule_safety(rule: &Rule) -> Result<(), String> {
    let bound: HashSet<&str> = rule.premise.iter().flat_map(pattern_variables).collect();
    for filter in &rule.filters {
        for var in filter.variables() {
            if !bound.contains(var.as_str()) {
                return Err(format!(
                    "unsafe FILTER: variable '{}' is not bound by any positive premise",
                    var
                ));
            }
        }
    }
    for pat in &rule.negative_premise {
        for var in pattern_variables(pat) {
            if !bound.contains(var) {
                return Err(format!(
                    "unsafe negation: variable '{}' in NOT body is not bound by any positive premise",
                    var
                ));
            }
        }
    }
    Ok(())
}
