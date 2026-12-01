/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

use crate::dictionary::Dictionary;
use crate::terms::{Term, TriplePattern};

pub use crate::condition::Condition;
use std::collections::{HashMap, HashSet};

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
    /// Built-in atoms such as N3's `(?a ?b) math:sum ?s`, run in order on each binding the
    /// premises produce, before the filters. A built-in computes from ground inputs and adds
    /// no fact of its own, so a derivation's lineage stays the conjunction of its premise facts.
    /// Semi-naive materialisation, with or without provenance, evaluates them
    pub builtins: Vec<RuleBuiltin>,
}

/// What a built-in reports for one grounding
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuiltinOutcome {
    /// The relation holds for the given object
    Holds,
    /// The relation holds when the object is this term, in canonical spelling
    Binds(String),
    /// The relation does not hold, or its inputs are not of the type it reads
    Fails,
}

/// Evaluates a built-in on ground terms, in canonical spelling: `iri` names it, `subject` holds
/// the members of a list subject or the one plain subject, and `object` is the object when it
/// is already bound
pub type BuiltinFn = fn(iri: &str, subject: &[&str], object: Option<&str>) -> BuiltinOutcome;

/// The subject of a built-in atom
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuiltinSubject {
    /// One term, as in `?x math:negation ?y`
    Term(Term),
    /// A list, as in `(?a ?b) math:sum ?s`
    List(Vec<Term>),
}

/// One built-in atom of a rule body
#[derive(Debug, Clone)]
pub struct RuleBuiltin {
    /// The built-in's IRI
    pub iri: String,
    /// What it reads
    pub subject: BuiltinSubject,
    /// What it binds or checks
    pub object: Term,
    /// The function that evaluates it
    pub evaluate: BuiltinFn,
}

impl RuleBuiltin {
    /// The terms the built-in reads, which must be bound before it runs
    pub fn inputs(&self) -> &[Term] {
        match &self.subject {
            BuiltinSubject::Term(term) => std::slice::from_ref(term),
            BuiltinSubject::List(items) => items,
        }
    }

    /// Runs the built-in on `binding`: true when it holds, in which case an unbound object
    /// variable is now bound to the computed term
    pub fn apply(&self, binding: &mut HashMap<String, u32>, dict: &mut Dictionary) -> bool {
        let spell = |term: &Term, dict: &Dictionary| -> Option<String> {
            let id = match term {
                Term::Variable(name) => *binding.get(name)?,
                Term::Constant(id) => *id,
                Term::QuotedTriple(_) => return None,
            };
            dict.decode(id).map(str::to_string)
        };
        let Some(inputs) = self
            .inputs()
            .iter()
            .map(|term| spell(term, dict))
            .collect::<Option<Vec<String>>>()
        else {
            return false;
        };
        let object = spell(&self.object, dict);
        let inputs: Vec<&str> = inputs.iter().map(String::as_str).collect();
        match (self.evaluate)(&self.iri, &inputs, object.as_deref()) {
            BuiltinOutcome::Holds => object.is_some(),
            BuiltinOutcome::Fails => false,
            BuiltinOutcome::Binds(spelling) => match (&self.object, object) {
                (_, Some(existing)) => existing == spelling,
                (Term::Variable(name), None) => {
                    let id = dict.encode(&spelling);
                    binding.insert(name.clone(), id);
                    true
                }
                _ => false,
            },
        }
    }
}

/// Runs every built-in of a rule on `binding` in order; false as soon as one fails
pub fn apply_builtins(
    builtins: &[RuleBuiltin],
    binding: &mut HashMap<String, u32>,
    dict: &mut Dictionary,
) -> bool {
    builtins.iter().all(|builtin| builtin.apply(binding, dict))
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
    let mut bound: HashSet<&str> = rule.premise.iter().flat_map(pattern_variables).collect();
    for builtin in &rule.builtins {
        for term in builtin.inputs() {
            if let Term::Variable(var) = term {
                if !bound.contains(var.as_str()) {
                    return Err(format!(
                        "unsafe built-in <{}>: input variable '{}' is not bound by a premise or an earlier built-in",
                        builtin.iri, var
                    ));
                }
            }
        }
        if let Term::Variable(var) = &builtin.object {
            bound.insert(var.as_str());
        }
    }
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
