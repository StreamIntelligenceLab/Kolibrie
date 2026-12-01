/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Turning a parsed rule into the encoded `Rule` the reasoner runs

use super::expressions::parse_arithmetic_operand;
use shared::condition::Condition;
use shared::dictionary::Dictionary;
use shared::query::*;
use shared::rule::Rule;
use shared::terms::*;
use std::collections::HashMap;

pub(super) fn resolve_term_with_prefix(term: &str, prefixes: &HashMap<String, String>) -> String {
    if let Some(idx) = term.find(':') {
        let prefix = &term[..idx];
        let local = &term[idx + 1..];
        if let Some(expanded) = prefixes.get(prefix) {
            return format!("{}{}", expanded, local);
        }
    }
    term.to_string()
}

pub(super) fn convert_term(
    term: &str,
    dict: &mut Dictionary,
    prefixes: &HashMap<String, String>,
) -> Term {
    if term.starts_with(['?', '$']) {
        Term::Variable(term.trim_start_matches(['?', '$']).to_string())
    } else {
        let expanded = resolve_term_with_prefix(term, prefixes);
        Term::Constant(dict.encode(&expanded))
    }
}

/// Convert a triple (subject, predicate, object) from &str into a TriplePattern
pub(crate) fn convert_triple_pattern(
    triple: (&str, &str, &str),
    dict: &mut Dictionary,
    prefixes: &HashMap<String, String>,
) -> TriplePattern {
    (
        convert_term(triple.0, dict, prefixes),
        convert_term(triple.1, dict, prefixes),
        convert_term(triple.2, dict, prefixes),
    )
}

/// A rule's FILTER as the condition its reasoner evaluates, with prefixed names resolved
pub(crate) fn rule_filter_condition(
    filter: &FilterExpression<'_>,
    prefixes: &HashMap<String, String>,
) -> Condition {
    Condition::from_filter_with(
        filter,
        &|value| {
            if value.starts_with(['"', '\'', '<']) {
                value.to_string()
            } else {
                resolve_term_with_prefix(value, prefixes)
            }
        },
        &parse_arithmetic_operand,
    )
}

/// Lowers a parsed rule into a [`Rule`] bound to `dict`
pub fn convert_combined_rule<'a>(
    cr: CombinedRule<'a>,
    dict: &mut Dictionary,
    prefixes: &HashMap<String, String>,
) -> Rule {
    let premise_patterns = cr
        .body
        .0
        .into_iter()
        .map(|triple| convert_triple_pattern(triple, dict, prefixes))
        .collect::<Vec<TriplePattern>>();

    let negative_premise_patterns = cr
        .negated_body
        .into_iter()
        .map(|triple| convert_triple_pattern(triple, dict, prefixes))
        .collect::<Vec<TriplePattern>>();

    let filter_conditions = cr
        .body
        .1
        .iter()
        .map(|filter_expr| rule_filter_condition(filter_expr, prefixes))
        .collect();

    let mut conclusion_triples: Vec<TriplePattern> = cr
        .conclusion
        .into_iter()
        .map(|triple| convert_triple_pattern(triple, dict, prefixes))
        .collect();

    if let Some(ml_predict) = &cr.ml_predict {
        let ml_output_var = ml_predict.output.trim_start_matches(['?', '$']);

        for conclusion in &mut conclusion_triples {
            match &mut conclusion.2 {
                Term::Variable(var) if var == ml_output_var => {}
                Term::Variable(var) if var == "level" => {
                    *var = ml_output_var.to_string();
                }
                _ => {}
            }
        }
    }

    Rule {
        premise: premise_patterns,
        negative_premise: negative_premise_patterns,
        builtins: Vec::new(),
        filters: filter_conditions,
        conclusion: conclusion_triples,
    }
}
