/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Static rules the grammar cannot express (SPARQL 1.1 §18.2.1, §18.2.4.1, §19.6): variable
//! scope, grouping, and blank-node label reuse

use super::expressions::SPARQL_AGGREGATES;
use super::lexer::{
    sparql_blank_node, sparql_iri, sparql_quoted_literal, sparql_reject, sparql_skip_ws,
    sparql_strict, sparql_var_name, sparql_variable, SparqlCheck,
};
use super::patterns::sparql_term_variables;
use shared::query::*;
use std::collections::HashMap;

pub(super) const SPARQL_AGGREGATE_WORDS: &[&str] = SPARQL_AGGREGATES;

/// Byte length of the balanced parenthesised text at the start of `text`, skipping strings and
/// IRIs
pub(super) fn sparql_balanced_len(text: &str) -> usize {
    let mut depth = 0usize;
    let mut index = 0;
    while index < text.len() {
        let tail = &text[index..];
        let character = tail.chars().next().expect("valid UTF-8 boundary");
        match character {
            '(' => depth += 1,
            ')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return index + 1;
                }
            }
            '"' | '\'' => {
                index += sparql_quoted_literal(tail)
                    .map_or(1, |(remaining, _)| tail.len() - remaining.len());
                continue;
            }
            '<' => {
                index += sparql_iri(tail).map_or(1, |(remaining, _)| tail.len() - remaining.len());
                continue;
            }
            _ => {}
        }
        index += character.len_utf8();
    }
    text.len()
}

/// Calls `visit` with each variable (`?x`, `$x`) and blank-node label (`_:b`) written in `text`,
/// skipping strings, IRIs and comments, and aggregate calls when `skip_aggregates` is set
pub(super) fn sparql_scan_names<'a>(
    text: &'a str,
    skip_aggregates: bool,
    visit: &mut dyn FnMut(&'a str),
) {
    let mut index = 0;
    while index < text.len() {
        let tail = &text[index..];
        let character = tail.chars().next().expect("valid UTF-8 boundary");
        let step = match character {
            '#' => tail.find(['\n', '\r']).unwrap_or(tail.len()),
            '"' | '\'' => {
                sparql_quoted_literal(tail).map_or(1, |(remaining, _)| tail.len() - remaining.len())
            }
            '<' if tail.starts_with("<<") => 2,
            '<' => sparql_iri(tail).map_or(1, |(remaining, _)| tail.len() - remaining.len()),
            '?' | '$' => match sparql_variable(tail) {
                Ok((remaining, variable)) => {
                    visit(variable);
                    tail.len() - remaining.len()
                }
                Err(_) => 1,
            },
            '_' if tail[1..].starts_with(':') => match sparql_blank_node(tail) {
                Ok((remaining, label)) => {
                    visit(label);
                    tail.len() - remaining.len()
                }
                Err(_) => 2,
            },
            word_start if word_start.is_alphanumeric() || word_start == '_' => {
                let word_len = tail
                    .find(|next: char| {
                        !(next.is_alphanumeric() || matches!(next, '_' | '-' | ':' | '.' | '%'))
                    })
                    .unwrap_or(tail.len());
                let word = &tail[..word_len];
                let after_word = &tail[word_len..];
                let after_ws = sparql_skip_ws(after_word);
                if skip_aggregates
                    && after_ws.starts_with('(')
                    && SPARQL_AGGREGATE_WORDS
                        .iter()
                        .any(|aggregate| aggregate.eq_ignore_ascii_case(word))
                {
                    tail.len() - after_ws.len() + sparql_balanced_len(after_ws)
                } else {
                    word_len.max(word_start.len_utf8())
                }
            }
            other => other.len_utf8(),
        };
        index += step.max(1);
    }
}

/// Collects the variables a pattern brings into scope (SPARQL 1.1 §18.2.1)
pub(super) fn sparql_in_scope<'a>(pattern: &GroupGraphPattern<'a>, out: &mut Vec<&'a str>) {
    match pattern {
        GroupGraphPattern::Unit | GroupGraphPattern::Filter(_) | GroupGraphPattern::Minus(_) => {}
        GroupGraphPattern::Bgp(triples) => {
            for (subject, predicate, object) in triples {
                sparql_term_variables(subject, out);
                sparql_term_variables(predicate, out);
                sparql_term_variables(object, out);
            }
        }
        GroupGraphPattern::Path((subject, _, object)) => {
            sparql_term_variables(subject, out);
            sparql_term_variables(object, out);
        }
        GroupGraphPattern::Join(patterns) | GroupGraphPattern::Union(patterns) => {
            for pattern in patterns {
                sparql_in_scope(pattern, out);
            }
        }
        GroupGraphPattern::Graph { name, pattern }
        | GroupGraphPattern::Service { name, pattern, .. } => {
            sparql_term_variables(name, out);
            sparql_in_scope(pattern, out);
        }
        GroupGraphPattern::Optional(pattern) => sparql_in_scope(pattern, out),
        GroupGraphPattern::Bind((_, _, variable))
        | GroupGraphPattern::BindExpression { variable, .. } => out.push(variable),
        GroupGraphPattern::Values(values) => out.extend(values.variables.iter().copied()),
        GroupGraphPattern::SubQuery(subquery) => {
            for (kind, variable, alias) in &subquery.query.variables {
                match (kind, alias) {
                    (_, Some(alias)) => out.push(alias),
                    (&"*", None) => {
                        sparql_in_scope(&subquery.query.pattern, out);
                        if let Some(values) = &subquery.query.values {
                            out.extend(values.variables.iter().copied());
                        }
                    }
                    _ => out.push(variable),
                }
            }
        }
    }
}

pub(super) fn sparql_scope_contains(scope: &[&str], variable: &str) -> bool {
    let name = sparql_var_name(variable);
    scope
        .iter()
        .any(|candidate| sparql_var_name(candidate) == name)
}

/// A BIND variable must not already be in scope earlier in its group (§18.2.1)
pub(super) fn sparql_check_bind_scope<'a>(elements: &[GroupGraphPattern<'a>]) -> SparqlCheck<'a> {
    let mut scope = Vec::new();
    for element in elements {
        let bound = match element {
            GroupGraphPattern::Bind((_, _, variable))
            | GroupGraphPattern::BindExpression { variable, .. } => Some(*variable),
            _ => None,
        };
        if let Some(variable) = bound {
            if sparql_scope_contains(&scope, variable) {
                return Err(sparql_reject(variable));
            }
        }
        sparql_in_scope(element, &mut scope);
    }
    Ok(())
}

/// Projection rules: no `SELECT *` with GROUP BY, `AS` variables not already in scope, and with
/// aggregation only grouped variables outside aggregates (§18.2.4.1)
pub(super) fn sparql_check_select<'a>(
    query: &SelectQuery<'a>,
    group_keys: &[&'a str],
    aggregated: bool,
) -> SparqlCheck<'a> {
    let star = query.variables.iter().any(|(kind, _, _)| *kind == "*");
    if star && !query.group_vars.is_empty() {
        return Err(sparql_reject(query.group_vars[0]));
    }

    let mut scope = Vec::new();
    sparql_in_scope(&query.pattern, &mut scope);
    if let Some(values) = &query.values {
        scope.extend(values.variables.iter().copied());
    }
    let mut projected: Vec<&str> = Vec::new();
    for (kind, variable, alias) in &query.variables {
        match alias {
            Some(alias) => {
                if sparql_scope_contains(&scope, alias) || sparql_scope_contains(&projected, alias)
                {
                    return Err(sparql_reject(alias));
                }
                projected.push(alias);
            }
            None if *kind == "VAR" => projected.push(variable),
            None => {}
        }
    }

    // Outside strict mode Kolibrie keeps its historical reading of an ungrouped variable, which
    // projects it unbound, so only strict parsing rejects it
    if aggregated && !star && sparql_strict() {
        // A trailing VALUES table is joined after grouping, so its variables may be projected
        let mut allowed: Vec<&str> = group_keys.to_vec();
        if let Some(values) = &query.values {
            allowed.extend(values.variables.iter().copied());
        }
        for (kind, variable, alias) in &query.variables {
            match *kind {
                "VAR" if !sparql_scope_contains(&allowed, variable) => {
                    return Err(sparql_reject(variable));
                }
                "EXPR" => {
                    let mut ungrouped = None;
                    sparql_scan_names(variable, true, &mut |name| {
                        if ungrouped.is_none()
                            && name.starts_with(['?', '$'])
                            && !sparql_scope_contains(&allowed, name)
                        {
                            ungrouped = Some(name);
                        }
                    });
                    if let Some(name) = ungrouped {
                        return Err(sparql_reject(name));
                    }
                }
                _ => {}
            }
            if let Some(alias) = alias {
                allowed.push(alias);
            }
        }
    }
    Ok(())
}

/// Which basic graph pattern each blank-node label has been seen in
#[derive(Default)]
pub(super) struct SparqlBlankScope<'a> {
    labels: HashMap<&'a str, usize>,
    next_bgp: usize,
}

impl<'a> SparqlBlankScope<'a> {
    fn new_bgp(&mut self) -> usize {
        self.next_bgp += 1;
        self.next_bgp
    }

    fn record(&mut self, term: &'a str, bgp: usize) -> SparqlCheck<'a> {
        let mut labels = Vec::new();
        if term.starts_with("_:") {
            labels.push(term);
        } else if term.starts_with(['[', '(']) || term.starts_with("<<") {
            sparql_scan_names(term, false, &mut |name| {
                if name.starts_with("_:") {
                    labels.push(name);
                }
            });
        }
        for label in labels {
            match self.labels.get(label) {
                Some(&seen) if seen != bgp => return Err(sparql_reject(label)),
                Some(_) => {}
                None => {
                    self.labels.insert(label, bgp);
                }
            }
        }
        Ok(())
    }
}

pub(super) fn sparql_check_filter_labels<'a>(
    filter: &FilterExpression<'a>,
    scope: &mut SparqlBlankScope<'a>,
) -> SparqlCheck<'a> {
    match filter {
        FilterExpression::And(left, right) | FilterExpression::Or(left, right) => {
            sparql_check_filter_labels(left, scope)?;
            sparql_check_filter_labels(right, scope)
        }
        FilterExpression::Not(inner) => sparql_check_filter_labels(inner, scope),
        FilterExpression::Exists(pattern) | FilterExpression::NotExists(pattern) => {
            sparql_check_blank_labels(pattern, scope)
        }
        _ => Ok(()),
    }
}

/// A blank-node label may not be used in two different basic graph patterns (§19.6)
pub(super) fn sparql_check_blank_labels<'a>(
    pattern: &GroupGraphPattern<'a>,
    scope: &mut SparqlBlankScope<'a>,
) -> SparqlCheck<'a> {
    match pattern {
        GroupGraphPattern::Join(elements) => {
            let mut bgp = scope.new_bgp();
            for element in elements {
                match element {
                    GroupGraphPattern::Bgp(_) | GroupGraphPattern::Path(_) => {
                        sparql_record_triples(element, bgp, scope)?;
                    }
                    GroupGraphPattern::Filter(filter) => {
                        sparql_check_filter_labels(filter, scope)?;
                    }
                    other => {
                        sparql_check_blank_labels(other, scope)?;
                        bgp = scope.new_bgp();
                    }
                }
            }
            Ok(())
        }
        GroupGraphPattern::Bgp(_) | GroupGraphPattern::Path(_) => {
            let bgp = scope.new_bgp();
            sparql_record_triples(pattern, bgp, scope)
        }
        GroupGraphPattern::Union(patterns) => {
            for pattern in patterns {
                sparql_check_blank_labels(pattern, scope)?;
            }
            Ok(())
        }
        GroupGraphPattern::Graph { pattern, .. }
        | GroupGraphPattern::Service { pattern, .. }
        | GroupGraphPattern::Optional(pattern)
        | GroupGraphPattern::Minus(pattern) => sparql_check_blank_labels(pattern, scope),
        GroupGraphPattern::Filter(filter) => sparql_check_filter_labels(filter, scope),
        GroupGraphPattern::SubQuery(subquery) => {
            sparql_check_blank_labels(&subquery.query.pattern, scope)
        }
        GroupGraphPattern::Unit
        | GroupGraphPattern::Bind(_)
        | GroupGraphPattern::BindExpression { .. }
        | GroupGraphPattern::Values(_) => Ok(()),
    }
}

pub(super) fn sparql_record_triples<'a>(
    pattern: &GroupGraphPattern<'a>,
    bgp: usize,
    scope: &mut SparqlBlankScope<'a>,
) -> SparqlCheck<'a> {
    match pattern {
        GroupGraphPattern::Bgp(triples) => {
            for (subject, predicate, object) in triples {
                scope.record(subject, bgp)?;
                scope.record(predicate, bgp)?;
                scope.record(object, bgp)?;
            }
            Ok(())
        }
        GroupGraphPattern::Path((subject, _, object)) => {
            scope.record(subject, bgp)?;
            scope.record(object, bgp)
        }
        _ => Ok(()),
    }
}

/// A blank-node label in INSERT DATA may not be reused by another operation of the same request
pub(super) fn sparql_check_update_labels<'a>(
    operations: &[UpdateOperation<'a>],
) -> SparqlCheck<'a> {
    let mut scope = SparqlBlankScope::default();
    for operation in operations {
        if let UpdateOperation::InsertData(insert) = operation {
            let bgp = scope.new_bgp();
            for quad in &insert.quads {
                scope.record(quad.triple.0, bgp)?;
                scope.record(quad.triple.2, bgp)?;
            }
        }
    }
    Ok(())
}
