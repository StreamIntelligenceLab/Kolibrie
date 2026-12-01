/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Group graph patterns: VALUES, OPTIONAL, MINUS, UNION, GRAPH, SERVICE, FILTER and BIND, and
//! the quad blocks of Update

use super::checks::{sparql_check_bind_scope, sparql_scan_names};
use super::expressions::{sparql_bind_pattern, sparql_filter_clause};
use super::lexer::{
    sparql_char, sparql_error, sparql_failure, sparql_iri, sparql_keyword, sparql_numeric_literal,
    sparql_prefixed_name, sparql_quoted_literal, sparql_skip_ws, sparql_starts_keyword,
    sparql_variable, sparql_whole,
};
use super::query_forms::sparql_select_core;
use super::terms::{sparql_boolean, sparql_graph_name, sparql_nil};
use super::triples::{sparql_triples_same_subject, sparql_triples_template, SparqlTriples};
use nom::branch::alt;
use nom::{IResult, Parser};
use shared::query::*;

pub(super) fn sparql_value(input: &str) -> IResult<&str, Value> {
    if let Ok((remaining, _)) = sparql_keyword(input, "UNDEF") {
        return Ok((remaining, Value::Undef));
    }
    alt((
        sparql_iri,
        sparql_quoted_literal,
        sparql_numeric_literal,
        sparql_boolean,
        sparql_prefixed_name,
    ))
    .parse(input)
    .map(|(remaining, value)| (remaining, Value::Term(value.to_string())))
}

/// `VALUES DataBlock`, in its single-variable or parenthesised form
pub(super) fn sparql_values_clause(input: &str) -> IResult<&str, ValuesClause<'_>> {
    let (input, _) = sparql_keyword(input, "VALUES")?;
    let mut variables = Vec::new();
    let (mut input, parenthesised) = if let Ok((after_open, _)) = sparql_char(input, '(') {
        let mut input = after_open;
        loop {
            input = sparql_skip_ws(input);
            if let Some(remaining) = input.strip_prefix(')') {
                break (remaining, true);
            }
            let (remaining, variable) = sparql_variable(input)?;
            variables.push(variable);
            input = remaining;
        }
    } else {
        let (remaining, variable) = sparql_variable(input)?;
        variables.push(variable);
        (remaining, false)
    };

    let (after_open, _) = sparql_char(input, '{')?;
    input = after_open;
    let mut values = Vec::new();
    loop {
        input = sparql_skip_ws(input);
        if let Some(remaining) = input.strip_prefix('}') {
            input = remaining;
            break;
        }
        let row_start = input;
        let mut row = Vec::new();
        if parenthesised {
            let (mut row_input, _) = sparql_char(input, '(')?;
            loop {
                row_input = sparql_skip_ws(row_input);
                if let Some(remaining) = row_input.strip_prefix(')') {
                    row_input = remaining;
                    break;
                }
                let (remaining, value) = sparql_value(row_input)?;
                row.push(value);
                row_input = remaining;
            }
            input = row_input;
        } else {
            let (remaining, value) = sparql_value(input)?;
            row.push(value);
            input = remaining;
        }
        if row.len() != variables.len() {
            return sparql_failure(row_start);
        }
        values.push(row);
    }
    Ok((input, ValuesClause { variables, values }))
}

pub(super) fn sparql_subquery(input: &str) -> IResult<&str, SubQuery<'_>> {
    let (input, _) = sparql_char(input, '{')?;
    let (input, query) = sparql_select_core(input, false)?;
    let (input, _) = sparql_char(input, '}')?;
    Ok((input, SubQuery { query }))
}

/// Parses a group graph pattern: a sub-select, or a sequence of triples blocks and other patterns
pub(crate) fn parse_group_graph_pattern(input: &str) -> IResult<&str, GroupGraphPattern<'_>> {
    let (mut input, _) = sparql_char(input, '{')?;
    if sparql_starts_keyword(input, "SELECT") {
        let (remaining, query) = sparql_select_core(input, false)?;
        let (remaining, _) = sparql_char(remaining, '}')?;
        return Ok((
            remaining,
            GroupGraphPattern::SubQuery(Box::new(SubQuery { query })),
        ));
    }

    let mut joined = Vec::new();
    let mut triples_need_dot = false;
    loop {
        input = sparql_skip_ws(input);
        if let Some(remaining) = input.strip_prefix('}') {
            sparql_check_bind_scope(&joined)?;
            let pattern = match joined.len() {
                0 => GroupGraphPattern::Unit,
                1 => joined.pop().expect("one graph pattern"),
                _ => GroupGraphPattern::Join(joined),
            };
            return Ok((remaining, pattern));
        }

        let mut is_triples = false;
        if sparql_starts_keyword(input, "FILTER") {
            let (remaining, filter) = sparql_filter_clause(input)?;
            joined.push(GroupGraphPattern::Filter(filter));
            input = remaining;
        } else if let Ok((after, _)) = sparql_keyword(input, "OPTIONAL") {
            let (remaining, pattern) = parse_group_graph_pattern(after)?;
            joined.push(GroupGraphPattern::Optional(Box::new(pattern)));
            input = remaining;
        } else if let Ok((after, _)) = sparql_keyword(input, "MINUS") {
            let (remaining, pattern) = parse_group_graph_pattern(after)?;
            joined.push(GroupGraphPattern::Minus(Box::new(pattern)));
            input = remaining;
        } else if let Ok((after, _)) = sparql_keyword(input, "GRAPH") {
            let (after_name, name) = sparql_graph_name(after)?;
            let (remaining, pattern) = parse_group_graph_pattern(after_name)?;
            joined.push(GroupGraphPattern::Graph {
                name,
                pattern: Box::new(pattern),
            });
            input = remaining;
        } else if let Ok((after, _)) = sparql_keyword(input, "SERVICE") {
            let (after, silent) = match sparql_keyword(after, "SILENT") {
                Ok((remaining, _)) => (remaining, true),
                Err(_) => (after, false),
            };
            let (after_name, name) = sparql_graph_name(after)?;
            let (remaining, pattern) = parse_group_graph_pattern(after_name)?;
            joined.push(GroupGraphPattern::Service {
                silent,
                name,
                pattern: Box::new(pattern),
            });
            input = remaining;
        } else if sparql_starts_keyword(input, "BIND") {
            let (remaining, bind) = sparql_bind_pattern(input)?;
            joined.push(bind);
            input = remaining;
        } else if sparql_starts_keyword(input, "VALUES") {
            let (remaining, values) = sparql_values_clause(input)?;
            joined.push(GroupGraphPattern::Values(values));
            input = remaining;
        } else if input.starts_with('{') {
            let (remaining, first) = parse_group_graph_pattern(input)?;
            input = remaining;
            let mut alternatives = vec![first];
            while let Ok((after_union, _)) = sparql_keyword(input, "UNION") {
                let (remaining, alternative) = parse_group_graph_pattern(after_union)?;
                alternatives.push(alternative);
                input = remaining;
            }
            joined.push(if alternatives.len() == 1 {
                sparql_nested_group(alternatives.pop().expect("one union branch"))
            } else {
                GroupGraphPattern::Union(alternatives)
            });
        } else {
            if triples_need_dot {
                return sparql_error(input, nom::error::ErrorKind::Char);
            }
            let mut out = SparqlTriples::default();
            let (remaining, ()) = sparql_triples_same_subject(input, true, &mut out)?;
            if !out.plain.is_empty() {
                joined.push(GroupGraphPattern::Bgp(out.plain));
            }
            joined.extend(out.paths.into_iter().map(GroupGraphPattern::Path));
            input = remaining;
            is_triples = true;
        }

        match sparql_skip_ws(input).strip_prefix('.') {
            Some(after_dot) => {
                input = after_dot;
                triples_need_dot = false;
            }
            None => triples_need_dot = is_triples,
        }
    }
}

/// A nested `{ ... }` group as an element of its parent: a group holding one element whose
/// meaning depends on the group boundary (triples, FILTER, BIND, VALUES) stays a one-element
/// `Join`, so it is not merged into the parent's basic graph pattern or scope
pub(super) fn sparql_nested_group(pattern: GroupGraphPattern<'_>) -> GroupGraphPattern<'_> {
    match pattern {
        GroupGraphPattern::Bgp(_)
        | GroupGraphPattern::Path(_)
        | GroupGraphPattern::Filter(_)
        | GroupGraphPattern::Bind(_)
        | GroupGraphPattern::BindExpression { .. }
        | GroupGraphPattern::Values(_) => GroupGraphPattern::Join(vec![pattern]),
        other => other,
    }
}

/// `{ Quads }`: triples and `GRAPH` blocks of an Update data block or template
pub(super) fn sparql_quad_block(input: &str) -> IResult<&str, Vec<LexicalQuadPattern<'_>>> {
    let (mut input, _) = sparql_char(input, '{')?;
    let mut quads = Vec::new();
    let mut triples_need_dot = false;
    loop {
        input = sparql_skip_ws(input);
        if let Some(remaining) = input.strip_prefix('}') {
            return Ok((remaining, quads));
        }

        let mut is_triples = false;
        if let Ok((after_graph, _)) = sparql_keyword(input, "GRAPH") {
            let (after_name, graph) = sparql_graph_name(after_graph)?;
            let (after_open, _) = sparql_char(after_name, '{')?;
            let (after_triples, triples) = sparql_triples_template(after_open)?;
            let (remaining, _) = sparql_char(after_triples, '}')?;
            quads.extend(triples.into_iter().map(|triple| LexicalQuadPattern {
                graph: Some(graph),
                triple,
            }));
            input = remaining;
        } else {
            if triples_need_dot {
                return sparql_error(input, nom::error::ErrorKind::Char);
            }
            let mut out = SparqlTriples::default();
            let (remaining, ()) = sparql_triples_same_subject(input, false, &mut out)?;
            quads.extend(out.plain.into_iter().map(|triple| LexicalQuadPattern {
                graph: None,
                triple,
            }));
            input = remaining;
            is_triples = true;
        }

        match sparql_skip_ws(input).strip_prefix('.') {
            Some(after_dot) => {
                input = after_dot;
                triples_need_dot = false;
            }
            None => triples_need_dot = is_triples,
        }
    }
}

/// Every variable written in a term, including inside `[ ]`, `( )` and quoted triples
pub(super) fn sparql_term_variables<'a>(term: &'a str, out: &mut Vec<&'a str>) {
    if term.starts_with(['?', '$']) {
        out.push(term);
    } else if term.starts_with(['[', '(']) || term.starts_with("<<") {
        sparql_scan_names(term, false, &mut |name| {
            if name.starts_with(['?', '$']) {
                out.push(name);
            }
        });
    }
}

pub(super) fn sparql_term_first_variable(term: &str) -> Option<&str> {
    let mut variables = Vec::new();
    sparql_term_variables(term, &mut variables);
    variables.first().copied()
}

/// The first blank node a term introduces: a label, `[ ]`, a property list or a non-empty
/// collection
pub(super) fn sparql_term_first_blank_node(term: &str) -> Option<&str> {
    if term.starts_with("_:") || term.starts_with('[') {
        return Some(term);
    }
    if term.starts_with('(') {
        return (!sparql_whole(term, sparql_nil)).then_some(term);
    }
    if term.starts_with("<<") {
        let mut first = None;
        sparql_scan_names(term, false, &mut |name| {
            if first.is_none() && name.starts_with("_:") {
                first = Some(name);
            }
        });
        return first;
    }
    None
}

pub(super) fn sparql_quads_first_variable<'a>(quads: &[LexicalQuadPattern<'a>]) -> Option<&'a str> {
    quads.iter().find_map(|quad| {
        quad.graph
            .and_then(sparql_term_first_variable)
            .or_else(|| sparql_term_first_variable(quad.triple.0))
            .or_else(|| sparql_term_first_variable(quad.triple.1))
            .or_else(|| sparql_term_first_variable(quad.triple.2))
    })
}

pub(super) fn sparql_quads_first_blank_node<'a>(
    quads: &[LexicalQuadPattern<'a>],
) -> Option<&'a str> {
    quads.iter().find_map(|quad| {
        sparql_term_first_blank_node(quad.triple.0)
            .or_else(|| sparql_term_first_blank_node(quad.triple.1))
            .or_else(|| sparql_term_first_blank_node(quad.triple.2))
    })
}

pub(super) fn sparql_quads_to_group<'a>(quads: &[LexicalQuadPattern<'a>]) -> GroupGraphPattern<'a> {
    let mut patterns = Vec::with_capacity(quads.len());
    for quad in quads {
        let bgp = GroupGraphPattern::Bgp(vec![quad.triple]);
        patterns.push(match quad.graph {
            Some(name) => GroupGraphPattern::Graph {
                name,
                pattern: Box::new(bgp),
            },
            None => bgp,
        });
    }
    match patterns.len() {
        0 => GroupGraphPattern::Unit,
        1 => patterns.pop().expect("one quad pattern"),
        _ => GroupGraphPattern::Join(patterns),
    }
}
