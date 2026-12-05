/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The prologue and the four query forms: SELECT, CONSTRUCT, ASK and DESCRIBE, with their
//! solution modifiers

use super::checks::{sparql_check_blank_labels, sparql_check_select, SparqlBlankScope};
use super::expressions::{
    sparql_bracketted_inner, sparql_call_expression, sparql_constraint, sparql_expression,
    SparqlExpr, SparqlShape,
};
use super::lexer::{
    sparql_char, sparql_consumed, sparql_error, sparql_failure, sparql_invalid_pn_prefix,
    sparql_iri, sparql_keyword, sparql_pn_chars, sparql_skip_ws, sparql_starts_keyword,
    sparql_strict, sparql_variable, sparql_whole,
};
use super::patterns::{parse_group_graph_pattern, sparql_values_clause};
use super::terms::{sparql_graph_name, sparql_iri_or_prefixed};
use super::triples::sparql_triples_template;
use nom::IResult;
use shared::query::*;
use std::collections::HashMap;

pub(super) fn sparql_prefix_declaration(input: &str) -> IResult<&str, (&str, &str)> {
    let (input, _) = sparql_keyword(input, "PREFIX")?;
    let input = sparql_skip_ws(input);
    let prefix_len = input
        .char_indices()
        .find(|(_, character)| !(sparql_pn_chars(*character) || *character == '.'))
        .map_or(input.len(), |(offset, _)| offset);
    if !input[prefix_len..].starts_with(':') {
        return sparql_error(&input[prefix_len..], nom::error::ErrorKind::Char);
    }
    let prefix = &input[..prefix_len];
    if let Some(offending) = sparql_invalid_pn_prefix(prefix) {
        return sparql_error(offending, nom::error::ErrorKind::Verify);
    }
    let after_colon = &input[prefix_len + 1..];
    if !after_colon.starts_with(|next: char| next.is_whitespace() || next == '<' || next == '#') {
        return sparql_error(after_colon, nom::error::ErrorKind::Char);
    }
    let (remaining, iri) = sparql_iri(after_colon)?;
    Ok((remaining, (prefix, &iri[1..iri.len() - 1])))
}

/// `Prologue`: any mix of `BASE` and `PREFIX` declarations, added to `prefixes` and `base`
pub(super) fn sparql_prologue<'a>(
    mut input: &'a str,
    prefixes: &mut HashMap<String, String>,
    base: &mut Option<&'a str>,
) -> IResult<&'a str, ()> {
    loop {
        if sparql_starts_keyword(input, "PREFIX") {
            let (remaining, (prefix, iri)) = sparql_prefix_declaration(input)?;
            prefixes.insert(prefix.to_string(), iri.to_string());
            input = remaining;
        } else if let Ok((after_base, _)) = sparql_keyword(input, "BASE") {
            let (remaining, iri) = sparql_iri(after_base)?;
            *base = Some(&iri[1..iri.len() - 1]);
            input = remaining;
        } else {
            return Ok((input, ()));
        }
    }
}

/// The pre-SPARQL 1.1 aggregate projection Kolibrie has always accepted: `SUM(?x)`, `SUM(?x) AS
/// ?y`, `(SUM(?x))`
pub(super) fn sparql_legacy_aggregate(input: &str) -> IResult<&str, (&str, &str, Option<&str>)> {
    if sparql_strict() {
        return sparql_error(input, nom::error::ErrorKind::Tag);
    }
    let input = sparql_skip_ws(input);
    let (input, wrapped) = if let Some(remaining) = input.strip_prefix('(') {
        (remaining, true)
    } else {
        (input, false)
    };
    let (input, aggregate) = if let Ok((remaining, _)) = sparql_keyword(input, "SUM") {
        (remaining, "SUM")
    } else if let Ok((remaining, _)) = sparql_keyword(input, "MIN") {
        (remaining, "MIN")
    } else if let Ok((remaining, _)) = sparql_keyword(input, "MAX") {
        (remaining, "MAX")
    } else if let Ok((remaining, _)) = sparql_keyword(input, "AVG") {
        (remaining, "AVG")
    } else if let Ok((remaining, _)) = sparql_keyword(input, "COUNT") {
        (remaining, "COUNT")
    } else {
        return sparql_error(input, nom::error::ErrorKind::Alt);
    };
    let (input, _) = sparql_char(input, '(')?;
    let (input, distinct) = match sparql_keyword(input, "DISTINCT") {
        Ok((remaining, _)) => (remaining, true),
        Err(_) => (input, false),
    };
    let (input, variable) = if aggregate == "COUNT" && sparql_skip_ws(input).starts_with('*') {
        (&sparql_skip_ws(input)[1..], "*")
    } else {
        sparql_variable(input)?
    };
    let (mut input, _) = sparql_char(input, ')')?;
    let alias = if let Ok((remaining, _)) = sparql_keyword(input, "AS") {
        let (remaining, alias) = sparql_variable(remaining)?;
        input = remaining;
        Some(alias)
    } else {
        None
    };
    if wrapped {
        let (remaining, _) = sparql_char(input, ')')?;
        input = remaining;
    }
    Ok((
        input,
        (sparql_aggregate_kind(aggregate, distinct), variable, alias),
    ))
}

/// The projection kind Kolibrie's engine uses for a simple aggregate
pub(super) fn sparql_aggregate_kind(name: &str, distinct: bool) -> &'static str {
    match (name, distinct) {
        ("COUNT", false) => "COUNT",
        ("COUNT", true) => "COUNT_DISTINCT",
        ("SUM", false) => "SUM",
        ("SUM", true) => "SUM_DISTINCT",
        ("AVG", false) => "AVG",
        ("AVG", true) => "AVG_DISTINCT",
        ("MIN", false) => "MIN",
        ("MIN", true) => "MIN_DISTINCT",
        ("MAX", false) => "MAX",
        ("MAX", true) => "MAX_DISTINCT",
        _ => "EXPR",
    }
}

/// One SELECT projection item, as `(kind, variable or expression, alias)`
pub(super) type SparqlProjectionItem<'a> = (&'a str, &'a str, Option<&'a str>);

/// `( Expression AS Var )` in a SELECT clause, and whether it holds an aggregate
pub(super) fn sparql_projection_expression(
    input: &str,
) -> IResult<&str, (SparqlProjectionItem<'_>, bool)> {
    let (input, _) = sparql_char(input, '(')?;
    let (input, expression) = sparql_expression(input)?;
    let (input, _) = sparql_keyword(input, "AS")?;
    let (input, alias) = sparql_variable(input)?;
    let (input, _) = sparql_char(input, ')')?;
    let item = match &expression.shape {
        SparqlShape::Aggregate {
            name,
            distinct,
            argument,
        } if sparql_aggregate_kind(name, *distinct) != "EXPR"
            && argument.is_none_or(|argument| sparql_whole(argument, sparql_variable)) =>
        {
            (
                sparql_aggregate_kind(name, *distinct),
                argument.unwrap_or("*"),
                Some(alias),
            )
        }
        _ => ("EXPR", expression.source, Some(alias)),
    };
    Ok((input, (item, expression.aggregate)))
}

/// The projection list and whether any item aggregates
pub(super) fn sparql_projection(
    input: &str,
) -> IResult<&str, (Vec<SparqlProjectionItem<'_>>, bool)> {
    let mut input = sparql_skip_ws(input);
    if let Some(remaining) = input.strip_prefix('*') {
        return Ok((remaining, (vec![("*", "*", None)], false)));
    }

    let mut variables = Vec::new();
    let mut aggregated = false;
    loop {
        if let Ok((remaining, variable)) = sparql_variable(input) {
            variables.push(("VAR", variable, None));
            input = remaining;
            continue;
        }
        match sparql_projection_expression(input) {
            Ok((remaining, (item, aggregate))) => {
                variables.push(item);
                aggregated |= aggregate;
                input = remaining;
                continue;
            }
            Err(nom::Err::Error(_)) => {}
            Err(error) => return Err(error),
        }
        if let Ok((remaining, item)) = sparql_legacy_aggregate(input) {
            variables.push(item);
            aggregated = true;
            input = remaining;
            continue;
        }
        break;
    }
    if variables.is_empty() {
        return sparql_error(input, nom::error::ErrorKind::Many1);
    }
    Ok((input, (variables, aggregated)))
}

pub(super) fn sparql_projection_items(input: &str) -> IResult<&str, Vec<SparqlProjectionItem<'_>>> {
    sparql_projection(input).map(|(remaining, (variables, _))| (remaining, variables))
}

/// `GROUP BY` conditions as `(key, variable the key binds)`
pub(super) fn sparql_group_conditions(input: &str) -> IResult<&str, Vec<(&str, Option<&str>)>> {
    let (input, _) = sparql_keyword(input, "GROUP")?;
    let (mut input, _) = sparql_keyword(input, "BY")?;
    let mut conditions = Vec::new();
    loop {
        if let Ok((remaining, variable)) = sparql_variable(input) {
            conditions.push((variable, Some(variable)));
            input = remaining;
            continue;
        }
        let start = sparql_skip_ws(input);
        if start.starts_with('(') {
            let (after_open, _) = sparql_char(start, '(')?;
            let (after_expression, expression) = sparql_expression(after_open)?;
            let (after_alias, alias) = match sparql_keyword(after_expression, "AS") {
                Ok((after_as, _)) => {
                    let (remaining, alias) = sparql_variable(after_as)?;
                    (remaining, Some(alias))
                }
                Err(_) => (after_expression, None),
            };
            let (remaining, _) = sparql_char(after_alias, ')')?;
            if expression.aggregate {
                return sparql_failure(expression.source);
            }
            let bare_variable = alias.is_none() && sparql_whole(expression.source, sparql_variable);
            conditions.push(if bare_variable {
                (expression.source, Some(expression.source))
            } else {
                (sparql_consumed(start, remaining), alias)
            });
            input = remaining;
            continue;
        }
        match sparql_call_expression(start) {
            Ok((remaining, expression)) => {
                if expression.aggregate {
                    return sparql_failure(expression.source);
                }
                conditions.push((expression.source, None));
                input = remaining;
            }
            Err(nom::Err::Error(_)) => break,
            Err(error) => return Err(error),
        }
    }
    if conditions.is_empty() {
        return sparql_error(input, nom::error::ErrorKind::Many1);
    }
    Ok((input, conditions))
}

pub(super) fn sparql_having_clause(input: &str) -> IResult<&str, Vec<FilterExpression<'_>>> {
    let (mut input, _) = sparql_keyword(input, "HAVING")?;
    let mut constraints = Vec::new();
    loop {
        match sparql_constraint(input) {
            Ok((remaining, constraint)) => {
                constraints.push(constraint.filter);
                input = remaining;
            }
            Err(nom::Err::Error(_)) => break,
            Err(error) => return Err(error),
        }
    }
    if constraints.is_empty() {
        return sparql_error(input, nom::error::ErrorKind::Many1);
    }
    Ok((input, constraints))
}

/// The key an `ORDER BY` expression sorts on: the variable itself, or the expression's text
pub(super) fn sparql_order_key<'a>(expression: &SparqlExpr<'a>) -> &'a str {
    expression.source
}

pub(super) fn sparql_order_condition(input: &str) -> IResult<&str, OrderCondition<'_>> {
    let input = sparql_skip_ws(input);
    for (keyword, direction) in [("ASC", SortDirection::Asc), ("DESC", SortDirection::Desc)] {
        if let Ok((after_direction, _)) = sparql_keyword(input, keyword) {
            let (remaining, expression) = sparql_bracketted_inner(after_direction)?;
            return Ok((
                remaining,
                OrderCondition {
                    variable: sparql_order_key(&expression),
                    direction,
                },
            ));
        }
    }
    if let Ok((remaining, variable)) = sparql_variable(input) {
        return Ok((
            remaining,
            OrderCondition {
                variable,
                direction: SortDirection::Asc,
            },
        ));
    }
    let (remaining, expression) = sparql_constraint(input)?;
    Ok((
        remaining,
        OrderCondition {
            variable: sparql_order_key(&expression),
            direction: SortDirection::Asc,
        },
    ))
}

pub(super) fn sparql_order_by_clause(input: &str) -> IResult<&str, Vec<OrderCondition<'_>>> {
    let (input, _) = sparql_keyword(input, "ORDER")?;
    let (mut input, _) = sparql_keyword(input, "BY")?;
    let mut conditions = Vec::new();
    loop {
        if !sparql_strict() {
            if let Some(remaining) = sparql_skip_ws(input).strip_prefix(',') {
                input = remaining;
                continue;
            }
        }
        match sparql_order_condition(input) {
            Ok((remaining, condition)) => {
                conditions.push(condition);
                input = remaining;
            }
            Err(nom::Err::Error(_)) => break,
            Err(error) => return Err(error),
        }
    }
    if conditions.is_empty() {
        return sparql_error(input, nom::error::ErrorKind::Many1);
    }
    Ok((input, conditions))
}

pub(super) fn sparql_integer_clause<'a>(input: &'a str, keyword: &str) -> IResult<&'a str, usize> {
    let (input, _) = sparql_keyword(input, keyword)?;
    let input = sparql_skip_ws(input);
    let digit_count = input.bytes().take_while(u8::is_ascii_digit).count();
    if digit_count == 0 {
        return sparql_error(input, nom::error::ErrorKind::Digit);
    }
    let value = input[..digit_count].parse::<usize>().map_err(|_| {
        nom::Err::Error(nom::error::Error::new(input, nom::error::ErrorKind::Digit))
    })?;
    Ok((&input[digit_count..], value))
}

pub(super) fn sparql_limit_clause(input: &str) -> IResult<&str, usize> {
    sparql_integer_clause(input, "LIMIT")
}

/// Everything after a query's WHERE clause: GROUP BY, HAVING, ORDER BY, LIMIT and OFFSET
#[derive(Default)]
pub(super) struct SparqlModifiers<'a> {
    group: Vec<(&'a str, Option<&'a str>)>,
    having: Vec<FilterExpression<'a>>,
    order: Vec<OrderCondition<'a>>,
    limit: Option<usize>,
    offset: Option<usize>,
}

pub(super) fn sparql_solution_modifiers(mut input: &str) -> IResult<&str, SparqlModifiers<'_>> {
    let mut modifiers = SparqlModifiers::default();
    if sparql_starts_keyword(input, "GROUP") {
        let (remaining, group) = sparql_group_conditions(input)?;
        modifiers.group = group;
        input = remaining;
    }
    if sparql_starts_keyword(input, "HAVING") {
        let (remaining, having) = sparql_having_clause(input)?;
        modifiers.having = having;
        input = remaining;
    }
    if sparql_starts_keyword(input, "ORDER") {
        let (remaining, order) = sparql_order_by_clause(input)?;
        modifiers.order = order;
        input = remaining;
    }
    if sparql_starts_keyword(input, "LIMIT") {
        let (remaining, limit) = sparql_limit_clause(input)?;
        modifiers.limit = Some(limit);
        input = remaining;
        if sparql_starts_keyword(input, "OFFSET") {
            let (remaining, offset) = sparql_integer_clause(input, "OFFSET")?;
            modifiers.offset = Some(offset);
            input = remaining;
        }
    } else if sparql_starts_keyword(input, "OFFSET") {
        let (remaining, offset) = sparql_integer_clause(input, "OFFSET")?;
        modifiers.offset = Some(offset);
        input = remaining;
        if sparql_starts_keyword(input, "LIMIT") {
            let (remaining, limit) = sparql_limit_clause(input)?;
            modifiers.limit = Some(limit);
            input = remaining;
        }
    }
    Ok((input, modifiers))
}

/// `FROM` and `FROM NAMED` clauses
pub(super) fn sparql_dataset_clauses(mut input: &str) -> IResult<&str, (Vec<&str>, Vec<&str>)> {
    let mut from = Vec::new();
    let mut from_named = Vec::new();
    while let Ok((after_from, _)) = sparql_keyword(input, "FROM") {
        if let Ok((after_named, _)) = sparql_keyword(after_from, "NAMED") {
            let (remaining, graph) = sparql_iri_or_prefixed(after_named)?;
            from_named.push(graph);
            input = remaining;
        } else {
            let (remaining, graph) = sparql_iri_or_prefixed(after_from)?;
            from.push(graph);
            input = remaining;
        }
    }
    Ok((input, (from, from_named)))
}

/// `WHERE? GroupGraphPattern`
pub(super) fn sparql_where_clause(input: &str) -> IResult<&str, GroupGraphPattern<'_>> {
    let input = match sparql_keyword(input, "WHERE") {
        Ok((remaining, _)) => remaining,
        Err(_) => input,
    };
    parse_group_graph_pattern(input)
}

pub(super) fn sparql_trailing_values(input: &str) -> IResult<&str, Option<ValuesClause<'_>>> {
    if sparql_starts_keyword(input, "VALUES") {
        let (remaining, values) = sparql_values_clause(input)?;
        return Ok((remaining, Some(values)));
    }
    Ok((input, None))
}

/// A query body with an empty projection, as CONSTRUCT, ASK and DESCRIBE use it
pub(super) fn sparql_query_body<'a>(
    dataset: (Vec<&'a str>, Vec<&'a str>),
    pattern: GroupGraphPattern<'a>,
    modifiers: SparqlModifiers<'a>,
    values: Option<ValuesClause<'a>>,
) -> SelectQuery<'a> {
    SelectQuery {
        distinct: false,
        reduced: false,
        variables: Vec::new(),
        from: dataset.0,
        from_named: dataset.1,
        pattern,
        group_vars: modifiers.group.iter().map(|(key, _)| *key).collect(),
        group_aliases: modifiers
            .group
            .into_iter()
            .map(|(_, alias)| alias)
            .collect(),
        having: modifiers.having,
        order_conditions: modifiers.order,
        limit: modifiers.limit,
        offset: modifiers.offset,
        values,
    }
}

pub(super) fn sparql_select_core(
    input: &str,
    allow_dataset: bool,
) -> IResult<&str, SelectQuery<'_>> {
    let (mut input, _) = sparql_keyword(input, "SELECT")?;
    let mut distinct = false;
    let mut reduced = false;
    if let Ok((remaining, _)) = sparql_keyword(input, "DISTINCT") {
        input = remaining;
        distinct = true;
    } else if let Ok((remaining, _)) = sparql_keyword(input, "REDUCED") {
        input = remaining;
        reduced = true;
    }

    let (remaining, (variables, projection_aggregated)) = sparql_projection(input)?;
    input = remaining;

    let (from, from_named) = if allow_dataset {
        let (remaining, dataset) = sparql_dataset_clauses(input)?;
        input = remaining;
        dataset
    } else {
        (Vec::new(), Vec::new())
    };

    let (input, pattern) = sparql_where_clause(input)?;
    let (input, modifiers) = sparql_solution_modifiers(input)?;
    let (input, values) = sparql_trailing_values(input)?;
    let aggregated =
        projection_aggregated || !modifiers.group.is_empty() || !modifiers.having.is_empty();
    let group_keys: Vec<&str> = modifiers
        .group
        .iter()
        .filter_map(|(_, bound)| *bound)
        .collect();
    let query = SelectQuery {
        distinct,
        reduced,
        variables,
        from,
        from_named,
        pattern,
        group_vars: modifiers.group.iter().map(|(key, _)| *key).collect(),
        group_aliases: modifiers
            .group
            .into_iter()
            .map(|(_, alias)| alias)
            .collect(),
        having: modifiers.having,
        order_conditions: modifiers.order,
        limit: modifiers.limit,
        offset: modifiers.offset,
        values,
    };
    sparql_check_select(&query, &group_keys, aggregated)?;
    Ok((input, query))
}

pub(super) fn sparql_construct_core(input: &str) -> IResult<&str, SparqlOperation<'_>> {
    let (input, _) = sparql_keyword(input, "CONSTRUCT")?;
    if sparql_skip_ws(input).starts_with('{') {
        let (after_open, _) = sparql_char(input, '{')?;
        let (after_template, template) = sparql_triples_template(after_open)?;
        let (input, _) = sparql_char(after_template, '}')?;
        let (input, dataset) = sparql_dataset_clauses(input)?;
        let (input, pattern) = sparql_where_clause(input)?;
        let (input, modifiers) = sparql_solution_modifiers(input)?;
        let (input, values) = sparql_trailing_values(input)?;
        return Ok((
            input,
            SparqlOperation::Construct {
                template,
                query: sparql_query_body(dataset, pattern, modifiers, values),
            },
        ));
    }
    let (input, dataset) = sparql_dataset_clauses(input)?;
    let (input, _) = sparql_keyword(input, "WHERE")?;
    let (after_open, _) = sparql_char(input, '{')?;
    let (after_template, template) = sparql_triples_template(after_open)?;
    let (input, _) = sparql_char(after_template, '}')?;
    let (input, modifiers) = sparql_solution_modifiers(input)?;
    let (input, values) = sparql_trailing_values(input)?;
    let pattern = if template.is_empty() {
        GroupGraphPattern::Unit
    } else {
        GroupGraphPattern::Bgp(template.clone())
    };
    Ok((
        input,
        SparqlOperation::Construct {
            template,
            query: sparql_query_body(dataset, pattern, modifiers, values),
        },
    ))
}

pub(super) fn sparql_ask_core(input: &str) -> IResult<&str, SparqlOperation<'_>> {
    let (input, _) = sparql_keyword(input, "ASK")?;
    let (input, dataset) = sparql_dataset_clauses(input)?;
    let (input, pattern) = sparql_where_clause(input)?;
    let (input, modifiers) = sparql_solution_modifiers(input)?;
    let (input, values) = sparql_trailing_values(input)?;
    Ok((
        input,
        SparqlOperation::Ask(sparql_query_body(dataset, pattern, modifiers, values)),
    ))
}

pub(super) fn sparql_describe_core(input: &str) -> IResult<&str, SparqlOperation<'_>> {
    let (mut input, _) = sparql_keyword(input, "DESCRIBE")?;
    let mut targets = Vec::new();
    if let Some(remaining) = sparql_skip_ws(input).strip_prefix('*') {
        targets.push("*");
        input = remaining;
    } else {
        while let Ok((remaining, target)) = sparql_graph_name(input) {
            targets.push(target);
            input = remaining;
        }
        if targets.is_empty() {
            return sparql_error(input, nom::error::ErrorKind::Many1);
        }
    }
    let (input, dataset) = sparql_dataset_clauses(input)?;
    let (input, pattern) =
        if sparql_starts_keyword(input, "WHERE") || sparql_skip_ws(input).starts_with('{') {
            sparql_where_clause(input)?
        } else {
            (input, GroupGraphPattern::Unit)
        };
    let (input, modifiers) = sparql_solution_modifiers(input)?;
    let (input, values) = sparql_trailing_values(input)?;
    Ok((
        input,
        SparqlOperation::Describe {
            targets,
            query: sparql_query_body(dataset, pattern, modifiers, values),
        },
    ))
}

pub(super) fn sparql_starts_query(input: &str) -> bool {
    ["SELECT", "CONSTRUCT", "ASK", "DESCRIBE"]
        .iter()
        .any(|keyword| sparql_starts_keyword(input, keyword))
}

/// One query of any of the four forms, after its prologue
pub(super) fn sparql_query_form(input: &str) -> IResult<&str, SparqlOperation<'_>> {
    let (remaining, operation) = if sparql_starts_keyword(input, "SELECT") {
        let (remaining, query) = sparql_select_core(input, true)?;
        (remaining, SparqlOperation::Select(query))
    } else if sparql_starts_keyword(input, "CONSTRUCT") {
        sparql_construct_core(input)?
    } else if sparql_starts_keyword(input, "ASK") {
        sparql_ask_core(input)?
    } else {
        sparql_describe_core(input)?
    };
    let query = match &operation {
        SparqlOperation::Select(query)
        | SparqlOperation::Ask(query)
        | SparqlOperation::Construct { query, .. }
        | SparqlOperation::Describe { query, .. } => query,
        SparqlOperation::Update(_) | SparqlOperation::UpdateSequence(_) => {
            unreachable!("query forms only")
        }
    };
    sparql_check_blank_labels(&query.pattern, &mut SparqlBlankScope::default())?;
    Ok((remaining, operation))
}
